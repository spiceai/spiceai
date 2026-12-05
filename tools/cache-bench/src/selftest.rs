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

use crate::column_map::ColumnMap;
use crate::disk_cache::{Admission, CachedStore, DiskCache, DiskCacheOptions};
use crate::modeled::{ModeledStore, Profile, Regions, TailPolicy};

fn opts(reuse: bool) -> DiskCacheOptions {
    DiskCacheOptions {
        block: 1024,
        budget_bytes: 1 << 30,
        reuse,
        admission: Admission::All,
        page_cache: crate::page_cache::PageCache::Use,
    }
}

async fn open(
    raw: &Arc<dyn ObjectStore>,
    id: &str,
    dir: &FsPath,
    reuse: bool,
) -> Result<Arc<DiskCache>> {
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
    all &= check(
        "head is read from the store after a same-size overwrite",
        a[0] == 1 && b[0] == 2,
    );

    // 2. A data file is served from the cache with the stored bytes, across block
    //    boundaries, and a second read makes no fetch.
    let file = Path::from("ds/data/0001.vortex");
    let content: Vec<u8> = (0..10_000u32)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    raw.put(&file, PutPayload::from(bytes::Bytes::from(content.clone())))
        .await?;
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
        r3.as_ref()
            .is_ok_and(|r| r[1024..8192] == content[1024..8192]),
    );
    all &= check(
        "after a restart only non-resident blocks are fetched",
        refetched <= 2 * 1024 + 10_000 - 9216,
    );

    // 4. A damaged entry is a miss, not wrong bytes.
    for e in std::fs::read_dir(&cache)? {
        let p = e?.path();
        std::fs::write(&p, b"x")?;
    }
    let r4 = store.get_range(&file, 2000..3000).await?;
    all &= check(
        "a truncated entry falls back to the store",
        r4[..] == content[2000..3000],
    );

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
    #[expect(
        clippy::permissions_set_readonly_false,
        reason = "restores the scratch directory the check made read-only"
    )]
    perm.set_readonly(false);
    std::fs::set_permissions(&ro, perm)?;
    all &= check(
        "a read succeeds when the cache cannot be written",
        r5.as_ref().is_ok_and(|r| r[..] == content[0..5000])
            && d.stats.fallback_reads.load(Ordering::Relaxed) >= 1,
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
    all &= check(
        "same path in another store is a different entry",
        r6.iter().all(|b| *b == 7),
    );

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
        let b = CachedStore(Arc::clone(&d))
            .get_range(&file, 0..10_000)
            .await?;
        all &= check(
            "with the page-cache bypass, bytes equal the stored bytes, also after a restart",
            a[..] == content[700..9300]
                && b[..] == content[..]
                && d.stats.hit_bytes.load(Ordering::Relaxed) > 0,
        );
    }

    // 8. Admission class `bypass`: a read larger than budget/8 returns the
    //    stored bytes, across block boundaries, and admits nothing; a small
    //    read is admitted as usual.
    let big = Path::from("ds/data/0002.vortex");
    let big_content: Vec<u8> = (0..100_000u32)
        .map(|i| u8::try_from(i % 241).unwrap_or(0))
        .collect();
    raw.put(
        &big,
        PutPayload::from(bytes::Bytes::from(big_content.clone())),
    )
    .await?;
    let adm = |admission, reuse| DiskCacheOptions {
        budget_bytes: 64 * 1024,
        admission,
        ..opts(reuse)
    };
    let d = DiskCache::open(
        Arc::clone(&raw),
        "s3://t",
        dir.join("bypass-cache"),
        &adm(Admission::Bypass, false),
    )
    .await?;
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
    let d = DiskCache::open(
        Arc::clone(&raw),
        "s3://t",
        pdir.clone(),
        &adm(Admission::Probation, false),
    )
    .await?;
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
    let d = DiskCache::open(
        Arc::clone(&raw),
        "s3://t",
        pdir,
        &adm(Admission::Probation, true),
    )
    .await?;
    let fetched_before = d.stats.fetched_bytes.load(Ordering::Relaxed);
    d.begin_query();
    let c = CachedStore(Arc::clone(&d))
        .get_range(&big, 10_000..14_000)
        .await?;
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
        "with a heavy tail, retry and hedge send second attempts, return the stored bytes, and cut slow requests",
        tail_check(&raw, &big, &big_content).await?,
    );

    // 14. On a real Vortex file (needs `<CACHE_BENCH_DATA_DIR>/lineitem_engine`):
    //     the modeled store counts a footer GET, a zone-map GET and a data GET
    //     by region.
    match std::env::var_os("CACHE_BENCH_DATA_DIR").map(PathBuf::from) {
        Some(data) if data.join("lineitem_engine").is_dir() => {
            all &= check(
                "GETs on a Vortex file counted by region",
                vortex_checks(&data).await?,
            );
        }
        _ => println!("SKIP region counters (no CACHE_BENCH_DATA_DIR/lineitem_engine)"),
    }

    println!("{}", if all { "ALL PASS" } else { "SOME FAILED" });
    if !all {
        bail!("selftest failed");
    }
    Ok(())
}

/// Check 14 on the first file of `<data>/lineitem_engine`.
async fn vortex_checks(data: &FsPath) -> Result<bool> {
    let raw: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(data)?);
    let mut files: Vec<PathBuf> = std::fs::read_dir(data.join("lineitem_engine"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "vortex"))
        .collect();
    files.sort();
    let file = files.first().context("no Vortex file in lineitem_engine")?;
    let name = file
        .file_name()
        .context("file name")?
        .to_string_lossy()
        .to_string();
    let loc = Path::from(format!("lineitem_engine/{name}"));
    let size = std::fs::metadata(file)?.len();
    let map = ColumnMap::read(&raw, &loc, size).await?;

    // Region counters: one GET each of the footer, a zone-map range and a
    // data range that overlaps neither.
    let counted = Arc::new(ModeledStore::new(
        Arc::clone(&raw),
        Profile::by_name("none").context("profile none")?,
        0,
    ));
    counted.set_regions(std::collections::HashMap::from([(
        loc.clone(),
        Regions {
            footer: map.tail.clone(),
            stats: map.stats.clone(),
        },
    )]));
    let overlaps = |r: &std::ops::Range<u64>| {
        map.stats.iter().any(|s| s.start < r.end && r.start < s.end)
            || (map.tail.start < r.end && r.start < map.tail.end)
    };
    let stats_range = map
        .stats
        .first()
        .cloned()
        .context("no zone maps in the file")?;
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
    println!(
        "  (check 14: GETs by region [footer, zone maps, data] {:?})",
        &reg[..3]
    );
    Ok(regions_ok)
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
        slow.push(
            results
                .iter()
                .filter(|(elapsed, _, _)| elapsed.as_millis() >= 250)
                .count(),
        );
        counters.push(store.stats.regions_snapshot());
    }
    println!(
        "  (check 13: slow requests none/retry/hedge {slow:?}; [slow draws, extra attempts, second wins] {:?})",
        counters
            .iter()
            .map(|c| [c[5], c[6], c[7]])
            .collect::<Vec<_>>()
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
