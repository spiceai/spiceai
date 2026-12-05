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

//! A node-local disk cache of fixed-size blocks in front of an object store.
//!
//! A missing run of blocks is split into parts of at most 8 MiB, fetched 16 at
//! a time, and separate runs are fetched concurrently.
//!
//! Objects are immutable under fresh names, so an entry is never invalidated,
//! only evicted (moka, W-TinyLFU, bounded by bytes; a hit is a tracked read so
//! it trains the frequency sketch). The key holds the store, the path, the object
//! size and the block size. Mutable objects (the metastore head) are never
//! cached. Entries are files named by key, so a restarted process rebuilds the
//! index from the directory and keeps what it had.
//!
//! The cache fills on demand only: a block is fetched when a request needs it,
//! and nothing is fetched in the background.
//!
//! Admission classes ([`Admission`]): a query read larger than budget/8, and
//! any read of a query that has already requested more than budget/8 (a scan
//! or a maintenance read), is admitted into a small LRU probation segment
//! (budget/8, carved out of the budget) or, with [`Admission::Bypass`], served
//! without being admitted. A query hit on a probation block promotes it to the
//! main index.

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::future::{BoxFuture, Shared};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, Result,
};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::page_cache::PageCache;

/// The bytes one fetch downloaded: the byte range of its run of blocks and
/// the data. A request is served from these, not read back from the entries
/// the fetch wrote, which W-TinyLFU may already have rejected or evicted.
type Run = Arc<(Range<u64>, Bytes)>;
type Fetch = Shared<BoxFuture<'static, std::result::Result<Run, Arc<String>>>>;
type Index = moka::future::Cache<String, u32>;

/// Where large query reads go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// Every read is admitted to the main index (W-TinyLFU decides).
    All,
    /// Large query reads go to the probation segment.
    Probation,
    /// Large query reads are served without admission.
    Bypass,
}

/// Who is reading, which decides where fetched blocks are admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    Query,
    LargeQuery,
}

/// Which index holds an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    Main,
    Probation,
}

#[derive(Default, Debug)]
pub struct CacheStats {
    /// Bytes served from blocks that were resident before the request.
    pub hit_bytes: AtomicU64,
    /// Bytes served from blocks this request (or a concurrent one) filled.
    pub fill_served_bytes: AtomicU64,
    /// Bytes downloaded to fill the cache.
    pub fetched_bytes: AtomicU64,
    /// Requests served straight from the store after a fill or read failure.
    pub fallback_reads: AtomicU64,
    /// Requests that bypassed the cache (mutable or conditional).
    pub bypass_reads: AtomicU64,
    /// Query reads classified as large (admission classes only).
    pub large_reads: AtomicU64,
    /// Bytes written into the probation segment.
    pub probation_fill_bytes: AtomicU64,
    /// Bytes downloaded for large reads and served without admission.
    pub transient_bytes: AtomicU64,
    /// Probation blocks promoted to the main index by a query hit.
    pub promotions: AtomicU64,
    /// Entry writes (temporary file written, then renamed), their total and
    /// longest duration in microseconds: a stalled disk shows here.
    pub fill_writes: AtomicU64,
    pub fill_write_us: AtomicU64,
    pub fill_write_max_us: AtomicU64,
}

/// Diagnostic (`CACHE_BENCH_REFETCH_LOG=<file>`): every block fetched more
/// than once in a process, with the request that fetched it before and the
/// bytes fetched in between (the reuse distance in bytes).
struct RefetchLog {
    /// Block key -> (`fetched_bytes` when it was fetched, the request range).
    seen: Mutex<HashMap<String, (u64, Range<u64>)>>,
    out: Mutex<std::fs::File>,
}

/// Where the bytes of one request came from.
#[derive(Default, Debug)]
struct Sources {
    /// From entries resident before the request.
    local: u64,
    /// From runs this request downloaded or waited on.
    runs: u64,
    /// From the store, for entries that could not be read.
    store: u64,
}

/// How a [`DiskCache`] is built.
#[derive(Clone, Debug)]
pub struct DiskCacheOptions {
    /// Block size in bytes; must be positive.
    pub block: u64,
    /// Resident bytes the index keeps before evicting.
    pub budget_bytes: u64,
    /// Keep the entries a previous process left in the directory.
    pub reuse: bool,
    /// Admission class for large reads.
    pub admission: Admission,
    /// `Bypass`: write and read entries through `F_NOCACHE` descriptors and
    /// evict entries a previous process left resident, so hits come from the
    /// device (see [`crate::page_cache`]).
    pub page_cache: PageCache,
}

pub struct DiskCache {
    inner: Arc<dyn ObjectStore>,
    store_id: String,
    dir: PathBuf,
    block: u64,
    part: u64,
    index: Index,
    /// Probation segment (LRU), keyed `p_<key>`; present with an admission class.
    probation: Option<Index>,
    metas: Mutex<HashMap<Path, ObjectMeta>>,
    inflight: Mutex<HashMap<String, Fetch>>,
    admission: Admission,
    /// Reads above this, or past it within one query, are large.
    large_read: u64,
    /// Bytes requested by query reads since [`DiskCache::begin_query`].
    query_bytes: AtomicU64,
    no_page_cache: bool,
    refetch_log: Option<RefetchLog>,
    pub stats: Arc<CacheStats>,
}

pub fn fnv(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// Objects whose name is reused for different bytes. The metastore head is
/// replaced by conditional write and must always be read from the store.
pub fn is_mutable(location: &Path) -> bool {
    location
        .filename()
        .is_some_and(|f| f == "head" || f.starts_with("head."))
}

fn to_usize(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

fn probation_key(k: &str) -> String {
    format!("p_{k}")
}

fn new_index(dir: PathBuf, capacity_kib: u64, lru: bool) -> Index {
    let mut b = moka::future::Cache::builder()
        .max_capacity(capacity_kib)
        .weigher(|_k: &String, kib: &u32| *kib)
        .eviction_listener(move |k: Arc<String>, _v, cause| {
            if cause != moka::notification::RemovalCause::Replaced {
                let _ = std::fs::remove_file(dir.join(k.as_str()));
            }
        });
    if lru {
        b = b.eviction_policy(moka::policy::EvictionPolicy::lru());
    }
    b.build()
}

impl DiskCache {
    pub async fn open(
        inner: Arc<dyn ObjectStore>,
        store_id: &str,
        dir: PathBuf,
        opts: &DiskCacheOptions,
    ) -> std::io::Result<Arc<Self>> {
        if opts.block == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "block size must be positive",
            ));
        }
        if !opts.reuse && dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::create_dir_all(&dir)?;
        let with_probation = opts.admission != Admission::All;
        let probation_budget = if with_probation {
            opts.budget_bytes / 8
        } else {
            0
        };
        let index = new_index(
            dir.clone(),
            (opts.budget_bytes - probation_budget) / 1024,
            false,
        );
        let probation =
            with_probation.then(|| new_index(dir.clone(), probation_budget / 1024, true));
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            if std::path::Path::new(&name)
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("tmp"))
            {
                std::fs::remove_file(entry.path())?;
                continue;
            }
            let kib = u32::try_from(entry.metadata()?.len().div_ceil(1024)).unwrap_or(u32::MAX);
            match (&probation, &name[..2.min(name.len())]) {
                (Some(p), "p_") => p.insert(name, kib).await,
                (None, "p_") => std::fs::remove_file(entry.path())?,
                _ => index.insert(name, kib).await,
            }
        }
        index.run_pending_tasks().await;
        if let Some(p) = &probation {
            p.run_pending_tasks().await;
        }
        let no_page_cache = opts.page_cache == PageCache::Bypass;
        if no_page_cache {
            crate::page_cache::ensure_not_indexed(&dir)?;
            crate::page_cache::evict_tree(&dir)?;
        }
        Ok(Arc::new(Self {
            inner,
            store_id: store_id.to_string(),
            dir,
            block: opts.block,
            part: 8 * 1024 * 1024,
            index,
            probation,
            metas: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            admission: opts.admission,
            large_read: opts.budget_bytes / 8,
            query_bytes: AtomicU64::new(0),
            no_page_cache,
            refetch_log: match std::env::var_os("CACHE_BENCH_REFETCH_LOG") {
                Some(p) => Some(RefetchLog {
                    seen: Mutex::new(HashMap::new()),
                    out: Mutex::new(
                        std::fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(p)?,
                    ),
                }),
                None => None,
            },
            stats: Arc::new(CacheStats::default()),
        }))
    }

    /// Marks the start of a query: the per-query byte count that classifies
    /// large reads starts again. Assumes one query at a time.
    pub fn begin_query(&self) {
        self.query_bytes.store(0, Ordering::Relaxed);
    }

    /// The index holding block key `k`, with its weight; a tracked read, so a
    /// hit counts toward the entry's frequency.
    async fn find(&self, k: &str) -> Option<(Class, u32)> {
        if let Some(v) = self.index.get(k).await {
            return Some((Class::Main, v));
        }
        if let Some(p) = &self.probation
            && let Some(v) = p.get(&probation_key(k)).await
        {
            return Some((Class::Probation, v));
        }
        None
    }

    fn key(&self, location: &Path, size: u64, block: u64) -> String {
        let id = fnv(&format!("{}/{}", self.store_id, location.as_ref()));
        format!("{id:016x}_{size}_{}_{block}", self.block)
    }

    pub async fn entries(&self) -> u64 {
        self.index.run_pending_tasks().await;
        let mut n = self.index.entry_count();
        if let Some(p) = &self.probation {
            p.run_pending_tasks().await;
            n += p.entry_count();
        }
        n
    }

    pub async fn resident_bytes(&self) -> u64 {
        self.index.run_pending_tasks().await;
        let mut kib = self.index.weighted_size();
        if let Some(p) = &self.probation {
            p.run_pending_tasks().await;
            kib += p.weighted_size();
        }
        kib * 1024
    }

    /// Bytes resident in the probation segment.
    pub async fn probation_bytes(&self) -> u64 {
        match &self.probation {
            Some(p) => {
                p.run_pending_tasks().await;
                p.weighted_size() * 1024
            }
            None => 0,
        }
    }

    /// Records metadata the caller knows from a reference (the object's size),
    /// so reads of it need no HEAD.
    pub fn remember_meta(&self, m: ObjectMeta) {
        self.metas.lock().insert(m.location.clone(), m);
    }

    async fn meta(&self, location: &Path) -> Result<ObjectMeta> {
        if let Some(m) = self.metas.lock().get(location) {
            return Ok(m.clone());
        }
        let m = self.inner.head(location).await?;
        self.metas.lock().insert(location.clone(), m.clone());
        Ok(m)
    }

    /// Block `i` of an object of `size` bytes.
    fn block_range(&self, i: u64, size: u64) -> Range<u64> {
        (i * self.block)..((i + 1) * self.block).min(size)
    }

    fn blocks_for(&self, r: &Range<u64>) -> Range<u64> {
        (r.start / self.block)..((r.end - 1) / self.block + 1)
    }

    fn overlap(a: &Range<u64>, b: &Range<u64>) -> u64 {
        a.end.min(b.end).saturating_sub(a.start.max(b.start))
    }

    fn classify(&self, len: u64) -> Reader {
        if self.admission == Admission::All {
            return Reader::Query;
        }
        let q = self.query_bytes.fetch_add(len, Ordering::Relaxed) + len;
        if len > self.large_read || q > self.large_read {
            self.stats.large_reads.fetch_add(1, Ordering::Relaxed);
            Reader::LargeQuery
        } else {
            Reader::Query
        }
    }

    /// Makes the blocks covering `r` resident. Returns the bytes of `r` that
    /// were resident before the call, and the runs this call downloaded or
    /// waited on (another reader's fetch of the same blocks), which hold the
    /// bytes of every block of `r` that was not resident.
    async fn ensure(
        self: &Arc<Self>,
        location: &Path,
        size: u64,
        r: Range<u64>,
        reader: Reader,
    ) -> Result<(u64, Vec<Run>)> {
        let mut waits = Vec::new();
        let mut resident = 0;
        let mut candidates = Vec::new();
        for b in self.blocks_for(&r) {
            let k = self.key(location, size, b);
            match self.find(&k).await {
                Some((Class::Main, _)) => resident += Self::overlap(&self.block_range(b, size), &r),
                Some((Class::Probation, kib)) => {
                    resident += Self::overlap(&self.block_range(b, size), &r);
                    if reader == Reader::Query
                        && let Some(p) = &self.probation
                    {
                        self.promote(p, &k, kib).await;
                    }
                }
                None => candidates.push(b),
            }
        }
        {
            let mut inflight = self.inflight.lock();
            let mut missing: Vec<u64> = Vec::new();
            for b in candidates {
                match inflight.get(&self.key(location, size, b)) {
                    Some(f) => waits.push(f.clone()),
                    None => missing.push(b),
                }
            }
            if let Some(log) = &self.refetch_log {
                self.log_refetches(log, location, size, &r, &missing, reader);
            }
            let mut runs: Vec<Range<u64>> = Vec::new();
            for b in missing {
                match runs.last_mut() {
                    Some(run) if run.end == b => run.end = b + 1,
                    _ => runs.push(b..b + 1),
                }
            }
            for run in runs {
                let this = Arc::clone(self);
                let loc = location.clone();
                let blocks = run.clone();
                let fut: Fetch = async move {
                    let res = this.fetch(&loc, size, blocks.clone(), reader).await;
                    let mut inflight = this.inflight.lock();
                    for b in blocks {
                        inflight.remove(&this.key(&loc, size, b));
                    }
                    res.map(Arc::new).map_err(|e| Arc::new(e.to_string()))
                }
                .boxed()
                .shared();
                for b in run {
                    inflight.insert(self.key(location, size, b), fut.clone());
                }
                waits.push(fut);
            }
        }
        let runs = futures::future::try_join_all(waits).await.map_err(|e| {
            object_store::Error::Generic {
                store: "DiskCache",
                source: e.to_string().into(),
            }
        })?;
        Ok((resident, runs))
    }

    /// Diagnostic: one JSON line per block of `missing` that this process
    /// fetched before (file, block, size, the earlier and the current request
    /// range, bytes fetched in between, reader).
    fn log_refetches(
        &self,
        log: &RefetchLog,
        location: &Path,
        size: u64,
        r: &Range<u64>,
        missing: &[u64],
        reader: Reader,
    ) {
        use std::io::Write as _;
        let now = self.stats.fetched_bytes.load(Ordering::Relaxed);
        let mut seen = log.seen.lock();
        let mut lines = Vec::new();
        for b in missing {
            let k = self.key(location, size, *b);
            if let Some((at, prev)) = seen.insert(k, (now, r.clone())) {
                lines.push(serde_json::json!({
                    "file": location.as_ref(), "block": b, "size": size,
                    "prev": [prev.start, prev.end], "req": [r.start, r.end],
                    "gap_bytes": now - at, "reader": format!("{reader:?}"),
                }));
            }
        }
        drop(seen);
        if !lines.is_empty() {
            let mut out = log.out.lock();
            for l in lines {
                let _ = writeln!(out, "{l}");
            }
        }
    }

    /// Moves a probation entry into the main index.
    async fn promote(&self, probation: &Index, k: &str, kib: u32) {
        let pk = probation_key(k);
        if tokio::fs::rename(self.dir.join(&pk), self.dir.join(k))
            .await
            .is_ok()
        {
            self.index.insert(k.to_string(), kib).await;
            probation.invalidate(&pk).await;
            self.stats.promotions.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Downloads the bytes of a run of blocks.
    async fn download(
        &self,
        location: &Path,
        size: u64,
        blocks: &Range<u64>,
    ) -> Result<(Range<u64>, Bytes)> {
        let bytes_range =
            self.block_range(blocks.start, size).start..self.block_range(blocks.end - 1, size).end;
        self.download_range(location, bytes_range).await
    }

    /// Downloads a byte range in parts of at most 8 MiB, 16 at a time.
    async fn download_range(
        &self,
        location: &Path,
        bytes_range: Range<u64>,
    ) -> Result<(Range<u64>, Bytes)> {
        let parts: Vec<Range<u64>> = (bytes_range.start..bytes_range.end)
            .step_by(to_usize(self.part))
            .map(|s| s..(s + self.part).min(bytes_range.end))
            .collect();
        let chunks: Vec<Bytes> =
            stream::iter(parts.into_iter().map(|p| self.inner.get_range(location, p)))
                .buffered(16)
                .try_collect()
                .await?;
        let data = if chunks.len() == 1 {
            chunks.into_iter().next().unwrap_or_default()
        } else {
            let mut buf = BytesMut::with_capacity(to_usize(bytes_range.end - bytes_range.start));
            for c in chunks {
                buf.extend_from_slice(&c);
            }
            buf.freeze()
        };
        self.stats
            .fetched_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok((bytes_range, data))
    }

    /// Whether a block fetched for `reader` goes to the probation segment:
    /// large query reads, when the cache has one.
    fn to_probation(&self, reader: Reader) -> bool {
        self.probation.is_some() && reader == Reader::LargeQuery
    }

    async fn fetch(
        &self,
        location: &Path,
        size: u64,
        blocks: Range<u64>,
        reader: Reader,
    ) -> Result<(Range<u64>, Bytes)> {
        let (bytes_range, data) = self.download(location, size, &blocks).await?;
        for b in blocks {
            let br = self.block_range(b, size);
            let slice = data.slice(
                to_usize(br.start - bytes_range.start)..to_usize(br.end - bytes_range.start),
            );
            let main_key = self.key(location, size, b);
            let probation = self.to_probation(reader);
            let k = if probation {
                probation_key(&main_key)
            } else {
                main_key
            };
            let path = self.dir.join(&k);
            let tmp = self.dir.join(format!("{k}.tmp"));
            let kib = u32::try_from((slice.len() as u64).div_ceil(1024)).unwrap_or(u32::MAX);
            let len = slice.len() as u64;
            let written = std::time::Instant::now();
            if self.no_page_cache {
                tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                    use std::io::Write as _;
                    use std::os::fd::AsRawFd as _;
                    let mut f = std::fs::File::create(&tmp)?;
                    crate::page_cache::bypass_fd(f.as_raw_fd())?;
                    f.write_all(&slice)?;
                    drop(f);
                    std::fs::rename(&tmp, &path)
                })
                .await
                .map_err(|e| io_err(std::io::Error::other(e)))?
                .map_err(io_err)?;
            } else {
                tokio::fs::write(&tmp, &slice).await.map_err(io_err)?;
                tokio::fs::rename(&tmp, &path).await.map_err(io_err)?;
            }
            let us = u64::try_from(written.elapsed().as_micros()).unwrap_or(u64::MAX);
            self.stats.fill_writes.fetch_add(1, Ordering::Relaxed);
            self.stats.fill_write_us.fetch_add(us, Ordering::Relaxed);
            self.stats
                .fill_write_max_us
                .fetch_max(us, Ordering::Relaxed);
            match &self.probation {
                Some(p) if probation => {
                    p.insert(k, kib).await;
                    self.stats
                        .probation_fill_bytes
                        .fetch_add(len, Ordering::Relaxed);
                }
                _ => self.index.insert(k, kib).await,
            }
        }
        Ok((bytes_range, data))
    }

    /// The entry file of block key `k`: the main name, else the probation name.
    async fn entry_path(&self, k: &str) -> PathBuf {
        let main = self.dir.join(k);
        if self.probation.is_none() || tokio::fs::try_exists(&main).await.unwrap_or(false) {
            return main;
        }
        self.dir.join(probation_key(k))
    }

    async fn read_local(
        &self,
        location: &Path,
        size: u64,
        r: &Range<u64>,
    ) -> std::io::Result<Bytes> {
        let mut out = BytesMut::with_capacity(to_usize(r.end - r.start));
        for b in self.blocks_for(r) {
            let br = self.block_range(b, size);
            let start = r.start.max(br.start);
            let end = r.end.min(br.end);
            let entry = self.entry_path(&self.key(location, size, b)).await;
            if self.no_page_cache {
                let within = (start - br.start)..(end - br.start);
                let d = tokio::task::spawn_blocking(move || {
                    crate::page_cache::read_range(&entry, within)
                })
                .await
                .map_err(std::io::Error::other)??;
                out.extend_from_slice(&d);
                continue;
            }
            let mut f = tokio::fs::File::open(entry).await?;
            f.seek(std::io::SeekFrom::Start(start - br.start)).await?;
            let mut buf = vec![0u8; to_usize(end - start)];
            f.read_exact(&mut buf).await?;
            out.extend_from_slice(&buf);
        }
        Ok(out.freeze())
    }

    /// A large read with [`Admission::Bypass`]: resident blocks are read from
    /// disk, the missing bytes of the request are downloaded and served from
    /// memory, and nothing is admitted.
    async fn read_transient(&self, location: &Path, size: u64, r: &Range<u64>) -> Result<Bytes> {
        let blocks: Vec<u64> = self.blocks_for(r).collect();
        let mut resident = Vec::with_capacity(blocks.len());
        for b in &blocks {
            let k = self.key(location, size, *b);
            let hit = self.find(&k).await.is_some();
            resident.push(hit);
        }
        let mut runs: Vec<Range<u64>> = Vec::new();
        for (b, hit) in blocks.iter().zip(&resident) {
            if *hit {
                continue;
            }
            match runs.last_mut() {
                Some(run) if run.end == *b => run.end = b + 1,
                _ => runs.push(*b..b + 1),
            }
        }
        let fetched = futures::future::try_join_all(runs.iter().map(|run| {
            let br =
                self.block_range(run.start, size).start..self.block_range(run.end - 1, size).end;
            self.download_range(location, r.start.max(br.start)..r.end.min(br.end))
        }))
        .await?;
        let mut out = BytesMut::with_capacity(to_usize(r.end - r.start));
        let mut hit_bytes = 0;
        for (b, hit) in blocks.iter().zip(&resident) {
            let br = self.block_range(*b, size);
            let piece = r.start.max(br.start)..r.end.min(br.end);
            if *hit {
                let d = self
                    .read_local(location, size, &piece)
                    .await
                    .map_err(io_err)?;
                hit_bytes += d.len() as u64;
                out.extend_from_slice(&d);
            } else {
                let Some((range, data)) = fetched
                    .iter()
                    .find(|(range, _)| range.start <= piece.start && piece.end <= range.end)
                else {
                    return Err(io_err(std::io::Error::other(
                        "downloaded runs do not cover the read",
                    )));
                };
                out.extend_from_slice(
                    &data[to_usize(piece.start - range.start)..to_usize(piece.end - range.start)],
                );
            }
        }
        let downloaded: u64 = fetched.iter().map(|(_, d)| d.len() as u64).sum();
        self.stats
            .transient_bytes
            .fetch_add(downloaded, Ordering::Relaxed);
        self.stats.hit_bytes.fetch_add(hit_bytes, Ordering::Relaxed);
        Ok(out.freeze())
    }

    /// A query read: resident blocks, else a fill (or, for a large read with
    /// [`Admission::Bypass`], a read that admits nothing). `None` when the
    /// cache cannot serve it, so the caller reads the store.
    async fn serve_query(
        self: &Arc<Self>,
        location: &Path,
        size: u64,
        r: &Range<u64>,
    ) -> Option<Bytes> {
        let reader = self.classify(r.end - r.start);
        if reader == Reader::LargeQuery && self.admission == Admission::Bypass {
            return self.read_transient(location, size, r).await.ok();
        }
        // A failed fill (for example a full disk) is a miss, never a failed read.
        let (_, runs) = self.ensure(location, size, r.clone(), reader).await.ok()?;
        let (d, from) = self.assemble(location, size, r, &runs).await.ok()?;
        self.stats
            .hit_bytes
            .fetch_add(from.local, Ordering::Relaxed);
        self.stats
            .fill_served_bytes
            .fetch_add(from.runs, Ordering::Relaxed);
        if from.store > 0 {
            self.stats.fallback_reads.fetch_add(1, Ordering::Relaxed);
        }
        Some(d)
    }

    /// The bytes of `r` after [`DiskCache::ensure`]: each block from the run
    /// that downloaded it, else from its entry. An entry that cannot be read
    /// (evicted or damaged since `ensure` saw it) is dropped from the index so
    /// the next request refills it, and that block's bytes are read from the
    /// store; intact entries of the range stay.
    async fn assemble(
        &self,
        location: &Path,
        size: u64,
        r: &Range<u64>,
        runs: &[Run],
    ) -> Result<(Bytes, Sources)> {
        let covering = |piece: &Range<u64>| {
            runs.iter()
                .find(|run| run.0.start <= piece.start && piece.end <= run.0.end)
                .map(|run| {
                    run.1.slice(
                        to_usize(piece.start - run.0.start)..to_usize(piece.end - run.0.start),
                    )
                })
        };
        let mut from = Sources::default();
        if let Some(d) = covering(r) {
            from.runs = d.len() as u64;
            return Ok((d, from));
        }
        let mut out = BytesMut::with_capacity(to_usize(r.end - r.start));
        for b in self.blocks_for(r) {
            let br = self.block_range(b, size);
            let piece = r.start.max(br.start)..r.end.min(br.end);
            if let Some(d) = covering(&piece) {
                from.runs += d.len() as u64;
                out.extend_from_slice(&d);
                continue;
            }
            if let Ok(d) = self.read_local(location, size, &piece).await {
                from.local += d.len() as u64;
                out.extend_from_slice(&d);
                continue;
            }
            let k = self.key(location, size, b);
            if let Some(p) = &self.probation {
                p.invalidate(&probation_key(&k)).await;
            }
            self.index.invalidate(&k).await;
            let d = self.inner.get_range(location, piece).await?;
            from.store += d.len() as u64;
            out.extend_from_slice(&d);
        }
        Ok((out.freeze(), from))
    }

    async fn get_cached(
        self: &Arc<Self>,
        location: &Path,
        range: Option<GetRange>,
    ) -> Result<GetResult> {
        let meta = self.meta(location).await?;
        let size = meta.size;
        let r = match range {
            None => 0..size,
            Some(GetRange::Bounded(r)) => r.start..r.end.min(size),
            Some(GetRange::Offset(o)) => o..size,
            Some(GetRange::Suffix(n)) => size.saturating_sub(n)..size,
        };
        let data = if r.is_empty() {
            Bytes::new()
        } else if let Some(d) = self.serve_query(location, size, &r).await {
            d
        } else {
            self.stats.fallback_reads.fetch_add(1, Ordering::Relaxed);
            self.inner.get_range(location, r.clone()).await?
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(data) }).boxed()),
            meta,
            range: r,
            attributes: Attributes::default(),
        })
    }
}

fn io_err(e: std::io::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: "DiskCache",
        source: Box::new(e),
    }
}

pub fn is_conditional(options: &GetOptions) -> bool {
    options.if_match.is_some()
        || options.if_none_match.is_some()
        || options.if_modified_since.is_some()
        || options.if_unmodified_since.is_some()
        || options.version.is_some()
}

/// The store a session registers: an `Arc<DiskCache>` behind the `ObjectStore` trait.
pub struct CachedStore(pub Arc<DiskCache>);

impl fmt::Display for CachedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DiskCache(block={}, {})", self.0.block, self.0.inner)
    }
}

impl fmt::Debug for CachedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[async_trait]
impl ObjectStore for CachedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            return self.0.inner.get_opts(location, options).await;
        }
        if is_conditional(&options) || is_mutable(location) {
            self.0.stats.bypass_reads.fetch_add(1, Ordering::Relaxed);
            return self.0.inner.get_opts(location, options).await;
        }
        self.0.get_cached(location, options.range).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        futures::future::try_join_all(ranges.iter().map(|r| self.get_range(location, r.clone())))
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.0.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let this = Arc::clone(&self.0);
        self.0
            .inner
            .list(prefix)
            .inspect_ok(move |m| {
                this.metas.lock().insert(m.location.clone(), m.clone());
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let res = self.0.inner.list_with_delimiter(prefix).await?;
        let mut metas = self.0.metas.lock();
        for m in &res.objects {
            metas.insert(m.location.clone(), m.clone());
        }
        drop(metas);
        Ok(res)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.inner.copy_opts(from, to, options).await
    }
}
