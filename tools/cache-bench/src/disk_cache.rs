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
//! Background completion: once a query touches a file, the rest of it is
//! fetched in the background, yielding to queries (see
//! [`DiskCache::prefetch_in_background`]). [`Completion::Quarter`] skips files
//! over a quarter of the budget and completes touched files in touch order;
//! [`Completion::BudgetAware`] completes while the cache stays under 90 % of
//! the budget, newest file first and nearest blocks first.
//!
//! Admission classes ([`Admission`]): a query read larger than budget/8, any
//! read of a query that has already requested more than budget/8 (a scan or a
//! maintenance read), and background fills are admitted into a small LRU
//! probation segment (budget/8, carved out of the budget) or, for large query
//! reads with [`Admission::Bypass`], served without being admitted. A query
//! hit on a probation block promotes it to the main index.
//!
//! Readahead ([`Readahead`], at query priority): `Column` detects a scan of a
//! column (a query read of one of its byte ranges after a read of the range
//! before it, from the file's footer) and fetches that column's next
//! `ra_window` ranges, block-aligned, with up to `ra_inflight` runs in flight
//! across the cache; `Sequential` is byte readahead (a forward read adjacent to
//! the previous one fetches the next blocks, the window doubling from 4 blocks
//! to `ra_window` blocks and reset by a non-adjacent read).
//!
//! Protected blocks (`protected_pct` > 0): the blocks holding a file's footer
//! and its zone maps (from the footer; the last block of any object) go to a
//! separate LRU class of that share of the budget, which fills of the main
//! index never evict. [`DiskCache::prefetch_tails`] fetches them for every file at open.
//! Without a protected class, [`DiskCache::prefetch_meta`] fetches the same
//! blocks into the main index at open (A11e).
//!
//! Column-aware completion: completion reads the file's footer and fetches
//! only the byte ranges of the columns queries have read (a column is "read"
//! once a query request begins inside one of its segments; requests ending at
//! the end of the object are footer reads and do not count), plus file-level
//! metadata and the footer.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::future::{BoxFuture, Shared};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::column_map::{ColumnMap, block_bytes};
use crate::page_cache::PageCache;

/// The bytes one fetch downloaded: the byte range of its run of blocks and
/// the data. A request is served from these, not read back from the entries
/// the fetch wrote, which W-TinyLFU may already have rejected or evicted.
type Run = Arc<(Range<u64>, Bytes)>;
type Fetch = Shared<BoxFuture<'static, std::result::Result<Run, Arc<String>>>>;
type Index = moka::future::Cache<String, u32>;

/// Background completion of touched files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completion {
    Off,
    /// The proposal (v3): skip a file larger than a quarter of the budget;
    /// files in touch order, blocks in file order.
    Quarter,
    /// Complete while resident bytes stay under 90 % of the budget (skip a
    /// file larger than the budget); newest file first (greatest path: the
    /// engine names files with `UUIDv7`, so name order is creation order), and
    /// within a file the blocks nearest the ones queries touched first.
    BudgetAware,
}

/// Where large query reads and background fills go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// Every read and fill is admitted to the main index (W-TinyLFU decides).
    All,
    /// Large query reads and background fills go to the probation segment.
    Probation,
    /// Large query reads are served without admission; background fills go to
    /// the probation segment.
    Bypass,
}

/// Policy of the main index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Eviction {
    /// The `TinyLFU` policy of moka: LRU eviction plus an admission filter on key popularity
    /// (a new entry that is not more popular than the victim is rejected).
    TinyLfu,
    /// LRU eviction, every entry admitted.
    Lru,
}

/// Readahead for query reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readahead {
    Off,
    /// The next ranges of a column a query is scanning (from the footer).
    Column,
    /// The next blocks after a forward, adjacent read.
    Sequential,
}

/// Who is reading, which decides where fetched blocks are admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    Query,
    LargeQuery,
    Background,
    /// Readahead for a query: admitted as a query read, never promotes.
    Readahead,
    /// Footer and zone-map blocks fetched at open ([`DiskCache::prefetch_meta`]):
    /// admitted to the main index, and a probation hit is promoted.
    Meta,
}

/// Which index holds an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    Main,
    Pinned,
    Probation,
}

/// Scan detection for one column of one file.
#[derive(Default)]
struct ColumnStream {
    /// Indices of the column's ranges queries have read.
    seen: BTreeSet<usize>,
    /// Ranges below this are already scheduled.
    next: usize,
}

/// Sequential detection for one file.
#[derive(Default)]
struct ByteStream {
    last_block: Option<u64>,
    window: u64,
    scheduled_to: u64,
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
    /// Blocks a query fetched that hold no byte of a column queries read and
    /// no file metadata (column-aware only; V4b's tiebreak acts on these).
    pub unprojected_blocks: AtomicU64,
    /// Bytes budget-aware completion skipped to stay under 90 % of the budget.
    pub completion_skipped_bytes: AtomicU64,
    /// Bytes readahead downloaded.
    pub readahead_bytes: AtomicU64,
    /// Readahead runs scheduled (resident or in-flight blocks are not fetched).
    pub readahead_runs: AtomicU64,
    /// Bytes written into the protected class.
    pub pinned_fill_bytes: AtomicU64,
    /// Bytes downloaded while [`DiskCache::prefetch_meta`] ran (it runs
    /// before the first query, so nothing else fetches meanwhile).
    pub meta_fill_bytes: AtomicU64,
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
    /// Fetch the rest of a file in the background once a query touches it.
    pub completion: Completion,
    /// Admission class for large reads and background fills.
    pub admission: Admission,
    /// Completion fetches only the columns queries read.
    pub column_aware: bool,
    /// Background chunks in flight per file.
    pub bg_inflight: usize,
    /// Start no background chunk while a query waits on a read.
    pub bg_pause: bool,
    /// `Bypass`: write and read entries through `F_NOCACHE` descriptors and
    /// evict entries a previous process left resident, so hits come from the
    /// device (see [`crate::page_cache`]).
    pub page_cache: PageCache,
    pub readahead: Readahead,
    /// Policy of the main index.
    pub eviction: Eviction,
    /// Column: ranges ahead per column; sequential: the largest window, in blocks.
    pub ra_window: usize,
    /// Readahead runs in flight across the cache.
    pub ra_inflight: usize,
    /// Share of the budget, in percent, for a protected class of footer and
    /// zone-map blocks; 0: none.
    pub protected_pct: u64,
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
    /// Protected class (LRU) for footer and zone-map blocks, keyed `t_<key>`.
    pinned: Option<Index>,
    readahead: Readahead,
    ra_window: usize,
    ra_slots: Arc<tokio::sync::Semaphore>,
    col_streams: Mutex<HashMap<(Path, usize), ColumnStream>>,
    byte_streams: Mutex<HashMap<Path, ByteStream>>,
    /// Column readahead: reads waiting for their file's column map, in order.
    ra_pending: Mutex<HashMap<Path, Vec<Range<u64>>>>,
    metas: Mutex<HashMap<Path, ObjectMeta>>,
    inflight: Mutex<HashMap<String, Fetch>>,
    completion: Completion,
    admission: Admission,
    column_aware: bool,
    bg_inflight: usize,
    bg_pause: bool,
    prefetched: Mutex<HashSet<Path>>,
    /// Files given to [`DiskCache::prefetch_at_open`], in order: with
    /// completion off and column-aware, a newly read column is prefetched for
    /// each of them.
    opened: Mutex<Vec<Path>>,
    prefetch_slots: Arc<tokio::sync::Semaphore>,
    /// Budget-aware completion: touched files waiting, newest (greatest) first.
    queue: Mutex<BTreeSet<Path>>,
    worker_running: AtomicBool,
    budget_bytes: u64,
    /// Reads above this, or past it within one query, are large.
    large_read: u64,
    /// Bytes requested by query reads since [`DiskCache::begin_query`].
    query_bytes: AtomicU64,
    /// Queries waiting on a read; background prefetch pauses while non-zero.
    fg_waiting: AtomicU64,
    fg_idle: tokio::sync::Notify,
    no_page_cache: bool,
    colmaps: Mutex<HashMap<Path, Arc<ColumnMap>>>,
    used: Mutex<BTreeSet<String>>,
    used_epoch: AtomicU64,
    pending_starts: Mutex<HashMap<Path, Vec<u64>>>,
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
    location.filename().is_some_and(|f| f == "head" || f.starts_with("head."))
}

fn to_usize(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

fn probation_key(k: &str) -> String {
    format!("p_{k}")
}

fn pinned_key(k: &str) -> String {
    format!("t_{k}")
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
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "block size must be positive"));
        }
        if !opts.reuse && dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::create_dir_all(&dir)?;
        let with_probation = opts.admission != Admission::All;
        let probation_budget = if with_probation { opts.budget_bytes / 8 } else { 0 };
        let pinned_budget = opts.budget_bytes / 100 * opts.protected_pct.min(50);
        let index = new_index(
            dir.clone(),
            (opts.budget_bytes - probation_budget - pinned_budget) / 1024,
            opts.eviction == Eviction::Lru,
        );
        let probation = with_probation.then(|| new_index(dir.clone(), probation_budget / 1024, true));
        let pinned = (opts.protected_pct > 0).then(|| new_index(dir.clone(), pinned_budget / 1024, true));
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            if std::path::Path::new(&name).extension().is_some_and(|e| e.eq_ignore_ascii_case("tmp")) {
                std::fs::remove_file(entry.path())?;
                continue;
            }
            let kib = u32::try_from(entry.metadata()?.len().div_ceil(1024)).unwrap_or(u32::MAX);
            match (&probation, &pinned, &name[..2.min(name.len())]) {
                (Some(p), _, "p_") | (_, Some(p), "t_") => p.insert(name, kib).await,
                (None, _, "p_") | (_, None, "t_") => std::fs::remove_file(entry.path())?,
                _ => index.insert(name, kib).await,
            }
        }
        index.run_pending_tasks().await;
        for p in probation.iter().chain(pinned.iter()) {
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
            pinned,
            readahead: opts.readahead,
            ra_window: opts.ra_window.max(1),
            ra_slots: Arc::new(tokio::sync::Semaphore::new(opts.ra_inflight.max(1))),
            col_streams: Mutex::new(HashMap::new()),
            byte_streams: Mutex::new(HashMap::new()),
            ra_pending: Mutex::new(HashMap::new()),
            metas: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            completion: opts.completion,
            admission: opts.admission,
            column_aware: opts.column_aware,
            bg_inflight: opts.bg_inflight.max(1),
            bg_pause: opts.bg_pause,
            prefetched: Mutex::new(HashSet::new()),
            opened: Mutex::new(Vec::new()),
            prefetch_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            queue: Mutex::new(BTreeSet::new()),
            worker_running: AtomicBool::new(false),
            budget_bytes: opts.budget_bytes,
            large_read: opts.budget_bytes / 8,
            query_bytes: AtomicU64::new(0),
            fg_waiting: AtomicU64::new(0),
            fg_idle: tokio::sync::Notify::new(),
            no_page_cache,
            colmaps: Mutex::new(HashMap::new()),
            used: Mutex::new(BTreeSet::new()),
            used_epoch: AtomicU64::new(0),
            pending_starts: Mutex::new(HashMap::new()),
            refetch_log: match std::env::var_os("CACHE_BENCH_REFETCH_LOG") {
                Some(p) => Some(RefetchLog {
                    seen: Mutex::new(HashMap::new()),
                    out: Mutex::new(std::fs::OpenOptions::new().create(true).append(true).open(p)?),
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

    /// Columns queries have read so far (column-aware only).
    pub fn used_columns(&self) -> Vec<String> {
        self.used.lock().iter().cloned().collect()
    }

    fn bounded(&self) -> bool {
        self.budget_bytes < u64::MAX / 4
    }

    /// Fetches the rest of `location` in the background, once per file per
    /// process (and again after a newly read column, when column-aware). It
    /// yields to queries: in chunks of `BG_CHUNK_BLOCKS` blocks with up to
    /// `bg_inflight` chunks in flight, and (with `bg_pause`) no new chunk
    /// starts while a query is waiting on a read, so a query that needs a block
    /// being prefetched waits for one chunk, not the file. See [`Completion`]
    /// for which files and blocks, in which order.
    pub fn prefetch_in_background(self: &Arc<Self>, location: &Path) {
        if self.completion == Completion::Off || !self.prefetched.lock().insert(location.clone()) {
            return;
        }
        if self.completion == Completion::Quarter {
            let this = Arc::clone(self);
            let loc = location.clone();
            tokio::spawn(async move {
                let Ok(_permit) = Arc::clone(&this.prefetch_slots).acquire_owned().await else {
                    return;
                };
                this.complete_file(loc, Completion::Quarter).await;
            });
            return;
        }
        self.queue.lock().insert(location.clone());
        if self.worker_running.swap(true, Ordering::AcqRel) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let next = this.queue.lock().pop_last();
                if let Some(loc) = next {
                    Arc::clone(&this).complete_file(loc, Completion::BudgetAware).await;
                    continue;
                }
                this.worker_running.store(false, Ordering::Release);
                if this.queue.lock().is_empty() || this.worker_running.swap(true, Ordering::AcqRel) {
                    break;
                }
            }
        });
    }

    /// Prefetch at open of one file: as completion of a touched file, and
    /// with completion off by the proposal's rule (files in order, a file over
    /// a quarter of the budget skipped). Column-aware, it fetches the columns
    /// queries have read (none in a fresh process: metadata and footer only),
    /// and each column read later is fetched for every opened file.
    pub fn prefetch_at_open(self: &Arc<Self>, location: &Path) {
        if self.completion != Completion::Off {
            self.prefetch_in_background(location);
            return;
        }
        {
            let mut opened = self.opened.lock();
            if !opened.contains(location) {
                opened.push(location.clone());
            }
        }
        self.prefetch_opened(location);
    }

    /// With completion off: the open-time prefetch of one opened file, once
    /// per file until a new column is read.
    fn prefetch_opened(self: &Arc<Self>, location: &Path) {
        if !self.prefetched.lock().insert(location.clone()) {
            return;
        }
        let this = Arc::clone(self);
        let loc = location.clone();
        tokio::spawn(async move {
            let Ok(_permit) = Arc::clone(&this.prefetch_slots).acquire_owned().await else {
                return;
            };
            this.complete_file(loc, Completion::Quarter).await;
        });
    }

    /// Fetches the protected blocks (footer and zone maps) of every file, and
    /// waits for them. Without a protected class it does nothing.
    pub async fn prefetch_tails(self: &Arc<Self>, files: &[Path]) -> Result<()> {
        if self.pinned.is_none() {
            return Ok(());
        }
        futures::future::try_join_all(files.iter().map(|f| async move {
            let size = self.meta(f).await?.size;
            if size == 0 {
                return Ok(());
            }
            let last = self.block_range(size.saturating_sub(1) / self.block, size);
            self.ensure(f, size, last, Reader::Background).await?;
            if let Some(map) = self.column_map(f, size).await {
                let mut ranges = map.stats.clone();
                ranges.push(map.tail.clone());
                for c in self.chunks(&ranges, size, 8) {
                    self.ensure(f, size, c, Reader::Background).await?;
                }
            }
            Ok::<(), object_store::Error>(())
        }))
        .await?;
        Ok(())
    }

    /// Fetches, for every file, the blocks holding its footer and its zone
    /// maps (the regions the GET counter classifies as footer and zone map:
    /// [`ColumnMap::tail`] and [`ColumnMap::stats`]) into the main index, and
    /// waits for them. The last block first, so the footer read that builds
    /// the column map is a hit; a footer block that read left in probation is
    /// promoted by the second pass. A file whose footer cannot be read gets
    /// its last block only.
    pub async fn prefetch_meta(self: &Arc<Self>, files: &[Path]) -> Result<()> {
        let before = self.stats.fetched_bytes.load(Ordering::Relaxed);
        futures::future::try_join_all(files.iter().map(|f| async move {
            let size = self.meta(f).await?.size;
            if size == 0 {
                return Ok(());
            }
            let last = self.block_range(size.saturating_sub(1) / self.block, size);
            self.ensure(f, size, last, Reader::Meta).await?;
            if let Some(map) = self.column_map(f, size).await {
                let mut ranges = map.stats.clone();
                ranges.push(map.tail.clone());
                for c in self.chunks(&ranges, size, 8) {
                    self.ensure(f, size, c, Reader::Meta).await?;
                }
            }
            Ok::<(), object_store::Error>(())
        }))
        .await?;
        let fetched = self.stats.fetched_bytes.load(Ordering::Relaxed) - before;
        self.stats.meta_fill_bytes.store(fetched, Ordering::Relaxed);
        Ok(())
    }

    /// Whether block `br` of `location` belongs in the protected class: the
    /// last block of the object, or a block with footer or zone-map bytes.
    fn is_protected(&self, location: &Path, size: u64, br: &Range<u64>) -> bool {
        if br.end == size {
            return true;
        }
        let Some(map) = self.colmaps.lock().get(location).cloned() else {
            return false;
        };
        Self::overlap(&map.tail, br) > 0 || map.stats.iter().any(|s| Self::overlap(s, br) > 0)
    }

    /// Readahead after a query read of `r` (see [`Readahead`]). Detection runs
    /// here, in request order; the fetches run in the background and the query
    /// does not wait for them. A column read before the file's column map is
    /// known is queued and detected, in order, once the map is loaded.
    fn readahead(self: &Arc<Self>, location: &Path, size: u64, r: &Range<u64>) {
        let plan = match self.readahead {
            _ if r.end >= size => return,
            Readahead::Off => return,
            Readahead::Sequential => self.plan_sequential(location, size, r),
            Readahead::Column => {
                let map = self.colmaps.lock().get(location).cloned();
                if let Some(map) = map {
                    self.plan_column(&map, location, r)
                } else {
                    let first = {
                        let mut pending = self.ra_pending.lock();
                        let queued = pending.entry(location.clone()).or_default();
                        queued.push(r.clone());
                        queued.len() == 1
                    };
                    if first {
                        let this = Arc::clone(self);
                        let loc = location.clone();
                        tokio::spawn(async move {
                            let Some(map) = this.column_map(&loc, size).await else {
                                this.ra_pending.lock().remove(&loc);
                                return;
                            };
                            let queued = this.ra_pending.lock().remove(&loc).unwrap_or_default();
                            let plan: Vec<Range<u64>> = queued.iter().flat_map(|r| this.plan_column(&map, &loc, r)).collect();
                            this.fetch_ahead(loc, size, plan).await;
                        });
                    }
                    return;
                }
            }
        };
        if plan.is_empty() {
            return;
        }
        let this = Arc::clone(self);
        let loc = location.clone();
        tokio::spawn(async move {
            this.fetch_ahead(loc, size, plan).await;
        });
    }

    /// Column readahead: a read of range `i` of a column after a read of range
    /// `i - 1` (or one read spanning two ranges) is a scan of that column; the
    /// next `ra_window` ranges not yet scheduled are returned.
    fn plan_column(&self, map: &ColumnMap, loc: &Path, r: &Range<u64>) -> Vec<Range<u64>> {
        let mut streams = self.col_streams.lock();
        let mut plan = Vec::new();
        for (c, span) in map.columns_in(r) {
            let s = streams.entry((loc.clone(), c)).or_default();
            let scanning = span.len() > 1 || (span.start > 0 && s.seen.contains(&(span.start - 1)));
            s.seen.extend(span.clone());
            if !scanning {
                continue;
            }
            let from = s.next.max(span.end);
            let to = (span.end + self.ra_window).min(map.ranges[c].len());
            if from < to {
                plan.extend(map.ranges[c][from..to].iter().cloned());
                s.next = to;
            }
        }
        plan
    }

    /// Byte readahead: a forward read that starts at or right after the last
    /// block read doubles the window (from 4 blocks, up to `ra_window`) and
    /// returns the blocks after the read not yet scheduled; any other read
    /// resets the window.
    fn plan_sequential(&self, loc: &Path, size: u64, r: &Range<u64>) -> Vec<Range<u64>> {
        let (first, last) = (r.start / self.block, (r.end - 1) / self.block);
        let n = size.div_ceil(self.block);
        let max = u64::try_from(self.ra_window).unwrap_or(u64::MAX);
        let mut streams = self.byte_streams.lock();
        let s = streams.entry(loc.clone()).or_default();
        let forward = s.last_block.is_some_and(|l| first <= l + 1 && last >= l);
        s.last_block = Some(last);
        if !forward {
            s.window = 0;
            return Vec::new();
        }
        s.window = if s.window == 0 { 4 } else { s.window * 2 }.min(max);
        let from = s.scheduled_to.max(last + 1);
        let to = (last + 1 + s.window).min(n);
        if from >= to {
            return Vec::new();
        }
        s.scheduled_to = to;
        std::iter::once(self.block_range(from, size).start..self.block_range(to - 1, size).end).collect()
    }

    /// Fetches `plan` (block-aligned runs of at most 8 blocks, `ra_inflight`
    /// at once across the cache) as readahead; resident and in-flight blocks
    /// are not fetched again.
    async fn fetch_ahead(self: Arc<Self>, loc: Path, size: u64, plan: Vec<Range<u64>>) {
        for c in self.chunks(&plan, size, 8) {
            let Ok(permit) = Arc::clone(&self.ra_slots).acquire_owned().await else {
                return;
            };
            self.stats.readahead_runs.fetch_add(1, Ordering::Relaxed);
            let this = Arc::clone(&self);
            let loc = loc.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = this.ensure(&loc, size, c, Reader::Readahead).await;
            });
        }
    }

    /// The index holding block key `k`, with its weight; a tracked read, so a
    /// hit counts toward the entry's frequency.
    async fn find(&self, k: &str) -> Option<(Class, u32)> {
        if let Some(v) = self.index.get(k).await {
            return Some((Class::Main, v));
        }
        if let Some(p) = &self.pinned
            && let Some(v) = p.get(&pinned_key(k)).await
        {
            return Some((Class::Pinned, v));
        }
        if let Some(p) = &self.probation
            && let Some(v) = p.get(&probation_key(k)).await
        {
            return Some((Class::Probation, v));
        }
        None
    }

    /// The byte ranges completion fetches for `loc`: the whole file, or the
    /// columns queries read plus metadata.
    async fn completion_ranges(self: &Arc<Self>, loc: &Path, size: u64) -> Vec<Range<u64>> {
        let whole = std::iter::once(0..size).collect();
        if !self.column_aware {
            return whole;
        }
        match self.column_map(loc, size).await {
            Some(map) => {
                let cols = self.used_indices(&map);
                map.plan(&cols)
            }
            None => whole,
        }
    }

    async fn complete_file(self: Arc<Self>, loc: Path, mode: Completion) {
        const BG_CHUNK_BLOCKS: u64 = 4;
        let Ok(meta) = self.meta(&loc).await else {
            return;
        };
        let size = meta.size;
        if size == 0 {
            return;
        }
        loop {
            let epoch = self.used_epoch.load(Ordering::Acquire);
            let ranges = self.completion_ranges(&loc, size).await;
            let planned = block_bytes(&ranges, self.block, size);
            let skip = match mode {
                Completion::Off => true,
                Completion::Quarter => self.budget_bytes > 0 && planned.saturating_mul(4) > self.budget_bytes,
                Completion::BudgetAware => self.bounded() && planned > self.budget_bytes,
            };
            if skip {
                return;
            }
            let chunks = self.chunks(&ranges, size, BG_CHUNK_BLOCKS);
            let chunks = if mode == Completion::BudgetAware {
                self.nearest_first(&loc, size, chunks)
            } else {
                chunks
            };
            let stop = AtomicBool::new(false);
            let limit = self.budget_bytes / 10 * 9;
            stream::iter(chunks)
                .for_each_concurrent(self.bg_inflight, |r| {
                    let this = Arc::clone(&self);
                    let loc = loc.clone();
                    let stop = &stop;
                    async move {
                        if this.bg_pause {
                            this.wait_for_idle_queries().await;
                        }
                        if mode == Completion::BudgetAware && this.bounded() {
                            let len = r.end - r.start;
                            if stop.load(Ordering::Acquire) || this.resident_bytes().await + len > limit {
                                stop.store(true, Ordering::Release);
                                this.stats.completion_skipped_bytes.fetch_add(len, Ordering::Relaxed);
                                return;
                            }
                        }
                        let _ = this.ensure(&loc, size, r, Reader::Background).await;
                    }
                })
                .await;
            if !self.column_aware || self.used_epoch.load(Ordering::Acquire) == epoch {
                return;
            }
        }
    }

    /// Splits the blocks covering `ranges` into runs of at most `per` adjacent
    /// blocks, as byte ranges. For `[0..size]` these are the aligned chunks
    /// `0..c, c..2c, ...`.
    fn chunks(&self, ranges: &[Range<u64>], size: u64, per: u64) -> Vec<Range<u64>> {
        let mut blocks = BTreeSet::new();
        for r in ranges.iter().filter(|r| !r.is_empty()) {
            blocks.extend(self.blocks_for(r));
        }
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for b in blocks {
            match runs.last_mut() {
                Some((s, e)) if *e == b && b - *s < per => *e = b + 1,
                _ => runs.push((b, b + 1)),
            }
        }
        runs.into_iter()
            .map(|(s, e)| self.block_range(s, size).start..self.block_range(e - 1, size).end)
            .collect()
    }

    /// Orders chunks by their distance (in blocks) from the nearest block of
    /// `loc` already resident, nearest first; file order without any.
    fn nearest_first(&self, loc: &Path, size: u64, chunks: Vec<Range<u64>>) -> Vec<Range<u64>> {
        let n = size.div_ceil(self.block);
        let touched: Vec<u64> = (0..n)
            .filter(|b| {
                let k = self.key(loc, size, *b);
                self.index.contains_key(&k)
                    || self.probation.as_ref().is_some_and(|p| p.contains_key(&probation_key(&k)))
                    || self.pinned.as_ref().is_some_and(|p| p.contains_key(&pinned_key(&k)))
            })
            .collect();
        if touched.is_empty() {
            return chunks;
        }
        let dist = |r: &Range<u64>| {
            let (s, e) = (r.start / self.block, (r.end - 1) / self.block);
            let i = touched.partition_point(|t| *t < s);
            let after = touched.get(i).map_or(u64::MAX, |t| t.saturating_sub(e));
            let before = i.checked_sub(1).and_then(|j| touched.get(j)).map_or(u64::MAX, |t| s - t);
            after.min(before)
        };
        let mut keyed: Vec<(u64, Range<u64>)> = chunks.into_iter().map(|r| (dist(&r), r)).collect();
        keyed.sort_by_key(|(d, r)| (*d, r.start));
        keyed.into_iter().map(|(_, r)| r).collect()
    }

    async fn wait_for_idle_queries(&self) {
        loop {
            let idle = self.fg_idle.notified();
            if self.fg_waiting.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }

    fn key(&self, location: &Path, size: u64, block: u64) -> String {
        let id = fnv(&format!("{}/{}", self.store_id, location.as_ref()));
        format!("{id:016x}_{size}_{}_{block}", self.block)
    }

    pub async fn entries(&self) -> u64 {
        self.index.run_pending_tasks().await;
        let mut n = self.index.entry_count();
        for p in self.probation.iter().chain(self.pinned.iter()) {
            p.run_pending_tasks().await;
            n += p.entry_count();
        }
        n
    }

    pub async fn resident_bytes(&self) -> u64 {
        self.index.run_pending_tasks().await;
        let mut kib = self.index.weighted_size();
        for p in self.probation.iter().chain(self.pinned.iter()) {
            p.run_pending_tasks().await;
            kib += p.weighted_size();
        }
        kib * 1024
    }

    /// Whether every block covering `r` of `location` is in the main index
    /// (an untracked lookup: it does not train the eviction policy).
    pub fn in_main_index(&self, location: &Path, size: u64, r: &Range<u64>) -> bool {
        r.is_empty() || self.blocks_for(r).all(|b| self.index.contains_key(&self.key(location, size, b)))
    }

    /// Whether the cache keeps a protected class.
    pub fn pins(&self) -> bool {
        self.pinned.is_some()
    }

    /// Bytes resident in the protected class.
    pub async fn pinned_bytes(&self) -> u64 {
        match &self.pinned {
            Some(p) => {
                p.run_pending_tasks().await;
                p.weighted_size() * 1024
            }
            None => 0,
        }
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

    /// Downloads every block of `location` that is not resident.
    pub async fn prewarm(self: &Arc<Self>, location: &Path) -> Result<()> {
        let size = self.meta(location).await?.size;
        if size > 0 {
            self.ensure(location, size, 0..size, Reader::Background).await?;
        }
        Ok(())
    }

    /// The column map of `loc`, read from its footer through the cache on
    /// first use; `None` if the footer cannot be read (not a Vortex file).
    async fn column_map(self: &Arc<Self>, loc: &Path, size: u64) -> Option<Arc<ColumnMap>> {
        if let Some(m) = self.colmaps.lock().get(loc) {
            return Some(Arc::clone(m));
        }
        let store: Arc<dyn ObjectStore> = Arc::new(InternalStore(Arc::clone(self)));
        let map = Arc::new(ColumnMap::read(&store, loc, size).await.ok()?);
        self.colmaps.lock().insert(loc.clone(), Arc::clone(&map));
        let pending = self.pending_starts.lock().remove(loc).unwrap_or_default();
        self.learn(&map, &pending);
        Some(map)
    }

    fn used_indices(&self, map: &ColumnMap) -> BTreeSet<usize> {
        let used = self.used.lock();
        map.names.iter().enumerate().filter(|(_, n)| used.contains(*n)).map(|(i, _)| i).collect()
    }

    /// Records the columns whose segments contain `starts`; a new column
    /// re-enables completion of every file, so touched files get it too, and
    /// with completion off it is prefetched for every opened file.
    fn learn(self: &Arc<Self>, map: &ColumnMap, starts: &[u64]) {
        let mut new = false;
        {
            let mut used = self.used.lock();
            for s in starts {
                if let Some(c) = map.column_at(*s) {
                    new |= used.insert(map.names[c].clone());
                }
            }
        }
        if new {
            self.used_epoch.fetch_add(1, Ordering::AcqRel);
            self.prefetched.lock().clear();
            if self.completion == Completion::Off {
                let opened = self.opened.lock().clone();
                for f in &opened {
                    self.prefetch_opened(f);
                }
            }
        }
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
                Some((Class::Main | Class::Pinned, _)) => resident += Self::overlap(&self.block_range(b, size), &r),
                Some((Class::Probation, kib)) => {
                    resident += Self::overlap(&self.block_range(b, size), &r);
                    if matches!(reader, Reader::Query | Reader::Meta)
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
        let runs = futures::future::try_join_all(waits).await.map_err(|e| object_store::Error::Generic {
            store: "DiskCache",
            source: e.to_string().into(),
        })?;
        Ok((resident, runs))
    }

    /// Diagnostic: one JSON line per block of `missing` that this process
    /// fetched before (file, block, size, the earlier and the current request
    /// range, bytes fetched in between, reader).
    fn log_refetches(&self, log: &RefetchLog, location: &Path, size: u64, r: &Range<u64>, missing: &[u64], reader: Reader) {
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
        if tokio::fs::rename(self.dir.join(&pk), self.dir.join(k)).await.is_ok() {
            self.index.insert(k.to_string(), kib).await;
            probation.invalidate(&pk).await;
            self.stats.promotions.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Downloads the bytes of a run of blocks.
    async fn download(&self, location: &Path, size: u64, blocks: &Range<u64>) -> Result<(Range<u64>, Bytes)> {
        let bytes_range = self.block_range(blocks.start, size).start..self.block_range(blocks.end - 1, size).end;
        self.download_range(location, bytes_range).await
    }

    /// Downloads a byte range in parts of at most 8 MiB, 16 at a time.
    async fn download_range(&self, location: &Path, bytes_range: Range<u64>) -> Result<(Range<u64>, Bytes)> {
        let parts: Vec<Range<u64>> = (bytes_range.start..bytes_range.end)
            .step_by(to_usize(self.part))
            .map(|s| s..(s + self.part).min(bytes_range.end))
            .collect();
        let chunks: Vec<Bytes> = stream::iter(parts.into_iter().map(|p| self.inner.get_range(location, p)))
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
        self.stats.fetched_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok((bytes_range, data))
    }

    /// Whether a block a query fetched holds no byte of a column queries read
    /// and no file metadata (column-aware only; needs the file's column map).
    fn is_unprojected(&self, location: &Path, br: &Range<u64>) -> bool {
        if !self.column_aware {
            return false;
        }
        let Some(map) = self.colmaps.lock().get(location).cloned() else {
            return false;
        };
        let cols = self.used_indices(&map);
        let meta = map.other.iter().chain(std::iter::once(&map.tail)).any(|m| Self::overlap(m, br) > 0);
        !meta && !map.touches(br, &cols)
    }

    /// Whether a block fetched for `reader` goes to the probation segment:
    /// large query reads and background fills (not footer and zone-map blocks
    /// fetched at open), and (V4b) query blocks that
    /// hold no byte of a column queries read.
    fn to_probation(&self, reader: Reader, location: &Path, br: &Range<u64>) -> bool {
        if reader == Reader::Query && self.is_unprojected(location, br) {
            self.stats.unprojected_blocks.fetch_add(1, Ordering::Relaxed);
            return self.probation.is_some();
        }
        self.probation.is_some() && !matches!(reader, Reader::Query | Reader::Readahead | Reader::Meta)
    }

    async fn fetch(&self, location: &Path, size: u64, blocks: Range<u64>, reader: Reader) -> Result<(Range<u64>, Bytes)> {
        let (bytes_range, data) = self.download(location, size, &blocks).await?;
        for b in blocks {
            let br = self.block_range(b, size);
            let slice = data.slice(to_usize(br.start - bytes_range.start)..to_usize(br.end - bytes_range.start));
            let main_key = self.key(location, size, b);
            let pinned = self.pinned.is_some() && self.is_protected(location, size, &br);
            let probation = !pinned && self.to_probation(reader, location, &br);
            let k = if pinned {
                pinned_key(&main_key)
            } else if probation {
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
            self.stats.fill_write_max_us.fetch_max(us, Ordering::Relaxed);
            if reader == Reader::Readahead {
                self.stats.readahead_bytes.fetch_add(len, Ordering::Relaxed);
            }
            match (&self.pinned, &self.probation) {
                (Some(t), _) if pinned => {
                    t.insert(k, kib).await;
                    self.stats.pinned_fill_bytes.fetch_add(len, Ordering::Relaxed);
                }
                (_, Some(p)) if probation => {
                    p.insert(k, kib).await;
                    self.stats.probation_fill_bytes.fetch_add(len, Ordering::Relaxed);
                }
                _ => self.index.insert(k, kib).await,
            }
        }
        Ok((bytes_range, data))
    }

    /// The entry file of block key `k`: the main name, else the probation name.
    async fn entry_path(&self, k: &str) -> PathBuf {
        let main = self.dir.join(k);
        if (self.probation.is_none() && self.pinned.is_none()) || tokio::fs::try_exists(&main).await.unwrap_or(false) {
            return main;
        }
        if self.pinned.is_some() {
            let t = self.dir.join(pinned_key(k));
            if self.probation.is_none() || tokio::fs::try_exists(&t).await.unwrap_or(false) {
                return t;
            }
        }
        self.dir.join(probation_key(k))
    }

    async fn read_local(&self, location: &Path, size: u64, r: &Range<u64>) -> std::io::Result<Bytes> {
        let mut out = BytesMut::with_capacity(to_usize(r.end - r.start));
        for b in self.blocks_for(r) {
            let br = self.block_range(b, size);
            let start = r.start.max(br.start);
            let end = r.end.min(br.end);
            let entry = self.entry_path(&self.key(location, size, b)).await;
            if self.no_page_cache {
                let within = (start - br.start)..(end - br.start);
                let d = tokio::task::spawn_blocking(move || crate::page_cache::read_range(&entry, within))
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
            let br = self.block_range(run.start, size).start..self.block_range(run.end - 1, size).end;
            self.download_range(location, r.start.max(br.start)..r.end.min(br.end))
        }))
        .await?;
        let mut out = BytesMut::with_capacity(to_usize(r.end - r.start));
        let mut hit_bytes = 0;
        for (b, hit) in blocks.iter().zip(&resident) {
            let br = self.block_range(*b, size);
            let piece = r.start.max(br.start)..r.end.min(br.end);
            if *hit {
                let d = self.read_local(location, size, &piece).await.map_err(io_err)?;
                hit_bytes += d.len() as u64;
                out.extend_from_slice(&d);
            } else {
                let Some((range, data)) =
                    fetched.iter().find(|(range, _)| range.start <= piece.start && piece.end <= range.end)
                else {
                    return Err(io_err(std::io::Error::other("downloaded runs do not cover the read")));
                };
                out.extend_from_slice(&data[to_usize(piece.start - range.start)..to_usize(piece.end - range.start)]);
            }
        }
        let downloaded: u64 = fetched.iter().map(|(_, d)| d.len() as u64).sum();
        self.stats.transient_bytes.fetch_add(downloaded, Ordering::Relaxed);
        self.stats.hit_bytes.fetch_add(hit_bytes, Ordering::Relaxed);
        Ok(out.freeze())
    }

    /// A query read: resident blocks, else a fill (or, for a large read with
    /// [`Admission::Bypass`], a read that admits nothing). `None` when the
    /// cache cannot serve it, so the caller reads the store.
    async fn serve_query(self: &Arc<Self>, location: &Path, size: u64, r: &Range<u64>) -> Option<Bytes> {
        if self.column_aware && r.end < size {
            // A request that ends at the end of the object is a footer read and
            // says nothing about columns. Reads are aligned down, so a request
            // can begin in the padding of the previous segment: attribute it by
            // an offset just inside it.
            let probe = r.start + (r.end - r.start).min(128) / 2;
            let map = self.colmaps.lock().get(location).cloned();
            match map {
                Some(m) => self.learn(&m, &[probe]),
                None => self.pending_starts.lock().entry(location.clone()).or_default().push(probe),
            }
        }
        self.readahead(location, size, r);
        let reader = self.classify(r.end - r.start);
        if reader == Reader::LargeQuery && self.admission == Admission::Bypass {
            return self.read_transient(location, size, r).await.ok();
        }
        // A failed fill (for example a full disk) is a miss, never a failed read.
        let (_, runs) = self.ensure(location, size, r.clone(), reader).await.ok()?;
        let (d, from) = self.assemble(location, size, r, &runs).await.ok()?;
        self.stats.hit_bytes.fetch_add(from.local, Ordering::Relaxed);
        self.stats.fill_served_bytes.fetch_add(from.runs, Ordering::Relaxed);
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
    async fn assemble(&self, location: &Path, size: u64, r: &Range<u64>, runs: &[Run]) -> Result<(Bytes, Sources)> {
        let covering = |piece: &Range<u64>| {
            runs.iter()
                .find(|run| run.0.start <= piece.start && piece.end <= run.0.end)
                .map(|run| run.1.slice(to_usize(piece.start - run.0.start)..to_usize(piece.end - run.0.start)))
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
            if let Some(p) = &self.pinned {
                p.invalidate(&pinned_key(&k)).await;
            }
            self.index.invalidate(&k).await;
            let d = self.inner.get_range(location, piece).await?;
            from.store += d.len() as u64;
            out.extend_from_slice(&d);
        }
        Ok((out.freeze(), from))
    }

    async fn get_cached(self: &Arc<Self>, location: &Path, range: Option<GetRange>, foreground: bool) -> Result<GetResult> {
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
        } else if foreground {
            self.fg_waiting.fetch_add(1, Ordering::AcqRel);
            let served = self.serve_query(location, size, &r).await;
            if self.fg_waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.fg_idle.notify_waiters();
            }
            if let Some(d) = served {
                d
            } else {
                self.stats.fallback_reads.fetch_add(1, Ordering::Relaxed);
                self.inner.get_range(location, r.clone()).await?
            }
        } else {
            // The cache's own reads (footers for the column map): no counters,
            // no query accounting, no completion.
            let local = match self.ensure(location, size, r.clone(), Reader::Background).await {
                Ok((_, runs)) => self.assemble(location, size, &r, &runs).await.ok().map(|(d, _)| d),
                Err(_) => None,
            };
            match local {
                Some(d) => d,
                None => self.inner.get_range(location, r.clone()).await?,
            }
        };
        // After the query's own read, so the prefetch never delays it.
        if foreground {
            self.prefetch_in_background(location);
        }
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
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.0.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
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
        self.0.get_cached(location, options.range, true).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        futures::future::try_join_all(ranges.iter().map(|r| self.get_range(location, r.clone()))).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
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

/// The cache's own reads (footers for the column map): served through the
/// cache without counting as query reads or triggering completion.
struct InternalStore(Arc<DiskCache>);

impl fmt::Display for InternalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DiskCacheInternal({})", self.0.inner)
    }
}

impl fmt::Debug for InternalStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[async_trait]
impl ObjectStore for InternalStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.0.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.0.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head || is_conditional(&options) || is_mutable(location) {
            return self.0.inner.get_opts(location, options).await;
        }
        self.0.get_cached(location, options.range, false).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.0.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.inner.copy_opts(from, to, options).await
    }
}
