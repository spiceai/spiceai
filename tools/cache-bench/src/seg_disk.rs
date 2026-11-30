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

//! A disk tier of Vortex segments under the process segment cache: the
//! segment-keyed alternative to the byte-block cache in `disk_cache.rs`, in
//! its strongest form (`ideas.md` part 1, V1 + V2 + V3).
//!
//! - Segments (V0, the hook of `crates/vortex`): a memory miss checks this
//!   tier before the object store; a segment read from the store is written
//!   here as it enters memory. Entries are files named by path and segment
//!   id, holding one byte of log2 alignment and the segment bytes; W-TinyLFU
//!   by bytes (moka); a restart rebuilds the index from the directory.
//! - Tails (V1): the bytes after `size - TAIL_MIN` of each object (and down to
//!   the end of the last segment, if the footer is longer) are kept as one
//!   entry, outside the segment index and never evicted, and serve every read
//!   that starts inside them: the reader's footer reads. Fetched for every
//!   file at open, in the background, and on a miss.
//! - Neighbours (V3): every segment wholly inside a range the reader fetched
//!   from the store is written, not only the segments it asked for, so the
//!   bytes a merged read brings are kept.
//! - The merge window (V2) is the reader's (`install_object_store_coalesce_config`
//!   in `crates/vortex`), set by the arm.
//! - Prefetch at open: the segments of every file, in the background, one
//!   file at a time, in reads of at most 4 MiB, `bg_inflight` at once, each
//!   waiting until no query waits on a read; a file whose planned segments
//!   exceed a quarter of the budget is skipped (the block cache's rule).
//!   Column-aware, it plans the segments of the columns queries have read and
//!   the file-level metadata; a column read later is prefetched for every
//!   opened file.
//! - Admission `bypass`: once a query has requested more than budget/8 bytes,
//!   nothing it reads is written (the block cache's large-read class), and
//!   prefetched segments go to an LRU probation class of budget/8 (carved out
//!   of the budget, entries `p_<key>`); a query hit promotes one to the main
//!   index (the block cache's rules for background fills).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::future::{BoxFuture, Shared};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parking_lot::Mutex;
use vortex::VortexSessionDefault;
use vortex::file::OpenOptionsSessionExt;
use vortex::session::VortexSession;
use vortex_datafusion::SegmentDiskTier;

use crate::column_map::ColumnMap;
use crate::disk_cache::{fnv, is_conditional, is_mutable};

/// The least a tail entry holds: the reader's first footer read
/// (`MAX_POSTSCRIPT_SIZE + EOF_SIZE` = 64 KiB) and room for the footer.
pub const TAIL_MIN: u64 = 128 * 1024;
/// Prefetch reads span at most this many bytes (the block cache's 4 blocks).
const BG_CHUNK: u64 = 4 * 1024 * 1024;
/// Planned segments closer than this are fetched in one read.
const BG_GAP: u64 = 4096;
/// Carved out of a bounded budget for the tails, which the index does not hold.
pub const TAIL_RESERVE: u64 = 2 * 1024 * 1024;

#[derive(Clone, Debug)]
#[expect(clippy::struct_excessive_bools, reason = "independent switches of one arm")]
pub struct SegOptions {
    pub budget_bytes: u64,
    pub reuse: bool,
    pub prefetch_open: bool,
    pub column_aware: bool,
    pub bypass: bool,
    pub neighbours: bool,
    pub tails: bool,
    pub bg_inflight: usize,
}

#[derive(Default, Debug)]
pub struct SegStats {
    /// Bytes served to queries from this tier (segments and tails).
    pub hit_bytes: AtomicU64,
    /// Bytes downloaded by query reads that missed, tail fetches and prefetch.
    pub fetched_bytes: AtomicU64,
    /// Query reads that went to the store.
    pub fallback_reads: AtomicU64,
    /// Mutable or conditional reads passed through.
    pub bypass_reads: AtomicU64,
    pub seg_hits: AtomicU64,
    pub seg_puts: AtomicU64,
    pub seg_put_bytes: AtomicU64,
    /// Segments not written because the query was past budget/8.
    pub admission_skipped: AtomicU64,
    pub neighbour_segments: AtomicU64,
    pub neighbour_bytes: AtomicU64,
    pub tail_hits: AtomicU64,
    pub tail_fetches: AtomicU64,
    pub tail_fetch_bytes: AtomicU64,
    pub prefetch_bytes: AtomicU64,
    pub damaged: AtomicU64,
    pub promotions: AtomicU64,
    pub fill_writes: AtomicU64,
    pub fill_write_us: AtomicU64,
    pub fill_write_max_us: AtomicU64,
}

/// One segment: byte range, alignment, the column it sits under (`None`:
/// file-level metadata).
#[derive(Clone, Debug)]
pub struct Seg {
    pub range: Range<u64>,
    pub alignment: usize,
    pub column: Option<usize>,
}

/// A file's segments and columns, from its footer.
#[derive(Debug)]
pub struct FileMap {
    /// Indexed by segment id.
    pub segs: Vec<Seg>,
    /// Segment ids sorted by start offset.
    by_start: Vec<(u64, u32)>,
    pub columns: ColumnMap,
}

impl FileMap {
    /// Ids of the segments wholly inside `r`.
    pub fn inside(&self, r: &Range<u64>) -> Vec<u32> {
        let i = self.by_start.partition_point(|(s, _)| *s < r.start);
        self.by_start[i..]
            .iter()
            .take_while(|(s, _)| *s < r.end)
            .filter(|(_, id)| self.segs[*id as usize].range.end <= r.end)
            .map(|(_, id)| *id)
            .collect()
    }
}

type MapLoad = Shared<BoxFuture<'static, Option<Arc<FileMap>>>>;
type TailFetch = Shared<BoxFuture<'static, std::result::Result<u64, Arc<String>>>>;

pub struct SegDisk {
    inner: Arc<dyn ObjectStore>,
    dir: PathBuf,
    tail_dir: PathBuf,
    index: moka::future::Cache<String, u32>,
    /// Prefetched segments under admission `bypass` (LRU), keyed `p_<key>`.
    probation: Option<moka::future::Cache<String, u32>>,
    /// `tail_key` -> start offset of the entry.
    tails: Mutex<HashMap<String, u64>>,
    tail_fetches: Mutex<HashMap<String, TailFetch>>,
    maps: Mutex<HashMap<Path, Arc<FileMap>>>,
    map_loads: Mutex<HashMap<Path, MapLoad>>,
    sizes: Mutex<HashMap<Path, u64>>,
    opts: SegOptions,
    large_read: u64,
    query_bytes: AtomicU64,
    fg_waiting: AtomicU64,
    fg_idle: tokio::sync::Notify,
    used: Mutex<BTreeSet<String>>,
    used_epoch: AtomicU64,
    pending_ids: Mutex<HashMap<Path, Vec<u32>>>,
    opened: Mutex<Vec<Path>>,
    prefetched: Mutex<HashSet<Path>>,
    prefetch_slots: Arc<tokio::sync::Semaphore>,
    tmp_seq: AtomicU64,
    pub stats: Arc<SegStats>,
}

fn is_tmp(name: &str) -> bool {
    std::path::Path::new(name).extension().is_some_and(|e| e.eq_ignore_ascii_case("tmp"))
}

fn to_usize(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

fn io_err(e: std::io::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: "SegDisk",
        source: Box::new(e),
    }
}

pub fn seg_key(path: &str, id: u32) -> String {
    format!("s_{:016x}_{id}", fnv(path))
}

fn tail_key(path: &str, size: u64) -> String {
    format!("{:016x}_{size}", fnv(path))
}

impl SegDisk {
    pub async fn open(inner: Arc<dyn ObjectStore>, dir: PathBuf, opts: &SegOptions) -> std::io::Result<Arc<Self>> {
        if !opts.reuse && dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        let seg_dir = dir.join("seg");
        let tail_dir = dir.join("tail");
        std::fs::create_dir_all(&seg_dir)?;
        std::fs::create_dir_all(&tail_dir)?;
        let bounded = opts.budget_bytes < u64::MAX / 4;
        let probation_budget = if opts.bypass { opts.budget_bytes / 8 } else { 0 };
        let capacity = opts.budget_bytes - probation_budget - if bounded { TAIL_RESERVE.min(opts.budget_bytes / 4) } else { 0 };
        let new_index = |capacity: u64, lru: bool| {
            let evict_dir = seg_dir.clone();
            let mut b = moka::future::Cache::builder()
                .max_capacity(capacity)
                .weigher(|_k: &String, len: &u32| *len)
                .eviction_listener(move |k: Arc<String>, _v, cause| {
                    if cause != moka::notification::RemovalCause::Replaced {
                        let _ = std::fs::remove_file(evict_dir.join(k.as_str()));
                    }
                });
            if lru {
                b = b.eviction_policy(moka::policy::EvictionPolicy::lru());
            }
            b.build()
        };
        let index = new_index(capacity, false);
        let probation = opts.bypass.then(|| new_index(probation_budget, true));
        for entry in std::fs::read_dir(&seg_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            if is_tmp(&name) {
                std::fs::remove_file(entry.path())?;
                continue;
            }
            let len = u32::try_from(entry.metadata()?.len()).unwrap_or(u32::MAX);
            match (&probation, name.starts_with("p_")) {
                (Some(p), true) => p.insert(name, len).await,
                (None, true) => std::fs::remove_file(entry.path())?,
                _ => index.insert(name, len).await,
            }
        }
        index.run_pending_tasks().await;
        if let Some(p) = &probation {
            p.run_pending_tasks().await;
        }
        let mut tails = HashMap::new();
        for entry in std::fs::read_dir(&tail_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            // t_<fnv>_<size>_<start>
            let parts: Vec<&str> = name.split('_').collect();
            match (parts.as_slice(), is_tmp(&name)) {
                ([_, h, size, start], false) => match start.parse::<u64>() {
                    Ok(s) => {
                        tails.insert(format!("{h}_{size}"), s);
                    }
                    Err(_) => std::fs::remove_file(entry.path())?,
                },
                _ => std::fs::remove_file(entry.path())?,
            }
        }
        Ok(Arc::new(Self {
            inner,
            dir: seg_dir,
            tail_dir,
            index,
            probation,
            tails: Mutex::new(tails),
            tail_fetches: Mutex::new(HashMap::new()),
            maps: Mutex::new(HashMap::new()),
            map_loads: Mutex::new(HashMap::new()),
            sizes: Mutex::new(HashMap::new()),
            large_read: opts.budget_bytes / 8,
            opts: opts.clone(),
            query_bytes: AtomicU64::new(0),
            fg_waiting: AtomicU64::new(0),
            fg_idle: tokio::sync::Notify::new(),
            used: Mutex::new(BTreeSet::new()),
            used_epoch: AtomicU64::new(0),
            pending_ids: Mutex::new(HashMap::new()),
            opened: Mutex::new(Vec::new()),
            prefetched: Mutex::new(HashSet::new()),
            prefetch_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            tmp_seq: AtomicU64::new(0),
            stats: Arc::new(SegStats::default()),
        }))
    }

    fn bounded(&self) -> bool {
        self.opts.budget_bytes < u64::MAX / 4
    }

    /// Marks the start of a query (admission `bypass` counts per query).
    pub fn begin_query(&self) {
        self.query_bytes.store(0, Ordering::Relaxed);
    }

    pub fn used_columns(&self) -> Vec<String> {
        self.used.lock().iter().cloned().collect()
    }

    pub async fn resident_bytes(&self) -> u64 {
        self.index.run_pending_tasks().await;
        let mut total = self.index.weighted_size() + self.tail_bytes();
        if let Some(p) = &self.probation {
            p.run_pending_tasks().await;
            total += p.weighted_size();
        }
        total
    }

    pub async fn entries(&self) -> u64 {
        self.segment_entries().await + self.tails.lock().len() as u64
    }

    pub async fn segment_entries(&self) -> u64 {
        self.index.run_pending_tasks().await;
        let mut n = self.index.entry_count();
        if let Some(p) = &self.probation {
            p.run_pending_tasks().await;
            n += p.entry_count();
        }
        n
    }

    pub async fn probation_bytes(&self) -> u64 {
        match &self.probation {
            Some(p) => {
                p.run_pending_tasks().await;
                p.weighted_size()
            }
            None => 0,
        }
    }

    /// Bytes the tail entries hold (from their names: the size and the start).
    pub fn tail_bytes(&self) -> u64 {
        self.tails
            .lock()
            .iter()
            .map(|(k, start)| k.rsplit('_').next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0).saturating_sub(*start))
            .sum()
    }

    pub fn tail_count(&self) -> usize {
        self.tails.lock().len()
    }

    /// Whether segment `id` of `path` is resident (main or probation).
    pub fn has_segment(&self, path: &str, id: u32) -> bool {
        let k = seg_key(path, id);
        self.index.contains_key(&k) || self.probation.as_ref().is_some_and(|p| p.contains_key(&format!("p_{k}")))
    }

    /// The file map of `loc` if it has been read.
    pub fn map(&self, loc: &Path) -> Option<Arc<FileMap>> {
        self.maps.lock().get(loc).cloned()
    }

    async fn size_of(&self, loc: &Path) -> Result<u64> {
        if let Some(s) = self.sizes.lock().get(loc) {
            return Ok(*s);
        }
        let m = self.inner.head(loc).await?;
        self.sizes.lock().insert(loc.clone(), m.size);
        Ok(m.size)
    }

    fn tail_start(&self, loc: &Path, size: u64) -> Option<u64> {
        self.tails.lock().get(&tail_key(loc.as_ref(), size)).copied()
    }

    fn tail_file(&self, loc: &Path, size: u64, start: u64) -> PathBuf {
        self.tail_dir.join(format!("t_{}_{start}", tail_key(loc.as_ref(), size)))
    }

    async fn write_file(&self, path: &PathBuf, data: &[u8]) -> std::io::Result<()> {
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp = PathBuf::from(format!("{}.{seq}.tmp", path.display()));
        let started = Instant::now();
        tokio::fs::write(&tmp, data).await?;
        tokio::fs::rename(&tmp, path).await?;
        let us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.stats.fill_writes.fetch_add(1, Ordering::Relaxed);
        self.stats.fill_write_us.fetch_add(us, Ordering::Relaxed);
        self.stats.fill_write_max_us.fetch_max(us, Ordering::Relaxed);
        Ok(())
    }

    /// Makes the tail of `loc` resident (one download of `[size - TAIL_MIN,
    /// size)` on a miss, shared by concurrent callers). Returns its start.
    pub async fn ensure_tail(self: &Arc<Self>, loc: &Path, size: u64) -> Result<u64> {
        if let Some(s) = self.tail_start(loc, size) {
            return Ok(s);
        }
        let key = tail_key(loc.as_ref(), size);
        let fut = {
            let mut fetches = self.tail_fetches.lock();
            if let Some(f) = fetches.get(&key) {
                f.clone()
            } else {
                let this = Arc::clone(self);
                let l = loc.clone();
                let k = key.clone();
                let f: TailFetch = async move {
                    let start = size.saturating_sub(TAIL_MIN);
                    let res = this.download_tail(&l, size, start..size).await;
                    this.tail_fetches.lock().remove(&k);
                    res.map(|()| start).map_err(|e| Arc::new(e.to_string()))
                }
                .boxed()
                .shared();
                fetches.insert(key, f.clone());
                f
            }
        };
        fut.await.map_err(|e| object_store::Error::Generic {
            store: "SegDisk",
            source: e.to_string().into(),
        })
    }

    /// Downloads `r` (ending at `size`) and writes it as the tail entry,
    /// prepended to an existing tail entry that starts at `r.end`.
    async fn download_tail(&self, loc: &Path, size: u64, r: Range<u64>) -> Result<()> {
        let data = self.inner.get_range(loc, r.clone()).await?;
        self.stats.fetched_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
        self.stats.tail_fetches.fetch_add(1, Ordering::Relaxed);
        self.stats.tail_fetch_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
        let old = self.tail_start(loc, size);
        let whole = match old {
            Some(s) if s == r.end => {
                let rest = tokio::fs::read(self.tail_file(loc, size, s)).await.map_err(io_err)?;
                let mut b = BytesMut::with_capacity(data.len() + rest.len());
                b.extend_from_slice(&data);
                b.extend_from_slice(&rest);
                b.freeze()
            }
            _ => data,
        };
        self.write_file(&self.tail_file(loc, size, r.start), &whole).await.map_err(io_err)?;
        self.tails.lock().insert(tail_key(loc.as_ref(), size), r.start);
        if let Some(s) = old
            && s != r.start
        {
            let _ = tokio::fs::remove_file(self.tail_file(loc, size, s)).await;
        }
        Ok(())
    }

    /// Bytes `r` of the tail entry of `loc`, if the entry holds all of `r`.
    async fn read_tail(&self, loc: &Path, size: u64, r: &Range<u64>) -> Option<Bytes> {
        let start = self.tail_start(loc, size)?;
        if r.start < start || r.end > size {
            return None;
        }
        let buf = tokio::fs::read(self.tail_file(loc, size, start)).await.ok()?;
        let (a, b) = (to_usize(r.start - start), to_usize(r.end - start));
        (b <= buf.len()).then(|| Bytes::copy_from_slice(&buf[a..b]))
    }

    /// The segments and columns of `loc`, read from its footer through the
    /// tail entry on first use (shared by concurrent callers).
    pub async fn file_map(self: &Arc<Self>, loc: &Path, size: u64) -> Option<Arc<FileMap>> {
        if let Some(m) = self.maps.lock().get(loc) {
            return Some(Arc::clone(m));
        }
        let fut = {
            let mut loads = self.map_loads.lock();
            if let Some(f) = loads.get(loc) {
                f.clone()
            } else {
                let this = Arc::clone(self);
                let l = loc.clone();
                let f: MapLoad = async move {
                    let map = this.load_map(&l, size).await;
                    this.map_loads.lock().remove(&l);
                    map
                }
                .boxed()
                .shared();
                loads.insert(loc.clone(), f.clone());
                f
            }
        };
        fut.await
    }

    async fn load_map(self: &Arc<Self>, loc: &Path, size: u64) -> Option<Arc<FileMap>> {
        if self.opts.tails {
            self.ensure_tail(loc, size).await.ok()?;
        }
        let store: Arc<dyn ObjectStore> = Arc::new(SegInternal(Arc::clone(self)));
        let file = VortexSession::default()
            .open_options()
            .with_file_size(size)
            .open_object_store(&store, loc.clone())
            .await
            .ok()?;
        let columns = ColumnMap::read(&store, loc, size).await.ok()?;
        // A footer longer than the tail entry: extend the entry down to the
        // end of the last segment.
        if self.opts.tails
            && let Some(start) = self.tail_start(loc, size)
            && columns.tail.start < start
        {
            let _ = self.download_tail(loc, size, columns.tail.start..start).await;
        }
        let segs: Vec<Seg> = file
            .footer()
            .segment_map()
            .iter()
            .map(|s| {
                let range = s.byte_range();
                Seg {
                    column: columns.column_at(range.start),
                    range,
                    alignment: usize::from(s.alignment),
                }
            })
            .collect();
        let mut by_start: Vec<(u64, u32)> = segs
            .iter()
            .enumerate()
            .filter_map(|(i, s)| Some((s.range.start, u32::try_from(i).ok()?)))
            .collect();
        by_start.sort_unstable();
        let map = Arc::new(FileMap {
            segs,
            by_start,
            columns,
        });
        self.maps.lock().insert(loc.clone(), Arc::clone(&map));
        let pending = self.pending_ids.lock().remove(loc).unwrap_or_default();
        for id in pending {
            self.learn(loc, id);
        }
        Some(map)
    }

    /// Writes segment `k` unless resident, to the main index or (a prefetch
    /// fill under admission `bypass`) to probation. Returns whether it wrote.
    async fn write_segment(&self, k: String, data: &[u8], alignment: usize, fill: bool) -> std::io::Result<bool> {
        let pk = format!("p_{k}");
        if self.index.contains_key(&k) || self.probation.as_ref().is_some_and(|p| p.contains_key(&pk)) {
            return Ok(false);
        }
        let mut buf = Vec::with_capacity(data.len() + 1);
        buf.push(u8::try_from(alignment.max(1).trailing_zeros()).unwrap_or(0));
        buf.extend_from_slice(data);
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        if let (Some(p), true) = (&self.probation, fill) {
            self.write_file(&self.dir.join(&pk), &buf).await?;
            p.insert(pk, len).await;
        } else {
            self.write_file(&self.dir.join(&k), &buf).await?;
            self.index.insert(k, len).await;
        }
        Ok(true)
    }

    /// The entry file of a resident segment, promoting a probation entry to
    /// the main index (a query hit).
    async fn entry_for_query(&self, k: &str) -> Option<PathBuf> {
        if self.index.get(k).await.is_some() {
            return Some(self.dir.join(k));
        }
        let p = self.probation.as_ref()?;
        let pk = format!("p_{k}");
        let len = p.get(&pk).await?;
        if tokio::fs::rename(self.dir.join(&pk), self.dir.join(k)).await.is_ok() {
            self.index.insert(k.to_string(), len).await;
            p.invalidate(&pk).await;
            self.stats.promotions.fetch_add(1, Ordering::Relaxed);
            return Some(self.dir.join(k));
        }
        None
    }

    /// Whether a query that has requested `q` bytes may still admit.
    fn admits(&self, q: u64) -> bool {
        !(self.opts.bypass && self.bounded() && q > self.large_read)
    }

    /// A query read through the store: the tail entry, else the store (and,
    /// with neighbours, every whole segment of what it fetched is written).
    async fn get_query(self: &Arc<Self>, loc: &Path, range: Option<GetRange>, foreground: bool) -> Result<GetResult> {
        let size = self.size_of(loc).await?;
        let r = match range {
            None => 0..size,
            Some(GetRange::Bounded(r)) => r.start..r.end.min(size),
            Some(GetRange::Offset(o)) => o..size,
            Some(GetRange::Suffix(n)) => size.saturating_sub(n)..size,
        };
        if foreground {
            self.fg_waiting.fetch_add(1, Ordering::AcqRel);
        }
        let res = self.serve(loc, size, &r, foreground).await;
        if foreground && self.fg_waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.fg_idle.notify_waiters();
        }
        let data = res?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(data) }).boxed()),
            meta: ObjectMeta {
                location: loc.clone(),
                last_modified: chrono::DateTime::<chrono::Utc>::MIN_UTC,
                size,
                e_tag: None,
                version: None,
            },
            range: r,
            attributes: Attributes::default(),
        })
    }

    async fn serve(self: &Arc<Self>, loc: &Path, size: u64, r: &Range<u64>, foreground: bool) -> Result<Bytes> {
        if r.is_empty() {
            return Ok(Bytes::new());
        }
        if self.opts.tails {
            let start = match self.tail_start(loc, size) {
                Some(s) => Some(s),
                None if r.start >= size.saturating_sub(TAIL_MIN) => self.ensure_tail(loc, size).await.ok(),
                None => None,
            };
            if start.is_some_and(|s| r.start >= s)
                && let Some(d) = self.read_tail(loc, size, r).await
            {
                if foreground {
                    self.stats.tail_hits.fetch_add(1, Ordering::Relaxed);
                    self.stats.hit_bytes.fetch_add(d.len() as u64, Ordering::Relaxed);
                }
                return Ok(d);
            }
        }
        let data = self.inner.get_range(loc, r.clone()).await?;
        self.stats.fetched_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
        if foreground {
            self.stats.fallback_reads.fetch_add(1, Ordering::Relaxed);
            if self.opts.neighbours && self.admits(self.query_bytes.load(Ordering::Relaxed)) {
                let this = Arc::clone(self);
                let (l, start, d) = (loc.clone(), r.start, data.clone());
                tokio::spawn(async move { this.keep_neighbours(&l, size, start, d).await });
            }
        }
        Ok(data)
    }

    /// Writes every segment wholly inside `data` (fetched from `start`).
    async fn keep_neighbours(self: &Arc<Self>, loc: &Path, size: u64, start: u64, data: Bytes) {
        let Some(map) = self.file_map(loc, size).await else {
            return;
        };
        let r = start..start + data.len() as u64;
        for id in map.inside(&r) {
            let s = &map.segs[id as usize];
            let slice = &data[to_usize(s.range.start - start)..to_usize(s.range.end - start)];
            if matches!(self.write_segment(seg_key(loc.as_ref(), id), slice, s.alignment, false).await, Ok(true)) {
                self.stats.neighbour_segments.fetch_add(1, Ordering::Relaxed);
                self.stats.neighbour_bytes.fetch_add(slice.len() as u64, Ordering::Relaxed);
            }
        }
    }

    /// Records the column of segment `id` of `loc` as read; a new column is
    /// prefetched for every opened file (column-aware prefetch).
    fn learn(self: &Arc<Self>, loc: &Path, id: u32) {
        let Some(map) = self.maps.lock().get(loc).cloned() else {
            self.pending_ids.lock().entry(loc.clone()).or_default().push(id);
            return;
        };
        let Some(c) = map.segs.get(id as usize).and_then(|s| s.column) else {
            return;
        };
        let new = self.used.lock().insert(map.columns.names[c].clone());
        if new {
            self.used_epoch.fetch_add(1, Ordering::AcqRel);
            if self.opts.column_aware && self.opts.prefetch_open {
                self.prefetched.lock().clear();
                let opened = self.opened.lock().clone();
                for f in &opened {
                    self.schedule_prefetch(f);
                }
            }
        }
    }

    /// Work at open: the tail of every file (in the background, concurrently)
    /// and, with prefetch, every file's planned segments.
    pub fn on_open(self: &Arc<Self>, files: &[Path]) {
        for f in files {
            {
                let mut opened = self.opened.lock();
                if !opened.contains(f) {
                    opened.push(f.clone());
                }
            }
            if self.opts.tails {
                let this = Arc::clone(self);
                let l = f.clone();
                tokio::spawn(async move {
                    if let Ok(size) = this.size_of(&l).await {
                        let _ = this.file_map(&l, size).await;
                    }
                });
            }
        }
        if self.opts.prefetch_open {
            for f in files {
                self.schedule_prefetch(f);
            }
        }
    }

    fn schedule_prefetch(self: &Arc<Self>, loc: &Path) {
        if !self.prefetched.lock().insert(loc.clone()) {
            return;
        }
        let this = Arc::clone(self);
        let l = loc.clone();
        tokio::spawn(async move {
            let Ok(_permit) = Arc::clone(&this.prefetch_slots).acquire_owned().await else {
                return;
            };
            this.prefetch_file(l).await;
        });
    }

    /// Segment ids prefetch plans for `map`: every segment, or (column-aware)
    /// those of read columns and the file-level metadata.
    fn plan(&self, map: &FileMap) -> Vec<u32> {
        let used: BTreeSet<usize> = {
            let used = self.used.lock();
            map.columns.names.iter().enumerate().filter(|(_, n)| used.contains(*n)).map(|(i, _)| i).collect()
        };
        map.by_start
            .iter()
            .filter(|(_, id)| {
                let s = &map.segs[*id as usize];
                !self.opts.column_aware || s.column.is_none_or(|c| used.contains(&c))
            })
            .map(|(_, id)| *id)
            .collect()
    }

    async fn prefetch_file(self: Arc<Self>, loc: Path) {
        loop {
            let epoch = self.used_epoch.load(Ordering::Acquire);
            let Ok(size) = self.size_of(&loc).await else {
                return;
            };
            let Some(map) = self.file_map(&loc, size).await else {
                return;
            };
            let plan = self.plan(&map);
            let planned: u64 = plan.iter().map(|id| map.segs[*id as usize].range.end - map.segs[*id as usize].range.start).sum();
            if self.bounded() && planned.saturating_mul(4) > self.opts.budget_bytes {
                return;
            }
            let missing: Vec<u32> = plan.into_iter().filter(|id| !self.has_segment(loc.as_ref(), *id)).collect();
            let mut chunks: Vec<Vec<u32>> = Vec::new();
            for id in missing {
                let s = &map.segs[id as usize].range;
                match chunks.last_mut() {
                    Some(c) => {
                        let first = map.segs[c[0] as usize].range.start;
                        let last = map.segs[*c.last().unwrap_or(&id) as usize].range.end;
                        if s.start <= last + BG_GAP && s.end - first <= BG_CHUNK {
                            c.push(id);
                        } else {
                            chunks.push(vec![id]);
                        }
                    }
                    None => chunks.push(vec![id]),
                }
            }
            let this = &self;
            let map = &map;
            let loc = &loc;
            stream::iter(chunks)
                .for_each_concurrent(self.opts.bg_inflight, |chunk| async move {
                    this.wait_for_idle_queries().await;
                    let start = map.segs[chunk[0] as usize].range.start;
                    let end = chunk.iter().map(|id| map.segs[*id as usize].range.end).max().unwrap_or(start);
                    let Ok(data) = this.inner.get_range(loc, start..end).await else {
                        return;
                    };
                    this.stats.fetched_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
                    this.stats.prefetch_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
                    for id in chunk {
                        let s = &map.segs[id as usize];
                        let slice = &data[to_usize(s.range.start - start)..to_usize(s.range.end - start)];
                        let _ = this.write_segment(seg_key(loc.as_ref(), id), slice, s.alignment, true).await;
                    }
                })
                .await;
            if !self.opts.column_aware || self.used_epoch.load(Ordering::Acquire) == epoch {
                return;
            }
        }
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
}

/// The tier as Vortex sees it (`install_segment_disk_tier`).
pub struct SegDiskTier(pub Arc<SegDisk>);

#[async_trait]
impl SegmentDiskTier for SegDiskTier {
    async fn get(&self, _store: &str, path: &str, id: u32) -> Option<(Bytes, usize)> {
        let d = &self.0;
        let k = seg_key(path, id);
        let entry = d.entry_for_query(&k).await?;
        d.fg_waiting.fetch_add(1, Ordering::AcqRel);
        let read = tokio::fs::read(entry).await;
        if d.fg_waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
            d.fg_idle.notify_waiters();
        }
        let loc = Path::from(path);
        let expected = d.maps.lock().get(&loc).and_then(|m| m.segs.get(id as usize).map(|s| s.range.end - s.range.start));
        let buf = match read {
            Ok(b) if !b.is_empty() && expected.is_none_or(|n| b.len() as u64 == n + 1) => b,
            _ => {
                d.stats.damaged.fetch_add(1, Ordering::Relaxed);
                d.index.invalidate(&k).await;
                return None;
            }
        };
        let bytes = Bytes::from(buf);
        let alignment = 1usize << bytes.first().copied().unwrap_or(0);
        let len = bytes.len() as u64 - 1;
        d.query_bytes.fetch_add(len, Ordering::Relaxed);
        d.stats.seg_hits.fetch_add(1, Ordering::Relaxed);
        d.stats.hit_bytes.fetch_add(len, Ordering::Relaxed);
        d.learn(&loc, id);
        Some((bytes.slice(1..), alignment))
    }

    async fn put(&self, _store: &str, path: &str, id: u32, data: Bytes, alignment: usize) {
        let d = &self.0;
        let loc = Path::from(path);
        d.learn(&loc, id);
        let q = d.query_bytes.fetch_add(data.len() as u64, Ordering::Relaxed) + data.len() as u64;
        if !d.admits(q) {
            d.stats.admission_skipped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        match d.write_segment(seg_key(path, id), &data, alignment, false).await {
            Ok(true) => {
                d.stats.seg_puts.fetch_add(1, Ordering::Relaxed);
                d.stats.seg_put_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
            }
            Ok(false) => {}
            Err(_) => {
                d.stats.fallback_reads.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// The store a session registers: query reads through [`SegDisk`].
pub struct SegStore(pub Arc<SegDisk>);

/// The tier's own reads (footers for the file map): served from the tail
/// entry, else the store, without counting as query reads.
struct SegInternal(Arc<SegDisk>);

macro_rules! store_impl {
    ($t:ident, $name:literal, $foreground:expr) => {
        impl fmt::Display for $t {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", $name, self.0.inner)
            }
        }

        impl fmt::Debug for $t {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(self, f)
            }
        }

        #[async_trait]
        impl ObjectStore for $t {
            async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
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
                    if $foreground {
                        self.0.stats.bypass_reads.fetch_add(1, Ordering::Relaxed);
                    }
                    return self.0.inner.get_opts(location, options).await;
                }
                self.0.get_query(location, options.range, $foreground).await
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
                    .map(move |m| {
                        if let Ok(m) = &m {
                            this.sizes.lock().insert(m.location.clone(), m.size);
                        }
                        m
                    })
                    .boxed()
            }

            async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
                self.0.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
                self.0.inner.copy_opts(from, to, options).await
            }
        }
    };
}

store_impl!(SegStore, "SegStore", true);
store_impl!(SegInternal, "SegInternal", false);
