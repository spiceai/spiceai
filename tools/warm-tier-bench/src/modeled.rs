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

//! The remote store as queries see it: counts every request and, unless the
//! profile is `none`, adds a modeled remote latency to it.
//!
//! First-byte latency is log-normal with a given median and P99
//! ([`object_store_sim::latency::Delay`]); transfer time is
//! the payload at a per-request bandwidth, and all transfers share one link of a
//! given bandwidth. The random stream is seeded, so a run is repeatable. Profile
//! `none` adds nothing, for a store that has real latency of its own.
//!
//! Heavy tail (profile `s3tail`): a fraction of GETs draw their first byte
//! uniformly from a slow range (1 % at 2-10 s, the hang rate and duration
//! `StarRocks` measured on cold scans) instead of the log-normal. A slow
//! request reserves the shared link when its first byte arrives, not when it
//! is sent, so a stalled request does not hold the link for the requests
//! behind it. Every other request keeps the reservation in call order, so the
//! `s3` and `express` profiles are unchanged.
//!
//! GETs are also counted by the blocks they touch: a GET of a block an earlier
//! GET of this store already fetched is a refetch. PUTs and multipart uploads
//! pass through unmodeled, counted.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use object_store_sim::latency::Delay;
use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

#[derive(Clone, Debug)]
pub struct Profile {
    pub name: &'static str,
    /// False for `none`: no latency is added.
    pub modeled: bool,
    pub median_ms: f64,
    pub p99_ms: f64,
    pub per_request_mb_s: f64,
    pub link_mb_s: f64,
    /// Fraction of GETs whose first byte is drawn from the slow range
    /// `tail_min_ms..tail_max_ms` (uniform) instead of the log-normal.
    pub tail_prob: f64,
    pub tail_min_ms: f64,
    pub tail_max_ms: f64,
}

pub const PROFILES: &str = "s3 | s3tail | express | none";

impl Profile {
    pub fn by_name(name: &str) -> Option<Self> {
        match name {
            // S3 Standard in-region GET. Median and P99 first-byte latency, per-request
            // and per-node bandwidth: see the README's "What it models".
            "s3" => Some(Self {
                name: "s3",
                modeled: true,
                median_ms: 25.0,
                p99_ms: 100.0,
                per_request_mb_s: 90.0,
                link_mb_s: 1250.0,
                tail_prob: 0.0,
                tail_min_ms: 0.0,
                tail_max_ms: 0.0,
            }),
            // `s3` plus a heavy tail: 1 % of GETs wait 2-10 s for the first
            // byte (StarRocks measured 1.3 % of cold-scan queries hung ~59 s
            // before adding a low-speed timeout; the model keeps the stall
            // shorter so a run finishes).
            "s3tail" => Some(Self {
                name: "s3tail",
                modeled: true,
                median_ms: 25.0,
                p99_ms: 100.0,
                per_request_mb_s: 90.0,
                link_mb_s: 1250.0,
                tail_prob: 0.01,
                tail_min_ms: 2000.0,
                tail_max_ms: 10000.0,
            }),
            "express" => Some(Self {
                name: "express",
                modeled: true,
                median_ms: 4.0,
                p99_ms: 10.0,
                per_request_mb_s: 90.0,
                link_mb_s: 1250.0,
                tail_prob: 0.0,
                tail_min_ms: 0.0,
                tail_max_ms: 0.0,
            }),
            "none" => Some(Self {
                name: "none",
                modeled: false,
                median_ms: 0.0,
                p99_ms: 0.0,
                per_request_mb_s: f64::INFINITY,
                link_mb_s: f64::INFINITY,
                tail_prob: 0.0,
                tail_min_ms: 0.0,
                tail_max_ms: 0.0,
            }),
            _ => None,
        }
    }
}

#[derive(Default, Debug)]
pub struct Stats {
    /// GET requests sent.
    pub gets: AtomicU64,
    pub get_bytes: AtomicU64,
    pub heads: AtomicU64,
    pub lists: AtomicU64,
    /// Single PUTs and completed multipart uploads.
    pub puts: AtomicU64,
    pub put_bytes: AtomicU64,
    /// Blocks GETs fetched that an earlier GET had fetched, and their bytes.
    pub refetched_blocks: AtomicU64,
    pub refetched_bytes: AtomicU64,
    /// GETs that drew a first byte from the slow range.
    pub slow_draws: AtomicU64,
}

/// The counters at one moment.
#[derive(Clone, Copy, Debug, Default)]
pub struct Snapshot {
    pub gets: u64,
    pub get_bytes: u64,
    pub heads: u64,
    pub puts: u64,
    pub put_bytes: u64,
    pub refetched_blocks: u64,
    pub refetched_bytes: u64,
}

impl Snapshot {
    /// The counts from `earlier` to `self`.
    pub fn since(self, earlier: Self) -> Self {
        Self {
            gets: self.gets - earlier.gets,
            get_bytes: self.get_bytes - earlier.get_bytes,
            heads: self.heads - earlier.heads,
            puts: self.puts - earlier.puts,
            put_bytes: self.put_bytes - earlier.put_bytes,
            refetched_blocks: self.refetched_blocks - earlier.refetched_blocks,
            refetched_bytes: self.refetched_bytes - earlier.refetched_bytes,
        }
    }
}

impl Stats {
    pub fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.gets.load(Ordering::Relaxed),
            self.get_bytes.load(Ordering::Relaxed),
            self.heads.load(Ordering::Relaxed),
            self.lists.load(Ordering::Relaxed),
        )
    }

    pub fn counters(&self) -> Snapshot {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        Snapshot {
            gets: l(&self.gets),
            get_bytes: l(&self.get_bytes),
            heads: l(&self.heads),
            puts: l(&self.puts),
            put_bytes: l(&self.put_bytes),
            refetched_blocks: l(&self.refetched_blocks),
            refetched_bytes: l(&self.refetched_bytes),
        }
    }
}

pub struct ModeledStore {
    inner: Arc<dyn ObjectStore>,
    profile: Profile,
    /// The profile's first-byte distribution.
    first_byte: Delay,
    rng: Mutex<StdRng>,
    link_free_at: Mutex<Instant>,
    /// The block size refetches are counted in.
    block_bytes: u64,
    /// Blocks fetched so far, per object.
    fetched: Mutex<HashMap<Path, HashSet<u64>>>,
    pub stats: Arc<Stats>,
}

impl ModeledStore {
    pub fn new(inner: Arc<dyn ObjectStore>, profile: Profile, seed: u64) -> Self {
        let ms = |v: f64| Duration::from_secs_f64(v / 1000.0);
        Self {
            inner,
            first_byte: Delay::new(ms(profile.median_ms), ms(profile.p99_ms)),
            profile,
            rng: Mutex::new(StdRng::seed_from_u64(seed)),
            link_free_at: Mutex::new(Instant::now()),
            block_bytes: 1 << 20,
            fetched: Mutex::new(HashMap::new()),
            stats: Arc::new(Stats::default()),
        }
    }

    /// Counts refetches in blocks of `block_bytes` (default 1 MiB).
    #[must_use]
    pub fn with_block_bytes(mut self, block_bytes: u64) -> Self {
        self.block_bytes = block_bytes.max(1);
        self
    }

    /// Whether any GET of `location` reached this store.
    pub fn fetched_any(&self, location: &Path) -> bool {
        self.fetched.lock().contains_key(location)
    }

    /// Counts the blocks of `r` an earlier GET fetched as refetched.
    fn count_refetch(&self, location: &Path, r: &Range<u64>) {
        if r.start >= r.end {
            return;
        }
        let b = self.block_bytes;
        let mut fetched = self.fetched.lock();
        let seen = fetched.entry(location.clone()).or_default();
        for block in r.start / b..=(r.end - 1) / b {
            if !seen.insert(block) {
                let overlap = r.end.min((block + 1) * b) - r.start.max(block * b);
                self.stats.refetched_blocks.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .refetched_bytes
                    .fetch_add(overlap, Ordering::Relaxed);
            }
        }
    }

    /// A first-byte delay for a GET: the log-normal, or with the profile's
    /// tail probability a uniform draw from the slow range (the second value
    /// says which). Profiles without a tail draw exactly what
    /// [`ModeledStore::first_byte`] draws.
    fn draw(&self) -> (Duration, bool) {
        let mut rng = self.rng.lock();
        if self.profile.tail_prob > 0.0 && rng.random::<f64>() < self.profile.tail_prob {
            let ms = self.profile.tail_min_ms
                + rng.random::<f64>() * (self.profile.tail_max_ms - self.profile.tail_min_ms);
            return (Duration::from_secs_f64(ms / 1000.0), true);
        }
        (self.first_byte.sample(&mut rng), false)
    }

    /// When the payload of a request whose first byte arrives now finishes:
    /// the link is reserved from now.
    #[expect(clippy::cast_precision_loss, reason = "byte counts far below 2^53")]
    fn finish_from_now(&self, bytes: u64) -> Instant {
        let now = Instant::now();
        if bytes == 0 {
            return now;
        }
        let mb = bytes as f64 / 1_000_000.0;
        let own = now + Duration::from_secs_f64(mb / self.profile.per_request_mb_s);
        let link_done = {
            let mut free = self.link_free_at.lock();
            let start = (*free).max(now);
            *free = start + Duration::from_secs_f64(mb / self.profile.link_mb_s);
            *free
        };
        own.max(link_done)
    }

    /// Waits as a GET of `bytes` would under the profile.
    async fn wait_get(&self, bytes: u64) {
        if !self.profile.modeled {
            return;
        }
        if self.profile.tail_prob == 0.0 {
            sleep_until(self.finish_at(bytes)).await;
            return;
        }
        let sent = Instant::now();
        let (first, slow) = self.draw();
        if !slow {
            // The link reserved in call order, as without a tail.
            sleep_until(Some(self.finish_after(sent, first, bytes))).await;
            return;
        }
        self.stats.slow_draws.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep_until((sent + first).into()).await;
        sleep_until(Some(self.finish_from_now(bytes))).await;
    }

    /// [`ModeledStore::finish_at`] with a given first byte.
    #[expect(clippy::cast_precision_loss, reason = "byte counts far below 2^53")]
    fn finish_after(&self, sent: Instant, first_byte: Duration, bytes: u64) -> Instant {
        let first = sent + first_byte;
        if bytes == 0 {
            return first;
        }
        let mb = bytes as f64 / 1_000_000.0;
        let own = first + Duration::from_secs_f64(mb / self.profile.per_request_mb_s);
        let link_done = {
            let mut free = self.link_free_at.lock();
            let start = (*free).max(first);
            *free = start + Duration::from_secs_f64(mb / self.profile.link_mb_s);
            *free
        };
        own.max(link_done)
    }

    fn first_byte(&self) -> Duration {
        self.first_byte.sample(&mut self.rng.lock())
    }

    /// When a transfer of `bytes` that starts now completes; `None` when no
    /// latency is modeled.
    ///
    /// The payload starts flowing at the first byte, so the shared link is
    /// reserved from then, not from the request. Reservations are made in call
    /// order, an approximation of a fair-shared link.
    #[expect(clippy::cast_precision_loss, reason = "byte counts far below 2^53")]
    fn finish_at(&self, bytes: u64) -> Option<Instant> {
        if !self.profile.modeled {
            return None;
        }
        let first = Instant::now() + self.first_byte();
        if bytes == 0 {
            return Some(first);
        }
        let mb = bytes as f64 / 1_000_000.0;
        let own = first + Duration::from_secs_f64(mb / self.profile.per_request_mb_s);
        let link_done = {
            let mut free = self.link_free_at.lock();
            let start = (*free).max(first);
            *free = start + Duration::from_secs_f64(mb / self.profile.link_mb_s);
            *free
        };
        Some(own.max(link_done))
    }
}

async fn sleep_until(at: Option<Instant>) {
    if let Some(at) = at {
        tokio::time::sleep_until(at.into()).await;
    }
}

impl fmt::Display for ModeledStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Modeled({}, {})", self.profile.name, self.inner)
    }
}

impl fmt::Debug for ModeledStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[async_trait]
impl ObjectStore for ModeledStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let len = payload.content_length() as u64;
        let r = self.inner.put_opts(location, payload, opts).await;
        if r.is_ok() {
            self.stats.puts.fetch_add(1, Ordering::Relaxed);
            self.stats.put_bytes.fetch_add(len, Ordering::Relaxed);
        }
        r
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(CountedUpload {
            inner,
            bytes: 0,
            stats: Arc::clone(&self.stats),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            self.stats.heads.fetch_add(1, Ordering::Relaxed);
            let done = self.finish_at(0);
            let r = self.inner.get_opts(location, options).await;
            sleep_until(done).await;
            return r;
        }
        let result = self.inner.get_opts(location, options).await?;
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let data = result.bytes().await?;
        self.stats.gets.fetch_add(1, Ordering::Relaxed);
        self.stats
            .get_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        self.count_refetch(location, &range);
        self.wait_get(data.len() as u64).await;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(data) }).boxed()),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<bytes::Bytes>> {
        // Ranges of one call are fetched concurrently, one request each, for
        // every backend, so the request pattern does not depend on the store.
        futures::future::try_join_all(ranges.iter().map(|r| self.get_range(location, r.clone())))
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.stats.lists.fetch_add(1, Ordering::Relaxed);
        let done = self.finish_at(0);
        let inner = self.inner.list(prefix);
        stream::once(async move {
            sleep_until(done).await;
            inner
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.stats.lists.fetch_add(1, Ordering::Relaxed);
        let done = self.finish_at(0);
        let r = self.inner.list_with_delimiter(prefix).await;
        sleep_until(done).await;
        r
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A multipart upload counted as one PUT of its parts' bytes once completed.
#[derive(Debug)]
struct CountedUpload {
    inner: Box<dyn MultipartUpload>,
    bytes: u64,
    stats: Arc<Stats>,
}

#[async_trait]
impl MultipartUpload for CountedUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.bytes += data.content_length() as u64;
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let r = self.inner.complete().await;
        if r.is_ok() {
            self.stats.puts.fetch_add(1, Ordering::Relaxed);
            self.stats
                .put_bytes
                .fetch_add(self.bytes, Ordering::Relaxed);
        }
        r
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}
