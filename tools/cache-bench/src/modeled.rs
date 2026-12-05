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
//! First-byte latency is log-normal with a given median and P99; transfer time is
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
//! GETs are also counted by the file region they touch (footer, zone maps,
//! data), from regions the runner computes off the clock.

use std::collections::HashMap;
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
use parking_lot::Mutex;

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
    /// GETs whose range overlaps the footer (bytes after the last segment).
    pub gets_footer: AtomicU64,
    /// GETs whose range overlaps a zone-map segment.
    pub gets_zonemap: AtomicU64,
    /// GETs that overlap neither (data only), and GETs of objects with no
    /// known regions.
    pub gets_data: AtomicU64,
    pub bytes_footer: AtomicU64,
    pub bytes_zonemap: AtomicU64,
    /// GETs that drew a first byte from the slow range.
    pub slow_draws: AtomicU64,
}

/// Region and slow-tail counters at one moment, in the order
/// `gets_footer, gets_zonemap, gets_data, bytes_footer, bytes_zonemap,
/// slow_draws`.
pub type RegionSnapshot = [u64; 6];

impl Stats {
    pub fn regions_snapshot(&self) -> RegionSnapshot {
        [
            self.gets_footer.load(Ordering::Relaxed),
            self.gets_zonemap.load(Ordering::Relaxed),
            self.gets_data.load(Ordering::Relaxed),
            self.bytes_footer.load(Ordering::Relaxed),
            self.bytes_zonemap.load(Ordering::Relaxed),
            self.slow_draws.load(Ordering::Relaxed),
        ]
    }

    pub fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.gets.load(Ordering::Relaxed),
            self.get_bytes.load(Ordering::Relaxed),
            self.heads.load(Ordering::Relaxed),
            self.lists.load(Ordering::Relaxed),
        )
    }
}

/// `SplitMix64`: small, seeded, good enough for latency sampling.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "53-bit values convert to f64 exactly"
    )]
    fn unit(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }

    fn normal(&mut self) -> f64 {
        let (u1, u2) = (self.unit(), self.unit());
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

/// The byte regions of one object.
#[derive(Clone, Debug, Default)]
pub struct Regions {
    pub footer: Range<u64>,
    /// Sorted, merged.
    pub stats: Vec<Range<u64>>,
}

pub struct ModeledStore {
    inner: Arc<dyn ObjectStore>,
    profile: Profile,
    rng: Mutex<Rng>,
    link_free_at: Mutex<Instant>,
    regions: Mutex<HashMap<Path, Regions>>,
    pub stats: Arc<Stats>,
}

impl ModeledStore {
    pub fn new(inner: Arc<dyn ObjectStore>, profile: Profile, seed: u64) -> Self {
        Self {
            inner,
            profile,
            rng: Mutex::new(Rng(seed)),
            link_free_at: Mutex::new(Instant::now()),
            regions: Mutex::new(HashMap::new()),
            stats: Arc::new(Stats::default()),
        }
    }

    /// Byte regions of the objects, for the per-region GET counters.
    pub fn set_regions(&self, regions: HashMap<Path, Regions>) {
        *self.regions.lock() = regions;
    }

    fn count_regions(&self, location: &Path, r: &Range<u64>) {
        let regions = self.regions.lock();
        let Some(reg) = regions.get(location) else {
            self.stats.gets_data.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let overlap = |a: &Range<u64>| r.end.min(a.end).saturating_sub(r.start.max(a.start));
        let footer = overlap(&reg.footer);
        let i = reg.stats.partition_point(|s| s.end <= r.start);
        let stats: u64 = reg.stats[i..]
            .iter()
            .take_while(|s| s.start < r.end)
            .map(overlap)
            .sum();
        if footer > 0 {
            self.stats.gets_footer.fetch_add(1, Ordering::Relaxed);
            self.stats.bytes_footer.fetch_add(footer, Ordering::Relaxed);
        }
        if stats > 0 {
            self.stats.gets_zonemap.fetch_add(1, Ordering::Relaxed);
            self.stats.bytes_zonemap.fetch_add(stats, Ordering::Relaxed);
        }
        if footer == 0 && stats == 0 {
            self.stats.gets_data.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A first-byte delay for a GET: the log-normal, or with the profile's
    /// tail probability a uniform draw from the slow range (the second value
    /// says which). Profiles without a tail draw exactly what
    /// [`ModeledStore::first_byte`] draws.
    fn draw(&self) -> (Duration, bool) {
        let sigma = (self.profile.p99_ms / self.profile.median_ms).ln() / 2.326;
        let mut rng = self.rng.lock();
        if self.profile.tail_prob > 0.0 && rng.unit() < self.profile.tail_prob {
            let ms = self.profile.tail_min_ms
                + rng.unit() * (self.profile.tail_max_ms - self.profile.tail_min_ms);
            return (Duration::from_secs_f64(ms / 1000.0), true);
        }
        let z = rng.normal();
        (
            Duration::from_secs_f64(self.profile.median_ms * (sigma * z).exp() / 1000.0),
            false,
        )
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
        let sigma = (self.profile.p99_ms / self.profile.median_ms).ln() / 2.326;
        let z = self.rng.lock().normal();
        Duration::from_secs_f64(self.profile.median_ms * (sigma * z).exp() / 1000.0)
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
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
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
        let data = result.bytes().await?;
        self.stats.gets.fetch_add(1, Ordering::Relaxed);
        self.stats
            .get_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        self.count_regions(location, &range);
        self.wait_get(data.len() as u64).await;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(data) }).boxed()),
            meta,
            range,
            attributes,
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
