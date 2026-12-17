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

//! `warm-tier-bench workload <kind>`: drives the shipped warm tier
//! (`object_store_cache::NodeCache`, wrapped as Cayenne wraps it with
//! `cayenne::disk_cache::DiskCacheBinding`) through its `ObjectStore`
//! interface: reads with `get_range`, uploads with `put` and multipart, as
//! `spiced` does, so read-through and write-through both run. Load is open
//! loop at a fixed offered rate, and a request's latency counts from when it
//! was due, so a slow cache delays no later request and its queueing shows.
//!
//! Every object's bytes follow from its path ([`object_bytes`]), so every byte
//! read is checked. One JSON line per phase (see README.md).

pub mod lookup;
pub mod mix;
pub mod replay;
pub mod scan_hot;

use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::{Args, Subcommand, ValueEnum};
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use object_store_cache::testing::{self, Eviction, ReadHook, Tuning, WritePath};
use object_store_cache::{NodeCache, NodeCacheConfig, NodeCacheStats, Space};
use parking_lot::Mutex;
use serde_json::{Map, Value, json};
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::modeled::{ModeledStore, Profile, Snapshot};
use crate::stats::{fnv, pct};
use crate::store::{StoreArgs, StoreKind};

pub const KIB: u64 = 1 << 10;
pub const MIB: u64 = 1 << 20;
/// Multipart part size for uploads larger than one part, as Cayenne uploads.
const PART: u64 = 16 * MIB;
/// Setup puts in flight.
const SETUP_IN_FLIGHT: usize = 16;

#[derive(Subcommand, Debug)]
pub enum Kind {
    /// Cold, warm and after-restart point lookups (first-lookup latency, block size).
    Lookup(lookup::LookupArgs),
    /// Hot lookups while a scan of other files runs, cache smaller than the data.
    ScanHot(scan_hot::ScanHotArgs),
    /// Several tables: lookups, analytical reads, a cold scan, ingest and a
    /// table replaced periodically.
    Mix(mix::MixArgs),
    /// Replays a recorded store access log (Envoy JSON lines), open loop.
    Replay(replay::ReplayArgs),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Arm {
    /// The shipped warm tier in front of the store.
    Disk,
    /// The store alone: the no-cache baseline.
    None,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum OnOff {
    On,
    Off,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum EvictionArg {
    /// Least worth per byte by the read-frequency sketch (shipped).
    ValuePerByte,
    /// The slab read longest ago.
    LeastRecentlyRead,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Canary {
    None,
    /// 100 µs (a spin, measured per run) added to every blocking read of the
    /// cache's disk.
    SlowRead,
    /// Every 1,000th lookup goes to the store, past the cache: one extra
    /// refetch per 1,000 lookups.
    Refetch,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum PageCache {
    Keep,
    /// Drop the cache directory's files from the OS page cache before a
    /// restart's reopen (macOS only).
    Evict,
}

/// Settings every workload takes.
#[derive(Args, Clone, Debug)]
pub struct Common {
    #[command(flatten)]
    pub store: StoreArgs,
    /// Latency profile: s3 | s3tail | express | none. Default: s3 on `dir` and
    /// `mem`, none on `s3` (a real endpoint has its own).
    #[arg(long)]
    pub profile: Option<String>,
    #[arg(long, value_enum, default_value = "disk")]
    pub arm: Arm,
    /// The configuration's name in results and reports; default: the arm.
    #[arg(long)]
    pub name: Option<String>,
    /// Cache directory; default: a fresh temporary directory per run.
    #[arg(long)]
    pub cache_dir: Option<PathBuf>,
    /// Cache budget in MiB; default: the workload's.
    #[arg(long)]
    pub disk_mb: Option<u64>,
    #[arg(long, default_value_t = 1024)]
    pub block_kib: u64,
    /// Slab size in MiB, of both write streams; default: the shipped rule
    /// (16 MiB, or an eighth of a budget under 128 MiB).
    #[arg(long)]
    pub slab_mib: Option<u64>,
    #[arg(long, value_enum, default_value = "value-per-byte")]
    pub eviction: EvictionArg,
    /// Copy uploads through the wrapper into the cache.
    #[arg(long, value_enum, default_value = "on")]
    pub write_through: OnOff,
    /// A read waits on another read's fetch of the same block.
    #[arg(long, value_enum, default_value = "on")]
    pub single_flight: OnOff,
    /// Merge adjacent missing blocks into one GET (up to 8 MiB) and read
    /// streamed chunks ahead; off: one block per GET, one GET in flight.
    #[arg(long, value_enum, default_value = "on")]
    pub merge: OnOff,
    /// Uploaded bytes held for write-through before uploads go uncached, MiB;
    /// default: the shipped 256.
    #[arg(long)]
    pub write_through_backlog_mib: Option<u64>,
    /// Read fills queued for their entry writes, in blocks; default: the
    /// shipped 32 GETs' worth.
    #[arg(long)]
    pub write_queue: Option<usize>,
    /// Entry writes running at once; default: the shipped 4.
    #[arg(long)]
    pub concurrent_writes: Option<usize>,
    /// A planted regression, to show a suite can detect it.
    #[arg(long, value_enum, default_value = "none")]
    pub canary: Canary,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// A request slower than this is counted as a timeout, not a sample.
    #[arg(long, default_value_t = 10_000)]
    pub timeout_ms: u64,
    /// Key prefix of the workload's objects in the store (under `--prefix`).
    #[arg(long, default_value = "warm-tier-bench")]
    pub root: String,
    /// Results file (JSON lines, appended); stdout always gets them too.
    #[arg(long)]
    pub out: Option<PathBuf>,
    #[arg(long, default_value = "")]
    pub label: String,
    #[arg(long, default_value = "")]
    pub tag: String,
    /// The suite step this run belongs to (set by `suite`), on every line.
    #[arg(long)]
    pub step: Option<u64>,
}

impl Common {
    fn tuning(&self) -> Result<Tuning> {
        let mut t = Tuning {
            block_bytes: self.block_kib * KIB,
            slab_bytes: self.slab_mib.map(|m| m * MIB),
            write_through: self.write_through == OnOff::On,
            single_flight: self.single_flight == OnOff::On,
            eviction: match self.eviction {
                EvictionArg::ValuePerByte => Eviction::ValuePerByte,
                EvictionArg::LeastRecentlyRead => Eviction::LeastRecentlyRead,
            },
            ..Tuning::default()
        };
        if let Some(m) = self.write_through_backlog_mib {
            t.write_through_backlog_bytes = m.checked_mul(MIB).with_context(|| {
                format!("--write-through-backlog-mib {m} is too large: it must fit in bytes (u64)")
            })?;
        }
        if let Some(n) = self.write_queue {
            t.write_queue = n;
        }
        if let Some(n) = self.concurrent_writes {
            t.concurrent_writes = n;
        }
        if self.merge == OnOff::Off {
            t.max_get_bytes = t.block_bytes;
            t.gets_in_flight = 1;
        }
        if self.canary == Canary::SlowRead {
            t.read_hook = Some(ReadHook(Arc::new(plant_slow_read)));
        }
        Ok(t)
    }

    fn knobs(&self) -> Value {
        let on = |v: OnOff| if v == OnOff::On { "on" } else { "off" };
        json!({
            "block_kib": self.block_kib,
            "slab_mib": self.slab_mib,
            "eviction": match self.eviction {
                EvictionArg::ValuePerByte => "value-per-byte",
                EvictionArg::LeastRecentlyRead => "least-recently-read",
            },
            "write_through": on(self.write_through),
            "single_flight": on(self.single_flight),
            "merge": on(self.merge),
            "write_through_backlog_mib": self.write_through_backlog_mib,
            "write_queue": self.write_queue,
            "concurrent_writes": self.concurrent_writes,
            "canary": match self.canary {
                Canary::None => "none",
                Canary::SlowRead => "slow-read",
                Canary::Refetch => "refetch",
            },
        })
    }
}

/// The `slow-read` canary's delay. A spin to the deadline: an OS sleep of
/// 100 µs takes ~160 µs here, which would overstate the effect.
const SLOW_READ: Duration = Duration::from_micros(100);

/// Reads delayed by the `slow-read` canary, their total and largest delay in
/// ns, across the run; phase lines report them so the planted effect is seen.
static PLANTED: [AtomicU64; 3] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];

fn plant_slow_read() {
    let start = Instant::now();
    let end = start + SLOW_READ;
    while Instant::now() < end {
        std::hint::spin_loop();
    }
    let ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    PLANTED[0].fetch_add(1, Ordering::Relaxed);
    PLANTED[1].fetch_add(ns, Ordering::Relaxed);
    PLANTED[2].fetch_max(ns, Ordering::Relaxed);
}

/// The planted delays so far, for a phase line: `null` without the canary.
fn planted_summary() -> Value {
    let [n, total, max] = PLANTED.each_ref().map(|a| a.load(Ordering::Relaxed));
    if n == 0 {
        return Value::Null;
    }
    json!({
        "reads": n,
        "mean_us": fl(total) / fl(n) / 1000.0,
        "max_us": fl(max) / 1000.0,
    })
}

/// The bytes of `range` of the object whose seed is `seed`: 8-byte word `w`
/// is `splitmix64(seed ^ w * φ)`, little-endian.
pub fn object_bytes(seed: u64, range: Range<u64>) -> Bytes {
    let len = usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(0);
    let first = range.start / 8;
    let mut out = Vec::with_capacity(len + 16);
    for w in first..range.end.div_ceil(8) {
        let mut z = seed ^ w.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        out.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    let skip = usize::try_from(range.start - first * 8).unwrap_or(0);
    Bytes::from(out).slice(skip..skip + len)
}

/// Reads above this size are checked on the blocking pool: generating the
/// expected bytes takes about 0.6 ms per MiB, so 64 KiB is about 40 µs.
const INLINE_CHECK_MAX: usize = 64 * 1024;

/// Whether `got` is the bytes of `range` of the object with `seed`. Large
/// reads are checked on the blocking pool, so the check holds no worker of
/// the runtime under test; `None` when that check panicked (counted).
async fn bytes_match(got: Bytes, seed: u64, range: Range<u64>) -> Option<bool> {
    if got.len() <= INLINE_CHECK_MAX {
        return Some(got == object_bytes(seed, range));
    }
    let r = tokio::task::spawn_blocking(move || got == object_bytes(seed, range)).await;
    match r {
        Ok(same) => Some(same),
        Err(e) => {
            note_join::<()>(Err(e));
            None
        }
    }
}

/// An object's seed: its path's hash.
pub fn seed_of(path: &Path) -> u64 {
    fnv(path.as_ref())
}

/// Uploads `size` bytes of `path`'s content to `store`: one `put` up to
/// 16 MiB, multipart in 16 MiB parts above.
pub async fn upload(
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    size: u64,
) -> object_store::Result<()> {
    let seed = seed_of(path);
    if size <= PART {
        store
            .put(path, PutPayload::from_bytes(object_bytes(seed, 0..size)))
            .await?;
        return Ok(());
    }
    let mut up = store.put_multipart(path).await?;
    let mut off = 0;
    while off < size {
        let end = (off + PART).min(size);
        up.put_part(PutPayload::from_bytes(object_bytes(seed, off..end)))
            .await?;
        off = end;
    }
    up.complete().await?;
    Ok(())
}

/// Request classes, each with its own latency samples.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum C {
    /// Point reads.
    Lookup,
    /// The first read of a file uploaded through the cache (`mix`: table
    /// `f`); the phase line records the file's age at that read.
    Fresh,
    /// Multi-block reads of an analytical query.
    Analytical,
    /// Whole analytical queries.
    Query,
    /// Reads of a full scan.
    Scan,
    /// Uploads through the store.
    Upload,
    /// HEADs and DELETEs (replay).
    Metadata,
}

const CLASSES: [(C, &str); 7] = [
    (C::Lookup, "lookup"),
    (C::Fresh, "fresh"),
    (C::Analytical, "analytical"),
    (C::Query, "query"),
    (C::Scan, "scan"),
    (C::Upload, "upload"),
    (C::Metadata, "metadata"),
];

#[derive(Default)]
pub struct Class {
    lat_us: Mutex<Vec<u64>>,
    /// Per request, how late the generator sent it after it was due.
    late_us: Mutex<Vec<u64>>,
    /// First and last due time, first and last completion.
    window: Mutex<Window>,
    scheduled: AtomicU64,
    errors: AtomicU64,
    /// Of `errors`, the object was not found.
    not_found: AtomicU64,
    timeouts: AtomicU64,
    /// Requests whose task panicked.
    panicked: AtomicU64,
    bytes: AtomicU64,
}

#[derive(Default, Clone, Copy)]
struct Window {
    due: Option<(Instant, Instant)>,
    done: Option<(Instant, Instant)>,
}

fn widen(w: &mut Option<(Instant, Instant)>, t: Instant) {
    *w = Some(w.map_or((t, t), |(a, b)| (a.min(t), b.max(t))));
}

/// Events per second over `span` between the first and the last of `n`
/// events; `None` below two events.
fn rate_over(n: u64, span: Option<(Instant, Instant)>) -> Option<f64> {
    let (a, b) = span?;
    let secs = b.duration_since(a).as_secs_f64();
    (n >= 2 && secs > 0.0).then(|| fl(n - 1) / secs)
}

#[expect(clippy::cast_precision_loss, reason = "counts and µs for display")]
fn fl(v: u64) -> f64 {
    v as f64
}

impl Class {
    /// Counts a failed request; `not_found` when the object was missing.
    pub fn count_error(&self, e: &object_store::Error) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        if matches!(e, object_store::Error::NotFound { .. }) {
            self.not_found.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn count_timeout(&self) {
        self.timeouts.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a request completed now, due at `due`.
    pub fn done(&self, due: Instant) {
        let now = Instant::now();
        let us = u64::try_from(now.saturating_duration_since(due).as_micros()).unwrap_or(u64::MAX);
        self.lat_us.lock().push(us);
        widen(&mut self.window.lock().done, now);
    }

    fn summary(&self) -> Value {
        let ms = |v: &Mutex<Vec<u64>>| {
            let mut m: Vec<f64> = v.lock().iter().map(|v| fl(*v) / 1000.0).collect();
            m.sort_by(f64::total_cmp);
            m
        };
        let lat = ms(&self.lat_us);
        let late = ms(&self.late_us);
        let n = lat.len() as u64;
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let (errors, timeouts, panicked) = (
            load(&self.errors),
            load(&self.timeouts),
            load(&self.panicked),
        );
        let scheduled = load(&self.scheduled);
        let w = *self.window.lock();
        json!({
            "offered": scheduled,
            "completed": n,
            // Over the span of due times, and of completions: neither counts
            // the phase's drain or settle.
            "offered_rps": rate_over(scheduled, w.due),
            "achieved_rps": rate_over(n, w.done),
            "n": n,
            "p50_ms": lat.get(lat.len() / 2),
            "p99_ms": pct(&lat, 0.99),
            "p999_ms": pct(&lat, 0.999),
            "max_ms": lat.last(),
            "over_20ms": lat.iter().filter(|v| **v > 20.0).count(),
            "errors": errors,
            "errors_not_found": load(&self.not_found),
            "timeouts": timeouts,
            "panicked": panicked,
            // Neither completed nor failed when the line was written.
            "unfinished": scheduled.saturating_sub(n + errors + timeouts + panicked),
            "send_late_p99_ms": pct(&late, 0.99),
            "send_late_max_ms": late.last(),
            "mib": fl(load(&self.bytes)) / fl(MIB),
        })
    }
}

/// The requests scheduled in one phase. A request records into the phase it
/// was scheduled in, and the phase's line waits for its last request.
#[derive(Default)]
pub struct Phase {
    classes: [Class; CLASSES.len()],
    /// Per `fresh` read, µs from its file's commit to the read.
    fresh_age_us: Mutex<Vec<u64>>,
    inflight: AtomicU64,
    idle: Notify,
    extra: Mutex<Map<String, Value>>,
}

impl Phase {
    pub fn class(&self, c: C) -> &Class {
        let i = CLASSES.iter().position(|(x, _)| *x == c).unwrap_or(0);
        &self.classes[i]
    }

    /// Adds a field to the phase's line.
    pub fn note(&self, key: &str, v: Value) {
        self.extra.lock().insert(key.to_string(), v);
    }

    /// Records a `fresh` read's file age: the time since its commit.
    pub fn record_fresh_age(&self, age: Duration) {
        self.fresh_age_us
            .lock()
            .push(u64::try_from(age.as_micros()).unwrap_or(u64::MAX));
    }

    /// Adds `n` to a counter field of the phase's line.
    pub fn note_add(&self, key: &str, n: u64) {
        let mut extra = self.extra.lock();
        let v = extra.entry(key.to_string()).or_insert(json!(0));
        *v = json!(v.as_u64().unwrap_or(0) + n);
    }

    /// Records the outcome of a request of class `c` due at `due` that ran
    /// under a timeout.
    pub fn finish<T>(
        &self,
        c: C,
        due: Instant,
        r: std::result::Result<object_store::Result<T>, tokio::time::error::Elapsed>,
    ) {
        let class = self.class(c);
        match r {
            Ok(Ok(_)) => class.done(due),
            Ok(Err(e)) => class.count_error(&e),
            Err(_) => class.count_timeout(),
        }
    }

    /// Records a request of class `c` due at `due` as done now.
    pub fn record_done(&self, c: C, due: Instant) {
        self.class(c).done(due);
    }

    /// Counts a request of class `c` due at `due`, sent now, until the guard
    /// drops; a guard dropped by a panic counts the request as panicked.
    pub fn begin(self: &Arc<Self>, c: C, due: Instant) -> InFlight {
        let class = self.class(c);
        class.scheduled.fetch_add(1, Ordering::Relaxed);
        let late = Instant::now().saturating_duration_since(due);
        class
            .late_us
            .lock()
            .push(u64::try_from(late.as_micros()).unwrap_or(u64::MAX));
        widen(&mut class.window.lock().due, due);
        InFlight(self.busy(), c)
    }

    /// Keeps the phase from counting as drained until the guard drops, without
    /// counting a request.
    pub fn busy(self: &Arc<Self>) -> Busy {
        self.inflight.fetch_add(1, Ordering::SeqCst);
        Busy(Arc::clone(self))
    }

    async fn drained(&self, limit: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            let notified = self.idle.notified();
            if self.inflight.load(Ordering::SeqCst) == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return false;
            }
        }
    }
}

pub struct Busy(Arc<Phase>);

impl Drop for Busy {
    fn drop(&mut self) {
        if self.0.inflight.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

pub struct InFlight(Busy, C);

impl Drop for InFlight {
    fn drop(&mut self) {
        if std::thread::panicking() {
            (self.0)
                .0
                .class(self.1)
                .panicked
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Correctness counters across the run.
#[derive(Default)]
pub struct Check {
    pub verified_bytes: AtomicU64,
    pub wrong_reads: AtomicU64,
    lookups: AtomicU64,
}

/// A run's store, cache and results.
pub struct Env {
    pub common: Common,
    pub kind: &'static str,
    /// The store without latency or counting: setup writes.
    pub raw: Arc<dyn ObjectStore>,
    /// The store as the cache sees it: modeled latency, counted.
    pub remote: Arc<ModeledStore>,
    /// What the workload reads and writes through: the cache's wrapper of
    /// `remote`, or `remote` itself on the `none` arm.
    pub store: Arc<dyn ObjectStore>,
    pub cache: Option<Arc<NodeCache>>,
    pub namespace: String,
    /// Where the location keeps its datasets (`…/cayenne/v1/datasets`).
    pub datasets: String,
    pub disk_bytes: u64,
    pub check: Arc<Check>,
    cache_dir: PathBuf,
    _tmp: Option<Arc<tempfile::TempDir>>,
    out: Arc<Mutex<Option<std::fs::File>>>,
    current: Mutex<Option<(String, Arc<Phase>, Counters)>>,
    /// The last ended phase's line writer; it returns the counters at the
    /// phase's end, the next phase's baseline.
    last_final: Mutex<Option<tokio::task::JoinHandle<Option<Counters>>>>,
    pub phase_now: Mutex<Arc<Phase>>,
}

/// Store and cache counters at an instant.
#[derive(Clone)]
struct Counters {
    at: Instant,
    remote: Snapshot,
    cache: Option<(Arc<NodeCache>, NodeCacheStats)>,
    /// The cache's write-path diagnostics, taken at a phase line's end only:
    /// a take drains the backlog peak and the commit samples.
    write_path: Option<WritePath>,
}

/// Request tasks that panicked, across the run; a run with any fails.
static PANICKED_TASKS: AtomicU64 = AtomicU64::new(0);

/// Counts a request task's panic.
pub fn note_join<T>(r: std::result::Result<T, tokio::task::JoinError>) {
    if let Err(e) = r {
        PANICKED_TASKS.fetch_add(1, Ordering::Relaxed);
        eprintln!("a request task failed: {e}");
    }
}

/// Opens the node cache with `tuning`, retrying while an earlier cache on
/// the directory releases its lock. The volume is fixed and roomy, so the
/// budget alone sets the capacity, whatever the machine's free space.
async fn open_cache(dir: &std::path::Path, budget: u64, tuning: Tuning) -> Result<Arc<NodeCache>> {
    let config = NodeCacheConfig {
        dir: dir.to_path_buf(),
        budget_bytes: budget,
        volume: Arc::new(Space {
            total: 1 << 50,
            available: 1 << 50,
        }),
        in_container: false,
        file_bytes: None,
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match testing::open_with(config.clone(), tuning.clone()).await {
            Err(object_store_cache::Error::Locked { .. }) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            r => return r.with_context(|| format!("opening the node cache in {}", dir.display())),
        }
    }
}

impl Env {
    /// Opens the store and, on the `disk` arm, the cache. `datasets`: the
    /// location's datasets prefix; default `<prefix>/cayenne/v1/datasets`.
    pub async fn open(
        common: Common,
        kind: &'static str,
        default_disk_mb: u64,
        datasets: Option<String>,
    ) -> Result<Self> {
        let profile_name = common
            .profile
            .clone()
            .unwrap_or_else(|| common.store.default_profile().to_string());
        let profile = Profile::by_name(&profile_name).with_context(|| {
            format!(
                "unknown profile '{profile_name}'; expected {}",
                crate::modeled::PROFILES
            )
        })?;
        if common.block_kib == 0 {
            bail!("--block-kib must be at least 1");
        }
        let raw = common.store.raw()?;
        let remote = Arc::new(
            ModeledStore::new(Arc::clone(&raw), profile, common.seed)
                .with_block_bytes(common.block_kib * KIB),
        );
        let (cache_dir, tmp) = if let Some(d) = &common.cache_dir {
            (d.clone(), None)
        } else {
            let t = tempfile::Builder::new()
                .prefix("warm-tier-bench-")
                .tempdir()
                .context("creating a cache directory")?;
            (t.path().to_path_buf(), Some(Arc::new(t)))
        };
        let out = match &common.out {
            Some(p) => {
                let parent = p
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(std::path::Path::new("."));
                std::fs::create_dir_all(parent)?;
                // The sources next to the results, which `report` checks.
                crate::sources::write_snapshot(parent)?;
                Some(
                    std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(p)
                        .with_context(|| format!("opening {}", p.display()))?,
                )
            }
            None => None,
        };
        let disk_bytes = common.disk_mb.unwrap_or(default_disk_mb) * MIB;
        let namespace = format!(
            "warm-tier-bench://{}/{}",
            common.store.store.as_str(),
            common.root
        );
        let datasets = datasets.unwrap_or_else(|| format!("{}/cayenne/v1/datasets", common.root));
        let mut env = Self {
            kind,
            raw,
            store: Arc::clone(&remote) as Arc<dyn ObjectStore>,
            remote,
            cache: None,
            namespace,
            datasets,
            disk_bytes,
            check: Arc::new(Check::default()),
            cache_dir,
            _tmp: tmp,
            out: Arc::new(Mutex::new(out)),
            current: Mutex::new(None),
            last_final: Mutex::new(None),
            phase_now: Mutex::new(Arc::new(Phase::default())),
            common,
        };
        if env.common.arm == Arm::Disk {
            env.attach().await?;
        }
        // Every result line carries the binary's hash; waiting for it here,
        // off the clock, keeps a phase's line from stalling the run that
        // times the next phase.
        tokio::task::spawn_blocking(crate::sources::binary_sha256)
            .await
            .context("hashing the binary")?;
        Ok(env)
    }

    /// Opens the cache in the cache directory and wraps the store with it as
    /// Cayenne does; returns the seconds the open took.
    async fn attach(&mut self) -> Result<f64> {
        let t = Instant::now();
        let cache = open_cache(&self.cache_dir, self.disk_bytes, self.common.tuning()?).await?;
        let secs = t.elapsed().as_secs_f64();
        let binding = cayenne::disk_cache::DiskCacheBinding::new(
            Arc::clone(&cache),
            &self.namespace,
            Path::from(self.datasets.as_str()),
        );
        self.store = binding.wrap(Arc::clone(&self.remote) as Arc<dyn ObjectStore>);
        self.cache = Some(cache);
        Ok(secs)
    }

    /// Closes the cache and opens it again on the same directory, as a
    /// restarted process does; returns the open's seconds (`None` on the
    /// `none` arm).
    pub async fn restart(&mut self, page_cache: PageCache) -> Result<Option<f64>> {
        self.end_phase();
        // The ended phase's line reads the cache's counters before it closes,
        // and its result holds the cache, whose directory lock the reopen needs.
        let last = self.last_final.lock().take();
        if let Some(h) = last {
            h.await?;
        }
        let Some(cache) = self.cache.take() else {
            return Ok(None);
        };
        self.store = Arc::clone(&self.remote) as Arc<dyn ObjectStore>;
        cache.close().await.context("closing the node cache")?;
        drop(cache);
        if page_cache == PageCache::Evict {
            crate::page_cache::ensure_supported()?;
            let d = self.cache_dir.clone();
            tokio::task::spawn_blocking(move || crate::page_cache::evict_tree(&d))
                .await?
                .context("dropping the cache directory from the page cache")?;
        }
        Ok(Some(self.attach().await?))
    }

    /// A data file's path: `<datasets>/<table>/data/g<gen>/<file>.vortex`.
    pub fn data_path(&self, table: &str, generation: u64, file: u64) -> Path {
        Path::from(format!(
            "{}/{table}/data/g{generation}/{file:06}.vortex",
            self.datasets
        ))
    }

    /// A deletion vector's path, under the table's `deletions` directory.
    pub fn deletion_path(&self, table: &str, generation: u64, file: u64) -> Path {
        Path::from(format!(
            "{}/{table}/data/g{generation}/deletions/{file:06}.arrow",
            self.datasets
        ))
    }

    /// Writes the objects to the store (not through the cache), skipping
    /// those already there at the same size.
    pub async fn ensure_objects(&self, objs: &[(Path, u64)]) -> Result<()> {
        let check_first = self.common.store.store != StoreKind::Mem;
        let results: Vec<Result<()>> = futures::stream::iter(objs.iter().cloned())
            .map(|(p, size)| {
                let raw = Arc::clone(&self.raw);
                async move {
                    if check_first && raw.head(&p).await.is_ok_and(|m| m.size == size) {
                        return Ok(());
                    }
                    upload(&raw, &p, size)
                        .await
                        .with_context(|| format!("writing {p} to the store"))
                }
            })
            .buffer_unordered(SETUP_IN_FLIGHT)
            .collect()
            .await;
        results.into_iter().collect()
    }

    /// The phase requests are recorded into now.
    pub fn phase(&self) -> Arc<Phase> {
        Arc::clone(&self.phase_now.lock())
    }

    fn counters(&self) -> Counters {
        Counters {
            at: Instant::now(),
            remote: self.remote.stats.counters(),
            cache: self.cache.as_ref().map(|c| (Arc::clone(c), c.stats())),
            write_path: None,
        }
    }

    /// Ends the current phase (its line is written once its requests end)
    /// and starts `name`.
    pub fn next_phase(&self, name: &str) {
        self.end_phase();
        let ph = Arc::new(Phase::default());
        *self.phase_now.lock() = Arc::clone(&ph);
        *self.current.lock() = Some((name.to_string(), ph, self.counters()));
    }

    /// Ends the current phase. Its line is written once its requests end,
    /// with the store and cache counters up to then. Its baseline is the
    /// later of its own start and the previous phase's end, so a request in
    /// flight across a boundary counts in one phase only, the earlier.
    pub fn end_phase(&self) {
        let Some((name, ph, start)) = self.current.lock().take() else {
            return;
        };
        let secs = start.at.elapsed().as_secs_f64().max(1e-9);
        let mut line = self.header();
        line.insert("phase".into(), json!(name));
        line.insert("secs".into(), json!(secs));
        let (out, check, remote) = (
            Arc::clone(&self.out),
            Arc::clone(&self.check),
            Arc::clone(&self.remote),
        );
        let limit = Duration::from_millis(self.common.timeout_ms) + Duration::from_secs(5);
        let prev = self.last_final.lock().take();
        let handle = tokio::spawn(async move {
            let prev = match prev {
                Some(h) => h.await.ok().flatten(),
                None => None,
            };
            let drained = ph.drained(limit).await;
            let mut end = Counters {
                at: Instant::now(),
                remote: remote.stats.counters(),
                cache: start
                    .cache
                    .as_ref()
                    .map(|(c, _)| (Arc::clone(c), c.stats())),
                write_path: start
                    .cache
                    .as_ref()
                    .map(|(c, _)| testing::take_write_path(c)),
            };
            let later = prev.clone().filter(|p| p.at > start.at);
            let base_remote = later.as_ref().map_or(start.remote, |p| p.remote);
            let base_cache = match (&later, &start.cache) {
                (
                    Some(Counters {
                        cache: Some((pc, ps)),
                        ..
                    }),
                    Some((c, _)),
                ) if Arc::ptr_eq(pc, c) => Some(*ps),
                (_, s) => s.as_ref().map(|(_, st)| *st),
            };
            let d = end.remote.since(base_remote);
            for (k, v) in [
                ("store_gets", d.gets),
                ("store_get_bytes", d.get_bytes),
                ("store_heads", d.heads),
                ("store_puts", d.puts),
                ("store_put_bytes", d.put_bytes),
                ("refetched_blocks", d.refetched_blocks),
                ("refetched_bytes", d.refetched_bytes),
            ] {
                line.insert(k.into(), json!(v));
            }
            let cache = match (&end.cache, base_cache) {
                (Some((_, now)), Some(s0)) => cache_delta(now, &s0),
                _ => Value::Null,
            };
            line.insert("cache".into(), cache);
            // Takes run one phase line after another, so each phase's counts
            // run from the previous take of the same cache.
            let wp_base = prev
                .as_ref()
                .filter(|p| match (&p.cache, &end.cache) {
                    (Some((pc, _)), Some((c, _))) => Arc::ptr_eq(pc, c),
                    _ => false,
                })
                .and_then(|p| p.write_path.clone())
                .unwrap_or_default();
            let wp = match (end.write_path.as_mut(), line.get("cache")) {
                (Some(wp), Some(cache)) => write_path_line(wp, &wp_base, cache),
                _ => Value::Null,
            };
            line.insert("write_path".into(), wp);
            let mut ages: Vec<f64> = ph
                .fresh_age_us
                .lock()
                .iter()
                .map(|v| fl(*v) / 1000.0)
                .collect();
            if ph.class(C::Fresh).scheduled.load(Ordering::Relaxed) > 0 {
                ages.sort_by(f64::total_cmp);
                line.insert(
                    "fresh_age".into(),
                    json!({
                        "n": ages.len(),
                        "min_ms": ages.first(),
                        "p50_ms": ages.get(ages.len() / 2),
                        "p99_ms": pct(&ages, 0.99),
                        "max_ms": ages.last(),
                    }),
                );
                line.insert("fresh_store_reads".into(), json!(0));
            }
            let mut classes = Map::new();
            for (i, (_, n)) in CLASSES.iter().enumerate() {
                if ph.classes[i].scheduled.load(Ordering::Relaxed) > 0 {
                    classes.insert((*n).to_string(), ph.classes[i].summary());
                }
            }
            line.insert("classes".into(), Value::Object(classes));
            line.insert("drained".into(), json!(drained));
            line.insert("run_canary_planted".into(), planted_summary());
            line.insert(
                "run_verified_bytes".into(),
                json!(check.verified_bytes.load(Ordering::Relaxed)),
            );
            line.insert(
                "run_wrong_reads".into(),
                json!(check.wrong_reads.load(Ordering::Relaxed)),
            );
            line.extend(ph.extra.lock().clone());
            let v = Value::Object(line);
            if let Err(e) = tokio::task::spawn_blocking(move || write_line(&out, &v)).await {
                WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
                eprintln!("writing a result line: {e}");
            }
            Some(end)
        });
        *self.last_final.lock() = Some(handle);
    }

    /// Ends the last phase and waits for every phase's line.
    pub async fn finish(&self) -> Result<()> {
        self.end_phase();
        let last = self.last_final.lock().take();
        if let Some(h) = last {
            h.await?;
        }
        if let Some(cache) = &self.cache {
            cache.wait_idle().await;
        }
        let wrong = self.check.wrong_reads.load(Ordering::Relaxed);
        if wrong > 0 {
            bail!("{wrong} reads returned bytes other than the object's");
        }
        let panicked = PANICKED_TASKS.load(Ordering::Relaxed);
        if panicked > 0 {
            bail!("{panicked} request tasks panicked");
        }
        // The run's last line: the report counts a run as complete only with it.
        let mut end = self.header();
        end.insert("run_end".into(), json!(true));
        let out = Arc::clone(&self.out);
        let v = Value::Object(end);
        tokio::task::spawn_blocking(move || write_line(&out, &v)).await?;
        let failed = WRITE_FAILURES.load(Ordering::Relaxed);
        if failed > 0 {
            bail!("{failed} result lines could not be written");
        }
        Ok(())
    }

    fn header(&self) -> Map<String, Value> {
        let c = &self.common;
        let arm = match c.arm {
            Arm::Disk => "disk",
            Arm::None => "none",
        };
        let mut m = Map::new();
        for (k, v) in [
            ("kind", json!(self.kind)),
            (
                "name",
                json!(c.name.clone().unwrap_or_else(|| arm.to_string())),
            ),
            ("arm", json!(arm)),
            ("label", json!(c.label)),
            ("run_id", json!(crate::sources::run_id())),
            ("tag", json!(c.tag)),
            ("step", json!(c.step)),
            ("bin_sha256", json!(crate::sources::binary_sha256())),
            ("seed", json!(c.seed)),
            ("git", json!(crate::sources::GIT_HEAD)),
            ("src", json!(crate::sources::SRC_HASH)),
            ("store", json!(c.store.store.as_str())),
            (
                "profile",
                json!(
                    c.profile
                        .clone()
                        .unwrap_or_else(|| c.store.default_profile().to_string())
                ),
            ),
            ("disk_mb", json!(self.disk_bytes / MIB)),
            ("knobs", c.knobs()),
        ] {
            m.insert(k.into(), v);
        }
        m
    }

    /// Reads `range` of `path` as class `c`, recording into `ph` from
    /// `scheduled`, and checks the bytes (reads above 64 KiB on the blocking
    /// pool, after the latency is recorded and before the request ends). With
    /// the `refetch` canary every 1,000th lookup reads the store past the cache.
    pub async fn read(
        &self,
        ph: &Arc<Phase>,
        c: C,
        path: &Path,
        range: Range<u64>,
        scheduled: Instant,
    ) {
        let _guard = ph.begin(c, scheduled);
        let past_cache = c == C::Lookup
            && self.common.canary == Canary::Refetch
            && self.check.lookups.fetch_add(1, Ordering::Relaxed) % 1000 == 999;
        let store = if past_cache {
            self.remote_dyn()
        } else {
            Arc::clone(&self.store)
        };
        let timeout = Duration::from_millis(self.common.timeout_ms);
        let r = tokio::time::timeout(timeout, store.get_range(path, range.clone())).await;
        let class = ph.class(c);
        match r {
            Ok(Ok(got)) => {
                class.done(scheduled);
                class.bytes.fetch_add(got.len() as u64, Ordering::Relaxed);
                let len = got.len() as u64;
                match bytes_match(got, seed_of(path), range).await {
                    Some(true) => {
                        self.check.verified_bytes.fetch_add(len, Ordering::Relaxed);
                    }
                    Some(false) => {
                        self.check.wrong_reads.fetch_add(1, Ordering::Relaxed);
                        eprintln!("wrong bytes read from {path}");
                    }
                    None => {}
                }
            }
            Ok(Err(e)) => {
                class.count_error(&e);
                eprintln!("read of {path} failed: {e}");
            }
            Err(_) => {
                class.timeouts.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn remote_dyn(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.remote) as Arc<dyn ObjectStore>
    }

    /// Uploads `path` through `store` as class `Upload`, recording from
    /// `scheduled`; returns whether it succeeded.
    pub async fn upload_as(
        &self,
        ph: &Arc<Phase>,
        store: &Arc<dyn ObjectStore>,
        path: &Path,
        size: u64,
        scheduled: Instant,
    ) -> bool {
        let _guard = ph.begin(C::Upload, scheduled);
        let timeout = Duration::from_millis(self.common.timeout_ms.max(60_000));
        let r = tokio::time::timeout(timeout, upload(store, path, size)).await;
        let class = ph.class(C::Upload);
        match r {
            Ok(Ok(())) => {
                class.done(scheduled);
                class.bytes.fetch_add(size, Ordering::Relaxed);
                true
            }
            Ok(Err(e)) => {
                class.count_error(&e);
                eprintln!("upload of {path} failed: {e}");
                false
            }
            Err(_) => {
                class.timeouts.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Waits until no entry write is queued or running.
    pub async fn settle(&self) {
        if let Some(c) = &self.cache {
            c.wait_idle().await;
        }
    }
}

/// The phase's write-path diagnostics: drops by site since `base` (`other`:
/// queue-full drops no site claims), the backlog now and at its peak, upload
/// lane waits, and commit-to-insert latency. Moves the commit samples out of
/// `wp`, so the next phase's base keeps only counts.
fn write_path_line(wp: &mut WritePath, base: &WritePath, cache: &Value) -> Value {
    let d = |a: u64, b: u64| a.saturating_sub(b);
    let fill = d(wp.dropped_fill_queue_bytes, base.dropped_fill_queue_bytes);
    let backlog = d(
        wp.dropped_backlog_full_bytes,
        base.dropped_backlog_full_bytes,
    );
    let gap = d(
        wp.dropped_partial_after_gap_bytes,
        base.dropped_partial_after_gap_bytes,
    );
    let queue_full = cache
        .get("dropped_queue_full_bytes")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let mut lat: Vec<f64> = std::mem::take(&mut wp.commit_to_insert_us)
        .into_iter()
        .map(|v| fl(v) / 1000.0)
        .collect();
    lat.sort_by(f64::total_cmp);
    json!({
        "dropped_fill_queue_bytes": fill,
        "dropped_backlog_full_bytes": backlog,
        "dropped_partial_after_gap_bytes": gap,
        "dropped_other_queue_full_bytes": queue_full.saturating_sub(fill + backlog + gap),
        "backlog_held_bytes": wp.backlog_held_bytes,
        "backlog_peak_bytes": wp.backlog_peak_bytes,
        "upload_lane_waits": d(wp.upload_lane_waits, base.upload_lane_waits),
        "upload_lane_wait_ms": fl(d(wp.upload_lane_wait_us, base.upload_lane_wait_us)) / 1000.0,
        "commit_to_insert": {
            "n": lat.len(),
            "p50_ms": lat.get(lat.len() / 2),
            "p99_ms": pct(&lat, 0.99),
            "max_ms": lat.last(),
        },
    })
}

fn cache_delta(s: &NodeCacheStats, s0: &NodeCacheStats) -> Value {
    let d = |a: u64, b: u64| a.saturating_sub(b);
    let accesses = d(s.accesses, s0.accesses);
    let hits = d(s.hits, s0.hits);
    json!({
        "accesses": accesses,
        "hits": hits,
        "hit_ratio": (accesses > 0).then(|| fl(hits) / fl(accesses)),
        "fetched_bytes": d(s.fetched_bytes_query, s0.fetched_bytes_query),
        "inserted_read_bytes": d(s.read_fill_bytes, s0.read_fill_bytes),
        "inserted_write_bytes": d(s.written_through_bytes, s0.written_through_bytes),
        "evicted_size_bytes": d(s.evicted_bytes_size, s0.evicted_bytes_size),
        "evicted_unreferenced_bytes": d(s.evicted_bytes_unreferenced, s0.evicted_bytes_unreferenced),
        "dropped_queue_full_bytes": d(s.dropped_bytes_queue_full, s0.dropped_bytes_queue_full),
        "dropped_no_room_bytes": d(s.dropped_bytes_no_room, s0.dropped_bytes_no_room),
        "dropped_changed_bytes": d(s.dropped_bytes_changed, s0.dropped_bytes_changed),
        "read_errors": d(s.read_errors, s0.read_errors),
        "fill_errors": d(s.fill_errors, s0.fill_errors),
        "evict_errors": d(s.evict_errors, s0.evict_errors),
        "lookup_timeouts": d(s.lookup_timeouts, s0.lookup_timeouts),
        "shared_wait_timeouts": d(s.shared_wait_timeouts, s0.shared_wait_timeouts),
        "resident_bytes": s.resident_bytes,
        "used_bytes": s.used_bytes,
        "capacity_bytes": s.capacity_bytes,
        "entries": s.entries,
    })
}

/// Result lines that could not be written; a run with any fails.
static WRITE_FAILURES: AtomicU64 = AtomicU64::new(0);

fn write_line(out: &Mutex<Option<std::fs::File>>, v: &Value) {
    println!("{v}");
    if let Some(f) = out.lock().as_mut()
        && let Err(e) =
            std::io::Write::write_all(f, format!("{v}\n").as_bytes()).and_then(|()| f.sync_data())
    {
        WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
        eprintln!("writing a result line: {e}");
    }
}

/// The last stretch of a wait spent spinning instead of in the OS sleep,
/// which wakes up to a few hundred µs late.
const SPIN: Duration = Duration::from_micros(150);

/// Waits until `t`. Tokio's timer fires up to a millisecond late, and an
/// open-loop latency counts from the due time, so the wait runs on the
/// blocking pool: an OS sleep to `SPIN` before `t`, then a spin, so a
/// generator spins at most 150 µs per request (at 2,000/s, 30 % of a core).
/// A wait shorter than `SPIN` yields on its Tokio worker instead. Each request records how late it was
/// sent (`send_late_*`).
pub async fn wait_until(t: Instant) {
    // Closer than the hand-off to the blocking pool costs: yield in place.
    if t.saturating_duration_since(Instant::now()) <= SPIN {
        while Instant::now() < t {
            tokio::task::yield_now().await;
        }
        return;
    }
    let waited = tokio::task::spawn_blocking(move || {
        if let Some(sleep) = t
            .checked_sub(SPIN)
            .and_then(|s| s.checked_duration_since(Instant::now()))
        {
            std::thread::sleep(sleep);
        }
        while Instant::now() < t {
            std::hint::spin_loop();
        }
    })
    .await;
    if waited.is_err() {
        tokio::time::sleep_until(t.into()).await;
    }
}

/// Calls `f(due)` at `rate` per second from `start` until `end` (or `stop`),
/// each call its own task; returns once every call ended.
pub async fn open_loop<F, Fut>(rate: f64, start: Instant, end: Instant, stop: Arc<AtomicBool>, f: F)
where
    F: Fn(Instant) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    if rate <= 0.0 {
        return;
    }
    let times = (0u64..)
        .map(move |i| start + Duration::from_secs_f64(fl(i) / rate))
        .take_while(move |t| *t < end);
    let mut ticks = ticks(times, stop);
    let mut set = JoinSet::new();
    while let Some(t) = ticks.recv().await {
        set.spawn(f(t));
        while let Some(r) = set.try_join_next() {
            note_join(r);
        }
    }
    while let Some(r) = set.join_next().await {
        note_join(r);
    }
}

/// Each of `times` (ascending) sent when it is due, from a thread of its
/// own: an OS sleep to `SPIN` before it, then a spin. Due times are
/// absolute, so a late tick does not delay the ones after it. Ends with
/// `times`, on `stop`, or when the receiver is dropped.
pub fn ticks(
    times: impl Iterator<Item = Instant> + Send + 'static,
    stop: Arc<AtomicBool>,
) -> tokio::sync::mpsc::UnboundedReceiver<Instant> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for t in times {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            if let Some(sleep) = t
                .checked_sub(SPIN)
                .and_then(|s| s.checked_duration_since(Instant::now()))
            {
                std::thread::sleep(sleep);
            }
            while Instant::now() < t {
                std::hint::spin_loop();
            }
            if tx.send(t).is_err() {
                break;
            }
        }
    });
    rx
}

/// Reads `runs` (`(path, range)`) as class `c`, `in_flight` at a time, each
/// timed from when it is sent. Each read is its own task, so checking one
/// read's bytes does not delay its siblings and add to their latency. The phase
/// counts as busy throughout, including between one read's end and the next
/// one's start.
pub async fn reads_in_flight(
    env: &Arc<Env>,
    ph: &Arc<Phase>,
    c: C,
    runs: Vec<(Path, Range<u64>)>,
    in_flight: usize,
) {
    let _busy = ph.busy();
    futures::stream::iter(runs)
        .for_each_concurrent(in_flight, |(p, r)| {
            let env = Arc::clone(env);
            let ph = Arc::clone(ph);
            let sent = Instant::now();
            async move {
                note_join(tokio::spawn(async move { env.read(&ph, c, &p, r, sent).await }).await);
            }
        })
        .await;
}

/// A full scan of `objs` in 16 MiB reads, 8 in flight.
pub async fn full_scan(env: &Arc<Env>, ph: &Arc<Phase>, objs: &[(Path, u64)]) {
    let runs = objs
        .iter()
        .flat_map(|(p, size)| {
            (0..size.div_ceil(PART))
                .map(move |i| (p.clone(), i * PART..((i + 1) * PART).min(*size)))
        })
        .collect();
    reads_in_flight(env, ph, C::Scan, runs, 8).await;
}

/// A lookup-class read size: the recorded mix (62 % 4–64 KiB, 35 % 64 KiB–1
/// MiB, 3 % 1–8 MiB), or 4–64 KiB only with `small`.
pub fn lookup_size(rng: &mut crate::rng::Rng, small: bool) -> u64 {
    let p = rng.unit();
    let range = |rng: &mut crate::rng::Rng, lo: u64, hi: u64| lo + rng.below(hi - lo + 1);
    if small || p < 0.62 {
        range(rng, 4 * KIB, 64 * KIB)
    } else if p < 0.97 {
        range(rng, 64 * KIB, MIB)
    } else {
        range(rng, MIB, 8 * MIB)
    }
}

pub async fn main(kind: Kind) -> Result<()> {
    crate::sources::hash_binary_in_background();
    match kind {
        Kind::Lookup(a) => lookup::run(a).await.map(|_| ()),
        Kind::ScanHot(a) => scan_hot::run(a).await,
        Kind::Mix(a) => mix::run(a).await,
        Kind::Replay(a) => replay::run(a).await,
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        c: Common,
    }

    /// A read whose bytes differ counts one wrong read, and a correct one its
    /// bytes as verified, below and above the size checked on the blocking pool.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reads_are_checked_below_and_above_the_blocking_size() {
        let c = Cli::try_parse_from(["t", "--store", "mem", "--profile", "none", "--arm", "none"])
            .expect("arguments")
            .c;
        let env = Env::open(c, "test", 64, None).await.expect("env");
        let ph = Arc::new(Phase::default());
        let small = INLINE_CHECK_MAX as u64;
        let large = INLINE_CHECK_MAX as u64 * 4;
        let mut verified = 0;
        for (name, size) in [("small", small), ("large", large)] {
            let good = Path::from(format!("t/{name}-good"));
            let bad = Path::from(format!("t/{name}-bad"));
            let content = object_bytes(seed_of(&good), 0..size);
            env.raw
                .put(&good, PutPayload::from_bytes(content))
                .await
                .expect("put good");
            // The right bytes with one flipped.
            let mut wrong = object_bytes(seed_of(&bad), 0..size).to_vec();
            wrong[1] ^= 1;
            env.raw
                .put(&bad, PutPayload::from_bytes(Bytes::from(wrong)))
                .await
                .expect("put bad");
            env.read(&ph, C::Lookup, &good, 0..size, Instant::now())
                .await;
            verified += size;
            assert_eq!(env.check.verified_bytes.load(Ordering::Relaxed), verified);
            let before = env.check.wrong_reads.load(Ordering::Relaxed);
            env.read(&ph, C::Lookup, &bad, 0..size, Instant::now())
                .await;
            assert_eq!(
                env.check.wrong_reads.load(Ordering::Relaxed),
                before + 1,
                "{name}"
            );
            assert_eq!(
                env.check.verified_bytes.load(Ordering::Relaxed),
                verified,
                "{name}"
            );
        }
        assert_eq!(env.check.wrong_reads.load(Ordering::Relaxed), 2);
    }

    /// A phase held busy is not drained, whatever requests it counts, and is
    /// drained once the hold and every request guard dropped.
    #[tokio::test]
    async fn a_busy_phase_is_not_drained() {
        let ph = Arc::new(Phase::default());
        let limit = Duration::from_millis(20);
        let busy = ph.busy();
        let request = ph.begin(C::Scan, Instant::now());
        drop(request);
        assert!(!ph.drained(limit).await, "drained while held busy");
        assert_eq!(ph.class(C::Scan).scheduled.load(Ordering::Relaxed), 1);
        drop(busy);
        assert!(
            ph.drained(limit).await,
            "not drained after the hold dropped"
        );
    }

    /// The write-path knobs reach the cache's tuning, and their absence
    /// leaves the shipped values.
    #[test]
    fn write_path_knobs_reach_the_tuning() {
        let parse = |extra: &[&str]| {
            let mut argv = vec!["t"];
            argv.extend_from_slice(extra);
            Cli::try_parse_from(argv)
                .expect("arguments")
                .c
                .tuning()
                .expect("tuning")
        };
        let t = parse(&[
            "--write-through-backlog-mib",
            "512",
            "--write-queue",
            "64",
            "--concurrent-writes",
            "8",
        ]);
        assert_eq!(t.write_through_backlog_bytes, 512 * MIB);
        assert_eq!(t.write_queue, 64);
        assert_eq!(t.concurrent_writes, 8);
        let shipped = Tuning::default();
        let t = parse(&[]);
        assert_eq!(
            t.write_through_backlog_bytes,
            shipped.write_through_backlog_bytes
        );
        assert_eq!(t.write_queue, shipped.write_queue);
        assert_eq!(t.concurrent_writes, shipped.concurrent_writes);
        let huge = (u64::MAX / MIB + 1).to_string();
        let err = Cli::try_parse_from(["t", "--write-through-backlog-mib", &huge])
            .expect("arguments")
            .c
            .tuning()
            .expect_err("overflow");
        assert!(err.to_string().contains("too large"), "{err}");
    }
}
