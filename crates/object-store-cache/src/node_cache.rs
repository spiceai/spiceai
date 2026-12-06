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

//! The node cache: one block store and one budget shared by every object
//! store it wraps.
//!
//! A read of a cacheable object is served in fixed-size blocks keyed by the
//! store's namespace, the path, the block size and the block index. The
//! object's size is part of its metadata, which every entry carries; blocks
//! of an object whose size the block store does not hold are never served.
//! A read of an object with no blocks of known size learns the size from the
//! first GET it sends anyway (see [`crate::store`]):
//!
//! 1. **Every block is claimed** in the in-flight map first, under the
//!    object's eviction generation. A block another read of the same
//!    generation holds is awaited, for at most [`SHARED_FETCH_WAIT`];
//!    a wait that times out, or whose fetch failed, reads those blocks from
//!    the store directly. Claiming before looking up is what makes one fetch
//!    per block hold: a block leaves the map only after its entry is written.
//!    A fetch from before an eviction (a delete, rename, copy or upload of the
//!    object through the wrapper) is never handed to a read that started after
//!    it.
//! 2. **Claimed blocks are looked up** in the block store, which verifies the
//!    entry's key, length and CRC32C. An entry that does not verify, and any
//!    block-store error, is counted and treated as a miss. A hit is handed to
//!    reads waiting on the block. A lookup the block store does not answer
//!    within [`LOOKUP_DEADLINE`] is not an error: the blocks of it the index
//!    lists are counted as lookup timeouts, and all of its blocks are read
//!    from the store and not written again.
//! 3. **Claimed blocks that missed are fetched**: consecutive ones go out as
//!    one ranged GET, split into parts of at most [`MAX_GET_BYTES`], with
//!    [`GETS_IN_FLIGHT`] parts of one read in flight. Each part runs as its
//!    own task, so a cancelled read does not cancel a fetch other reads wait
//!    on. A part whose read was cancelled gives its blocks up one shared wait
//!    later, so a GET that never completes holds no claim once no read waits
//!    on it.
//! 4. **Entry writes happen after the read.** A fetched block is handed to
//!    waiting readers and queued for writing; the read returns without waiting
//!    for the write. A full queue drops the fill (counted); a failed write is
//!    counted. Neither delays nor fails the read. A block stays in the in-flight
//!    map, with its bytes, until its write finishes, so a read arriving in
//!    between gets the bytes without a second fetch.
//!
//! Admission:
//!
//! - **Reads of any size are admitted block by block.** A read streams in
//!   chunks of one GET, a bounded number ahead ([`crate::store`]), so its memory
//!   does not grow with its size, and each block it fetches is admitted like
//!   any other; reclaiming by slab value keeps a one-off large read from
//!   pushing out blocks read often.
//! - **Write-through caching (cache on write).** A successful put or
//!   completed multipart upload through the wrapper is admitted as fills of
//!   its uploaded bytes, on a lane of its own that takes turns with the read
//!   fills', so neither starves the other. A multipart upload's parts are
//!   staged on disk (`staging/`) in the background as they upload, so their
//!   payloads are not held until it completes; staged bytes are never served.
//!   A put's blocks are copied straight from its payload. The upload's hold
//!   turns into a read's ticket in one step, and only when no other change of
//!   the path started or ended while it was held, so every later change
//!   fences the upload's blocks as it fences fetched ones. Admission claims
//!   only [`UPLOAD_CLAIM_AHEAD`] blocks ahead of the block it is writing: a
//!   read of a later block fetches it from the store rather than wait.
//!
//! Space and eviction:
//!
//! - **Every block a query reads is counted** in a frequency sketch
//!   ([`crate::frequency`]); the block store reclaims the slabs whose live
//!   blocks are worth the least per byte by that estimate first. The sketch's
//!   periodic halving runs on a blocking thread, not on the read.
//! - **The budget follows the volume.** The capacity (high watermark) is the
//!   configured budget, or less when the volume would otherwise keep less
//!   than its reserve free: [`VOLUME_RESERVE_PERMILLE`] of its total, at
//!   least [`VOLUME_RESERVE_MIN_BYTES`] and, outside a container, at most
//!   [`VOLUME_RESERVE_MAX_BYTES`]. The low watermark is
//!   [`LOW_WATERMARK_PERMILLE`] of the budget, or the capacity less
//!   [`VOLUME_REFILL_PERMILLE`] of the volume (at most a tenth of the
//!   capacity) when that is less, so a cache
//!   other writers pushed below the reserve frees that much more. The volume
//!   is read again every [`BUDGET_CHECK_INTERVAL`], by a background task and
//!   by entry writes. A write that would cross the high watermark, or a check
//!   that finds the cache over it, reclaims until the cache is at the low
//!   watermark.
//! - **Eviction by reference.** [`NodeCache::evict_unreferenced`] removes the
//!   objects under a prefix of a store that its caller no longer references.
//! - **Eviction before change.** A delete, rename, copy or upload through the
//!   wrapper of a cacheable path first evicts the path durably, and fills of
//!   it are refused until the store's call returns. An eviction that cannot
//!   be made durable turns the cache off for the namespace (reads go to the
//!   store, nothing is filled) and writes the discard marker, so the next
//!   open starts empty; the store's call goes ahead even when the marker
//!   cannot be written (see [`crate::Cacheable`]).
//! - **Per-object ordering.** Every read of an object holds a ticket with the
//!   object's eviction generation, and its entry writes carry it. Evicting an
//!   object advances the generation and waits for writes of the object already
//!   running; a write carrying an older generation, or one made while the
//!   object is held for a change, is dropped, so no fill that started before
//!   an eviction lands after it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::Poll;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::future::{self, BoxFuture, Either, FutureExt};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{GetOptions, ObjectMeta, ObjectStore, PutPayload, PutResult};
use parking_lot::{Mutex, RwLock};
use snafu::{ResultExt, ensure};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::Result;
use crate::block_store::codec::{HEADER_LEN, entry_len};
use crate::block_store::{
    BlockHeat, BlockKey, BlockStore, Digest, ObjectInfo, ObjectKey, StoredMeta,
};
use crate::error::{InvalidConfigSnafu, IoSnafu, NoRuntimeSnafu};
use crate::frequency::FrequencySketch;
use crate::store::{Cacheable, CachedObjectStore};
use crate::util::{not_found_ok, sync_dir, to_usize};
use crate::volume::{Reserve, Space, Statvfs, VolumeSpace, Watermarks, watermarks};

/// Size of the blocks objects are cached in.
const BLOCK_BYTES: u64 = 1 << 20;
/// How long a read waits on another read's fetch of the same block before
/// reading the store itself.
const SHARED_FETCH_WAIT: Duration = Duration::from_secs(1);
/// How long a read waits for the block store to look up resident blocks
/// before reading them from the store instead (a stalled disk).
const LOOKUP_DEADLINE: Duration = Duration::from_secs(1);
/// Largest ranged GET a run of missing blocks is split into.
const MAX_GET_BYTES: u64 = 8 << 20;
/// The longest part of a fetched block a read copies out of its GET's buffer
/// rather than slice: a caller keeping a small part then holds no more than a
/// resident hit of it would, whose smallest read unit is 64 KiB.
const SMALL_PART_BYTES: usize = 64 << 10;
/// Ranged GETs one read keeps in flight. One S3 GET streams at about 100 MB/s,
/// so a single large read needs this many 8 MiB GETs at once to reach the
/// instance's network throughput. The bound is fixed per stream, not shared
/// across streams: each streamed read holds at most this many chunks
/// (128 MiB by default) fetched but not yet handed to its caller.
const GETS_IN_FLIGHT: usize = 16;
/// Entry writes queued behind the read path.
const WRITE_QUEUE: usize = 64;
/// Entry writes running at once.
const CONCURRENT_WRITES: usize = 4;
/// How often the volume's free space is read again.
const BUDGET_CHECK_INTERVAL: Duration = Duration::from_secs(5);
/// Free space, in thousandths of the volume's total, the cache leaves to
/// other writers.
const VOLUME_RESERVE_PERMILLE: u64 = 150;
/// The least free space the cache leaves to other writers.
const VOLUME_RESERVE_MIN_BYTES: u64 = 4 << 30;
/// The most free space the cache leaves to other writers, outside a
/// container. In a container the volume is often a node disk shared with
/// other pods, which Kubernetes evicts under disk pressure, so the share has
/// no maximum there.
const VOLUME_RESERVE_MAX_BYTES: u64 = 64 << 30;
/// Free space, in thousandths of the volume's total, a cache pushed under the
/// reserve gives back on top of it.
const VOLUME_REFILL_PERMILLE: u64 = 50;
/// The low watermark, in thousandths of the budget.
const LOW_WATERMARK_PERMILLE: u64 = 900;

/// Volume reads one watermark computation makes at most while the cache frees
/// bytes during them; the last one is used with the bound it allows.
const VOLUME_READ_ATTEMPTS: u32 = 3;
/// Uploaded blocks admitted and not yet written: each waits for a permit,
/// so write-through holds at most this many blocks beyond the upload's own
/// payload, and the upload lane never overflows.
const UPLOAD_BLOCKS_IN_FLIGHT: usize = 64;
/// Blocks of an upload claimed ahead of its admission: a read of one waits
/// for admission to reach it, a read of a later block fetches it itself. It
/// bounds what admission holds, whatever the object's size.
const UPLOAD_CLAIM_AHEAD: u64 = 16;
/// Blocks of uploaded bytes being written to the staging directory at once,
/// across the cache. A chunk waits for its permits when the disk is busy.
const STAGE_BLOCKS_IN_FLIGHT: u32 = 64;
/// Blocks one staging write covers: small enough that concurrent uploads
/// share the write permits, large enough for sequential disk writes.
const STAGE_CHUNK_BLOCKS: u32 = 4;
// A chunk takes at most this many permits, so it never waits on more than exist.
const _: () = assert!(STAGE_CHUNK_BLOCKS <= STAGE_BLOCKS_IN_FLIGHT);
/// Uploaded bytes held for write-through and not yet staged (a multipart
/// upload's parts) or copied into blocks (a put's payload), across the
/// cache. While parts upload, their bytes are held by the upload anyway;
/// past this the cache's disk is behind the store, and an upload that would
/// exceed it is not cached rather than hold more memory.
const STAGE_BACKLOG_BYTES: u64 = 256 << 20;
/// Where uploaded bytes are staged until they are admitted;
/// cleared when the cache opens.
const STAGING_DIR: &str = "staging";
/// Written, and synced, before a change goes ahead whose eviction could not
/// be made durable; the next open discards the cache's entries while it is
/// there, so entries that should have been removed are never served again.
const DISCARD_MARKER: &str = "DISCARD";

/// Where the cache lives and how much it may hold.
#[derive(Debug, Clone)]
pub struct NodeCacheConfig {
    /// Directory for the cache's files; created if missing, readable by its
    /// owner only.
    pub dir: PathBuf,
    /// Bytes on disk the cache may use at most, entry headers and space not
    /// yet reclaimed included. Less when the volume is short of free space.
    pub budget_bytes: u64,
    /// Where the free space of the volume holding `dir` is read from.
    pub volume: Arc<dyn VolumeSpace>,
    /// The process runs in a container: the free space the cache leaves on
    /// its volume has no maximum ([`volume_floor_bytes`]).
    pub in_container: bool,
}

impl NodeCacheConfig {
    /// A cache in `dir` of at most `budget_bytes`, reading the volume's free
    /// space from the operating system.
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>, budget_bytes: u64) -> Self {
        Self {
            dir: dir.into(),
            budget_bytes,
            volume: Arc::new(Statvfs),
            in_container: false,
        }
    }
}

/// The free space a cache leaves to other writers on a volume of
/// `volume_total` bytes: 15 % of it, at least 4 GiB and, outside a container,
/// at most 64 GiB.
#[must_use]
pub fn volume_floor_bytes(volume_total: u64, in_container: bool) -> u64 {
    default_reserve(in_container).bytes(volume_total)
}

fn default_reserve(in_container: bool) -> Reserve {
    Reserve {
        permille: VOLUME_RESERVE_PERMILLE,
        min_bytes: VOLUME_RESERVE_MIN_BYTES,
        max_bytes: if in_container {
            u64::MAX
        } else {
            VOLUME_RESERVE_MAX_BYTES
        },
        refill_permille: VOLUME_REFILL_PERMILLE,
    }
}

/// The cache's internal settings. Production uses the defaults, the crate's
/// constants; only the crate's tests change them, through `crate::testing`
/// (the `test-util` feature).
#[derive(Debug, Clone)]
pub struct Tuning {
    pub block_bytes: u64,
    pub shared_fetch_wait: Duration,
    pub lookup_deadline: Duration,
    pub max_get_bytes: u64,
    pub gets_in_flight: usize,
    pub write_queue: usize,
    pub concurrent_writes: usize,
    pub stage_backlog_bytes: u64,
    pub budget_check_interval: Duration,
    /// `None`: the free space [`volume_floor_bytes`] names for the config.
    pub volume_reserve: Option<Reserve>,
    pub staging_hook: StagingHook,
}

/// A staging file operation, as [`StagingHook`] sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagingOp {
    Create,
    Write,
    Read,
}

/// Runs on the blocking thread right before each staging file operation:
/// tests stall or slow the cache's disk with it. None by default.
#[derive(Clone, Default)]
pub struct StagingHook(pub Option<Arc<dyn Fn(StagingOp) + Send + Sync>>);

impl fmt::Debug for StagingHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() {
            "StagingHook(set)"
        } else {
            "StagingHook(none)"
        })
    }
}

impl StagingHook {
    fn run(&self, op: StagingOp) {
        if let Some(hook) = &self.0 {
            hook(op);
        }
    }
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            block_bytes: BLOCK_BYTES,
            shared_fetch_wait: SHARED_FETCH_WAIT,
            lookup_deadline: LOOKUP_DEADLINE,
            max_get_bytes: MAX_GET_BYTES,
            gets_in_flight: GETS_IN_FLIGHT,
            write_queue: WRITE_QUEUE,
            concurrent_writes: CONCURRENT_WRITES,
            stage_backlog_bytes: STAGE_BACKLOG_BYTES,
            budget_check_interval: BUDGET_CHECK_INTERVAL,
            volume_reserve: None,
            staging_hook: StagingHook::default(),
        }
    }
}

/// Counters since the cache was opened, and its current contents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NodeCacheStats {
    /// Blocks reads served through the cache asked for.
    pub accesses: u64,
    /// Of `accesses`, blocks served without this read fetching them: from
    /// resident blocks, or from a fetch another read had in flight.
    pub hits: u64,
    /// Block bytes reads fetched from object stores to fill the cache.
    pub fetched_bytes_query: u64,
    /// Block bytes of uploads through the wrapper written into the cache
    /// (write-through).
    pub written_through_bytes: u64,
    /// Block bytes written into the cache.
    pub fill_bytes: u64,
    /// Of `fill_bytes`, those reads fetched; the rest are
    /// `written_through_bytes`. Fetched blocks that were dropped are not in it.
    pub read_fill_bytes: u64,
    /// Block bytes evicted to stay within the capacity.
    pub evicted_bytes_size: u64,
    /// Block bytes evicted because their object is no longer referenced, or
    /// was deleted, renamed or overwritten through the wrapper.
    pub evicted_bytes_unreferenced: u64,
    /// Block bytes evicted because their entry did not verify.
    pub evicted_bytes_corrupt: u64,
    /// Errors reading resident byte ranges: block-store read errors and
    /// entries that did not verify (checksum, length, key). The read is
    /// served from the object store. [`NodeCache::last_error`] holds the most
    /// recent error's message, for every operation.
    pub read_errors: u64,
    /// Errors writing an entry, from a read's fill or an upload.
    pub fill_errors: u64,
    /// Errors reclaiming space or evicting an object; a failed eviction turns
    /// the cache off for its namespace ([`NodeCache::disabled`]).
    pub evict_errors: u64,
    /// Reads passed to the object store untouched: HEAD requests, conditional
    /// reads, paths the `cacheable` predicate rejects, empty or invalid
    /// ranges, ranges past the object's end, and reads of a namespace the
    /// cache is off for.
    pub bypass_reads: u64,
    /// Bytes not kept because the disk-write queue or write-through staging
    /// backlog was full. A later read fetches them from the object store
    /// again.
    pub dropped_bytes_queue_full: u64,
    /// Bytes not kept because admission found no room.
    pub dropped_bytes_no_room: u64,
    /// Bytes not kept because their file changed while they were fetched or
    /// uploaded.
    pub dropped_bytes_changed: u64,
    /// Waits on another read's fetch that timed out and read the store.
    pub shared_wait_timeouts: u64,
    /// Resident blocks whose read from the cache's disk (the wait for a read
    /// slot included) did not finish within the lookup deadline, so they were
    /// read from the object store instead. Neither a read error nor a hit.
    pub lookup_timeouts: u64,
    /// Slabs dropped when the cache was opened because one of their files did
    /// not verify; their blocks are read from the store.
    pub quarantined_slabs: u64,
    /// Slabs found when the cache was opened, quarantined ones included.
    pub slabs_at_open: u64,
    /// Slabs rescanned when the cache was opened whose index could not be
    /// written, each counted in `fill_errors`: they are served from the
    /// rescan, and rescanned again at the next open.
    pub unindexed_slabs: u64,
    /// Bytes on disk the cache's files take, headers, padding and removed
    /// entries not yet reclaimed included.
    pub used_bytes: u64,
    /// The current capacity (high watermark): a write that would take
    /// `used_bytes` over it reclaims first.
    pub capacity_bytes: u64,
    /// The current low watermark: what reclaiming brings `used_bytes` down to.
    pub low_watermark_bytes: u64,
    /// Bytes of block data resident.
    pub resident_bytes: u64,
    /// Blocks resident.
    pub entries: u64,
}

impl NodeCacheStats {
    /// Bytes the cache did not keep for `reason`.
    #[must_use]
    pub const fn dropped_bytes(&self, reason: DroppedReason) -> u64 {
        match reason {
            DroppedReason::QueueFull => self.dropped_bytes_queue_full,
            DroppedReason::NoRoom => self.dropped_bytes_no_room,
            DroppedReason::Changed => self.dropped_bytes_changed,
        }
    }

    /// Bytes the cache did not keep, across every reason.
    #[must_use]
    pub const fn dropped_bytes_total(&self) -> u64 {
        self.dropped_bytes_queue_full
            .saturating_add(self.dropped_bytes_no_room)
            .saturating_add(self.dropped_bytes_changed)
    }
}

/// Why bytes fetched or uploaded for the cache were not kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DroppedReason {
    /// The disk-write queue or write-through staging backlog was full.
    QueueFull,
    /// Admission found no room.
    NoRoom,
    /// The file changed while its block was fetched or uploaded.
    Changed,
}

impl DroppedReason {
    /// The stable metric-label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::QueueFull => "queue_full",
            Self::NoRoom => "no_room",
            Self::Changed => "changed",
        }
    }
}

/// What a cache error interrupted, as counted in [`NodeCacheStats`].
#[derive(Debug, Clone, Copy)]
enum ErrorOp {
    /// A lookup or read of resident byte ranges.
    Read,
    /// An entry write, from a fill or an upload.
    Fill,
    /// Reclaiming space or evicting an object.
    Evict,
}

#[derive(Debug, Default)]
struct Counters {
    accesses: AtomicU64,
    hits: AtomicU64,
    fetched_query: AtomicU64,
    written_through: AtomicU64,
    fill_bytes: AtomicU64,
    read_fill_bytes: AtomicU64,
    evicted_size: AtomicU64,
    evicted_unreferenced: AtomicU64,
    read_errors: AtomicU64,
    fill_errors: AtomicU64,
    evict_errors: AtomicU64,
    bypass_reads: AtomicU64,
    dropped_queue_full: AtomicU64,
    dropped_no_room: AtomicU64,
    dropped_changed: AtomicU64,
    shared_wait_timeouts: AtomicU64,
    lookup_timeouts: AtomicU64,
}

fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, Ordering::Relaxed);
}

/// The state of one block being fetched.
#[derive(Debug, Clone)]
enum Slot {
    Pending,
    /// The fetched block, with the object's metadata as its GET (or the
    /// upload that wrote it) reported it.
    Ready(Bytes, Arc<StoredMeta>),
    /// The leader read its requested part from a resident block. A waiter
    /// reads its own part from that block.
    Resident,
    Failed,
}

enum Shared {
    Bytes(Bytes, Arc<StoredMeta>),
    Resident,
    Missing,
}

/// A block another read is fetching: its position in this read and the
/// fetch's state.
type Waiter = (usize, watch::Receiver<Slot>);

/// Blocks a caller leads the fetch of, by position, with their claims.
type Led = Vec<(usize, SlotGuard)>;

/// A block's digest and the eviction generation of the read that claimed it:
/// reads of another generation never share a fetch.
type FlightKey = (Digest, u64);

#[derive(Debug, Default)]
struct InFlight {
    next_id: u64,
    map: HashMap<FlightKey, (u64, watch::Receiver<Slot>)>,
}

/// The reads and entry writes of one object in progress, how many times the
/// object was evicted while any were, and the holds of it in progress (for
/// a change through the wrapper or a reconcile), during which nothing of it
/// is written.
#[derive(Debug, Default)]
struct Gate {
    tickets: u64,
    putting: u64,
    held: u64,
    generation: u64,
    /// Of `held`, the holds for a change through the wrapper.
    changing: u64,
    /// Advanced when a change through the wrapper starts or ends; unlike
    /// `generation`, never by the cache dropping blocks it still could serve.
    changes: u64,
    /// Of `tickets`, those of upload admissions still writing blocks.
    admitting: u64,
    /// Metadata a read learned (a HEAD's) while none of the object's entries
    /// had landed, with the generation it is of: merged into the object's
    /// record by the first entry write of that generation that lands.
    noted: Option<(u64, StoredMeta)>,
}

/// Namespace → path → gate, for objects with reads in progress.
#[derive(Debug, Default)]
struct Gates {
    stores: HashMap<Arc<str>, HashMap<Arc<str>, Gate>>,
}

impl Gates {
    fn get_mut(&mut self, store: &str, path: &str) -> Option<&mut Gate> {
        self.stores.get_mut(store)?.get_mut(path)
    }

    /// Drops the gate once nothing holds it.
    fn prune(&mut self, store: &str, path: &str) {
        let Some(paths) = self.stores.get_mut(store) else {
            return;
        };
        if paths
            .get(path)
            .is_some_and(|g| g.tickets == 0 && g.putting == 0 && g.held == 0)
        {
            paths.remove(path);
        }
        if paths.is_empty() {
            self.stores.remove(store);
        }
    }
}

/// What the cache keeps per namespace: its name, and whether the cache is
/// off for it.
#[derive(Debug)]
pub(crate) struct Namespace {
    pub(crate) name: Arc<str>,
    /// The message of the error that turned the namespace off, set when an
    /// eviction could not be made durable: the namespace's reads go to the
    /// store and nothing of it is written, until the cache is opened again.
    disabled: OnceLock<String>,
}

impl Namespace {
    fn new(name: Arc<str>) -> Self {
        Self {
            name,
            disabled: OnceLock::new(),
        }
    }

    pub(crate) fn is_disabled(&self) -> bool {
        self.disabled.get().is_some()
    }
}

/// Paths of one namespace held for a change through the wrapper (a delete,
/// rename, copy or upload): each was evicted, and no fill of it is written
/// until it is released. Dropping the hold releases every path still held.
#[derive(Debug)]
pub(crate) struct Hold {
    core: Arc<Core>,
    ns: Arc<Namespace>,
    kind: HoldKind,
    paths: Mutex<HashMap<Arc<str>, Held>>,
}

/// Why paths are held: a change of the object (reads of it in progress must
/// not hand out more bytes) or the cache dropping its own blocks of objects
/// that did not change (reads in progress finish from the store).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HoldKind {
    Change,
    Reclaim,
}

/// One path of a [`Hold`]: how many times it holds the path, and the path's
/// eviction generation right after this hold last evicted it (a different
/// generation later means another change of the path started or ended).
#[derive(Debug, Default, Clone, Copy)]
struct Held {
    count: u64,
    fenced_at: u64,
}

impl Hold {
    /// A hold of `kind` on paths of `ns`, empty until [`Hold::evict`] adds
    /// them.
    fn new(core: &Arc<Core>, ns: &Arc<Namespace>, kind: HoldKind) -> Self {
        Self {
            core: Arc::clone(core),
            ns: Arc::clone(ns),
            kind,
            paths: Mutex::new(HashMap::new()),
        }
    }

    /// Holds `paths`, waits for entry writes of them already running, then
    /// removes their blocks durably. Returns the block bytes removed. An
    /// error making the removal durable turns the cache off for the
    /// namespace, is counted and recorded as the last error, and is returned;
    /// the paths stay held either way.
    pub(crate) async fn evict(&self, paths: Vec<Arc<str>>) -> Result<u64> {
        if paths.is_empty() {
            return Ok(0);
        }
        // Held paths take no new entry writes, so only those with writes
        // running now are waited for.
        let mut writing = Vec::new();
        {
            let mut gates = self.core.gates.lock();
            let mut held = self.paths.lock();
            let by_path = gates.stores.entry(Arc::clone(&self.ns.name)).or_default();
            for path in &paths {
                let gate = by_path.entry(Arc::clone(path)).or_default();
                if gate.putting > 0 {
                    writing.push(Arc::clone(path));
                }
                gate.held += 1;
                gate.generation += 1;
                if self.kind == HoldKind::Change {
                    gate.changing += 1;
                    gate.changes += 1;
                }
                let entry = held.entry(Arc::clone(path)).or_default();
                entry.count += 1;
                entry.fenced_at = gate.generation;
            }
        }
        self.core.until_no_puts(&self.ns.name, writing).await;
        self.core.remove_paths(&self.ns, &paths).await
    }

    /// Releases one hold of `path`; fills of the object from reads that
    /// started while it was held stay dropped.
    pub(crate) fn release(&self, path: &str) {
        let mut held = self.paths.lock();
        let Some(entry) = held.get_mut(path) else {
            return;
        };
        entry.count -= 1;
        if entry.count == 0 {
            held.remove(path);
        }
        drop(held);
        self.core.unhold(&self.ns.name, path, 1, self.kind);
    }

    /// Releases this hold's only hold of `location`, taken for an upload
    /// that succeeded, as the upload admission's ticket, and claims `keys`, the upload's first
    /// blocks: all in one step under the gates lock, so no read or change of
    /// the path comes between. `None`, leaving the hold to be released as
    /// usual, when another change of the path is held, started or ended since
    /// this hold evicted it, or the namespace is off: the store's final state
    /// is then unknown.
    fn convert_for_upload(&self, location: &Path, keys: &[BlockKey]) -> Option<(Arc<Ticket>, Led)> {
        let mut gates = self.core.gates.lock();
        let mut held = self.paths.lock();
        let (path, entry) = held.get_key_value(location.as_ref())?;
        let (path, entry) = (Arc::clone(path), *entry);
        let gate = gates.get_mut(&self.ns.name, &path)?;
        if self.kind != HoldKind::Change
            || entry.count != 1
            || gate.held != 1
            || gate.generation != entry.fenced_at
            || self.ns.is_disabled()
        {
            return None;
        }
        held.remove(&path);
        gate.held = 0;
        gate.changing = 0;
        gate.changes += 1;
        gate.generation += 1;
        gate.tickets += 1;
        gate.admitting += 1;
        let generation = gate.generation;
        let changes = gate.changes;
        let ticket = Arc::new(Ticket {
            core: Arc::clone(&self.core),
            ns: Arc::clone(&self.ns),
            path,
            generation,
            changes,
            upload: true,
        });
        // No read holds a ticket of this generation yet, so every block is
        // led here; a read entering now waits on these slots.
        let (lead, _) = self.core.claim(keys, false, generation);
        Some((ticket, lead))
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let held = std::mem::take(&mut *self.paths.lock());
        for (path, entry) in held {
            self.core
                .unhold(&self.ns.name, &path, entry.count, self.kind);
        }
    }
}

/// When a cache's watermarks were last computed, and what they were.
#[derive(Debug, Clone, Copy)]
struct Limits {
    marks: Watermarks,
    at: Option<Instant>,
    /// The volume's space as last read; until it has been read once, a
    /// failed read lets the cache neither grow nor shrink.
    space: Option<Space>,
}

/// The directory lock the cache holds; nothing on platforms without one.
#[cfg(unix)]
type DirLock = crate::dir_lock::DirLock;
#[cfg(not(unix))]
type DirLock = std::convert::Infallible;

#[derive(Debug)]
struct Core {
    config: NodeCacheConfig,
    tuning: Tuning,
    /// The free space the cache leaves on its volume.
    reserve: Reserve,
    store: Arc<dyn BlockStore>,
    /// The runtime the cache was opened on: background work (entry writes,
    /// the sketch's halving) is spawned on it.
    runtime: tokio::runtime::Handle,
    inflight: Mutex<InFlight>,
    counters: Counters,
    /// Entry writes queued or running.
    pending: AtomicU64,
    idle: Notify,
    sketch: Arc<FrequencySketch>,
    limits: Mutex<Limits>,
    /// Bytes of entry writes admitted under the budget and not yet finished.
    admitted: Mutex<u64>,
    /// One reclaim at a time, so concurrent writes do not each reclaim.
    reclaim: tokio::sync::Mutex<()>,
    gates: Mutex<Gates>,
    /// Signalled when an entry write of any object finishes.
    gate_changed: Notify,
    /// Per-namespace state, created by the first call that names the
    /// namespace and kept while the cache is open.
    namespaces: Mutex<HashMap<Arc<str>, Arc<Namespace>>>,
    /// The message of the most recent error counted by [`ErrorOp`].
    last_error: Mutex<Option<String>>,
    /// Signalled when a namespace turns off ([`NodeCache::turned_off`]); a
    /// signal with no waiter is kept for the next one.
    turned_off: Notify,
    /// One permit per uploaded block admitted and not yet written: bounds
    /// the memory write-through holds, and the upload lane never overflows.
    upload_permits: Arc<Semaphore>,
    /// One permit per block of a part being staged ([`Staging::write`]).
    stage_permits: Arc<Semaphore>,
    /// Bytes held for write-through and not yet staged or copied into blocks.
    stage_backlog: AtomicU64,
    /// Bytes held in multipart staging files. They share the cache's capacity
    /// with resident entries even though the block store does not own them.
    staged_bytes: AtomicU64,
    /// Bytes admission moved from `staged_bytes` to entries whose staging
    /// file is still on disk: part of the use a volume read is set against
    /// until the file is removed.
    staging_on_disk: AtomicU64,
    /// Bytes `staged_bytes` and `staging_on_disk` gave back since the open;
    /// never decreases.
    staging_freed: AtomicU64,
    /// Read-held across each volume read, and write-held across a staging
    /// file's release and removal, so a read never sees a staging file
    /// released from the use while still on disk.
    staging_removal: RwLock<()>,
    /// The next staged upload's file name.
    next_stage: AtomicU64,
    /// Set once the discard marker is durable.
    discard_marked: AtomicBool,
    /// Cancelled when the cache is closed or dropped: queued entry writes are
    /// skipped.
    closed: CancellationToken,
    /// The directory lock; `None` for a caller-built block store. Held by
    /// the core rather than the [`NodeCache`], so it is released only once
    /// the last task that can touch the cache's files (an entry write that
    /// was running when the cache was dropped) is gone: a cache opened on the
    /// directory afterwards never shares its files with such a write.
    _dir_lock: Option<DirLock>,
}

/// A process-wide disk cache of immutable object-store blocks. Built once per
/// node and shared by every store it [wraps](NodeCache::wrap).
#[derive(Debug)]
pub struct NodeCache {
    core: Arc<Core>,
    writes: mpsc::Sender<WriteJob>,
    /// The lane uploads' blocks are written from, behind `writes`.
    uploads: mpsc::Sender<WriteJob>,
    budget_task: JoinHandle<()>,
}

impl Drop for NodeCache {
    fn drop(&mut self) {
        self.core.closed.cancel();
        self.budget_task.abort();
    }
}

/// Leadership of one block's fetch. Dropping it before the block is ready
/// marks the fetch failed (waiters read the store); dropping it in any case
/// removes the block from the in-flight map.
#[derive(Debug)]
struct SlotGuard {
    core: Arc<Core>,
    key: FlightKey,
    id: u64,
    tx: watch::Sender<Slot>,
    /// Cleared once [`release_slots`] took the block out of the in-flight
    /// map, so the drop does not lock it again.
    listed: bool,
}

impl SlotGuard {
    fn ready(&self, bytes: Bytes, meta: &Arc<StoredMeta>) {
        self.tx.send_replace(Slot::Ready(bytes, Arc::clone(meta)));
    }

    fn resident(&self) {
        self.tx.send_replace(Slot::Resident);
    }

    /// Marks a block still pending failed: its waiters read the store.
    fn fail_pending(&self) {
        self.tx.send_if_modified(|s| {
            let pending = matches!(s, Slot::Pending);
            if pending {
                *s = Slot::Failed;
            }
            pending
        });
    }

    /// Takes the block out of the in-flight map, unless another claim
    /// replaced this one there.
    fn unlist(&self, inflight: &mut InFlight) {
        if inflight
            .map
            .get(&self.key)
            .is_some_and(|(id, _)| *id == self.id)
        {
            inflight.map.remove(&self.key);
        }
    }
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.fail_pending();
        if self.listed {
            let mut inflight = self.core.inflight.lock();
            self.unlist(&mut inflight);
        }
    }
}

/// Drops `guards` as their own drops would, under one lock of the in-flight
/// map rather than one per guard.
fn release_slots(core: &Core, mut guards: Vec<SlotGuard>) {
    if guards.is_empty() {
        return;
    }
    for guard in &guards {
        guard.fail_pending();
    }
    let mut inflight = core.inflight.lock();
    for guard in &mut guards {
        guard.unlist(&mut inflight);
        guard.listed = false;
    }
}

/// A read's hold on its object's gate, with the eviction generation and the
/// change count it saw; the read's entry writes share it.
#[derive(Debug)]
struct Ticket {
    core: Arc<Core>,
    ns: Arc<Namespace>,
    path: Arc<str>,
    generation: u64,
    changes: u64,
    /// Set for an upload admission's ticket: a reconcile leaves the path
    /// alone until it is dropped.
    upload: bool,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut gates = self.core.gates.lock();
        if let Some(g) = gates.get_mut(&self.ns.name, &self.path) {
            g.tickets = g.tickets.saturating_sub(1);
            if self.upload {
                g.admitting = g.admitting.saturating_sub(1);
            }
        }
        gates.prune(&self.ns.name, &self.path);
    }
}

/// An entry write of an object in progress; an eviction of the object waits
/// for it.
#[derive(Debug)]
struct PutGuard<'a> {
    ticket: &'a Ticket,
}

impl Drop for PutGuard<'_> {
    fn drop(&mut self) {
        let core = &self.ticket.core;
        {
            let mut gates = core.gates.lock();
            if let Some(g) = gates.get_mut(&self.ticket.ns.name, &self.ticket.path) {
                g.putting = g.putting.saturating_sub(1);
            }
        }
        core.gate_changed.notify_waiters();
    }
}

/// An entry write's share of the budget, held until the write is done. The
/// block store counts the entry on disk from the moment it reserves it, and
/// reports it as pending until the put returns; committed disk use subtracts
/// the pending bytes, so the entry is counted once throughout.
#[derive(Debug)]
struct Admitted {
    core: Arc<Core>,
    bytes: u64,
}

impl Drop for Admitted {
    fn drop(&mut self) {
        let mut admitted = self.core.admitted.lock();
        *admitted = admitted.saturating_sub(self.bytes);
    }
}

/// Counts a queued or running entry write until it is done or dropped.
#[derive(Debug)]
struct Pending(Arc<Core>);

impl Pending {
    fn new(core: &Arc<Core>) -> Self {
        core.pending.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(core))
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.0.pending.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

#[derive(Debug)]
struct WriteJob {
    key: BlockKey,
    bytes: Bytes,
    meta: Arc<StoredMeta>,
    ticket: Arc<Ticket>,
    cause: WriteCause,
    _slot: SlotGuard,
    _pending: Pending,
}

/// Where an entry write's bytes came from.
#[derive(Debug)]
enum WriteCause {
    /// A read's fetch from the store.
    Fetch,
    /// An upload through the wrapper, with the block's share of the upload
    /// permits, and the staging the block was read from, whose count of the
    /// block's bytes moves to the entry when it is admitted.
    Upload {
        _permit: OwnedSemaphorePermit,
        staged: Option<Arc<Staging>>,
    },
}

/// Why a cached read did not produce bytes.
#[derive(Debug)]
pub(crate) enum ReadError {
    /// The object store's own error, returned to the caller as is.
    Store(object_store::Error),
    /// The object is no longer the version the read started on: the store
    /// reported another size than the one the blocks are keyed by, another
    /// e-tag or version (or refused the pinned one), or a change of the path
    /// through the wrapper started.
    Changed,
}

/// The version of an object a read is pinned to: every GET it sends asks
/// for exactly this version (`If-Match`, `version`) where known, and its
/// answer is checked against it, size included.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Pin {
    pub e_tag: Option<String>,
    pub version: Option<String>,
    pub size: Option<u64>,
}

impl Pin {
    pub(crate) fn of(meta: &ObjectMeta) -> Self {
        Self {
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
            size: Some(meta.size),
        }
    }

    /// The version stored metadata names, as far as it does.
    pub(crate) fn of_stored(meta: &StoredMeta) -> Self {
        Self {
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
            size: meta.size,
        }
    }

    /// False when `e_tag`, `version` or `size`, as a store reported them,
    /// name another version than the pinned one.
    pub(crate) fn admits(
        &self,
        e_tag: Option<&str>,
        version: Option<&str>,
        size: Option<u64>,
    ) -> bool {
        let same = |pinned: &Option<String>, got: Option<&str>| match (pinned, got) {
            (Some(p), Some(g)) => p == g,
            _ => true,
        };
        let same_size = match (self.size, size) {
            (Some(p), Some(g)) => p == g,
            _ => true,
        };
        same_size && same(&self.e_tag, e_tag) && same(&self.version, version)
    }

    /// True when `meta` names the pinned version, which then also pins what
    /// `meta` adds (a size, e-tag or version the pin did not know).
    pub(crate) fn narrow(&mut self, meta: &StoredMeta) -> bool {
        self.narrow_to(meta.e_tag.as_deref(), meta.version.as_deref(), meta.size)
    }

    /// [`Pin::narrow`] to another pin's version.
    pub(crate) fn narrow_pin(&mut self, other: &Pin) -> bool {
        self.narrow_to(other.e_tag.as_deref(), other.version.as_deref(), other.size)
    }

    fn narrow_to(&mut self, e_tag: Option<&str>, version: Option<&str>, size: Option<u64>) -> bool {
        if !self.admits(e_tag, version, size) {
            return false;
        }
        if self.e_tag.is_none() {
            self.e_tag = e_tag.map(str::to_string);
        }
        if self.version.is_none() {
            self.version = version.map(str::to_string);
        }
        if self.size.is_none() {
            self.size = size;
        }
        true
    }

    fn is_empty(&self) -> bool {
        self.e_tag.is_none() && self.version.is_none() && self.size.is_none()
    }
}

/// A read's hold on its object for the read's whole lifetime, across every
/// window it streams: the ticket its fills carry. A change of the path
/// through the wrapper ends the read ([`NodeCache::is_changed`]); the cache
/// dropping the path's blocks or turning off only stops the read using the
/// cache ([`NodeCache::is_current`]).
pub(crate) struct ReadStamp(Arc<Ticket>);

/// The bytes of a read served through the cache, one `Bytes` per block
/// touched, the object's metadata as reported by a GET the read made or
/// awaited (`None` when every block was resident), and
/// the version every block was checked to be of, as far as it is known.
pub(crate) struct Served {
    pub parts: Vec<Bytes>,
    pub fetched_meta: Option<Arc<StoredMeta>>,
    pub version: Pin,
}

/// Blocks by their position in a read.
type Positioned = Vec<(usize, Bytes)>;

/// Blocks a read fetched, and the object's metadata as each of its GETs
/// reported it, in order.
type Fetched = (Positioned, Vec<Arc<StoredMeta>>);

/// One object a read is for.
pub(crate) struct ReadCtx<'a> {
    pub ns: &'a Arc<Namespace>,
    pub path: &'a Path,
    /// `None` until the read learned the object's size: its blocks are then
    /// probed ([`NodeCache::read`]).
    pub size: Option<u64>,
    /// The object's key, built once per read rather than per chunk
    /// ([`NodeCache::object_key`]).
    pub object: &'a ObjectKey,
    pub inner: &'a Arc<dyn ObjectStore>,
    pub pin: &'a Pin,
}

/// The key of object `path` in `ns`, cached in blocks of `block_bytes`.
fn object_key(ns: &Namespace, path: &Path, block_bytes: u64) -> ObjectKey {
    ObjectKey {
        store: Arc::clone(&ns.name),
        path: Arc::from(path.as_ref()),
        block_size: block_bytes,
    }
}

/// Byte range of block `index` (a block of the object, so `index *
/// block_bytes < size`) of an object of `size` bytes. The end saturates
/// before it is capped at `size`, so it is exact for sizes up to `u64::MAX`.
fn block_span(block_bytes: u64, size: u64, index: u64) -> Range<u64> {
    let start = index.saturating_mul(block_bytes);
    start..start.saturating_add(block_bytes).min(size)
}

/// Splits `items` into runs of at most `max_len`, each item `adjacent` to the
/// one before it in its run.
fn runs<T>(
    items: impl IntoIterator<Item = T>,
    max_len: usize,
    adjacent: impl Fn(&T, &T) -> bool,
) -> Vec<Vec<T>> {
    let mut out: Vec<Vec<T>> = Vec::new();
    for item in items {
        match out.last_mut() {
            Some(run)
                if run.len() < max_len && run.last().is_some_and(|last| adjacent(last, &item)) =>
            {
                run.push(item);
            }
            _ => out.push(vec![item]),
        }
    }
    out
}

/// The blocks of each GET, in order, and each GET's metadata.
fn by_get(gets: Vec<(Positioned, Arc<StoredMeta>)>) -> Fetched {
    let mut blocks = Vec::new();
    let mut metas = Vec::with_capacity(gets.len());
    for (got, meta) in gets {
        blocks.extend(got);
        metas.push(meta);
    }
    (blocks, metas)
}

/// Narrows `version` to what `meta` reports; [`ReadError::Changed`] when it
/// names another version.
fn narrow(version: &mut Pin, meta: &StoredMeta) -> Result<(), ReadError> {
    if version.narrow(meta) {
        Ok(())
    } else {
        Err(ReadError::Changed)
    }
}

/// Returns the first `Some` that `ready` gives, asking again each time
/// `notify` is signalled. The wait is registered before each check, so a
/// signal between the check and the wait is not lost.
async fn wait_until<T>(notify: &Notify, mut ready: impl FnMut() -> Option<T>) -> T {
    loop {
        let notified = notify.notified();
        let mut notified = std::pin::pin!(notified);
        notified.as_mut().enable();
        if let Some(found) = ready() {
            return found;
        }
        notified.await;
    }
}

/// The error of a read that starts at or past the end of its object, as
/// the object's size turned out: the caller sends the read to the store,
/// which returns its own answer.
fn past_the_end(path: &Path) -> ReadError {
    ReadError::Store(object_store::Error::Generic {
        store: "NodeCache",
        source: format!("the read of '{path}' starts past the end of the object").into(),
    })
}

pub(crate) fn join_error(e: &tokio::task::JoinError) -> object_store::Error {
    object_store::Error::Generic {
        store: "NodeCache",
        source: format!("a block fetch task failed: {e}").into(),
    }
}

/// One ranged GET covering `blocks` (block indexes) of an object, returned
/// as one `Bytes` per block (slices of the response, no copies), with the
/// object's metadata as the store reported it. With the size not pinned, the
/// GET's end may lie past the object, which the store clamps to it: only the
/// blocks within the object are returned.
async fn fetch_blocks(
    inner: &Arc<dyn ObjectStore>,
    path: &Path,
    block_bytes: u64,
    blocks: Range<u64>,
    pin: &Pin,
) -> Result<(Vec<Bytes>, StoredMeta), ReadError> {
    let start = blocks.start.saturating_mul(block_bytes);
    // Saturates before the cap: `blocks.end` is one past the object's last
    // block, so the product can exceed `u64::MAX` for the largest objects.
    let end = blocks.end.saturating_mul(block_bytes);
    let end = pin.size.map_or(end, |size| end.min(size));
    let (bytes, meta) = get_pinned(inner, path, start..end, pin).await?;
    let size = meta.size.unwrap_or(end);
    let blocks = blocks
        .take_while(|i| i.saturating_mul(block_bytes) < size)
        .map(|i| {
            let span = block_span(block_bytes, size, i);
            bytes.slice(to_usize(span.start - start)..to_usize(span.end - start))
        })
        .collect();
    Ok((blocks, meta))
}

/// One ranged GET of `range` of an object, pinned to `pin`, with the
/// object's metadata as the store reported it. With the size not pinned,
/// `range` may end past the object; the bytes returned then end with it.
async fn get_pinned(
    inner: &Arc<dyn ObjectStore>,
    path: &Path,
    range: Range<u64>,
    pin: &Pin,
) -> Result<(Bytes, StoredMeta), ReadError> {
    let requested = range.clone();
    let mut options = GetOptions::new().with_range(Some(range));
    // If-Match pins the version with permission to read the current object
    // only; a version id needs `s3:GetObjectVersion` on a versioned bucket,
    // and still answers once the object changed. So it is sent only when no
    // e-tag is known. The reported version is checked either way.
    options.if_match.clone_from(&pin.e_tag);
    if pin.e_tag.is_none() {
        options.version.clone_from(&pin.version);
    }
    let result = match inner.get_opts(path, options).await {
        Ok(result) => result,
        Err(object_store::Error::Precondition { .. }) => return Err(ReadError::Changed),
        Err(e) => return Err(ReadError::Store(e)),
    };
    if !pin.admits(
        result.meta.e_tag.as_deref(),
        result.meta.version.as_deref(),
        Some(result.meta.size),
    ) {
        return Err(ReadError::Changed);
    }
    let size = result.meta.size;
    // A store answers a range starting at or past the end with an error of
    // its own; one that does not is not trusted either.
    if requested.start >= size {
        return Err(past_the_end(path));
    }
    let meta = StoredMeta {
        e_tag: result.meta.e_tag.clone(),
        last_modified: Some(result.meta.last_modified),
        version: result.meta.version.clone(),
        size: Some(size),
    };
    let bytes = result.bytes().await.map_err(ReadError::Store)?;
    if bytes.len() as u64 != requested.end.min(size) - requested.start {
        return Err(ReadError::Changed);
    }
    Ok((bytes, meta))
}

/// Opens the cache in `config.dir` with `tuning`: the block store under
/// `slabs/`, the directory locked against other caches.
///
/// # Errors
///
/// See [`NodeCache::open`].
pub async fn open_with(config: NodeCacheConfig, tuning: Tuning) -> Result<Arc<NodeCache>> {
    validate(&config, &tuning)?;
    #[cfg(unix)]
    {
        use crate::block_store::slab::SlabStore;
        use crate::error::JoinSnafu;
        // Locked before anything in the directory is touched: the slab
        // store's open removes temporary files another cache could be
        // writing.
        let dir = config.dir.clone();
        let lock = tokio::task::spawn_blocking(move || DirLock::acquire(&dir))
            .await
            .context(JoinSnafu)??;
        // Entries an earlier process failed to evict are never served.
        let marked = config.dir.clone();
        tokio::task::spawn_blocking(move || discard_if_marked(&marked))
            .await
            .context(JoinSnafu)??;
        // Parts of uploads that never completed, left by a crash.
        let staging = config.dir.join(STAGING_DIR);
        tokio::task::spawn_blocking(move || clear_staging(&staging))
            .await
            .context(JoinSnafu)??;
        let slab_bytes = slab_bytes(config.budget_bytes, tuning.block_bytes);
        let store = SlabStore::open(&config.dir, slab_bytes).await?;
        let unindexed = (
            store.counters().unindexed_slabs,
            store.unindexed_cause().map(str::to_string),
        );
        let cache = NodeCache::build(config, tuning, store, Some(lock))?;
        if let (slabs, Some(cause)) = unindexed {
            cache.core.record_errors(
                ErrorOp::Fill,
                usize::try_from(slabs).unwrap_or(usize::MAX),
                cause,
            );
        }
        // The capacity reported from the start reflects the volume's free
        // space, not the budget alone.
        cache.core.watermarks(true).await;
        Ok(cache)
    }
    #[cfg(not(unix))]
    {
        crate::error::UnsupportedPlatformSnafu.fail()
    }
}

/// A cache over a block store the caller built (tests wrap the slab store
/// with injected faults). `config.dir` is not locked; it is only where the
/// volume's free space is read.
///
/// # Errors
///
/// An invalid configuration, or no Tokio runtime to run entry writes on.
#[cfg(feature = "test-util")]
pub fn with_block_store(
    config: NodeCacheConfig,
    tuning: Tuning,
    store: Arc<dyn BlockStore>,
) -> Result<Arc<NodeCache>> {
    validate(&config, &tuning)?;
    NodeCache::build(config, tuning, store, None)
}

/// Bytes of the cache's use whose files a reclaim is removing: counted as
/// freed already, and in [`NodeCacheStats::used_bytes`] until removed.
#[cfg(feature = "test-util")]
#[must_use]
pub fn freeing_bytes(cache: &NodeCache) -> u64 {
    cache.core.store.counters().freeing_bytes
}

/// Blocks claimed in the in-flight map whose fetch or upload has not
/// produced their bytes yet: what reads arriving now would wait on.
#[cfg(feature = "test-util")]
#[must_use]
pub fn pending_claims(cache: &NodeCache) -> usize {
    cache
        .core
        .inflight
        .lock()
        .map
        .values()
        .filter(|(_, rx)| matches!(*rx.borrow(), Slot::Pending))
        .count()
}

impl NodeCache {
    /// Opens the cache in `config.dir`, creating the directory (mode `0700`)
    /// if needed. A slab whose files do not verify is dropped and the rest
    /// are kept ([`NodeCacheStats::quarantined_slabs`]).
    ///
    /// # Errors
    ///
    /// An invalid configuration; [`crate::Error::Locked`] when another cache
    /// has the directory open (including a dropped cache in this process
    /// whose last entry writes are still finishing); an I/O error creating
    /// or listing the directory (for example, a directory that is not
    /// writable), or reading a slab's files, which are kept for the next
    /// open; [`crate::Error::UnsupportedPlatform`] on a platform without
    /// Unix file APIs.
    pub async fn open(config: NodeCacheConfig) -> Result<Arc<Self>> {
        open_with(config, Tuning::default()).await
    }

    fn build(
        config: NodeCacheConfig,
        tuning: Tuning,
        store: Arc<dyn BlockStore>,
        lock: Option<DirLock>,
    ) -> Result<Arc<Self>> {
        let runtime = tokio::runtime::Handle::try_current().context(NoRuntimeSnafu)?;
        let reserve = tuning
            .volume_reserve
            .unwrap_or_else(|| default_reserve(config.in_container));
        let (writes, writes_rx) = mpsc::channel(tuning.write_queue);
        let (uploads, uploads_rx) = mpsc::channel(UPLOAD_BLOCKS_IN_FLIGHT);
        let cap = config.budget_bytes;
        let sketch = Arc::new(FrequencySketch::new(
            config.budget_bytes / tuning.block_bytes,
        ));
        let stage_permits = Arc::new(Semaphore::new(STAGE_BLOCKS_IN_FLIGHT as usize));
        let core = Arc::new(Core {
            config,
            tuning,
            store,
            runtime: runtime.clone(),
            inflight: Mutex::new(InFlight::default()),
            counters: Counters::default(),
            pending: AtomicU64::new(0),
            idle: Notify::new(),
            sketch,
            limits: Mutex::new(Limits {
                marks: watermarks(cap, LOW_WATERMARK_PERMILLE, 0, None, reserve),
                at: None,
                space: None,
            }),
            reserve,
            admitted: Mutex::new(0),
            reclaim: tokio::sync::Mutex::new(()),
            gates: Mutex::new(Gates::default()),
            gate_changed: Notify::new(),
            namespaces: Mutex::new(HashMap::new()),
            last_error: Mutex::new(None),
            turned_off: Notify::new(),
            upload_permits: Arc::new(Semaphore::new(UPLOAD_BLOCKS_IN_FLIGHT)),
            stage_permits,
            stage_backlog: AtomicU64::new(0),
            staged_bytes: AtomicU64::new(0),
            staging_on_disk: AtomicU64::new(0),
            staging_freed: AtomicU64::new(0),
            staging_removal: RwLock::new(()),
            next_stage: AtomicU64::new(0),
            discard_marked: AtomicBool::new(false),
            closed: CancellationToken::new(),
            _dir_lock: lock,
        });
        runtime.spawn(run_writer(Arc::clone(&core), writes_rx, uploads_rx));
        let budget_task = runtime.spawn(run_budget(Arc::downgrade(&core)));
        Ok(Arc::new(Self {
            core,
            writes,
            uploads,
            budget_task,
        }))
    }

    /// An object store that serves reads of `cacheable` paths of `inner`
    /// through this cache and passes everything else to `inner`.
    ///
    /// `namespace` identifies the backend `inner` reads in every block key,
    /// so two backends never share entries; it is also how
    /// [`NodeCache::evict_unreferenced`] finds `inner`'s objects. Derive it
    /// from everything that decides which bytes a path names: the scheme, the
    /// endpoint, the bucket or container, and the prefix. Two stores with the
    /// same URL on different endpoints need different namespaces. Never put credentials in it: it is written to
    /// disk in every entry.
    #[must_use]
    pub fn wrap(
        self: &Arc<Self>,
        namespace: &str,
        inner: Arc<dyn ObjectStore>,
        cacheable: Cacheable,
    ) -> Arc<dyn ObjectStore> {
        let ns = self.core.namespace(namespace);
        Arc::new(CachedObjectStore::new(
            Arc::clone(self),
            ns,
            inner,
            cacheable,
        ))
    }

    /// Counters and current contents.
    #[must_use]
    pub fn stats(&self) -> NodeCacheStats {
        let c = &self.core.counters;
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let store = &self.core.store;
        let store_counters = store.counters();
        let marks = self.core.limits.lock().marks;
        NodeCacheStats {
            accesses: load(&c.accesses),
            hits: load(&c.hits),
            fetched_bytes_query: load(&c.fetched_query),
            written_through_bytes: load(&c.written_through),
            fill_bytes: load(&c.fill_bytes),
            read_fill_bytes: load(&c.read_fill_bytes),
            evicted_bytes_size: load(&c.evicted_size),
            evicted_bytes_unreferenced: load(&c.evicted_unreferenced),
            evicted_bytes_corrupt: store_counters.corrupt_bytes,
            read_errors: load(&c.read_errors) + store_counters.corrupt_reads,
            fill_errors: load(&c.fill_errors),
            evict_errors: load(&c.evict_errors),
            bypass_reads: load(&c.bypass_reads),
            dropped_bytes_queue_full: load(&c.dropped_queue_full),
            dropped_bytes_no_room: load(&c.dropped_no_room),
            dropped_bytes_changed: load(&c.dropped_changed),
            shared_wait_timeouts: load(&c.shared_wait_timeouts),
            lookup_timeouts: load(&c.lookup_timeouts),
            quarantined_slabs: store_counters.quarantined_slabs,
            slabs_at_open: store_counters.slabs_at_open,
            unindexed_slabs: store_counters.unindexed_slabs,
            used_bytes: store
                .disk_bytes()
                .saturating_add(self.core.staged_bytes.load(Ordering::Acquire)),
            capacity_bytes: marks.high,
            low_watermark_bytes: marks.low,
            resident_bytes: store.resident_bytes(),
            entries: store.len(),
        }
    }

    /// The message of the most recent cache error counted in
    /// [`NodeCacheStats`]'s errors (an entry that did not verify is counted
    /// without one), or `None` when there was none.
    #[must_use]
    pub fn last_error(&self) -> Option<String> {
        self.core.last_error.lock().clone()
    }

    /// The namespaces the cache turned itself off for because an eviction
    /// could not be made durable, each with the error's message. They stay
    /// off until the cache is opened again.
    #[must_use]
    pub fn disabled(&self) -> Vec<(String, String)> {
        self.core
            .namespaces
            .lock()
            .values()
            .filter_map(|ns| {
                let cause = ns.disabled.get()?;
                Some((ns.name.to_string(), cause.clone()))
            })
            .collect()
    }

    /// Completes when a namespace has turned off since the last call
    /// completed (or since the cache opened), so a single watcher reports
    /// each [`NodeCache::disabled`] change promptly.
    pub async fn turned_off(&self) {
        self.core.turned_off.notified().await;
    }

    /// The size of the blocks the cache reads and stores; a read of any byte
    /// of a block fetches the whole block.
    #[must_use]
    pub fn block_bytes(&self) -> u64 {
        self.core.tuning.block_bytes
    }

    /// The space of the cache's volume as the cache last read it, which its
    /// current capacity was computed from; `None` until a read succeeded.
    #[must_use]
    pub fn volume_space(&self) -> Option<Space> {
        self.core.limits.lock().space
    }

    /// Returns once no entry write is queued or running, and no dropped
    /// upload's staging file is still being removed.
    pub async fn wait_idle(&self) {
        let core = &self.core;
        wait_until(&core.idle, || {
            (core.pending.load(Ordering::SeqCst) == 0).then_some(())
        })
        .await;
    }

    /// Closes the cache cleanly: skips entry writes still queued, waits for
    /// those running, then seals the slab being written and writes its index,
    /// so the next open reads indexes only and does not rescan it. Reads keep
    /// working afterwards, without filling the cache. Dropping the cache
    /// without closing it leaves the slab being written to be rescanned at the
    /// next open.
    ///
    /// # Errors
    ///
    /// An I/O error writing an index; the slab is then rescanned at the next
    /// open.
    pub async fn close(&self) -> Result<()> {
        self.core.closed.cancel();
        self.wait_idle().await;
        self.core.store.close().await
    }

    /// Removes the cached objects under `prefix` (the empty path for the
    /// whole namespace) of the store wrapped under `namespace` for which
    /// `keep` returns false, and returns the block bytes removed. Meant to be
    /// called on every refresh of the metastore's head, with `keep` answering
    /// from the current snapshot and any retention the caller keeps for older
    /// snapshots: the cache keeps no retention of its own.
    ///
    /// Considered are the objects with resident blocks and those with reads
    /// in progress. Paths held for a change through the wrapper, or whose
    /// upload is still being admitted, are left alone: an upload is not in
    /// the caller's snapshot until it commits, and a later call removes it if
    /// it is still not kept. Removal waits for entry writes of an object already
    /// running, is durable, and a fill of the object that started before it
    /// is dropped instead of written. Removed blocks' disk space is reclaimed
    /// with their slabs. An error making the removal durable turns the cache
    /// off for the namespace and is counted in [`NodeCacheStats::evict_errors`];
    /// it is not returned.
    pub async fn evict_unreferenced(
        &self,
        namespace: &str,
        prefix: &Path,
        keep: impl Fn(&Path) -> bool,
    ) -> u64 {
        let core = &self.core;
        // Created if missing: blocks from before a restart belong to a
        // namespace no call may have named yet.
        let ns = core.namespace(namespace);
        let mut paths: HashSet<Arc<str>> = core
            .store
            .paths_under(namespace, prefix.as_ref())
            .into_iter()
            .collect();
        if let Some(gates) = core.gates.lock().stores.get(namespace) {
            for (path, gate) in gates {
                if gate.changing > 0 || gate.admitting > 0 {
                    paths.remove(path);
                } else {
                    paths.insert(Arc::clone(path));
                }
            }
        }
        // A path that does not parse cannot be asked about, so it is kept.
        let due: Vec<Arc<str>> = paths
            .into_iter()
            .filter(|p| {
                Path::parse(&**p).is_ok_and(|path| path.prefix_matches(prefix) && !keep(&path))
            })
            .collect();
        // Files under read here did not change: their reads finish from the
        // store.
        let hold = Hold::new(core, &ns, HoldKind::Reclaim);
        hold.evict(due).await.unwrap_or(0)
    }

    /// A hold on paths of `ns` for a change of them through the wrapper,
    /// empty until [`Hold::evict`] adds them.
    pub(crate) fn hold(&self, ns: &Arc<Namespace>) -> Hold {
        Hold::new(&self.core, ns, HoldKind::Change)
    }

    /// Evicts `path` of `ns` durably: the store holds another version of the
    /// object, or none. Its size and blocks are forgotten. A failed
    /// eviction is counted, recorded and turns the cache off for the
    /// namespace.
    pub(crate) async fn forget(&self, ns: &Arc<Namespace>, path: &Path) {
        let hold = self.hold(ns);
        let _evicted = hold.evict(vec![Arc::from(path.as_ref())]).await;
    }

    pub(crate) fn count_bypass(&self) {
        add(&self.core.counters.bypass_reads, 1);
    }

    /// Counts all `size` bytes of an upload the cache did not keep.
    pub(crate) fn count_dropped_upload(&self, reason: DroppedReason, size: u64) {
        self.core.count_dropped(reason, size);
    }

    /// The store write completes first; only then are the bytes admitted.
    ///
    /// Called after a successful upload of `location` (`size` bytes) under
    /// `hold`: records the size and `put`'s e-tag and version, and queues
    /// `bytes` (`None` to admit no bytes) as the object's blocks, through the
    /// same budget admission, fencing and entry writes as fetched blocks.
    /// Admits nothing when another change of the path overlapped the upload,
    /// and no bytes when a put's payload finds no room in the backlog. In the
    /// background, each block waits for an upload permit, is claimed, then is
    /// copied out of a put's payload or, once every staging write of a
    /// multipart upload landed, read back off the async executor, and queued.
    pub(crate) fn admit_upload(
        &self,
        hold: &Hold,
        location: &Path,
        size: u64,
        put: &PutResult,
        bytes: Option<UploadBytes>,
    ) {
        let core = &self.core;
        let b = core.tuning.block_bytes;
        let blocks = size.div_ceil(b);
        let source = match bytes.filter(|_| size > 0) {
            None => None,
            Some(UploadBytes::Staged(staging)) => Some(UploadSource::Staged(staging)),
            Some(UploadBytes::Payload(payload)) => {
                if let Some(backlog) = core.reserve_backlog(size) {
                    Some(UploadSource::Payload(PayloadBlocks {
                        payload,
                        piece: 0,
                        piece_start: 0,
                        _backlog: backlog,
                    }))
                } else {
                    core.count_dropped(DroppedReason::QueueFull, size);
                    None
                }
            }
        };
        let object = object_key(&hold.ns, location, b);
        let ahead = if source.is_some() {
            blocks.min(UPLOAD_CLAIM_AHEAD)
        } else {
            0
        };
        let keys: Vec<BlockKey> = (0..ahead).map(|i| object.block(i)).collect();
        let Some((ticket, lead)) = hold.convert_for_upload(location, &keys) else {
            if source.is_some() {
                core.count_dropped(DroppedReason::Changed, size);
            }
            return;
        };
        let Some(source) = source else {
            return;
        };
        let mut lead = lead.into_iter().peekable();
        let window = keys
            .into_iter()
            .enumerate()
            .map(|(j, key)| (key, lead.next_if(|(at, _)| *at == j).map(|(_, slot)| slot)))
            .collect();
        let task = AdmitUpload {
            core: Arc::clone(core),
            uploads: self.uploads.clone(),
            object,
            window,
            ticket,
            size,
            meta: Arc::new(StoredMeta {
                e_tag: put.e_tag.clone(),
                last_modified: None,
                version: put.version.clone(),
                size: Some(size),
            }),
            source,
            _pending: Pending::new(core),
        };
        drop(core.runtime.spawn(task.run()));
    }

    /// Where a multipart upload's parts are staged until it completes. The
    /// file is created by the first part's background write, so neither the
    /// upload nor its parts wait on the cache's disk.
    pub(crate) fn begin_staging(&self) -> Arc<Staging> {
        Arc::new(Staging {
            core: Arc::clone(&self.core),
            path: self.core.config.dir.join(STAGING_DIR).join(format!(
                "{}.part",
                self.core.next_stage.fetch_add(1, Ordering::Relaxed)
            )),
            file: tokio::sync::OnceCell::new(),
            writing: AtomicUsize::new(0),
            state: AtomicU8::new(STAGING_ACTIVE),
            reserved: AtomicU64::new(0),
            admitted: AtomicU64::new(0),
            written: Notify::new(),
        })
    }

    /// The size and metadata of an object with resident blocks: what lets a
    /// restarted cache serve an object without asking the store.
    pub(crate) fn resident_info(&self, store: &str, path: &Path) -> Option<ObjectInfo> {
        self.core
            .store
            .object_info(store, path.as_ref(), self.core.tuning.block_bytes)
    }

    /// The key of object `path` in `ns`.
    pub(crate) fn object_key(&self, ns: &Namespace, path: &Path) -> ObjectKey {
        object_key(ns, path, self.core.tuning.block_bytes)
    }

    /// Merges `meta` into the metadata of `object`'s resident blocks (see
    /// [`BlockStore::note_meta`]) while `stamp` is current, checked under the
    /// gates lock, so metadata of a version a change through the wrapper
    /// replaced never reaches the next version's blocks. With no block of the
    /// object resident yet (the read was served blocks still being written),
    /// the first of them to land takes it, if no eviction came between.
    pub(crate) fn note_meta(&self, stamp: &ReadStamp, object: &ObjectKey, meta: &StoredMeta) {
        let t = &stamp.0;
        let mut gates = self.core.gates.lock();
        let current = gates
            .get_mut(&t.ns.name, &t.path)
            .is_some_and(|g| g.generation == t.generation && g.held == 0)
            && !t.ns.is_disabled();
        if !current {
            return;
        }
        let store = &self.core.store;
        if store
            .object_info(&object.store, &object.path, object.block_size)
            .is_some()
        {
            store.note_meta(object, meta);
        } else if let Some(gate) = gates.get_mut(&t.ns.name, &t.path) {
            // The blocks the read was served are still being written.
            gate.noted = Some((t.generation, meta.clone()));
        }
    }

    fn max_blocks_per_get(&self) -> usize {
        to_usize((self.core.tuning.max_get_bytes / self.core.tuning.block_bytes).max(1))
    }

    /// The bytes of `range` (non-empty) of `ctx`'s object, as one `Bytes` per
    /// block touched, in order. With the object's size known, `range` lies
    /// within the object. With it not known, no block is looked up (see
    /// [`NodeCache::probe_blocks`]), `range` may end past the object and the
    /// parts returned end with it, and the size learned is in the returned
    /// version.
    ///
    /// Boxed so callers inside `async_trait` methods see a `Send` future at a
    /// concrete lifetime (the streams of borrowing closures inside defeat the
    /// compiler's higher-ranked `Send` inference otherwise).
    pub(crate) fn read<'a>(
        &'a self,
        ctx: &'a ReadCtx<'a>,
        range: Range<u64>,
        stamp: &'a ReadStamp,
    ) -> BoxFuture<'a, Result<Served, ReadError>> {
        self.read_blocks(ctx, range, &stamp.0).boxed()
    }

    /// A stamp for a read of `path` in `ns`, taken before any lookup, so a
    /// change of the path that starts after it fences the read's writes and
    /// sets [`NodeCache::is_changed`].
    pub(crate) fn stamp(&self, ns: &Arc<Namespace>, path: &Path) -> ReadStamp {
        ReadStamp(self.core.enter(ns, path.as_ref()))
    }

    /// True while the stamped path was neither changed through the wrapper
    /// nor evicted or held since the stamp was taken, and the namespace is
    /// on: the read may still look its blocks up and fill them.
    pub(crate) fn is_current(&self, stamp: &ReadStamp) -> bool {
        let t = &stamp.0;
        let mut gates = self.core.gates.lock();
        gates
            .get_mut(&t.ns.name, &t.path)
            .is_some_and(|g| g.generation == t.generation && g.held == 0)
            && !t.ns.is_disabled()
    }

    /// True once a change of the stamped path through the wrapper started
    /// since the stamp was taken (or one was in progress then): bytes read
    /// under the stamp may be of two versions.
    pub(crate) fn is_changed(&self, stamp: &ReadStamp) -> bool {
        let t = &stamp.0;
        let mut gates = self.core.gates.lock();
        gates
            .get_mut(&t.ns.name, &t.path)
            .is_none_or(|g| g.changes != t.changes || g.changing > 0)
    }

    /// The bytes of `range` (non-empty, within the object, at most one GET)
    /// of `ctx`'s object, read from the store with one GET pinned to
    /// `ctx.pin` and nothing admitted, counted as a bypass.
    pub(crate) async fn read_uncached(
        &self,
        ctx: &ReadCtx<'_>,
        range: Range<u64>,
    ) -> Result<Served, ReadError> {
        self.count_bypass();
        let (bytes, meta) = get_pinned(ctx.inner, ctx.path, range, ctx.pin).await?;
        let mut version = ctx.pin.clone();
        narrow(&mut version, &meta)?;
        Ok(Served {
            parts: vec![bytes],
            fetched_meta: Some(Arc::new(meta)),
            version,
        })
    }

    /// The most bytes one chunk of a streamed read covers: the blocks of one
    /// GET. A read keeps at most `gets_in_flight` chunks ahead of its caller.
    pub(crate) fn chunk_bytes(&self) -> u64 {
        let t = &self.core.tuning;
        (t.max_get_bytes / t.block_bytes)
            .max(1)
            .saturating_mul(t.block_bytes)
    }

    /// Chunks a streamed read keeps in flight ahead of its caller.
    pub(crate) fn gets_in_flight(&self) -> usize {
        self.core.tuning.gets_in_flight
    }

    async fn read_blocks(
        &self,
        ctx: &ReadCtx<'_>,
        range: Range<u64>,
        ticket: &Arc<Ticket>,
    ) -> Result<Served, ReadError> {
        let Some(size) = ctx.size else {
            return self.probe_blocks(ctx, range, ticket).await;
        };
        let b = self.core.tuning.block_bytes;
        let first = range.start / b;
        let last = (range.end - 1) / b;
        let keys: Vec<BlockKey> = (first..=last).map(|i| ctx.object.block(i)).collect();
        add(&self.core.counters.accesses, keys.len() as u64);

        // Claim every block before looking it up. A block leaves the in-flight
        // map only after its entry write finished, so a read that claims a
        // block either waits on the fetch in progress or finds the entry on
        // disk: never a second fetch.
        let (leading, waiting) = self.core.claim(&keys, true, ticket.generation);
        let mut blocks: Vec<Option<Bytes>> = vec![None; keys.len()];
        let part_of = |j: usize| {
            let block = block_span(b, size, first + j as u64);
            range.start.max(block.start) - block.start..range.end.min(block.end) - block.start
        };
        // A fetched block is a slice of its GET's buffer (up to 8 MiB): a small
        // part is copied so a caller keeping it holds no more than a small hit
        // would. A resident hit is read as its part already.
        let part = |j: usize, block: &Bytes| {
            let p = part_of(j);
            let (from, to) = (to_usize(p.start), to_usize(p.end));
            if to - from <= SMALL_PART_BYTES {
                Bytes::copy_from_slice(&block[from..to])
            } else {
                block.slice(from..to)
            }
        };
        // Reads waiting on a block this read finds resident read their own
        // parts. Blocks the lookup did not answer may be resident: they are
        // read from the store without writing them again, and dropping their
        // claims sends waiters there too.
        let mut found = Vec::new();
        let (mut hit, to_fetch, mut unresolved) = self
            .lookup_into(
                size,
                &keys,
                &part_of,
                leading,
                &mut blocks,
                |slot: SlotGuard| {
                    slot.resident();
                    found.push(slot);
                },
            )
            .await;
        release_slots(&self.core, found);

        let (fetched, shared) = futures::join!(
            self.fill(ctx, &keys, to_fetch, ticket),
            self.core.await_shared(waiting)
        );
        let (fetched, metas) = fetched?;
        // Every block the read returns is of the version it is pinned to, or,
        // unpinned, of the version its first source reported. Each source
        // narrows `version` the same way: this read's GETs, blocks another
        // read fetched, direct GETs and the resident blocks.
        let mut version = ctx.pin.clone();
        for meta in &metas {
            narrow(&mut version, meta)?;
        }
        let mut fetched_meta = metas.into_iter().next();
        for (j, bytes) in fetched {
            blocks[j] = Some(part(j, &bytes));
        }
        let mut resident = Vec::new();
        for (j, got) in shared {
            match got {
                Shared::Bytes(bytes, meta) => {
                    narrow(&mut version, &meta)?;
                    hit += 1;
                    blocks[j] = Some(part(j, &bytes));
                    fetched_meta.get_or_insert(meta);
                }
                Shared::Resident => resident.push((j, ())),
                Shared::Missing => unresolved.push(j),
            }
        }
        let (resident_hits, missed, timed_out) = self
            .lookup_into(size, &keys, &part_of, resident, &mut blocks, |()| {})
            .await;
        hit += resident_hits;
        unresolved.extend(missed.into_iter().map(|(j, ())| j));
        unresolved.extend(timed_out);
        add(&self.core.counters.hits, hit);
        if !unresolved.is_empty() {
            let (direct, metas) = self.fetch_direct(ctx, first, &unresolved).await?;
            for meta in &metas {
                narrow(&mut version, meta)?;
            }
            for (j, bytes) in direct {
                blocks[j] = Some(part(j, &bytes));
            }
            fetched_meta = fetched_meta.or_else(|| metas.into_iter().next());
        }
        self.check_resident(ctx, &mut version)?;

        let parts = blocks
            .into_iter()
            .enumerate()
            .map(|(j, blk)| {
                // Every position was filled above or the read returned an error.
                blk.ok_or_else(|| {
                    ReadError::Store(object_store::Error::Generic {
                        store: "NodeCache",
                        source: format!(
                            "block {} of '{}' was not read",
                            first + j as u64,
                            ctx.path
                        )
                        .into(),
                    })
                })
            })
            .collect::<Result<Vec<Bytes>, ReadError>>()?;
        Ok(Served {
            parts,
            fetched_meta,
            version,
        })
    }

    /// The object's resident blocks are all of the version their stored
    /// metadata names (the block store refuses another version): one that is
    /// not this read's version means the object changed.
    fn check_resident(&self, ctx: &ReadCtx<'_>, version: &mut Pin) -> Result<(), ReadError> {
        if !version.is_empty()
            && let Some(info) = self.resident_info(&ctx.ns.name, ctx.path)
        {
            narrow(version, &info.meta)?;
        }
        Ok(())
    }

    /// [`NodeCache::read_blocks`] of an object whose size is not known: its
    /// resident blocks are never served, so none is looked up. Blocks other
    /// reads are fetching are awaited first, since they name the size; the
    /// rest are fetched, those past the end left out once the size is known,
    /// with GETs whose end may lie past the object (the store clamps it), and
    /// the first answer names the size. `range` may end past the object: the
    /// parts cover what of it lies within. A range that starts at or past
    /// the end is an error, so the read goes to the store.
    async fn probe_blocks(
        &self,
        ctx: &ReadCtx<'_>,
        range: Range<u64>,
        ticket: &Arc<Ticket>,
    ) -> Result<Served, ReadError> {
        let b = self.core.tuning.block_bytes;
        let first = range.start / b;
        let last = (range.end - 1) / b;
        let keys: Vec<BlockKey> = (first..=last).map(|i| ctx.object.block(i)).collect();
        // Counted, and recorded in the sketch, once the blocks within the
        // object are known.
        let (leading, waiting) = self.core.claim(&keys, false, ticket.generation);
        let mut full: Vec<Option<Bytes>> = vec![None; keys.len()];
        let mut version = ctx.pin.clone();
        let mut hit = 0;
        let mut unresolved = Vec::new();
        let mut shared_meta = None;
        for (j, got) in self.core.await_shared(waiting).await {
            match got {
                Shared::Bytes(bytes, meta) => {
                    narrow(&mut version, &meta)?;
                    hit += 1;
                    full[j] = Some(bytes);
                    shared_meta.get_or_insert(meta);
                }
                Shared::Resident | Shared::Missing => unresolved.push(j),
            }
        }
        let within = |j: usize, size: Option<u64>| {
            size.is_none_or(|size| (first + j as u64).saturating_mul(b) < size)
        };
        let (lead, past): (Led, Led) = leading
            .into_iter()
            .partition(|(j, _)| within(*j, version.size));
        release_slots(&self.core, past.into_iter().map(|(_, slot)| slot).collect());
        let pin = version.clone();
        let fill_ctx = ReadCtx {
            size: pin.size,
            pin: &pin,
            ..*ctx
        };
        let (fetched, metas) = self.fill(&fill_ctx, &keys, lead, ticket).await?;
        for meta in &metas {
            narrow(&mut version, meta)?;
        }
        let mut fetched_meta = metas.into_iter().next().or(shared_meta);
        for (j, bytes) in fetched {
            full[j] = Some(bytes);
        }
        unresolved.retain(|j| within(*j, version.size));
        if !unresolved.is_empty() {
            let pin = version.clone();
            let direct_ctx = ReadCtx {
                size: pin.size,
                pin: &pin,
                ..*ctx
            };
            let (direct, metas) = self.fetch_direct(&direct_ctx, first, &unresolved).await?;
            for meta in &metas {
                narrow(&mut version, meta)?;
            }
            for (j, bytes) in direct {
                full[j] = Some(bytes);
            }
            fetched_meta = fetched_meta.or_else(|| metas.into_iter().next());
        }
        let Some(size) = version.size else {
            return Err(past_the_end(ctx.path));
        };
        if range.start >= size {
            return Err(past_the_end(ctx.path));
        }
        let end = range.end.min(size);
        let count = to_usize((end - 1) / b - first + 1);
        self.core.record_reads(
            &keys[..count]
                .iter()
                .map(BlockKey::digest)
                .collect::<Vec<_>>(),
        );
        add(&self.core.counters.accesses, count as u64);
        add(&self.core.counters.hits, hit);
        let mut parts = Vec::with_capacity(count);
        for (j, block) in full.into_iter().take(count).enumerate() {
            let span = block_span(b, size, first + j as u64);
            let Some(block) = block.filter(|got| got.len() as u64 == span.end - span.start) else {
                return Err(ReadError::Changed);
            };
            let p = range.start.max(span.start) - span.start..end.min(span.end) - span.start;
            let (from, to) = (to_usize(p.start), to_usize(p.end));
            parts.push(if to - from <= SMALL_PART_BYTES {
                Bytes::copy_from_slice(&block[from..to])
            } else {
                block.slice(from..to)
            });
        }
        self.check_resident(ctx, &mut version)?;
        Ok(Served {
            parts,
            fetched_meta,
            version,
        })
    }

    /// Looks up part `part_of(j)` of the block at each position `j` of `items`
    /// among the resident blocks, places each hit in `blocks` and calls
    /// `on_hit` with its item. Returns the number of hits, the items whose
    /// block is not resident, and the positions of the items whose lookup the
    /// block store did not answer in time (every item then; their items are
    /// dropped).
    async fn lookup_into<T>(
        &self,
        size: u64,
        keys: &[BlockKey],
        part_of: &(impl Fn(usize) -> Range<u64> + Sync),
        items: Vec<(usize, T)>,
        blocks: &mut [Option<Bytes>],
        mut on_hit: impl FnMut(T),
    ) -> (u64, Vec<(usize, T)>, Vec<usize>) {
        let reads: Vec<(BlockKey, Range<u64>)> = items
            .iter()
            .map(|(j, _)| (keys[*j].clone(), part_of(*j)))
            .collect();
        let Some(found) = self.core.lookup_parts(size, &reads).await else {
            return (0, Vec::new(), items.into_iter().map(|(j, _)| j).collect());
        };
        let mut hits = 0;
        let mut missed = Vec::new();
        for ((j, item), found) in items.into_iter().zip(found) {
            match found {
                Some(bytes) => {
                    on_hit(item);
                    hits += 1;
                    blocks[j] = Some(bytes);
                }
                None => missed.push((j, item)),
            }
        }
        (hits, missed, Vec::new())
    }

    /// Fetches the blocks this read leads, fills waiting readers and queues
    /// the entry writes.
    async fn fill(
        &self,
        ctx: &ReadCtx<'_>,
        keys: &[BlockKey],
        lead: Vec<(usize, SlotGuard)>,
        ticket: &Arc<Ticket>,
    ) -> Result<Fetched, ReadError> {
        if lead.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        // `lead` is in position order, so runs of adjacent positions are
        // runs of adjacent blocks.
        let parts = runs(
            lead.into_iter().map(|(j, g)| (j, keys[j].clone(), g)),
            self.max_blocks_per_get(),
            |a, b| a.0 + 1 == b.0,
        );
        let shared = Arc::new(FillShared {
            core: Arc::clone(&self.core),
            writes: self.writes.clone(),
            inner: Arc::clone(ctx.inner),
            path: ctx.path.clone(),
            ticket: Arc::clone(ticket),
            pin: ctx.pin.clone(),
        });
        // Dropped with this read. A part whose read is gone (the query was
        // cancelled) keeps fetching for one more shared wait, as long as any
        // read already waiting on it waits, and then gives its blocks up.
        let (_reader, reader_alive) = watch::channel(());
        let filled: Vec<(Positioned, Arc<StoredMeta>)> = stream::iter(parts)
            .map(|part| {
                let task = FillPart {
                    shared: Arc::clone(&shared),
                    part,
                    reader: reader_alive.clone(),
                };
                async move {
                    tokio::spawn(task.run())
                        .await
                        .unwrap_or_else(|e| Err(ReadError::Store(join_error(&e))))
                }
            })
            .buffered(self.core.tuning.gets_in_flight)
            .try_collect()
            .await?;
        Ok(by_get(filled))
    }

    /// Reads blocks from the store without the cache: blocks whose shared
    /// fetch timed out or failed.
    async fn fetch_direct(
        &self,
        ctx: &ReadCtx<'_>,
        first: u64,
        positions: &[usize],
    ) -> Result<Fetched, ReadError> {
        let b = self.core.tuning.block_bytes;
        let fetched: Vec<(Positioned, Arc<StoredMeta>)> = stream::iter(runs(
            positions.iter().copied(),
            self.max_blocks_per_get(),
            |a, b| a + 1 == *b,
        ))
        .map(|run| async move {
            let (Some(&lo), Some(&hi)) = (run.first(), run.last()) else {
                return Ok((Vec::new(), Arc::new(StoredMeta::NONE)));
            };
            let blocks = first + lo as u64..first + hi as u64 + 1;
            let (bytes, meta) = fetch_blocks(ctx.inner, ctx.path, b, blocks, ctx.pin).await?;
            Ok::<_, ReadError>((run.into_iter().zip(bytes).collect(), Arc::new(meta)))
        })
        .buffered(self.core.tuning.gets_in_flight)
        .try_collect()
        .await?;
        Ok(by_get(fetched))
    }
}

/// What every GET part of one read's fill shares.
struct FillShared {
    core: Arc<Core>,
    writes: mpsc::Sender<WriteJob>,
    inner: Arc<dyn ObjectStore>,
    path: Path,
    ticket: Arc<Ticket>,
    pin: Pin,
}

/// One ranged GET of consecutive blocks this read leads; runs as its own task.
struct FillPart {
    shared: Arc<FillShared>,
    part: Vec<(usize, BlockKey, SlotGuard)>,
    /// Closed when the read that started this part is dropped.
    reader: watch::Receiver<()>,
}

impl FillPart {
    async fn run(self) -> Result<(Positioned, Arc<StoredMeta>), ReadError> {
        let FillPart {
            shared,
            part,
            mut reader,
        } = self;
        let FillShared {
            core,
            writes,
            inner,
            path,
            ticket,
            pin,
        } = &*shared;
        let (Some(lo), Some(hi)) = (part.first(), part.last()) else {
            return Ok((Vec::new(), Arc::new(StoredMeta::NONE)));
        };
        let blocks = lo.1.index()..hi.1.index() + 1;
        let fetch = fetch_blocks(inner, path, core.tuning.block_bytes, blocks, pin);
        // Every read waiting on these blocks when their reader went away gives
        // up within one shared wait, so a GET that never completes holds the
        // blocks no longer than that. Dropping the guards fails the slots, and
        // later readers lead a fetch of their own.
        let abandoned = async {
            while reader.changed().await.is_ok() {}
            tokio::time::sleep(core.tuning.shared_fetch_wait).await;
        };
        let (bytes, meta) = match future::select(std::pin::pin!(fetch), std::pin::pin!(abandoned))
            .await
        {
            Either::Left((fetched, _)) => fetched?,
            Either::Right(((), _)) => {
                return Err(ReadError::Store(object_store::Error::Generic {
                    store: "NodeCache",
                    source: format!("the read of '{path}' that started this fetch was cancelled")
                        .into(),
                }));
            }
        };
        add(
            &core.counters.fetched_query,
            bytes.iter().map(|b| b.len() as u64).sum(),
        );
        let meta = Arc::new(meta);
        let mut out = Vec::with_capacity(bytes.len());
        for ((j, key, slot), block) in part.into_iter().zip(bytes) {
            slot.ready(block.clone(), &meta);
            let job = WriteJob {
                key,
                bytes: block.clone(),
                meta: Arc::clone(&meta),
                ticket: Arc::clone(ticket),
                cause: WriteCause::Fetch,
                _slot: slot,
                _pending: Pending::new(core),
            };
            // Never waits for room: a fill that does not fit the queue is
            // dropped (counted), so a slow cache disk never slows a read. Its
            // slot goes with the job, so the next read fetches the block again.
            // A closed queue means the cache was dropped: nothing to count.
            if let Err(mpsc::error::TrySendError::Full(_)) = writes.try_send(job) {
                core.count_dropped(DroppedReason::QueueFull, block.len() as u64);
            }
            out.push((j, block));
        }
        Ok((out, meta))
    }
}

impl Core {
    fn is_closed(&self) -> bool {
        self.closed.is_cancelled()
    }

    /// Counts `bytes` the cache did not keep for `reason`.
    fn count_dropped(&self, reason: DroppedReason, bytes: u64) {
        let counter = match reason {
            DroppedReason::QueueFull => &self.counters.dropped_queue_full,
            DroppedReason::NoRoom => &self.counters.dropped_no_room,
            DroppedReason::Changed => &self.counters.dropped_changed,
        };
        add(counter, bytes);
    }

    /// The namespace's state, created if this is its first use.
    fn namespace(&self, name: &str) -> Arc<Namespace> {
        let mut namespaces = self.namespaces.lock();
        if let Some(ns) = namespaces.get(name) {
            return Arc::clone(ns);
        }
        let name: Arc<str> = Arc::from(name);
        let ns = Arc::new(Namespace::new(Arc::clone(&name)));
        namespaces.insert(name, Arc::clone(&ns));
        ns
    }

    /// Counts a cache error of `op` and records its message as the last one.
    fn record_error(&self, op: ErrorOp, message: String) {
        self.record_errors(op, 1, message);
    }

    /// Counts `n` cache errors of `op` (at least one) and records `message`,
    /// which covers them all, as the last one.
    fn record_errors(&self, op: ErrorOp, n: usize, message: String) {
        add(self.error_counter(op), n.max(1) as u64);
        *self.last_error.lock() = Some(message);
    }

    fn error_counter(&self, op: ErrorOp) -> &AtomicU64 {
        match op {
            ErrorOp::Read => &self.counters.read_errors,
            ErrorOp::Fill => &self.counters.fill_errors,
            ErrorOp::Evict => &self.counters.evict_errors,
        }
    }

    /// The requested parts of resident blocks, `None` for each part not
    /// read. Every part a store error left unread counts as one read error.
    /// `None` when the block store did not answer within the lookup deadline
    /// (a stalled disk, including the wait for a free read slot): the read
    /// goes to the object store instead of waiting on the disk, and each
    /// block the index listed counts as a lookup timeout, not an error.
    async fn lookup_parts(
        &self,
        size: u64,
        reads: &[(BlockKey, Range<u64>)],
    ) -> Option<Vec<Option<Bytes>>> {
        if reads.is_empty() {
            return Some(Vec::new());
        }
        let wait = self.tuning.lookup_deadline;
        let located = AtomicUsize::new(0);
        let Ok(parts) =
            tokio::time::timeout(wait, self.store.get_parts(size, reads, &located)).await
        else {
            add(
                &self.counters.lookup_timeouts,
                located.load(Ordering::Relaxed) as u64,
            );
            return None;
        };
        for failed in parts.errors {
            self.record_errors(ErrorOp::Read, failed.parts, failed.error.to_string());
        }
        if parts.found.len() == reads.len() {
            return Some(parts.found);
        }
        self.record_errors(
            ErrorOp::Read,
            reads.len(),
            format!(
                "A cache part read returned {} results for {} blocks",
                parts.found.len(),
                reads.len()
            ),
        );
        Some(vec![None; reads.len()])
    }

    /// Bytes of `len` accepted into the write-through backlog, or `None`
    /// when it has no room for them.
    fn reserve_backlog(self: &Arc<Self>, len: u64) -> Option<Backlog> {
        let limit = self.tuning.stage_backlog_bytes;
        self.stage_backlog
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(len).filter(|total| *total <= limit)
            })
            .ok()?;
        Some(Backlog {
            core: Arc::clone(self),
            bytes: len,
        })
    }

    /// Claims block `key` of an upload admission of `generation`, or `None`
    /// when a read already leads its fetch or it is resident (a read fetched
    /// and wrote it): that read's bytes are the uploaded ones.
    fn claim_upload(self: &Arc<Self>, key: &BlockKey, generation: u64) -> Option<SlotGuard> {
        let (lead, _) = self.claim(std::slice::from_ref(key), false, generation);
        let (_, slot) = lead.into_iter().next()?;
        if self.store.contains(key) {
            slot.resident();
            return None;
        }
        Some(slot)
    }

    /// Counts a query's read of each block in the frequency sketch. When a
    /// read completes the sketch's sample period, its halving is spawned on a
    /// blocking thread: it walks every counter.
    fn record_reads(&self, digests: &[Digest]) {
        let mut due = false;
        for d in digests {
            due |= self.sketch.record(d);
        }
        if due {
            let sketch = Arc::clone(&self.sketch);
            drop(self.runtime.spawn_blocking(move || sketch.halve()));
        }
    }

    /// Claims the blocks for a caller holding a ticket of eviction
    /// `generation`, counting a read of each in the frequency sketch when
    /// `record`: returns those this caller leads and those it waits on.
    fn claim(
        self: &Arc<Self>,
        keys: &[BlockKey],
        record: bool,
        generation: u64,
    ) -> (Led, Vec<Waiter>) {
        let digests: Vec<Digest> = keys.iter().map(BlockKey::digest).collect();
        if record {
            self.record_reads(&digests);
        }
        let mut lead = Vec::new();
        let mut wait = Vec::new();
        let mut inflight = self.inflight.lock();
        for (j, digest) in digests.into_iter().enumerate() {
            let key = (digest, generation);
            if let Some((_, rx)) = inflight.map.get(&key) {
                wait.push((j, rx.clone()));
                continue;
            }
            let (tx, rx) = watch::channel(Slot::Pending);
            inflight.next_id += 1;
            let id = inflight.next_id;
            inflight.map.insert(key, (id, rx));
            lead.push((
                j,
                SlotGuard {
                    core: Arc::clone(self),
                    key,
                    id,
                    tx,
                    listed: true,
                },
            ));
        }
        (lead, wait)
    }

    /// A ticket on the object's gate, created if no read of it is in progress.
    fn enter(self: &Arc<Self>, ns: &Arc<Namespace>, path: &str) -> Arc<Ticket> {
        let mut gates = self.gates.lock();
        let paths = gates.stores.entry(Arc::clone(&ns.name)).or_default();
        let path: Arc<str> = match paths.get_key_value(path) {
            Some((k, _)) => Arc::clone(k),
            None => Arc::from(path),
        };
        let gate = paths.entry(Arc::clone(&path)).or_default();
        gate.tickets += 1;
        let (generation, changes) = (gate.generation, gate.changes);
        Arc::new(Ticket {
            core: Arc::clone(self),
            ns: Arc::clone(ns),
            path,
            generation,
            changes,
            upload: false,
        })
    }

    /// Starts an entry write under `ticket`, or `None` when the object was
    /// evicted since the ticket was taken, is held for a change, or its
    /// namespace is off.
    fn begin_put<'a>(&self, ticket: &'a Ticket) -> Option<PutGuard<'a>> {
        let mut gates = self.gates.lock();
        let gate = gates.get_mut(&ticket.ns.name, &ticket.path)?;
        if gate.generation != ticket.generation || gate.held > 0 || ticket.ns.is_disabled() {
            return None;
        }
        gate.putting += 1;
        Some(PutGuard { ticket })
    }

    /// Writes one entry under `ticket`. `false` when it was dropped: the
    /// object was evicted since the ticket was taken, is held for a change or
    /// its namespace is off, or the block store holds another version of it
    /// (the first version written stays until the object is evicted, and a
    /// read that finds the other one evicts it).
    async fn put_entry(
        &self,
        ticket: &Ticket,
        key: &BlockKey,
        bytes: Bytes,
        meta: &StoredMeta,
    ) -> Result<bool> {
        let Some(_putting) = self.begin_put(ticket) else {
            return Ok(false);
        };
        match self.store.put(key, bytes, meta).await {
            Ok(()) => {
                let mut gates = self.gates.lock();
                if let Some(gate) = gates.get_mut(&ticket.ns.name, &ticket.path)
                    && let Some((generation, noted)) = gate.noted.take()
                    && generation == ticket.generation
                    && generation == gate.generation
                {
                    self.store.note_meta(key.object(), &noted);
                }
                Ok(true)
            }
            Err(crate::Error::OtherVersion { .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Releases `n` holds of `kind` of the object, advancing its generation
    /// so fills of reads that started while it was held stay dropped, and,
    /// for a change, its change count, so those reads end.
    fn unhold(&self, store: &str, path: &str, n: u64, kind: HoldKind) {
        let mut gates = self.gates.lock();
        if let Some(gate) = gates.get_mut(store, path) {
            gate.held = gate.held.saturating_sub(n);
            gate.generation += 1;
            if kind == HoldKind::Change {
                gate.changing = gate.changing.saturating_sub(n);
                gate.changes += 1;
            }
        }
        gates.prune(store, path);
    }

    /// Removes every resident block of `paths` of `ns`, durably. Returns the
    /// block bytes removed. A removal that is not durable turns the cache off for the
    /// namespace: its blocks could be listed again after a restart.
    async fn remove_paths(&self, ns: &Namespace, paths: &[Arc<str>]) -> Result<u64> {
        let objects = self.store.object_keys(&ns.name, paths);
        match self.store.remove_objects(&objects).await {
            Ok(bytes) => {
                add(&self.counters.evicted_unreferenced, bytes);
                Ok(bytes)
            }
            Err(e) => {
                self.disable(ns, &e);
                // Survives a restart, which forgets the namespace is off.
                if let Err(source) = self.mark_for_discard(&e).await {
                    self.record_error(ErrorOp::Evict, format!(
                        "Failed to record in {} that the node cache must be discarded when it next opens, so after a restart it may list blocks of objects it could not evict. Check that the cache directory's disk is writable: {source}",
                        self.config.dir.display()
                    ));
                }
                Err(e)
            }
        }
    }

    /// Makes the discard marker durable, once per process.
    async fn mark_for_discard(&self, cause: &crate::Error) -> std::io::Result<()> {
        if self.discard_marked.load(Ordering::SeqCst) {
            return Ok(());
        }
        let dir = self.config.dir.clone();
        let reason = cause.to_string();
        let written = tokio::task::spawn_blocking(move || write_discard_marker(&dir, &reason))
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e)));
        if written.is_ok() {
            self.discard_marked.store(true, Ordering::SeqCst);
        }
        written
    }

    /// Turns the cache off for `ns` after an eviction could not be made
    /// durable: reads go to the store, fills in progress are dropped (every
    /// check of a read or write in progress also checks the namespace).
    fn disable(&self, ns: &Namespace, cause: &crate::Error) {
        if ns.disabled.set(cause.to_string()).is_ok() {
            self.turned_off.notify_one();
        }
        self.record_error(ErrorOp::Evict, format!(
            "Failed to evict objects of namespace '{}' from the node cache, so the cache is off for that namespace until it is opened again: {cause}",
            ns.name
        ));
    }

    /// Waits until no entry write of any of the objects at `paths` is
    /// running.
    async fn until_no_puts(&self, store: &str, mut paths: Vec<Arc<str>>) {
        if paths.is_empty() {
            return;
        }
        wait_until(&self.gate_changed, || {
            let mut gates = self.gates.lock();
            paths.retain(|path| gates.get_mut(store, path).is_some_and(|g| g.putting > 0));
            paths.is_empty().then_some(())
        })
        .await;
    }

    /// Waits, until one shared deadline, for blocks other reads are fetching.
    /// [`Shared::Missing`] for a block whose fetch failed or did not finish
    /// in time.
    async fn await_shared(&self, wait: Vec<Waiter>) -> Vec<(usize, Shared)> {
        if wait.is_empty() {
            return Vec::new();
        }
        let deadline = Instant::now() + self.tuning.shared_fetch_wait;
        let results = futures::future::join_all(wait.into_iter().map(|(j, mut rx)| async move {
            match tokio::time::timeout_at(deadline, rx.wait_for(|s| !matches!(s, Slot::Pending)))
                .await
            {
                Ok(Ok(slot)) => match &*slot {
                    Slot::Ready(bytes, meta) => {
                        (j, Shared::Bytes(bytes.clone(), Arc::clone(meta)), false)
                    }
                    Slot::Resident => (j, Shared::Resident, false),
                    Slot::Pending | Slot::Failed => (j, Shared::Missing, false),
                },
                // The leader went away without a result.
                Ok(Err(_)) => (j, Shared::Missing, false),
                Err(_) => (j, Shared::Missing, true),
            }
        }))
        .await;
        let timeouts = results
            .iter()
            .filter(|(_, _, timed_out)| *timed_out)
            .count();
        add(&self.counters.shared_wait_timeouts, timeouts as u64);
        results
            .into_iter()
            .map(|(j, shared, _)| (j, shared))
            .collect()
    }

    /// Writes one entry, reclaiming space first when the budget needs it. A
    /// write whose object was evicted since its read started is dropped.
    async fn write(self: &Arc<Self>, job: WriteJob) {
        if self.is_closed() {
            return;
        }
        let WriteJob {
            key,
            bytes,
            meta,
            ticket,
            cause,
            _slot: slot,
            _pending: pending,
        } = job;
        // Declared in this order so the claim is released before the write
        // stops counting as running: once `wait_idle` returns, no block of a
        // finished or dropped write is still offered from the in-flight map.
        let _pending = pending;
        let _slot = slot;
        // Dropped before the write stops counting as running, so a staging
        // file this write held last is being removed under its own count.
        let cause = cause;
        let len = bytes.len() as u64;
        let staged = match &cause {
            WriteCause::Upload {
                staged: Some(staging),
                ..
            } => Some((staging, staging.take_reserved(len))),
            _ => None,
        };
        let replaces = staged.map_or(0, |(_, bytes)| bytes);
        let Some(admitted) = self.make_room(entry_len(len), replaces).await else {
            if let Some((staging, bytes)) = staged {
                staging.reserved.fetch_add(bytes, Ordering::AcqRel);
            }
            self.count_dropped(DroppedReason::NoRoom, len);
            return;
        };
        if let Some((staging, bytes)) = staged {
            staging.admitted.fetch_add(bytes, Ordering::AcqRel);
        }
        let put = self.put_entry(&ticket, &key, bytes, &meta).await;
        // The store counts the entry as settled from the moment `put` returns;
        // the admission ends here too, so the entry is counted twice for as
        // short a time as possible.
        drop(admitted);
        match put {
            Ok(true) => {
                add(&self.counters.fill_bytes, len);
                if matches!(cause, WriteCause::Upload { .. }) {
                    add(&self.counters.written_through, len);
                } else {
                    add(&self.counters.read_fill_bytes, len);
                }
            }
            Ok(false) => self.count_dropped(DroppedReason::Changed, len),
            Err(e) => self.record_error(ErrorOp::Fill, e.to_string()),
        }
    }

    /// The watermarks, computed again from the volume's space when the last
    /// computation is older than the check interval (or always, with
    /// `force`). A volume that cannot be read keeps the watermarks last
    /// measured, or, before any measurement, holds the cache at its current
    /// size: it never assumes the whole budget is free. The failure is
    /// counted as a fill error.
    async fn watermarks(self: &Arc<Self>, force: bool) -> Watermarks {
        {
            let limits = self.limits.lock();
            if !force
                && limits
                    .at
                    .is_some_and(|at| at.elapsed() < self.tuning.budget_check_interval)
            {
                return limits.marks;
            }
        }
        // The capacity adds the cache's own use to the volume's free space,
        // so the use must be no more than it was at the volume read, or bytes
        // freed during the read are counted twice. Writes during the read only
        // make the use counted smaller; frees are counted by `freed_bytes`,
        // which never decreases, so the use before the read less what was
        // freed during it is at most the use at the read. A read during
        // which bytes were freed is made again, a bounded number of times,
        // to keep that bound tight. The use is read on the blocking thread
        // right before the volume, so writes landing while the read waits for
        // a thread are not counted as another writer's.
        let mut attempt = 1;
        let (space, own) = loop {
            let core = Arc::clone(self);
            let read = tokio::task::spawn_blocking(move || {
                let _removal = core.staging_removal.read();
                let freed = core.freed_bytes();
                let before = core.volume_use();
                let space = core.config.volume.space(&core.config.dir);
                let freed_during = core.freed_bytes().saturating_sub(freed);
                (space, before, freed_during)
            })
            .await;
            let (space, before, freed_during) = match read {
                Ok(read) => read,
                Err(e) => (Err(std::io::Error::other(e)), self.volume_use(), 0),
            };
            if freed_during == 0 || space.is_err() || attempt >= VOLUME_READ_ATTEMPTS {
                break (space, before.saturating_sub(freed_during));
            }
            attempt += 1;
        };
        let space = match space {
            Ok(space) => space,
            Err(e) => {
                self.record_error(
                    ErrorOp::Fill,
                    format!(
                        "failed to read the free space of the volume holding {}, so the cache does not grow until it can: {e}",
                        self.config.dir.display()
                    ),
                );
                let mut limits = self.limits.lock();
                if limits.space.is_none() {
                    limits.marks = Watermarks {
                        high: own,
                        low: own,
                    };
                }
                limits.at = Some(Instant::now());
                return limits.marks;
            }
        };
        let marks = watermarks(
            self.config.budget_bytes,
            LOW_WATERMARK_PERMILLE,
            own,
            Some(space),
            self.reserve,
        );
        *self.limits.lock() = Limits {
            marks,
            at: Some(Instant::now()),
            space: Some(space),
        };
        marks
    }

    fn disk_bytes(&self) -> u64 {
        self.store
            .disk_bytes()
            .saturating_add(self.staged_bytes.load(Ordering::SeqCst))
    }

    /// [`Self::disk_bytes`] without the bytes whose files are being removed,
    /// which [`Self::freed_bytes`] already counts, and with the staging files'
    /// bytes already admitted as entries, which stay on disk until the file
    /// is removed: the use a volume read is set against. Read in that order,
    /// so it is never larger than the use.
    fn volume_use(&self) -> u64 {
        let freeing = self.store.counters().freeing_bytes;
        self.disk_bytes()
            .saturating_add(self.staging_on_disk.load(Ordering::SeqCst))
            .saturating_sub(freeing)
    }

    /// Disk use counting staged uploads and entry writes admitted but not
    /// finished, each once: every put the cache makes was admitted first, so
    /// a running put is counted in `admitted` and its pending bytes are not
    /// counted again.
    fn committed_with(&self, admitted: u64) -> u64 {
        self.store
            .disk_bytes()
            .saturating_sub(self.store.pending_bytes())
            .saturating_add(admitted)
            .saturating_add(self.staged_bytes.load(Ordering::Acquire))
    }

    fn committed_bytes(&self) -> u64 {
        let admitted = *self.admitted.lock();
        self.committed_with(admitted)
    }

    /// Reserves `bytes` of the cache's capacity for a multipart staging file,
    /// reclaiming entries first as an entry write would. False when they do
    /// not fit even then.
    async fn reserve_staging(self: &Arc<Self>, bytes: u64) -> bool {
        let Some(room) = self.make_room(bytes, 0).await else {
            return false;
        };
        // Counted as staged before the admission ends, so the bytes are never
        // missing from the committed use.
        self.staged_bytes.fetch_add(bytes, Ordering::SeqCst);
        drop(room);
        true
    }

    /// Gives back `bytes` reserved for staging and `admitted` bytes of its
    /// file admission moved to entries; called just before the file is
    /// removed, or when it was never created.
    fn release_staging(&self, bytes: u64, admitted: u64) {
        self.staged_bytes.fetch_sub(bytes, Ordering::SeqCst);
        self.staging_on_disk.fetch_sub(admitted, Ordering::SeqCst);
        self.staging_freed
            .fetch_add(bytes.saturating_add(admitted), Ordering::SeqCst);
    }

    /// Bytes of [`Core::disk_bytes`] given back since the open; never
    /// decreases. Counted before the bytes leave the disk, so a volume read
    /// that sees them free also sees them counted here.
    fn freed_bytes(&self) -> u64 {
        self.staging_freed
            .load(Ordering::SeqCst)
            .saturating_add(self.store.counters().freed_bytes)
    }

    /// Admits an entry of `entry_bytes` if it keeps committed disk use within
    /// `limit`. The check and the admission are one step, so concurrent
    /// writes cannot together overshoot. The entry takes the place of
    /// `replaces` staged bytes, which stop counting as staged in that step,
    /// so the bytes are counted once throughout; they count in
    /// [`Self::volume_use`] until their staging file is removed.
    fn admit(self: &Arc<Self>, entry_bytes: u64, limit: u64, replaces: u64) -> Option<Admitted> {
        let mut admitted = self.admitted.lock();
        if self.committed_with(*admitted) + entry_bytes > limit.saturating_add(replaces) {
            return None;
        }
        *admitted += entry_bytes;
        if replaces > 0 {
            self.staged_bytes.fetch_sub(replaces, Ordering::SeqCst);
            self.staging_on_disk.fetch_add(replaces, Ordering::SeqCst);
        }
        Some(Admitted {
            core: Arc::clone(self),
            bytes: entry_bytes,
        })
    }

    /// Reclaims while `over()` holds, or until nothing more can be
    /// reclaimed, and returns the bytes freed on disk. The caller holds
    /// `reclaim`.
    async fn reclaim_while(&self, over: impl Fn(&Self) -> bool + Send + Sync) -> u64 {
        let sketch = Arc::clone(&self.sketch);
        let heat: BlockHeat = Arc::new(move |d: &Digest| sketch.estimate(d));
        let reclaimed = self.store.reclaim(heat, &|| over(self)).await;
        add(&self.counters.evicted_size, reclaimed.evicted_bytes);
        if let Some(e) = reclaimed.error {
            self.record_error(ErrorOp::Evict, e.to_string());
        }
        reclaimed.freed
    }

    /// Admits an entry of `entry_bytes`: if it would take the cache over its
    /// high watermark, reclaims down to the low one first. `None` when it
    /// still does not fit. The admission is held until the entry's write is
    /// done. The entry takes the place of `replaces` staged bytes (see
    /// [`Self::admit`]).
    async fn make_room(self: &Arc<Self>, entry_bytes: u64, replaces: u64) -> Option<Admitted> {
        let marks = self.watermarks(false).await;
        if let Some(room) = self.admit(entry_bytes, marks.high, replaces) {
            return Some(room);
        }
        let _one = self.reclaim.lock().await;
        if let Some(room) = self.admit(entry_bytes, marks.high, replaces) {
            return Some(room);
        }
        let grows_by = entry_bytes.saturating_sub(replaces);
        if self.committed_bytes() + grows_by > marks.high {
            let low = marks.low.saturating_sub(grows_by);
            self.reclaim_while(|c| c.committed_bytes() > low).await;
        }
        // Reclaiming and admitting are separate steps, so the room made can be
        // gone by the admission: another write admitted without this lock as
        // the room appeared, or an entry counted twice for the moment between
        // its `put` returning and its admission ending. Reclaim on until the
        // admission (which checks and takes the room in one step) succeeds or
        // nothing more can be reclaimed.
        loop {
            if let Some(room) = self.admit(entry_bytes, marks.high, replaces) {
                return Some(room);
            }
            let fits = |c: &Self| c.committed_bytes() + grows_by <= marks.high;
            if self.reclaim_while(|c| !fits(c)).await == 0 {
                return self.admit(entry_bytes, marks.high, replaces);
            }
        }
    }

    /// The periodic check: reads the volume again and, if the cache is over
    /// the high watermark (another writer filled the volume), reclaims to the
    /// low one.
    async fn enforce_budget(self: &Arc<Self>) {
        let marks = self.watermarks(true).await;
        if self.committed_bytes() > marks.high {
            let _one = self.reclaim.lock().await;
            self.reclaim_while(|c| c.committed_bytes() > marks.low)
                .await;
        }
    }
}

/// The next entry write, a read's fill first, then an upload's block; `None`
/// once both lanes are closed.
async fn next_job(
    writes: &mut mpsc::Receiver<WriteJob>,
    uploads: &mut mpsc::Receiver<WriteJob>,
    uploads_first: bool,
) -> Option<WriteJob> {
    future::poll_fn(|cx| {
        let mut open = false;
        let lanes = if uploads_first {
            [&mut *uploads, &mut *writes]
        } else {
            [&mut *writes, &mut *uploads]
        };
        for rx in lanes {
            match rx.poll_recv(cx) {
                Poll::Ready(Some(job)) => return Poll::Ready(Some(job)),
                Poll::Ready(None) => {}
                Poll::Pending => open = true,
            }
        }
        if open {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    })
    .await
}

/// Runs queued entry writes, `concurrent_writes` at a time, until the cache
/// is dropped. A write slot is taken first, then the next job; the two lanes
/// take turns being asked first, so neither starves the other.
async fn run_writer(
    core: Arc<Core>,
    mut writes: mpsc::Receiver<WriteJob>,
    mut uploads: mpsc::Receiver<WriteJob>,
) {
    let permits = Arc::new(Semaphore::new(core.tuning.concurrent_writes));
    let mut uploads_first = false;
    loop {
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break;
        };
        let Some(job) = next_job(&mut writes, &mut uploads, uploads_first).await else {
            break;
        };
        uploads_first = !uploads_first;
        let core = Arc::clone(&core);
        tokio::spawn(async move {
            core.write(job).await;
            drop(permit);
        });
    }
}

/// Checks the budget against the volume every `budget_check_interval` until
/// the cache is dropped.
async fn run_budget(core: Weak<Core>) {
    let Some(interval) = core.upgrade().map(|c| c.tuning.budget_check_interval) else {
        return;
    };
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let Some(core) = core.upgrade() else {
            return;
        };
        core.enforce_budget().await;
    }
}

/// The background half of [`NodeCache::admit_upload`]: for each block in
/// turn, takes its bytes from the put's payload or the staged parts, hands
/// them to the reads waiting on its slot, claims the block
/// [`UPLOAD_CLAIM_AHEAD`] further on, waits for an upload permit, and queues
/// the entry write. Only that window of blocks is claimed, so a read of a
/// later block fetches it from the store at once rather than wait for
/// admission to reach it, and what admission holds does not grow with the
/// object.
struct AdmitUpload {
    core: Arc<Core>,
    uploads: mpsc::Sender<WriteJob>,
    object: ObjectKey,
    /// The keys and claims of the next blocks, in order; no claim for a
    /// block a read fetches or already wrote.
    window: VecDeque<(BlockKey, Option<SlotGuard>)>,
    ticket: Arc<Ticket>,
    /// The object's size.
    size: u64,
    meta: Arc<StoredMeta>,
    source: UploadSource,
    _pending: Pending,
}

/// The bytes of a completed upload, for write-through.
pub(crate) enum UploadBytes {
    /// A put's payload (refcounted, not copied).
    Payload(PutPayload),
    /// A multipart upload's parts, staged on disk.
    Staged(Arc<Staging>),
}

/// Where an upload admission takes its blocks from.
enum UploadSource {
    Payload(PayloadBlocks),
    Staged(Arc<Staging>),
}

const STAGING_ACTIVE: u8 = 0;
const STAGING_ERROR: u8 = 1;
const STAGING_QUEUE_FULL: u8 = 2;
const STAGING_NO_ROOM: u8 = 3;

#[derive(Debug, Clone, Copy)]
enum StagingFailure {
    QueueFull,
    NoRoom,
    Error,
}

/// A put's payload, its blocks copied out in order, so the payload is
/// released once the last one is taken rather than when the last entry
/// write finishes. Holds its share of the write-through backlog.
struct PayloadBlocks {
    payload: PutPayload,
    /// The piece of the payload the next copy starts in, and its offset.
    piece: usize,
    piece_start: u64,
    _backlog: Backlog,
}

impl PayloadBlocks {
    /// A copy of the `len` bytes at `offset`, at or past the previous copy's
    /// start; `None` when the payload is shorter.
    fn copy(&mut self, offset: u64, len: usize) -> Option<Bytes> {
        let pieces = self.payload.as_ref();
        let mut out = BytesMut::with_capacity(len);
        let mut at = offset;
        while out.len() < len {
            let piece = pieces.get(self.piece)?;
            let end = self.piece_start + piece.len() as u64;
            if at >= end {
                self.piece += 1;
                self.piece_start = end;
                continue;
            }
            let from = to_usize(at - self.piece_start);
            let take = (len - out.len()).min(piece.len() - from);
            out.extend_from_slice(&piece[from..from + take]);
            at += take as u64;
        }
        Some(out.freeze())
    }
}

impl UploadSource {
    async fn block(&mut self, offset: u64, len: usize) -> Option<Bytes> {
        match self {
            Self::Payload(payload) => payload.copy(offset, len),
            Self::Staged(staging) => staging.read(offset, len).await,
        }
    }
}

/// A multipart upload's parts, written at their offsets in the background as
/// each part's upload runs, until they are admitted. Reads look up final keys
/// only, so staged bytes are never served. The file is created by the first
/// write and removed when the last reference is dropped: on admission, abort,
/// failure or a dropped upload.
pub(crate) struct Staging {
    core: Arc<Core>,
    path: PathBuf,
    /// Created on a blocking thread by the first write that needs it.
    file: tokio::sync::OnceCell<Arc<std::fs::File>>,
    /// Writes started and not yet finished.
    writing: AtomicUsize,
    /// Active, or why the upload admits no bytes: a dropped-byte reason or a
    /// staging I/O error.
    state: AtomicU8,
    /// Bytes this upload has reserved from the cache capacity.
    reserved: AtomicU64,
    /// Bytes of `reserved` admission moved to entries
    /// ([`Core::staging_on_disk`]), still in the file.
    admitted: AtomicU64,
    written: Notify,
}

impl fmt::Debug for Staging {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Staging")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl Staging {
    /// Starts writing `payload` at `offset` in the background; the caller
    /// never waits. The bytes are written in chunks of a few blocks, each
    /// waiting for staging permits while the disk is busy. When the staging
    /// backlog has no room for `payload` (the disk is behind the store), a
    /// chunk does not fit in the cache's capacity, or the file's create or a
    /// write fails (counted as a fill error), the upload admits no bytes and
    /// its staging file is removed.
    pub(crate) fn start_write(self: &Arc<Self>, offset: u64, payload: PutPayload) {
        if self.is_abandoned() {
            return;
        }
        let Some(backlog) = self.core.reserve_backlog(payload.content_length() as u64) else {
            self.abandon(StagingFailure::QueueFull);
            return;
        };
        self.writing.fetch_add(1, Ordering::AcqRel);
        let staging = Arc::clone(self);
        drop(self.core.runtime.spawn(async move {
            let written = staging.write_chunks(offset, payload).await;
            drop(backlog);
            if let Err(failure) = written {
                staging.abandon(failure);
            }
            if staging.writing.fetch_sub(1, Ordering::AcqRel) == 1 {
                staging.written.notify_waiters();
            }
        }));
    }

    /// Takes up to `bytes` of the capacity this upload reserved, for an
    /// entry admitted in their place; returns the bytes taken.
    fn take_reserved(&self, bytes: u64) -> u64 {
        self.reserved
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_sub(bytes))
            })
            .map_or(0, |held| held.min(bytes))
    }

    /// True once the upload's caching was given up.
    pub(crate) fn is_abandoned(&self) -> bool {
        self.state.load(Ordering::Acquire) != STAGING_ACTIVE
    }

    /// Why the upload's bytes were dropped, or `None` when staging is active
    /// or failed with a fill error.
    pub(crate) fn dropped_reason(&self) -> Option<DroppedReason> {
        match self.state.load(Ordering::Acquire) {
            STAGING_QUEUE_FULL => Some(DroppedReason::QueueFull),
            STAGING_NO_ROOM => Some(DroppedReason::NoRoom),
            _ => None,
        }
    }

    /// Gives up write-through for the upload, then removes its staging file
    /// after every write already using it has stopped.
    fn abandon(self: &Arc<Self>, failure: StagingFailure) {
        let state = match failure {
            StagingFailure::QueueFull => STAGING_QUEUE_FULL,
            StagingFailure::NoRoom => STAGING_NO_ROOM,
            StagingFailure::Error => STAGING_ERROR,
        };
        if self
            .state
            .compare_exchange(STAGING_ACTIVE, state, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let staging = Arc::clone(self);
        drop(self.core.runtime.spawn(async move {
            let _finished = staging.finished().await;
            let path = staging.path.clone();
            let file = staging.file.get().map(Arc::clone);
            let core = Arc::clone(&staging.core);
            let reserved = staging.reserved.swap(0, Ordering::AcqRel);
            let admitted = staging.admitted.swap(0, Ordering::AcqRel);
            drop(
                tokio::task::spawn_blocking(move || {
                    let _removal = core.staging_removal.write();
                    // Released before the bytes are freed (see
                    // `Core::freed_bytes`), so a removed staging file always
                    // means its capacity is back.
                    core.release_staging(reserved, admitted);
                    // The upload keeps the file open until it ends; truncating
                    // frees its blocks now, as the released capacity assumes.
                    if let Some(file) = file {
                        let _ = file.set_len(0);
                    }
                    let _ = std::fs::remove_file(path);
                })
                .await,
            );
        }));
    }

    /// The staging file, created by the first caller; `None` (counted as a
    /// fill error) when it cannot be created or the upload was abandoned.
    async fn file(&self) -> Option<Arc<std::fs::File>> {
        let created = self
            .file
            .get_or_try_init(|| async {
                if self.is_abandoned() {
                    return Err(None);
                }
                let dir = self.core.config.dir.join(STAGING_DIR);
                let path = self.path.clone();
                self.run_staged(StagingOp::Create, move || create_staging(&dir, &path))
                    .await
                    .map(Arc::new)
                    .map_err(Some)
            })
            .await;
        match created {
            Ok(file) => Some(Arc::clone(file)),
            Err(failed) => {
                if let Some(failed) = failed {
                    self.core.record_error(ErrorOp::Fill, failed);
                }
                None
            }
        }
    }

    /// Writes `payload` at `offset` chunk by chunk.
    async fn write_chunks(&self, offset: u64, payload: PutPayload) -> Result<(), StagingFailure> {
        let Some(file) = self.file().await else {
            return Err(StagingFailure::Error);
        };
        let b = self.core.tuning.block_bytes;
        let chunk_blocks = STAGE_CHUNK_BLOCKS;
        let chunk_len = to_usize(u64::from(chunk_blocks).saturating_mul(b)).max(1);
        let mut at = offset;
        for chunk in staging_chunks(&payload, chunk_len) {
            if self.is_abandoned() {
                return Err(StagingFailure::Error);
            }
            let len = chunk.iter().map(Bytes::len).sum::<usize>() as u64;
            // Staged bytes share the cache's capacity with its entries; an
            // upload that does not fit is not cached.
            if !self.core.reserve_staging(len).await {
                return Err(StagingFailure::NoRoom);
            }
            self.reserved.fetch_add(len, Ordering::AcqRel);
            let blocks = u32::try_from(len.div_ceil(b).max(1)).unwrap_or(chunk_blocks);
            let Ok(permit) = Arc::clone(&self.core.stage_permits)
                .acquire_many_owned(blocks.min(chunk_blocks))
                .await
            else {
                return Err(StagingFailure::Error);
            };
            let file = Arc::clone(&file);
            let written = self
                .run_staged(StagingOp::Write, move || write_staged(&file, at, &chunk))
                .await;
            drop(permit);
            if let Err(failed) = written {
                self.core.record_error(ErrorOp::Fill, failed);
                return Err(StagingFailure::Error);
            }
            at += len;
        }
        Ok(())
    }

    /// Waits for every write started; true when each one landed and none was
    /// skipped.
    async fn finished(&self) -> bool {
        wait_until(&self.written, || {
            (self.writing.load(Ordering::Acquire) == 0).then(|| !self.is_abandoned())
        })
        .await
    }

    /// The `len` staged bytes at `offset`; `None` (counted as a fill error)
    /// when they cannot be read.
    async fn read(&self, offset: u64, len: usize) -> Option<Bytes> {
        let Some(file) = self.file.get().map(Arc::clone) else {
            self.core.record_error(
                ErrorOp::Fill,
                staging_error("read", &self.path, &"it was never written"),
            );
            return None;
        };
        match self
            .run_staged(StagingOp::Read, move || read_staged(&file, offset, len))
            .await
        {
            Ok(bytes) => Some(bytes),
            Err(failed) => {
                self.core.record_error(ErrorOp::Fill, failed);
                None
            }
        }
    }

    /// Block `index` of a `size`-byte upload and the blocks right after it
    /// that `window` holds claims for, read in one blocking call, each with
    /// an upload permit taken before the read, so the blocks held in memory
    /// stay within the permits. Empty, and each block is then read on its
    /// own, when fewer than two permits are free now or the read fails (those
    /// reads count the failure).
    async fn read_claimed(
        &self,
        index: u64,
        size: u64,
        window: &VecDeque<(BlockKey, Option<SlotGuard>)>,
    ) -> VecDeque<(Bytes, OwnedSemaphorePermit)> {
        let claimed = 1 + window.iter().take_while(|(_, slot)| slot.is_some()).count();
        let run = claimed.min(self.core.upload_permits.available_permits());
        let Some(file) = self.file.get().map(Arc::clone).filter(|_| run > 1) else {
            return VecDeque::new();
        };
        let Some(mut permits) = u32::try_from(run).ok().and_then(|n| {
            Arc::clone(&self.core.upload_permits)
                .try_acquire_many_owned(n)
                .ok()
        }) else {
            return VecDeque::new();
        };
        let b = self.core.tuning.block_bytes;
        let start = index.saturating_mul(b);
        let lens: Vec<usize> = (index..index + run as u64)
            .map(|i| to_usize(b.min(size.saturating_sub(i.saturating_mul(b)))))
            .collect();
        let Ok(blocks) = self
            .run_staged(StagingOp::Read, move || {
                read_staged_run(&file, start, &lens)
            })
            .await
        else {
            return VecDeque::new();
        };
        // One permit per block; the last block takes what is left.
        let mut out = VecDeque::with_capacity(run);
        let mut blocks = blocks.into_iter();
        while out.len() + 1 < run {
            let Some(permit) = permits.split(1) else {
                break;
            };
            let Some(block) = blocks.next() else {
                break;
            };
            out.push_back((block, permit));
        }
        if let Some(block) = blocks.next() {
            out.push_back((block, permits));
        }
        out
    }

    /// Runs staging operation `op` on a blocking thread, the staging hook
    /// first; an I/O error or a failed task is returned as its message.
    async fn run_staged<T: Send + 'static>(
        &self,
        op: StagingOp,
        f: impl FnOnce() -> std::io::Result<T> + Send + 'static,
    ) -> Result<T, String> {
        let hook = self.core.tuning.staging_hook.clone();
        let action = match op {
            StagingOp::Create => "create",
            StagingOp::Write => "write",
            StagingOp::Read => "read",
        };
        match tokio::task::spawn_blocking(move || {
            hook.run(op);
            f()
        })
        .await
        {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(e)) => Err(staging_error(action, &self.path, &e)),
            Err(e) => Err(staging_error(action, &self.path, &e)),
        }
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        let reserved = self.reserved.swap(0, Ordering::AcqRel);
        let admitted = self.admitted.swap(0, Ordering::AcqRel);
        if !self.file.initialized() {
            self.core.release_staging(reserved, admitted);
            return;
        }
        let path = std::mem::take(&mut self.path);
        // Holds the cache (and its directory lock) until the file is gone, so
        // a cache reopened on the directory never has its new file removed.
        // A write still running holds the file open; it lands in the
        // unlinked file. A file left by a crash is removed at the next open.
        let core = Arc::clone(&self.core);
        // Counted as running, so `wait_idle` and `close` return only once the
        // file is gone.
        let pending = Pending::new(&self.core);
        drop(self.core.runtime.spawn_blocking(move || {
            let removal = core.staging_removal.write();
            // Released before the bytes are freed (see `Core::freed_bytes`).
            core.release_staging(reserved, admitted);
            let _ = std::fs::remove_file(path);
            drop(removal);
            drop(pending);
            drop(core);
        }));
    }
}

/// Bytes of the staging backlog one write holds, released when dropped.
struct Backlog {
    core: Arc<Core>,
    bytes: u64,
}

impl Drop for Backlog {
    fn drop(&mut self) {
        self.core
            .stage_backlog
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// `payload` cut into runs of at most `chunk_len` bytes, as slices of its
/// own buffers.
fn staging_chunks(payload: &PutPayload, chunk_len: usize) -> Vec<Vec<Bytes>> {
    let mut chunks = Vec::new();
    let mut current = Vec::new();
    let mut filled = 0;
    for piece in payload {
        let mut piece = piece.clone();
        while !piece.is_empty() {
            let take = (chunk_len - filled).min(piece.len());
            current.push(piece.split_to(take));
            filled += take;
            if filled == chunk_len {
                chunks.push(std::mem::take(&mut current));
                filled = 0;
            }
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn staging_error(action: &str, path: &std::path::Path, e: &dyn std::fmt::Display) -> String {
    format!("failed to {action} staged upload {}: {e}", path.display())
}

#[cfg(unix)]
fn create_staging(dir: &std::path::Path, path: &std::path::Path) -> std::io::Result<std::fs::File> {
    use crate::util::{owner_dir, owner_open};
    owner_dir(dir)?;
    owner_open(
        std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true),
        path,
    )
}

#[cfg(not(unix))]
fn create_staging(
    _dir: &std::path::Path,
    _path: &std::path::Path,
) -> std::io::Result<std::fs::File> {
    Err(std::io::ErrorKind::Unsupported.into())
}

#[cfg(unix)]
fn write_staged(file: &std::fs::File, offset: u64, chunks: &[Bytes]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt as _;
    let mut at = offset;
    for chunk in chunks {
        file.write_all_at(chunk, at)?;
        at += chunk.len() as u64;
    }
    Ok(())
}

#[cfg(not(unix))]
fn write_staged(_file: &std::fs::File, _offset: u64, _chunks: &[Bytes]) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

#[cfg(unix)]
fn read_staged(file: &std::fs::File, offset: u64, len: usize) -> std::io::Result<Bytes> {
    use std::os::unix::fs::FileExt as _;
    let mut buf = vec![0; len];
    file.read_exact_at(&mut buf, offset)?;
    Ok(Bytes::from(buf))
}

#[cfg(not(unix))]
fn read_staged(_file: &std::fs::File, _offset: u64, _len: usize) -> std::io::Result<Bytes> {
    Err(std::io::ErrorKind::Unsupported.into())
}

/// The staged blocks of `lens` bytes each from `offset` on, each in a buffer
/// of its own, so a block held for its entry write holds no other's bytes.
fn read_staged_run(
    file: &std::fs::File,
    offset: u64,
    lens: &[usize],
) -> std::io::Result<Vec<Bytes>> {
    let mut at = offset;
    lens.iter()
        .map(|&len| {
            let block = read_staged(file, at, len)?;
            at += len as u64;
            Ok(block)
        })
        .collect()
}

/// Writes the discard marker with `reason` and syncs it and its directory.
fn write_discard_marker(dir: &std::path::Path, reason: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(dir.join(DISCARD_MARKER))?;
    file.write_all(reason.as_bytes())?;
    file.sync_all()?;
    sync_dir(dir)
}

/// With the discard marker in `dir`, removes every entry and staged part,
/// then the marker, so the cache opens empty; a crash part-way repeats it.
fn discard_if_marked(dir: &std::path::Path) -> Result<()> {
    let marker = dir.join(DISCARD_MARKER);
    match std::fs::symlink_metadata(&marker) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(e).context(IoSnafu {
                action: "check for the discard marker",
                path: marker,
            });
        }
        Ok(_) => {}
    }
    for sub in [crate::block_store::slab::SLAB_DIR, STAGING_DIR] {
        let path = dir.join(sub);
        not_found_ok(std::fs::remove_dir_all(&path)).context(IoSnafu {
            action: "discard the entries in",
            path,
        })?;
    }
    sync_dir(dir).context(IoSnafu {
        action: "sync",
        path: dir.to_path_buf(),
    })?;
    std::fs::remove_file(&marker).context(IoSnafu {
        action: "remove the discard marker",
        path: marker,
    })?;
    sync_dir(dir).context(IoSnafu {
        action: "sync",
        path: dir.to_path_buf(),
    })
}

/// Removes the staging directory and every part in it.
fn clear_staging(dir: &std::path::Path) -> Result<()> {
    not_found_ok(std::fs::remove_dir_all(dir)).context(IoSnafu {
        action: "remove the staged uploads in",
        path: dir.to_path_buf(),
    })
}

impl AdmitUpload {
    async fn run(self) {
        let AdmitUpload {
            core,
            uploads,
            object,
            mut window,
            ticket,
            size,
            meta,
            mut source,
            _pending,
        } = self;
        let b = core.tuning.block_bytes;
        let blocks = size.div_ceil(b);
        if let UploadSource::Staged(staging) = &source
            && !staging.finished().await
        {
            if let Some(reason) = staging.dropped_reason() {
                core.count_dropped(reason, size);
            }
            return;
        }
        // Staged blocks read ahead together, each with its upload permit.
        let mut read_ahead: VecDeque<(Bytes, OwnedSemaphorePermit)> = VecDeque::new();
        for index in 0..blocks {
            let mut ready = None;
            // The window holds every block from `index` to the last claimed.
            let Some((key, slot)) = window.pop_front() else {
                break;
            };
            if let Some(slot) = slot {
                let offset = index.saturating_mul(b);
                let len = to_usize(b.min(size.saturating_sub(offset)));
                if read_ahead.is_empty()
                    && let UploadSource::Staged(staging) = &source
                {
                    read_ahead = staging.read_claimed(index, size, &window).await;
                }
                let block = match read_ahead.pop_front() {
                    Some((block, permit)) => Some((block, Some(permit))),
                    None => source.block(offset, len).await.map(|block| (block, None)),
                };
                // Dropping the slot fails it: waiting reads go to the store.
                // A staged read failure is already a fill error, not one of
                // the dropped-byte reasons.
                if let Some((block, permit)) = block {
                    slot.ready(block.clone(), &meta);
                    ready = Some((slot, block, permit));
                }
            }
            // Claimed once this block is ready, so at most the window is
            // pending at any time.
            let next = index + UPLOAD_CLAIM_AHEAD;
            if next < blocks {
                let key = object.block(next);
                let slot = core.claim_upload(&key, ticket.generation);
                window.push_back((key, slot));
            }
            let Some((slot, block, permit)) = ready else {
                continue;
            };
            // Back-pressure per block: waits for an earlier block to be
            // written rather than drop this one.
            let permit = if let Some(permit) = permit {
                permit
            } else {
                // Nothing closes this semaphore, so this never skips a block.
                let Ok(permit) = Arc::clone(&core.upload_permits).acquire_owned().await else {
                    continue;
                };
                permit
            };
            let job = WriteJob {
                key,
                bytes: block,
                meta: Arc::clone(&meta),
                ticket: Arc::clone(&ticket),
                cause: WriteCause::Upload {
                    _permit: permit,
                    staged: match &source {
                        UploadSource::Staged(staging) => Some(Arc::clone(staging)),
                        UploadSource::Payload(_) => None,
                    },
                },
                _slot: slot,
                _pending: Pending::new(&core),
            };
            // The lane holds as many jobs as there are permits, so it is never
            // full; it fails only once the cache is dropped, when there is no
            // cache left to keep the block.
            let _ = uploads.try_send(job);
        }
    }
}

fn validate(config: &NodeCacheConfig, tuning: &Tuning) -> Result<()> {
    let max_block = u64::from(u32::MAX) - HEADER_LEN as u64;
    ensure!(
        tuning.block_bytes > 0 && tuning.block_bytes <= max_block,
        InvalidConfigSnafu {
            reason: format!(
                "block size {} must be between 1 and {max_block} bytes",
                tuning.block_bytes
            ),
        }
    );
    ensure!(
        config.budget_bytes > 0,
        InvalidConfigSnafu {
            reason: "the budget must be larger than 0 bytes".to_string(),
        }
    );
    ensure!(
        tuning.max_get_bytes >= tuning.block_bytes,
        InvalidConfigSnafu {
            reason: format!(
                "the largest GET ({} bytes) must hold at least one block ({} bytes)",
                tuning.max_get_bytes, tuning.block_bytes
            ),
        }
    );
    ensure!(
        tuning.gets_in_flight > 0 && tuning.write_queue > 0 && tuning.concurrent_writes > 0,
        InvalidConfigSnafu {
            reason: "GETs in flight, the write queue and concurrent writes must each be at least 1"
                .to_string(),
        }
    );
    ensure!(
        !tuning.budget_check_interval.is_zero()
            && tuning
                .volume_reserve
                .is_none_or(|r| r.permille <= 1000 && r.refill_permille <= 1000),
        InvalidConfigSnafu {
            reason: "the budget check interval must be above zero, and the volume reserve and refill at most 1000 thousandths".to_string(),
        }
    );
    Ok(())
}

/// The slab size: a quarter of `budget`, at most 256 MiB, at least one entry
/// of `block_bytes`.
#[cfg(unix)]
fn slab_bytes(budget: u64, block_bytes: u64) -> u64 {
    let entry = entry_len(block_bytes);
    let quarter = (budget / 4).min(crate::block_store::slab::DEFAULT_SLAB_BYTES);
    let aligned = quarter - quarter % HEADER_LEN as u64;
    aligned.max(entry)
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;

    fn meta(e_tag: &str) -> StoredMeta {
        StoredMeta {
            e_tag: Some(e_tag.to_string()),
            ..StoredMeta::NONE
        }
    }

    /// An entry write of another version than the object's resident blocks,
    /// or than its entries already written, is dropped: an object's blocks
    /// and its stored metadata are always of one version.
    #[tokio::test]
    async fn entry_writes_of_another_version_are_dropped() {
        let tmp = tempfile::tempdir().expect("tempdir");
        // A fixed volume, so the capacity does not depend on the machine.
        let cache = NodeCache::open(NodeCacheConfig {
            volume: Arc::new(crate::Space {
                total: 1 << 40,
                available: 1 << 40,
            }),
            ..NodeCacheConfig::new(tmp.path(), 1 << 30)
        })
        .await
        .expect("open");
        let core = &cache.core;
        let ns = core.namespace("s3://bucket/");
        let b = core.tuning.block_bytes;

        // Resident blocks of version A.
        let resident = Path::from("t/resident.vortex");
        let object = object_key(&ns, &resident, b);
        core.store
            .put(
                &object.block(0),
                Bytes::from(vec![1u8; to_usize(b)]),
                &meta("A"),
            )
            .await
            .expect("put block 0");
        let ticket = core.enter(&ns, resident.as_ref());
        let put = |ticket: Arc<Ticket>, key: BlockKey, meta: StoredMeta| async move {
            core.put_entry(&ticket, &key, Bytes::from(vec![2u8; to_usize(b)]), &meta)
                .await
                .expect("entry write")
        };
        assert!(
            !put(Arc::clone(&ticket), object.block(1), meta("B")).await,
            "a write of version B beside resident blocks of A"
        );
        assert!(put(Arc::clone(&ticket), object.block(1), meta("A")).await);
        assert!(
            put(Arc::clone(&ticket), object.block(1), StoredMeta::NONE).await,
            "a write that names no version"
        );

        // No resident blocks: the first version written wins.
        let fresh = Path::from("t/fresh.vortex");
        let object = object_key(&ns, &fresh, b);
        let ticket = core.enter(&ns, fresh.as_ref());
        assert!(
            put(Arc::clone(&ticket), object.block(0), meta("A")).await,
            "first write"
        );
        assert!(
            !put(Arc::clone(&ticket), object.block(1), meta("B")).await,
            "a write of version B after a write of A"
        );
        assert!(put(Arc::clone(&ticket), object.block(1), meta("A")).await);
    }

    type VolumeHook = Box<dyn Fn(&Arc<Core>) + Send + Sync>;

    /// A volume of `total` bytes holding `others` bytes besides the cache,
    /// whose free space follows the cache's use at the moment it is read.
    /// The next `armed` reads run `before` and `after` around taking the free
    /// space.
    struct SharedVolume {
        total: u64,
        others: u64,
        core: std::sync::OnceLock<std::sync::Weak<Core>>,
        armed: AtomicU64,
        before: VolumeHook,
        after: VolumeHook,
        reads: AtomicU64,
    }

    impl fmt::Debug for SharedVolume {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("SharedVolume")
        }
    }

    impl VolumeSpace for SharedVolume {
        fn space(&self, _dir: &std::path::Path) -> std::io::Result<Space> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            let core = self.core.get().and_then(std::sync::Weak::upgrade);
            let armed = self
                .armed
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            if let Some(core) = core.as_ref().filter(|_| armed) {
                (self.before)(core);
            }
            let own = core.as_ref().map_or(0, |c| c.disk_bytes());
            let available = self.total - self.others - own;
            if let Some(core) = core.as_ref().filter(|_| armed) {
                (self.after)(core);
            }
            Ok(Space {
                total: self.total,
                available,
            })
        }
    }

    /// While the volume is read, the cache reclaims a slab and writes as many
    /// bytes again, so its use is the same before and after the read but was
    /// lower when the free space was taken. The capacity must be the volume's
    /// room for the cache, never that plus the bytes reclaimed, and the reads
    /// made again are bounded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capacity_comes_from_a_consistent_volume_read() {
        const MIB: u64 = 1 << 20;
        let total = 1 << 30;
        let reserved = 8 * MIB;
        let room = 40 * MIB;
        // Bytes the reclaim during the read freed; written again after it.
        let freed = Arc::new(AtomicU64::new(0));
        let refills = Arc::new(AtomicU64::new(0));
        let volume = Arc::new(SharedVolume {
            total,
            others: total - reserved - room,
            core: std::sync::OnceLock::new(),
            armed: AtomicU64::new(0),
            before: Box::new({
                let freed = Arc::clone(&freed);
                move |core| {
                    let core = Arc::clone(core);
                    let got = tokio::runtime::Handle::current().block_on(async move {
                        let _one = core.reclaim.lock().await;
                        let target = core.disk_bytes() - 1;
                        core.reclaim_while(|c| c.disk_bytes() > target).await
                    });
                    freed.store(got, Ordering::SeqCst);
                }
            }),
            after: Box::new({
                let freed = Arc::clone(&freed);
                let refills = Arc::clone(&refills);
                move |core| {
                    let core = Arc::clone(core);
                    let freed = freed.load(Ordering::SeqCst);
                    let round = refills.fetch_add(1, Ordering::SeqCst);
                    tokio::runtime::Handle::current().block_on(async move {
                        let b = core.tuning.block_bytes;
                        assert_eq!(freed % entry_len(b), 0, "whole entries reclaimed");
                        let ns = core.namespace("s3://bucket/");
                        let path = Path::from(format!("t/refill-{round}.vortex"));
                        let n = freed / entry_len(b);
                        let object = object_key(&ns, &path, b);
                        let ticket = core.enter(&ns, path.as_ref());
                        for i in 0..n {
                            let bytes = Bytes::from(vec![3u8; to_usize(b)]);
                            assert!(
                                core.put_entry(&ticket, &object.block(i), bytes, &meta("R"))
                                    .await
                                    .expect("refill write")
                            );
                        }
                    });
                }
            }),
            reads: AtomicU64::new(0),
        });
        let config = NodeCacheConfig {
            dir: tempfile::tempdir().expect("tempdir").keep(),
            budget_bytes: 64 * MIB,
            volume: Arc::clone(&volume) as Arc<dyn VolumeSpace>,
            in_container: false,
        };
        let dir = config.dir.clone();
        let tuning = Tuning {
            budget_check_interval: Duration::from_secs(3600),
            volume_reserve: Some(Reserve {
                permille: 0,
                min_bytes: reserved,
                max_bytes: reserved,
                refill_permille: 0,
            }),
            ..Tuning::default()
        };
        let cache = open_with(config, tuning).await.expect("open");
        let core = &cache.core;
        volume
            .core
            .set(Arc::downgrade(core))
            .expect("set the volume's cache");
        let ns = core.namespace("s3://bucket/");
        let b = core.tuning.block_bytes;
        let path = Path::from("t/resident.vortex");
        let object = object_key(&ns, &path, b);
        let ticket = core.enter(&ns, path.as_ref());
        for i in 0..30 {
            let bytes = Bytes::from(vec![1u8; to_usize(b)]);
            assert!(
                core.put_entry(&ticket, &object.block(i), bytes, &meta("A"))
                    .await
                    .expect("entry write")
            );
        }
        drop(ticket);

        // Only the first read overlaps a reclaim, then every read does.
        for (round, (armed, want_reads)) in [(1, 2), (u64::MAX, 3)].into_iter().enumerate() {
            let reads = volume.reads.load(Ordering::SeqCst);
            let used_before = core.disk_bytes();
            volume.armed.store(armed, Ordering::SeqCst);
            let marks = core.watermarks(true).await;
            volume.armed.store(0, Ordering::SeqCst);
            assert!(
                freed.load(Ordering::SeqCst) > 0,
                "round {round}: a slab was reclaimed"
            );
            assert_eq!(
                core.disk_bytes(),
                used_before,
                "round {round}: the use is back"
            );
            assert_eq!(
                marks.high, room,
                "round {round}: the volume's room for the cache"
            );
            assert_eq!(
                volume.reads.load(Ordering::SeqCst) - reads,
                want_reads,
                "round {round}: volume reads"
            );
        }
        drop(cache);
        let _ = std::fs::remove_dir_all(dir);
    }
}
