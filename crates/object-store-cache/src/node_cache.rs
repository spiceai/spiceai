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
//! object's size is part of its metadata. Reads look up resident blocks
//! only once the block store holds the object's size.
//! A read of an object with no blocks of known size learns the size from a
//! shared block's metadata or the first GET it sends (see [`crate::store`]):
//!
//! 1. **Every block is claimed** in the in-flight map first, under the
//!    object's eviction generation. A block a read or committed upload of
//!    the same generation holds is awaited, for at most [`SHARED_FETCH_WAIT`];
//!    a wait that times out or a claim released without bytes sends the read
//!    to the store. This includes failed fetches and uncut upload claims
//!    released at a full lane. A write job keeps its claim until it finishes.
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
//! - **Write-through caching (cache on write).** An upload through the
//!   wrapper writes its bytes as blocks while the path is held, on a lane of
//!   its own that takes turns with the read fills', so neither starves the
//!   other: a multipart upload's as its parts arrive, a put's once the store
//!   holds it. Each payload is released once its blocks are queued; bytes
//!   beyond the write-through backlog are dropped and counted. The blocks are
//!   not served until the upload completes: its hold then turns into a read's
//!   ticket in one step, with the object's size and version, and only when no
//!   other change of the path started or ended while it was held, so every
//!   later change fences the upload's blocks as it fences fetched ones. An
//!   upload that fails, is aborted or is dropped removes its blocks. A
//!   committed upload offers cut blocks until their writes finish. It claims
//!   uncut blocks while it can cut them without waiting for the lane, and
//!   releases those claims before waiting on a full lane.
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
//!   least [`VOLUME_RESERVE_MIN_BYTES`] and, unless the reserve is uncapped, at most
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

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::Poll;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::future::{self, BoxFuture, Either, FutureExt};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{GetOptions, ObjectMeta, ObjectStore, PutPayload, PutResult};
use parking_lot::Mutex;
use snafu::{ResultExt, ensure};
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::Result;
use crate::block_store::codec::{HEADER_LEN, entry_len};
use crate::block_store::{
    BlockHeat, BlockKey, BlockStore, Digest, ObjectInfo, ObjectKey, StoredMeta, Stream,
};
use crate::error::{InvalidConfigSnafu, IoSnafu, NoRuntimeSnafu};
use crate::frequency::FrequencySketch;
use crate::store::{Cacheable, CachedObjectStore};
use crate::util::{not_found_ok, sync_dir, to_usize};
use crate::volume::{Reserve, Space, Statvfs, VolumeSpace, Watermarks, watermarks};

/// Size of the blocks objects are cached in.
const BLOCK_BYTES: u64 = 1 << 20;
/// How long a read waits on a block another read is fetching, or a committed
/// upload has yet to cut from its queue, before reading the store itself.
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
/// Blocks one ranged GET of [`MAX_GET_BYTES`] holds.
const BLOCKS_PER_GET: usize = (MAX_GET_BYTES / BLOCK_BYTES) as usize;
/// Entry writes queued behind the read path: twice the blocks one read
/// fetches at once ([`GETS_IN_FLIGHT`] GETs of [`BLOCKS_PER_GET`]), so a
/// cold read's burst fits whole, with room for the next while the disk writes
/// it; a shorter queue drops part of every cold scan's own fills.
///
/// A queued block is a slice of its GET's buffer and keeps all of it alive.
/// A GET's blocks are queued all or none, next to each other, and written in
/// queue order, so the buffers the queue and the writers hold are the queued
/// blocks' own bytes, the one buffer the write order is partway through, and
/// one buffer per running write: at most `WRITE_QUEUE` × [`BLOCK_BYTES`] +
/// ([`CONCURRENT_WRITES`] + 1) × [`MAX_GET_BYTES`], 296 MiB.
const WRITE_QUEUE: usize = 2 * GETS_IN_FLIGHT * BLOCKS_PER_GET;
/// Entry writes running at once.
const CONCURRENT_WRITES: usize = 4;
/// How often the volume's free space is read again.
const BUDGET_CHECK_INTERVAL: Duration = Duration::from_secs(5);
/// Free space, in thousandths of the volume's total, the cache leaves to
/// other writers.
const VOLUME_RESERVE_PERMILLE: u64 = 150;
/// The least free space the cache leaves to other writers.
const VOLUME_RESERVE_MIN_BYTES: u64 = 4 << 30;
/// The most free space the cache leaves to other writers, unless the
/// caller says the volume may be a node disk shared with other pods (a
/// container runtime). Kubernetes evicts under disk pressure, so the share
/// has no maximum there.
const VOLUME_RESERVE_MAX_BYTES: u64 = 64 << 30;
/// Free space, in thousandths of the volume's total, a cache pushed under the
/// reserve gives back on top of it.
const VOLUME_REFILL_PERMILLE: u64 = 50;
/// The low watermark, in thousandths of the budget.
const LOW_WATERMARK_PERMILLE: u64 = 900;

/// Volume reads one watermark computation makes at most while the cache frees
/// bytes during them; the last one is used with the bound it allows.
const VOLUME_READ_ATTEMPTS: u32 = 3;
/// Blocks of uploads queued for their entry writes: an upload's feeding task
/// waits for room, so a cache disk slower than the store holds back the
/// upload's payloads, up to the write-through backlog, not its blocks.
const UPLOAD_BLOCKS_IN_FLIGHT: usize = 64;
/// Uploaded bytes held for write-through and not yet copied into blocks,
/// across the cache. While a payload uploads its bytes are held by the
/// upload anyway; past this the cache's disk is behind the store, and a
/// payload that would exceed it is not cached rather than hold more memory.
const WRITE_THROUGH_BACKLOG_BYTES: u64 = 256 << 20;
/// The blocks' folder in the cache directory: the directory is the warm tier's
/// root, which holds the lock for the whole tier and one folder per component.
pub const BLOCKS_DIR: &str = "blocks";
/// Written in the blocks' folder, and synced, before a change goes ahead whose
/// eviction could not be made durable; the next open discards the cache's
/// entries while it is there, so entries that should have been removed are
/// never served again.
const DISCARD_MARKER: &str = "DISCARD";

/// Where the cache lives and how much it may hold.
#[derive(Debug, Clone)]
pub struct NodeCacheConfig {
    /// The warm tier's root: the cache keeps its lock here and its files under
    /// `blocks/`; created if missing, readable by its owner only.
    pub dir: PathBuf,
    /// Bytes on disk the cache may use at most, entry headers and space not
    /// yet reclaimed included. Less when the volume is short of free space.
    pub budget_bytes: u64,
    /// Where the free space of the volume holding `dir` is read from.
    pub volume: Arc<dyn VolumeSpace>,
    /// The volume may be a node disk shared with other pods (the caller
    /// found a container runtime): the free space the cache leaves on it has
    /// no maximum ([`volume_floor_bytes`]).
    pub in_container: bool,
    /// The size in bytes of each new slab file of both write streams, a
    /// multiple of 4 KiB from one entry up to an eighth of `budget_bytes`;
    /// `None`: [`slab_bytes`] of the budget. Files already on disk keep their
    /// size.
    pub file_bytes: Option<u64>,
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
            file_bytes: None,
        }
    }
}

/// The free space a cache leaves to other writers on a volume of
/// `volume_total` bytes: 15 % of it, at least 4 GiB and, unless `in_container`,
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
    pub write_through_backlog_bytes: u64,
    pub budget_check_interval: Duration,
    /// `None`: the free space [`volume_floor_bytes`] names for the config.
    pub volume_reserve: Option<Reserve>,
    /// Write streams with an active slab of their own: 2 (uploads and fills
    /// apart), or 1 (every write shares one slab), for comparisons.
    #[cfg(any(test, feature = "test-util"))]
    pub streams: usize,
    /// The upload stream's slab size, and the only stream's with one stream;
    /// `None`: [`slab_bytes`] of the budget.
    #[cfg(any(test, feature = "test-util"))]
    pub slab_bytes: Option<u64>,
    /// The fill stream's slab size; `None`: as the upload stream's.
    #[cfg(any(test, feature = "test-util"))]
    pub fill_slab_bytes: Option<u64>,
    /// Uploads through the wrapper are copied into the cache.
    #[cfg(feature = "test-util")]
    pub write_through: bool,
    /// A read waits on another read's fetch of the same block, or on its
    /// block in the queue of local copies of a new file, instead of fetching it.
    #[cfg(feature = "test-util")]
    pub single_flight: bool,
    #[cfg(feature = "test-util")]
    pub eviction: Eviction,
    /// Run before each blocking read of the slab store.
    #[cfg(all(unix, feature = "test-util"))]
    pub read_hook: Option<crate::block_store::slab::ReadHook>,
}

/// Which slab a reclaim takes first.
#[cfg(feature = "test-util")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Eviction {
    /// The least worth per byte by the read-frequency sketch (shipped).
    #[default]
    ValuePerByte,
    /// The slab whose most recently read live block was read longest ago.
    LeastRecentlyRead,
}

/// Per block, the read clock of its latest read, in a fixed array indexed by
/// digest bits like the frequency sketch: no lock, no growth, so nothing to
/// prune on eviction. Blocks sharing a slot share the latest clock, which can
/// only make a block look more recently read than it is.
#[cfg(feature = "test-util")]
#[derive(Debug)]
struct Recency {
    clock: std::sync::atomic::AtomicU32,
    slots: Box<[std::sync::atomic::AtomicU32]>,
    mask: usize,
}

#[cfg(feature = "test-util")]
impl Recency {
    /// Four slots per block of the budget, a power of two from 1,024 to 2^24.
    fn new(blocks: u64) -> Self {
        let width = usize::try_from(blocks.saturating_mul(4))
            .unwrap_or(1 << 24)
            .clamp(1 << 10, 1 << 24)
            .next_power_of_two();
        Self {
            clock: std::sync::atomic::AtomicU32::new(0),
            slots: (0..width)
                .map(|_| std::sync::atomic::AtomicU32::new(0))
                .collect(),
            mask: width - 1,
        }
    }

    fn slot(&self, d: &Digest) -> &std::sync::atomic::AtomicU32 {
        let word = u64::from_le_bytes([
            d.0[8], d.0[9], d.0[10], d.0[11], d.0[12], d.0[13], d.0[14], d.0[15],
        ]);
        #[expect(clippy::cast_possible_truncation, reason = "masked to the slot count")]
        let i = word as usize & self.mask;
        &self.slots[i]
    }

    fn record(&self, digests: &[Digest]) {
        let now = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
        for d in digests {
            self.slot(d).fetch_max(now, Ordering::Relaxed);
        }
    }

    fn last(&self, d: &Digest) -> u32 {
        self.slot(d).load(Ordering::Relaxed)
    }
}

/// The test-only knobs, as shipped when the `test-util` feature is off.
impl Tuning {
    #[cfg_attr(
        not(feature = "test-util"),
        expect(clippy::unused_self, reason = "reads the knob only with `test-util`")
    )]
    fn writes_through(&self) -> bool {
        #[cfg(feature = "test-util")]
        return self.write_through;
        #[cfg(not(feature = "test-util"))]
        true
    }

    #[cfg_attr(
        not(feature = "test-util"),
        expect(clippy::unused_self, reason = "reads the knob only with `test-util`")
    )]
    fn single_flight_on(&self) -> bool {
        #[cfg(feature = "test-util")]
        return self.single_flight;
        #[cfg(not(feature = "test-util"))]
        true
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
            write_through_backlog_bytes: WRITE_THROUGH_BACKLOG_BYTES,
            budget_check_interval: BUDGET_CHECK_INTERVAL,
            volume_reserve: None,
            #[cfg(any(test, feature = "test-util"))]
            streams: 2,
            #[cfg(any(test, feature = "test-util"))]
            slab_bytes: None,
            #[cfg(any(test, feature = "test-util"))]
            fill_slab_bytes: None,
            #[cfg(feature = "test-util")]
            write_through: true,
            #[cfg(feature = "test-util")]
            single_flight: true,
            #[cfg(feature = "test-util")]
            eviction: Eviction::ValuePerByte,
            #[cfg(all(unix, feature = "test-util"))]
            read_hook: None,
        }
    }
}

/// Counters since the cache was opened, and its current contents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NodeCacheStats {
    /// Blocks reads served through the cache asked for.
    pub accesses: u64,
    /// Of `accesses`, blocks served without this read fetching them: from
    /// resident blocks, from a fetch another read had in flight, or from a
    /// committed upload's queue.
    pub hits: u64,
    /// Bytes reads of cacheable paths returned from blocks resident on this
    /// disk or from a committed upload's queued copy, which is on its way to
    /// the disk and costs no store request.
    pub warm_read_bytes: u64,
    /// Bytes reads of cacheable paths returned from the object store: fetched
    /// by the read, taken from another read's fetch before it is on disk, read directly,
    /// or passed to the store (a bypass). HEAD requests add nothing. Both
    /// counts take a streamed body a chunk at a time as it reaches each one,
    /// so a body dropped early can count up to one chunk more than was read;
    /// a body passed to the store is counted as each of its pieces is read.
    pub cold_read_bytes: u64,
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
    /// Bytes not kept because the disk-write queue or write-through backlog
    /// was full. A later read fetches them from the object store
    /// again.
    pub dropped_bytes_queue_full: u64,
    /// Bytes not kept because admission found no room.
    pub dropped_bytes_no_room: u64,
    /// Bytes not kept because their file changed while they were fetched or
    /// uploaded.
    pub dropped_bytes_changed: u64,
    /// Waits on another read's fetch, or on a block a committed upload had
    /// yet to cut, that timed out and read the store.
    pub shared_wait_timeouts: u64,
    /// Resident blocks whose read from the cache's disk (the wait for a read
    /// slot included) did not finish within the lookup deadline, so they were
    /// read from the object store instead. Neither a read error nor a hit.
    pub lookup_timeouts: u64,
    /// Slabs dropped when the cache was opened because one of their files did
    /// not verify; their blocks are read from the store.
    pub quarantined_slabs: u64,
    /// Slabs scanned when the cache was opened because they had no index, as
    /// the slabs being written have after a stop that did not close the cache.
    pub rescanned_slabs: u64,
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
    /// Bytes the cache did not keep, across every reason.
    #[must_use]
    pub const fn dropped_bytes_total(&self) -> u64 {
        self.dropped_bytes_queue_full
            .saturating_add(self.dropped_bytes_no_room)
            .saturating_add(self.dropped_bytes_changed)
    }
}

/// Why bytes fetched or uploaded for the cache were not kept.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DroppedReason {
    /// The disk-write queue or write-through backlog was full.
    QueueFull,
    /// Admission found no room.
    NoRoom,
    /// The file changed while its block was fetched or uploaded.
    Changed,
}

/// True when `meta` names an e-tag or a version, not only a size.
fn names_version(meta: &StoredMeta) -> bool {
    meta.e_tag.is_some() || meta.version.is_some()
}

/// What an entry write did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Put {
    Written,
    /// The block was already listed from a copy of the same version.
    Skipped,
    /// The object's version changed or the write was no longer admitted.
    Refused,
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
    warm_read_bytes: AtomicU64,
    cold_read_bytes: AtomicU64,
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

/// Where bytes counted as [`DroppedReason::QueueFull`] were dropped.
#[derive(Debug, Clone, Copy)]
enum QueueFull {
    /// A read's fetched blocks: the fill queue had no room.
    FillQueue,
    /// Uploaded bytes: the write-through backlog had no room.
    Backlog,
    /// Uploaded bytes of a block a backlog gap cut short.
    AfterGap,
}

/// The write path's internals for the benchmark (the `test-util` feature
/// only; no metric or log carries them): queue-full drops by where they
/// happened, the write-through backlog's peak, waits for the upload lane, and
/// how long after an upload's commit its last block was inserted.
#[cfg(feature = "test-util")]
#[derive(Debug, Default)]
struct WriteDiagnostics {
    dropped: [AtomicU64; 3],
    backlog_peak: AtomicU64,
    lane_waits: AtomicU64,
    lane_wait_us: AtomicU64,
    commit_to_insert_us: Mutex<Vec<u64>>,
}

/// What [`take_write_path`] returns. Drop and wait counts run from the
/// cache's open; the backlog peak and the commit samples run from the
/// previous take.
#[cfg(feature = "test-util")]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WritePath {
    /// Fetched blocks dropped because the fill queue was full.
    pub dropped_fill_queue_bytes: u64,
    /// Uploaded bytes dropped because the write-through backlog was full.
    pub dropped_backlog_full_bytes: u64,
    /// Uploaded bytes dropped because a backlog gap cut their block short.
    pub dropped_partial_after_gap_bytes: u64,
    /// Bytes held in the write-through backlog now.
    pub backlog_held_bytes: u64,
    /// The most bytes the backlog held since the previous take.
    pub backlog_peak_bytes: u64,
    /// Upload blocks that found the upload lane full and waited for room
    /// (counted when the wait starts), and the µs of the waits that ended.
    pub upload_lane_waits: u64,
    pub upload_lane_wait_us: u64,
    /// Per upload whose last block was inserted since the previous take: µs
    /// from the store's answer to that insert.
    pub commit_to_insert_us: Vec<u64>,
}

/// The write path's diagnostics; see [`WritePath`].
#[cfg(feature = "test-util")]
#[must_use]
pub fn take_write_path(cache: &NodeCache) -> WritePath {
    let core = &cache.core;
    let d = &core.diag;
    let held = core.write_through_backlog.load(Ordering::Acquire);
    let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
    WritePath {
        dropped_fill_queue_bytes: load(&d.dropped[0]),
        dropped_backlog_full_bytes: load(&d.dropped[1]),
        dropped_partial_after_gap_bytes: load(&d.dropped[2]),
        backlog_held_bytes: held,
        backlog_peak_bytes: d.backlog_peak.swap(held, Ordering::AcqRel).max(held),
        upload_lane_waits: load(&d.lane_waits),
        upload_lane_wait_us: load(&d.lane_wait_us),
        commit_to_insert_us: std::mem::take(&mut *d.commit_to_insert_us.lock()),
    }
}

/// Elapsed µs since `t`, saturated.
#[cfg(feature = "test-util")]
fn micros_since(t: Instant) -> u64 {
    u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// The state of one block being fetched.
#[derive(Debug, Clone)]
enum Slot {
    Pending,
    /// A block with the object's metadata from a GET or a committed upload.
    Ready(Bytes, Arc<StoredMeta>, Origin),
    /// The leader read its requested part from a resident block. A waiter
    /// reads its own part from that block.
    Resident,
    Failed,
}

/// Where a ready block came from, which decides the tier its bytes count in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// A GET from the object store (cold).
    Fetch,
    /// A committed upload's queued copy, which is on its way to the disk
    /// (warm).
    Queued,
}

enum Shared {
    Bytes(Bytes, Arc<StoredMeta>, Origin),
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

impl InFlight {
    fn insert(&mut self, core: &Arc<Core>, key: FlightKey, slot: Slot) -> SlotGuard {
        let (tx, rx) = watch::channel(slot);
        self.next_id += 1;
        let id = self.next_id;
        self.map.insert(key, (id, rx));
        SlotGuard {
            core: Arc::clone(core),
            key,
            id,
            tx,
            listed: true,
        }
    }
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
    /// The upload offering bytes under this generation, if any.
    offered: Weak<Mutex<Offered>>,
}

impl Gate {
    fn advance(&mut self) {
        self.generation += 1;
        if let Some(offered) = std::mem::take(&mut self.offered).upgrade() {
            let mut offered = offered.lock();
            offered.invalidated = true;
            offered.release_uncut();
        }
    }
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
                gate.advance();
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

    /// Releases this hold's only hold of `path`, taken for an upload the
    /// store now holds, moves the upload's `ticket` to the generation that
    /// starts, so its blocks still queued are written, and gives `object`'s
    /// record `meta` (size and version) and offers the queued blocks. This
    /// happens before a reader can claim blocks in the new generation. An
    /// overlapping change or disabled namespace refuses the release. Returns
    /// whether the release was committed.
    fn release_to_upload(
        &self,
        upload: &Upload,
        meta: &Arc<StoredMeta>,
        prepared: &PreparedClaims,
    ) -> bool {
        let Upload {
            path,
            ticket,
            object,
            feeder,
            ..
        } = upload;
        let mut gates = self.core.gates.lock();
        let mut held = self.paths.lock();
        let Some(entry) = held.get(path.as_ref()).copied() else {
            return false;
        };
        let Some(gate) = gates.get_mut(&self.ns.name, path) else {
            return false;
        };
        if self.kind != HoldKind::Change
            || entry.count != 1
            || gate.held != 1
            || gate.generation != entry.fenced_at
            || gate.generation != ticket.generation()
            || self.ns.is_disabled()
        {
            return false;
        }
        let mut offered = feeder.offered.lock();
        let next = offered.next;
        let capacity = feeder.lane.capacity() as u64;
        // The feeder can cut one more block before it tries to reserve a
        // lane slot and releases claims it cannot resolve without waiting.
        let prepared_end = prepared
            .first
            .saturating_add(u64::try_from(prepared.digests.len()).unwrap_or(u64::MAX));
        let limit = prepared
            .end
            .min(next.saturating_add(capacity + 1))
            .min(prepared_end);
        // A preparation the feeder has passed only means fewer claims: later
        // blocks are offered when cut, and a read of an unclaimed block downloads it.
        let digests = if offered.feeder == FeederState::Cutting
            && !offered.dropped_payload
            && capacity > 0
            && next >= prepared.first
            && next < limit
        {
            prepared
                .digests
                .get(to_usize(next - prepared.first)..to_usize(limit - prepared.first))
                .unwrap_or(&[])
        } else {
            &[]
        };
        // Register the admission before testing whether close has started.
        let feeding = Pending::new(&self.core);
        held.remove(path.as_ref());
        gate.held = 0;
        gate.changing = 0;
        gate.changes += 1;
        // Taking the hold already invalidated the preceding generation's offers.
        gate.generation += 1;
        let generation = gate.generation;
        ticket.generation.store(generation, Ordering::SeqCst);
        ticket.owns_hold.store(false, Ordering::SeqCst);
        let _ = ticket.committed.set(Arc::clone(meta));
        let store = &self.core.store;
        if store
            .object_info(&object.store, &object.path, object.block_size)
            .is_some()
        {
            store.note_meta(object, meta);
        } else {
            // None of its blocks has landed yet: the first to land takes it.
            gate.noted = Some((generation, meta.as_ref().clone()));
        }
        if !self.core.is_closed() {
            gate.offered = Arc::downgrade(&feeder.offered);
            // A reader stamped with the new generation must acquire this
            // lock before claiming blocks, and invalidation takes `offered`.
            let mut inflight = self.core.inflight.lock();
            drop(held);
            drop(gates);
            offered.publish(&self.core, &mut inflight, generation, meta, next, digests);
            if !offered.uncut.is_empty() {
                offered.feeding = Some(feeding);
            }
        }
        true
    }
}

struct PreparedClaims {
    first: u64,
    end: u64,
    digests: Vec<Digest>,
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
    #[cfg(feature = "test-util")]
    upload_cut_pause: Mutex<Option<Arc<UploadCutPause>>>,
    counters: Counters,
    /// Entry writes queued or running.
    pending: AtomicU64,
    /// Held while a fetch queues its blocks, so each GET's blocks sit next
    /// to each other in the write queue ([`WRITE_QUEUE`] states the memory
    /// bound this gives).
    fill_queue: Mutex<()>,
    idle: Notify,
    sketch: Arc<FrequencySketch>,
    /// Read recency for [`Eviction::LeastRecentlyRead`]; `None` otherwise.
    #[cfg(feature = "test-util")]
    recency: Option<Arc<Recency>>,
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
    /// Uploaded bytes held for write-through and not yet copied into blocks.
    write_through_backlog: AtomicU64,
    #[cfg(feature = "test-util")]
    diag: WriteDiagnostics,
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
    /// Taken by [`NodeCache::close`], which waits for it to stop.
    budget_task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for NodeCache {
    fn drop(&mut self) {
        self.core.closed.cancel();
        if let Some(task) = self.budget_task.lock().take() {
            task.abort();
        }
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
    fn ready(&self, bytes: Bytes, meta: &Arc<StoredMeta>, origin: Origin) {
        self.tx
            .send_replace(Slot::Ready(bytes, Arc::clone(meta), origin));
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
    /// Changes only for an upload's ticket, under the gates lock, when the
    /// upload completes.
    generation: AtomicU64,
    changes: u64,
    /// Set for an upload's ticket: a reconcile leaves the path alone until
    /// it is dropped.
    upload: bool,
    /// Set while the ticket is an upload's that owns the hold of its path:
    /// its writes are admitted with that one hold held.
    owns_hold: AtomicBool,
    /// Set once, for an upload's ticket, when the store has committed the
    /// upload: its size and version. The ticket's blocks that name none (all
    /// but the last) are written with it, so a copy a read filled meanwhile
    /// is proven identical and kept.
    committed: OnceLock<Arc<StoredMeta>>,
}

impl Ticket {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// The holds of the path this ticket's writes are admitted under.
    fn owned_holds(&self) -> u64 {
        u64::from(self.owns_hold.load(Ordering::SeqCst))
    }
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
    cause: WriteCause,
    /// A fetch's claim.
    _slot: Option<SlotGuard>,
    /// An upload's ownership of a cut block and its slot.
    offered: Option<CutBlockGuard>,
    /// Dropped after the claims so the gate cannot reuse their generation.
    ticket: Arc<Ticket>,
    _pending: Pending,
    /// An upload's last block: when the store answered the upload.
    #[cfg(feature = "test-util")]
    committed: Option<Instant>,
}

/// Where an entry write's bytes came from.
#[derive(Debug)]
enum WriteCause {
    /// A read's fetch from the store.
    Fetch,
    /// An upload through the wrapper.
    Upload,
}

impl WriteCause {
    /// The block store's write stream for the entry.
    fn stream(&self) -> Stream {
        match self {
            WriteCause::Fetch => Stream::Fill,
            WriteCause::Upload => Stream::Upload,
        }
    }
}

/// Why a cached read did not produce bytes.
#[derive(Debug)]
pub(crate) enum ReadError {
    /// The object store's own error, returned to the caller as is.
    Store(object_store::Error),
    /// The object is no longer the version the read started on: the store
    /// reported another size than the one the read is pinned to, another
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
/// awaited, or by the upload whose queued block it took (no modification
/// time then; `None` when every block was resident), and
/// the version every block was checked to be of, as far as it is known.
pub(crate) struct Served {
    pub parts: Vec<Bytes>,
    pub fetched_meta: Option<Arc<StoredMeta>>,
    pub version: Pin,
    /// Bytes of `parts` read from resident blocks or a committed upload's
    /// queued copy; the rest came from the object store.
    pub warm: u64,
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

/// Opens the cache in `config.dir` with `tuning`: the directory locked
/// against other caches, the block store under `blocks/slabs/`.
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
        use crate::util::owner_dir;
        // Locked before anything in the directory is touched: the slab
        // store's open removes temporary files another cache could be
        // writing.
        let dir = config.dir.clone();
        let lock = tokio::task::spawn_blocking(move || DirLock::acquire(&dir))
            .await
            .context(JoinSnafu)??;
        // The blocks touch only their own folder: other components of the
        // tier may keep folders beside it in the locked directory.
        let blocks = config.dir.join(BLOCKS_DIR);
        let marked = blocks.clone();
        tokio::task::spawn_blocking(move || {
            owner_dir(&marked).context(IoSnafu {
                action: "create",
                path: marked.clone(),
            })?;
            // Entries an earlier process failed to evict are never served.
            discard_if_marked(&marked)
        })
        .await
        .context(JoinSnafu)??;
        let layout = slab_layout(&config, &tuning);
        let store = SlabStore::open_with_layout(&blocks, layout).await?;
        #[cfg(feature = "test-util")]
        {
            store.set_read_hook(tuning.read_hook.clone());
            store.set_least_recently_read(tuning.eviction == Eviction::LeastRecentlyRead);
        }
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
/// volume's free space is read, and its `blocks/` where a discard marker is
/// written.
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

/// Blocks claimed in the in-flight map whose fetch has not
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

#[cfg(feature = "test-util")]
#[must_use]
pub fn inflight_claims(cache: &NodeCache) -> usize {
    cache.core.inflight.lock().map.len()
}

/// In-flight claims of this block across all generations.
#[cfg(feature = "test-util")]
#[must_use]
pub fn block_claims(cache: &NodeCache, namespace: &str, path: &Path, index: u64) -> usize {
    let digest = ObjectKey {
        store: Arc::from(namespace),
        path: Arc::from(path.as_ref()),
        block_size: cache.block_bytes(),
    }
    .block(index)
    .digest();
    cache
        .core
        .inflight
        .lock()
        .map
        .keys()
        .filter(|(key, _)| *key == digest)
        .count()
}

#[cfg(feature = "test-util")]
#[must_use]
pub fn upload_lane_full(cache: &NodeCache) -> bool {
    cache.uploads.capacity() == 0
}

#[cfg(feature = "test-util")]
#[must_use]
pub fn ready_claim(cache: &NodeCache, namespace: &str, path: &Path, index: u64) -> bool {
    let key = ObjectKey {
        store: Arc::from(namespace),
        path: Arc::from(path.as_ref()),
        block_size: cache.block_bytes(),
    };
    let generation = path_generation(cache, namespace, path.as_ref());
    cache
        .core
        .inflight
        .lock()
        .map
        .get(&(key.block(index).digest(), generation))
        .is_some_and(|(_, rx)| matches!(*rx.borrow(), Slot::Ready(..)))
}

/// The point at which a test pauses the next upload block's copy into carry.
#[cfg(feature = "test-util")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadCutStage {
    BeforeCopy,
    AfterCopy,
}

#[cfg(feature = "test-util")]
#[derive(Debug)]
pub struct UploadCutPause {
    index: u64,
    stage: UploadCutStage,
    reached: Notify,
    resume: Notify,
}

#[cfg(feature = "test-util")]
impl UploadCutPause {
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    pub fn resume(&self) {
        self.resume.notify_one();
    }
}

#[cfg(feature = "test-util")]
#[must_use]
pub fn pause_upload_cut(
    cache: &NodeCache,
    index: u64,
    stage: UploadCutStage,
) -> Arc<UploadCutPause> {
    let pause = Arc::new(UploadCutPause {
        index,
        stage,
        reached: Notify::new(),
        resume: Notify::new(),
    });
    *cache.core.upload_cut_pause.lock() = Some(Arc::clone(&pause));
    pause
}

/// The eviction generation of `path` in `namespace`, advanced by each
/// eviction of it while it has reads, uploads or holds; 0 when it has none.
#[cfg(feature = "test-util")]
#[must_use]
pub fn path_generation(cache: &NodeCache, namespace: &str, path: &str) -> u64 {
    cache
        .core
        .gates
        .lock()
        .stores
        .get(namespace)
        .and_then(|by_path| by_path.get(path))
        .map_or(0, |gate| gate.generation)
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
        #[cfg(feature = "test-util")]
        let recency = (tuning.eviction == Eviction::LeastRecentlyRead)
            .then(|| Arc::new(Recency::new(cap / tuning.block_bytes)));
        let core = Arc::new(Core {
            config,
            tuning,
            store,
            runtime: runtime.clone(),
            inflight: Mutex::new(InFlight::default()),
            #[cfg(feature = "test-util")]
            upload_cut_pause: Mutex::new(None),
            counters: Counters::default(),
            pending: AtomicU64::new(0),
            idle: Notify::new(),
            fill_queue: Mutex::new(()),
            sketch,
            #[cfg(feature = "test-util")]
            recency,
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
            write_through_backlog: AtomicU64::new(0),
            #[cfg(feature = "test-util")]
            diag: WriteDiagnostics::default(),
            discard_marked: AtomicBool::new(false),
            closed: CancellationToken::new(),
            _dir_lock: lock,
        });
        runtime.spawn(run_writer(Arc::downgrade(&core), writes_rx, uploads_rx));
        let budget_task = runtime.spawn(run_budget(Arc::downgrade(&core)));
        Ok(Arc::new(Self {
            core,
            writes,
            uploads,
            budget_task: Mutex::new(Some(budget_task)),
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
            warm_read_bytes: load(&c.warm_read_bytes),
            cold_read_bytes: load(&c.cold_read_bytes),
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
            rescanned_slabs: store_counters.rescanned_slabs,
            slabs_at_open: store_counters.slabs_at_open,
            unindexed_slabs: store_counters.unindexed_slabs,
            used_bytes: store.disk_bytes(),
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

    /// Returns once no entry write is queued or running, and no failed or
    /// dropped upload's blocks are still being removed.
    pub async fn wait_idle(&self) {
        let core = &self.core;
        wait_until(&core.idle, || {
            (core.pending.load(Ordering::SeqCst) == 0).then_some(())
        })
        .await;
    }

    /// Closes the cache cleanly: skips entry writes still queued, waits for
    /// those running, then seals the slabs being written and writes their
    /// indexes, so the next open reads indexes only and does not rescan them.
    /// Reads keep working afterwards, without filling the cache. Dropping the
    /// cache without closing it leaves the slabs being written to be rescanned
    /// at the next open.
    ///
    /// # Errors
    ///
    /// An I/O error writing an index; its slab is then rescanned at the next
    /// open.
    pub async fn close(&self) -> Result<()> {
        self.core.closed.cancel();
        // A budget check in progress holds the core, and with it the
        // directory lock: once it stops, the cache's last reference releases
        // the lock.
        let budget_task = self.budget_task.lock().take();
        if let Some(task) = budget_task {
            let _ = task.await;
        }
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
    /// object, or none. Its blocks are forgotten. A failed
    /// eviction is counted, recorded and turns the cache off for the
    /// namespace.
    pub(crate) async fn forget(&self, ns: &Arc<Namespace>, path: &Path) {
        let hold = self.hold(ns);
        let _evicted = hold.evict(vec![Arc::from(path.as_ref())]).await;
    }

    pub(crate) fn count_bypass(&self) {
        add(&self.core.counters.bypass_reads, 1);
    }

    /// Counts the `parts` of a read as they are returned: `warm` of their
    /// bytes from resident blocks or a committed upload's queued copy, the
    /// rest from the object store, directly or through another read's fetch. A range
    /// read's parts are counted when it returns, a streamed body's one chunk
    /// (up to 8 MiB) at a time as the body reaches it, so a body dropped early
    /// can count up to one chunk more than its caller read.
    pub(crate) fn count_served(&self, parts: &[Bytes], warm: u64) {
        let bytes: u64 = parts.iter().map(|p| p.len() as u64).sum();
        debug_assert!(warm <= bytes, "{warm} warm of {bytes} bytes read");
        add(&self.core.counters.warm_read_bytes, warm);
        add(
            &self.core.counters.cold_read_bytes,
            bytes.saturating_sub(warm),
        );
    }

    /// Counts `bytes` a read of a path the cache can hold got from the object
    /// store without going through its blocks.
    pub(crate) fn count_passed(&self, bytes: u64) {
        add(&self.core.counters.cold_read_bytes, bytes);
    }

    /// Starts a write of `location` of `ns` through the wrapper: holds the
    /// path and evicts it durably, then returns the [`Upload`] its payloads
    /// are fed to. Until the upload completes, reads of the path go to the
    /// store and no fill of it is written; the upload's own blocks are.
    pub(crate) async fn begin_upload(&self, ns: &Arc<Namespace>, location: &Path) -> Upload {
        let core = &self.core;
        let path: Arc<str> = Arc::from(location.as_ref());
        let hold = self.hold(ns);
        // A failure has turned the namespace off: the upload's blocks are
        // then refused.
        let _evicted = hold.evict(vec![Arc::clone(&path)]).await;
        let refused = ns.is_disabled();
        let ticket = {
            let mut gates = core.gates.lock();
            let gate = gates
                .stores
                .entry(Arc::clone(&ns.name))
                .or_default()
                .entry(Arc::clone(&path))
                .or_default();
            gate.tickets += 1;
            gate.admitting += 1;
            Arc::new(Ticket {
                core: Arc::clone(core),
                ns: Arc::clone(ns),
                path: Arc::clone(&path),
                generation: AtomicU64::new(gate.generation),
                changes: gate.changes,
                upload: true,
                owns_hold: AtomicBool::new(true),
                committed: OnceLock::new(),
            })
        };
        let object = object_key(ns, location, core.tuning.block_bytes);
        let (feed, payloads) = mpsc::unbounded_channel();
        let feeder = UploadFeeder {
            offered: Arc::new(Mutex::new(Offered::default())),
            lane: self.uploads.clone(),
        };
        drop(core.runtime.spawn(feed_upload(
            Arc::clone(core),
            object.clone(),
            feeder.clone(),
            FeedingGuard {
                offered: Arc::clone(&feeder.offered),
                ticket: Arc::clone(&ticket),
            },
            payloads,
        )));
        Upload {
            core: Arc::clone(core),
            hold: Some(hold),
            path,
            object,
            feeder,
            ticket,
            feed: Some(feed),
            fed: 0,
            refused,
        }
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

    fn max_blocks_per_get(&self) -> usize {
        to_usize((self.core.tuning.max_get_bytes / self.core.tuning.block_bytes).max(1))
    }

    /// The bytes of `range` (non-empty) of `ctx`'s object, as one `Bytes` per
    /// block touched, in order. With the object's size known, `range` lies
    /// within the object. With it not known, blocks are looked up only once
    /// the object's record names the size (see [`NodeCache::probe_blocks`]),
    /// `range` may end past the object and the parts returned end with it,
    /// and the size learned is in the returned version.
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
            .is_some_and(|g| g.generation == t.generation() && g.held == 0)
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
            warm: 0,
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
        // block either shares the fetch in progress or a committed upload's
        // queued copy, or finds the entry on disk: never a second fetch.
        let (leading, waiting) = self.core.claim(&keys, true, ticket.generation());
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
        // Requested bytes served from resident blocks or a committed upload's
        // queued copy. Every other position is filled from the store: this
        // read's GET, another read's GET in flight, or a direct GET.
        let mut warm = 0;
        let (mut hit, to_fetch, mut unresolved) = self
            .lookup_into(
                size,
                &keys,
                &part_of,
                leading,
                &mut blocks,
                |j, slot: SlotGuard| {
                    let p = part_of(j);
                    warm += p.end - p.start;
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
                Shared::Bytes(bytes, meta, origin) => {
                    narrow(&mut version, &meta)?;
                    hit += 1;
                    if origin == Origin::Queued {
                        let p = part_of(j);
                        warm += p.end - p.start;
                    }
                    blocks[j] = Some(part(j, &bytes));
                    fetched_meta.get_or_insert(meta);
                }
                Shared::Resident => resident.push((j, ())),
                Shared::Missing => unresolved.push(j),
            }
        }
        let (resident_hits, missed, timed_out) = self
            .lookup_into(size, &keys, &part_of, resident, &mut blocks, |j, ()| {
                let p = part_of(j);
                warm += p.end - p.start;
            })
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
            warm,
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
    /// resident blocks are not served, so none is looked up, unless the
    /// object's record is there once the blocks are claimed. Blocks other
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
        let (leading, waiting) = self.core.claim(&keys, false, ticket.generation());
        let mut full: Vec<Option<Bytes>> = vec![None; keys.len()];
        let mut version = ctx.pin.clone();
        let mut hit = 0;
        // Requested bytes served from resident blocks or (below) a queued copy;
        // the rest of the range within the object came from the store.
        let mut warm = 0;
        // Positions served from a committed upload's queued copy, counted warm
        // once the size is known.
        let mut queued = Vec::new();
        let mut unresolved = Vec::new();
        let mut shared_meta = None;
        for (j, got) in self.core.await_shared(waiting).await {
            match got {
                Shared::Bytes(bytes, meta, origin) => {
                    narrow(&mut version, &meta)?;
                    hit += 1;
                    if origin == Origin::Queued {
                        queued.push(j);
                    }
                    full[j] = Some(bytes);
                    shared_meta.get_or_insert(meta);
                }
                Shared::Resident | Shared::Missing => unresolved.push(j),
            }
        }
        // A fill that finished after the caller found no record wrote its
        // blocks and dropped its claims before these claims were taken: the
        // record names the size now, and the claimed blocks are looked up
        // before any is fetched, so none is fetched twice.
        let record = self.resident_info(&ctx.ns.name, ctx.path);
        if let Some(info) = &record {
            narrow(&mut version, &info.meta)?;
        }
        let within = |j: usize, size: Option<u64>| {
            size.is_none_or(|size| (first + j as u64).saturating_mul(b) < size)
        };
        let (mut lead, past): (Led, Led) = leading
            .into_iter()
            .partition(|(j, _)| within(*j, version.size));
        release_slots(&self.core, past.into_iter().map(|(_, slot)| slot).collect());
        if let (Some(_), Some(size)) = (&record, version.size) {
            let whole = |j: usize| {
                let span = block_span(b, size, first + j as u64);
                0..span.end - span.start
            };
            let mut found = Vec::new();
            let (hits, missed, timed_out) = self
                .lookup_into(
                    size,
                    &keys,
                    &whole,
                    lead,
                    &mut full,
                    |j, slot: SlotGuard| {
                        // A range starting past the object's end fails below.
                        let span = block_span(b, size, first + j as u64);
                        warm += range
                            .end
                            .min(span.end)
                            .saturating_sub(range.start.max(span.start));
                        slot.resident();
                        found.push(slot);
                    },
                )
                .await;
            release_slots(&self.core, found);
            hit += hits;
            unresolved.extend(timed_out);
            lead = missed;
        }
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
            if queued.contains(&j) {
                warm += p.end - p.start;
            }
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
            warm,
        })
    }

    /// Looks up part `part_of(j)` of the block at each position `j` of `items`
    /// among the resident blocks, places each hit in `blocks` and calls
    /// `on_hit` with its position and item. Returns the number of hits, the
    /// items whose block is not resident, and the positions of the items whose
    /// lookup the block store did not answer in time (every item then; their
    /// items are dropped).
    async fn lookup_into<T>(
        &self,
        size: u64,
        keys: &[BlockKey],
        part_of: &(impl Fn(usize) -> Range<u64> + Sync),
        items: Vec<(usize, T)>,
        blocks: &mut [Option<Bytes>],
        mut on_hit: impl FnMut(usize, T),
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
                    on_hit(j, item);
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
        let mut jobs = Vec::with_capacity(bytes.len());
        for ((j, key, slot), block) in part.into_iter().zip(bytes) {
            slot.ready(block.clone(), &meta, Origin::Fetch);
            jobs.push(WriteJob {
                key,
                bytes: block.clone(),
                meta: Arc::clone(&meta),
                ticket: Arc::clone(ticket),
                cause: WriteCause::Fetch,
                _slot: Some(slot),
                offered: None,
                _pending: Pending::new(core),
                #[cfg(feature = "test-util")]
                committed: None,
            });
            out.push((j, block));
        }
        // All of the GET's blocks are queued or none: a block keeps its GET's
        // whole buffer alive, so a GET queued in part would hold its dropped
        // blocks' bytes too. Never waits for room: fills that do not fit are
        // dropped (counted), so a slow cache disk never slows a read; their
        // slots go with the jobs, so the next read fetches the blocks again. A
        // closed queue means the cache was dropped: nothing to count.
        let queued = {
            let _contiguous = core.fill_queue.lock();
            writes.try_reserve_many(jobs.len()).map(|permits| {
                for (permit, job) in permits.zip(jobs.drain(..)) {
                    permit.send(job);
                }
            })
        };
        if queued == Err(mpsc::error::TrySendError::Full(())) {
            let dropped = jobs.iter().map(|job| job.bytes.len() as u64).sum();
            core.count_dropped(DroppedReason::QueueFull, dropped);
            core.diagnose_queue_full(QueueFull::FillQueue, dropped);
        }
        drop(jobs);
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

    /// Records where queue-full `bytes` were dropped (`test-util` only).
    #[cfg_attr(
        not(feature = "test-util"),
        expect(clippy::unused_self, reason = "records only with `test-util`")
    )]
    fn diagnose_queue_full(&self, site: QueueFull, bytes: u64) {
        #[cfg(feature = "test-util")]
        add(&self.diag.dropped[site as usize], bytes);
        #[cfg(not(feature = "test-util"))]
        let _ = (site, bytes);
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
        let limit = self.tuning.write_through_backlog_bytes;
        let held = self
            .write_through_backlog
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(len).filter(|total| *total <= limit)
            })
            .ok()?;
        #[cfg(feature = "test-util")]
        self.diag
            .backlog_peak
            .fetch_max(held + len, Ordering::AcqRel);
        #[cfg(not(feature = "test-util"))]
        let _ = held;
        Some(Backlog {
            core: Arc::clone(self),
            bytes: len,
        })
    }

    /// Counts a query's read of each block in the frequency sketch. When a
    /// read completes the sketch's sample period, its halving is spawned on a
    /// blocking thread: it walks every counter.
    fn record_reads(&self, digests: &[Digest]) {
        let mut due = false;
        for d in digests {
            due |= self.sketch.record(d);
        }
        #[cfg(feature = "test-util")]
        if let Some(recency) = &self.recency {
            recency.record(digests);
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
            if self.tuning.single_flight_on()
                && let Some((_, rx)) = inflight.map.get(&key)
            {
                wait.push((j, rx.clone()));
                continue;
            }
            lead.push((j, inflight.insert(self, key, Slot::Pending)));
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
            generation: AtomicU64::new(generation),
            changes,
            upload: false,
            owns_hold: AtomicBool::new(false),
            committed: OnceLock::new(),
        })
    }

    /// Starts an entry write under `ticket`, or `None` when the object was
    /// evicted since the ticket was taken, is held for a change (other than
    /// the hold an upload's ticket owns), or its namespace is off.
    fn begin_put<'a>(&self, ticket: &'a Ticket) -> Option<PutGuard<'a>> {
        let mut gates = self.gates.lock();
        let gate = gates.get_mut(&ticket.ns.name, &ticket.path)?;
        if !admits_put(gate, ticket) {
            return None;
        }
        gate.putting += 1;
        Some(PutGuard { ticket })
    }

    /// Whether an entry write under `ticket` would be admitted now: checked
    /// again by [`Self::begin_put`], and before a write makes room, so a
    /// write already refused evicts nothing.
    fn may_put(&self, ticket: &Ticket) -> bool {
        let mut gates = self.gates.lock();
        gates
            .get_mut(&ticket.ns.name, &ticket.path)
            .is_some_and(|gate| admits_put(gate, ticket))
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
        stream: Stream,
    ) -> Result<Put> {
        let Some(_putting) = self.begin_put(ticket) else {
            return Ok(Put::Refused);
        };
        // Admitted only under the ticket's current generation, which a later
        // change of the path advances: the identity is this upload's alone. A
        // put admitted just before the release may take it too: the bytes are
        // the same upload's, the commit succeeded, and no read fill can be
        // listed while the path was held.
        let committed = ticket
            .committed
            .get()
            .filter(|_| !names_version(meta))
            .map(Arc::as_ref);
        match self
            .store
            .put(key, bytes, committed.unwrap_or(meta), stream)
            .await
        {
            Ok(written) => {
                let mut gates = self.gates.lock();
                if let Some(gate) = gates.get_mut(&ticket.ns.name, &ticket.path)
                    && let Some((generation, noted)) = gate.noted.take()
                    && generation == ticket.generation()
                    && generation == gate.generation
                {
                    self.store.note_meta(key.object(), &noted);
                }
                Ok(if written { Put::Written } else { Put::Skipped })
            }
            Err(crate::Error::OtherVersion { .. }) => Ok(Put::Refused),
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
            gate.advance();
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
                    self.record_error(
                        ErrorOp::Evict,
                        discard_marker_failed_message(&self.config.dir.join(BLOCKS_DIR), &source),
                    );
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
        let dir = self.config.dir.join(BLOCKS_DIR);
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
        self.record_error(ErrorOp::Evict, eviction_failed_message(&ns.name, cause));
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

    /// Waits, until one shared deadline, for blocks a read or upload claimed.
    /// [`Shared::Missing`] for a block left unresolved or not ready in time.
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
                    Slot::Ready(bytes, meta, origin) => (
                        j,
                        Shared::Bytes(bytes.clone(), Arc::clone(meta), *origin),
                        false,
                    ),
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
            offered,
            _pending: pending,
            #[cfg(feature = "test-util")]
            committed,
        } = job;
        // Declared in this order so the claim is released before the write
        // stops counting as running: once `wait_idle` returns, no block of a
        // finished or dropped write is still offered from the in-flight map.
        let _pending = pending;
        let _slot = slot;
        let _offered = offered;
        let len = bytes.len() as u64;
        if !self.may_put(&ticket) {
            self.count_dropped(DroppedReason::Changed, len);
            return;
        }
        let Some(admitted) = self.make_room(entry_len(len)).await else {
            self.count_dropped(DroppedReason::NoRoom, len);
            return;
        };
        let put = self
            .put_entry(&ticket, &key, bytes, &meta, cause.stream())
            .await;
        // The store counts the entry as settled from the moment `put` returns;
        // the admission ends here too, so the entry is counted twice for as
        // short a time as possible.
        drop(admitted);
        match put {
            Ok(Put::Written) => {
                add(&self.counters.fill_bytes, len);
                if matches!(cause, WriteCause::Upload) {
                    add(&self.counters.written_through, len);
                    #[cfg(feature = "test-util")]
                    if let Some(at) = committed {
                        self.diag.commit_to_insert_us.lock().push(micros_since(at));
                    }
                } else {
                    add(&self.counters.read_fill_bytes, len);
                }
            }
            // The block was already listed from a copy of the same version:
            // nothing was added to the cache.
            Ok(Put::Skipped) => {}
            Ok(Put::Refused) => self.count_dropped(DroppedReason::Changed, len),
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

    /// The store's disk use without the bytes whose files are being
    /// removed, which [`Self::freed_bytes`] already counts: the use a volume
    /// read is set against. Read in that order, so it is never larger than
    /// the use.
    fn volume_use(&self) -> u64 {
        let freeing = self.store.counters().freeing_bytes;
        self.store.disk_bytes().saturating_sub(freeing)
    }

    /// Disk use counting entry writes admitted but not finished once: every
    /// put the cache makes was admitted first, so a running put is counted
    /// in `admitted` and its pending bytes are not counted again.
    fn committed_with(&self, admitted: u64) -> u64 {
        self.store
            .disk_bytes()
            .saturating_sub(self.store.pending_bytes())
            .saturating_add(admitted)
    }

    fn committed_bytes(&self) -> u64 {
        let admitted = *self.admitted.lock();
        self.committed_with(admitted)
    }

    /// Bytes of the store's disk use given back since the open; never
    /// decreases. Counted before the bytes leave the disk, so a volume read
    /// that sees them free also sees them counted here.
    fn freed_bytes(&self) -> u64 {
        self.store.counters().freed_bytes
    }

    /// Admits an entry of `entry_bytes` if it keeps committed disk use within
    /// `limit`. The check and the admission are one step, so concurrent
    /// writes cannot together overshoot.
    fn admit(self: &Arc<Self>, entry_bytes: u64, limit: u64) -> Option<Admitted> {
        let mut admitted = self.admitted.lock();
        if self.committed_with(*admitted) + entry_bytes > limit {
            return None;
        }
        *admitted += entry_bytes;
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
        #[cfg(feature = "test-util")]
        let heat: BlockHeat = match &self.recency {
            Some(recency) => {
                let recency = Arc::clone(recency);
                Arc::new(move |d: &Digest| recency.last(d))
            }
            None => heat,
        };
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
    /// done.
    async fn make_room(self: &Arc<Self>, entry_bytes: u64) -> Option<Admitted> {
        let marks = self.watermarks(false).await;
        if let Some(room) = self.admit(entry_bytes, marks.high) {
            return Some(room);
        }
        let _one = self.reclaim.lock().await;
        if let Some(room) = self.admit(entry_bytes, marks.high) {
            return Some(room);
        }
        if self.committed_bytes() + entry_bytes > marks.high {
            let low = marks.low.saturating_sub(entry_bytes);
            self.reclaim_while(|c| c.committed_bytes() > low).await;
        }
        // Reclaiming and admitting are separate steps, so the room made can be
        // gone by the admission: another write admitted without this lock as
        // the room appeared, or an entry counted twice for the moment between
        // its `put` returning and its admission ending. Reclaim on until the
        // admission (which checks and takes the room in one step) succeeds or
        // nothing more can be reclaimed.
        loop {
            if let Some(room) = self.admit(entry_bytes, marks.high) {
                return Some(room);
            }
            let fits = |c: &Self| c.committed_bytes() + entry_bytes <= marks.high;
            if self.reclaim_while(|c| !fits(c)).await == 0 {
                return self.admit(entry_bytes, marks.high);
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
/// take turns being asked first, so neither starves the other. Holds the core
/// only while a write runs: waiting for jobs, it must not keep the directory
/// lock past the cache's last reference.
async fn run_writer(
    core: Weak<Core>,
    mut writes: mpsc::Receiver<WriteJob>,
    mut uploads: mpsc::Receiver<WriteJob>,
) {
    let Some(concurrent_writes) = core.upgrade().map(|c| c.tuning.concurrent_writes) else {
        return;
    };
    let permits = Arc::new(Semaphore::new(concurrent_writes));
    let mut uploads_first = false;
    loop {
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break;
        };
        let Some(job) = next_job(&mut writes, &mut uploads, uploads_first).await else {
            break;
        };
        uploads_first = !uploads_first;
        let Some(core) = core.upgrade() else {
            break;
        };
        tokio::spawn(async move {
            core.write(job).await;
            drop(permit);
        });
    }
}

/// Checks the budget against the volume every `budget_check_interval` until
/// the cache is closed or dropped.
async fn run_budget(core: Weak<Core>) {
    let Some((interval, closed)) = core
        .upgrade()
        .map(|c| (c.tuning.budget_check_interval, c.closed.clone()))
    else {
        return;
    };
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = closed.cancelled() => return,
            _ = ticks.tick() => {}
        }
        let Some(core) = core.upgrade() else {
            return;
        };
        core.enforce_budget().await;
    }
}

/// One payload of an upload, or what became of it, for its feeding task.
enum Feed {
    /// The bytes at `offset`, holding their share of the write-through
    /// backlog until their blocks are handed to the upload lane.
    Bytes {
        offset: u64,
        payload: PutPayload,
        _backlog: Backlog,
        _pending: Pending,
    },
    /// `len` bytes at `offset` that did not fit the backlog, already counted
    /// as dropped.
    Gap {
        offset: u64,
        len: u64,
        _pending: Pending,
    },
    /// The store holds the upload: the last block carries `meta`.
    Last {
        meta: Arc<StoredMeta>,
        _pending: Pending,
        #[cfg(feature = "test-util")]
        committed: Instant,
    },
}

/// Cut blocks share the write jobs' buffers, bounded by the upload lane,
/// running writers and one block awaiting a lane reservation per feeder.
/// An upload's uncut claims are bounded by the smaller of its backlog plus
/// carry bytes divided by `tuning.block_bytes` (rounded up), and the lane's
/// available slots at commit plus one. The process-wide bound is the sum
/// over feeding uploads. The payload backlog is bounded and each feeder
/// carries at most one block outside it.
/// Lock order: gates, `Hold.paths`, `offered`, block store, in-flight map.
#[derive(Debug, Default)]
struct Offered {
    next: u64,
    cut: HashMap<u64, CutBlock>,
    uncut: HashMap<u64, SlotGuard>,
    dropped_payload: bool,
    feeder: FeederState,
    invalidated: bool,
    /// Keeps `wait_idle` behind the release of all uncut claims on exit.
    feeding: Option<Pending>,
}

#[derive(Debug, Default, PartialEq, Eq)]
enum FeederState {
    #[default]
    Cutting,
    WaitingForLane,
    Ended,
}

impl Offered {
    fn release_uncut(&mut self) {
        if let Some(slot) = self.uncut.values().next() {
            let core = Arc::clone(&slot.core);
            release_slots(
                &core,
                std::mem::take(&mut self.uncut).into_values().collect(),
            );
        }
    }

    fn publish(
        &mut self,
        core: &Arc<Core>,
        inflight: &mut InFlight,
        generation: u64,
        meta: &Arc<StoredMeta>,
        next: u64,
        digests: &[Digest],
    ) {
        debug_assert!(
            self.uncut.is_empty(),
            "an upload publishes its offers once, before any block is uncut"
        );
        for block in self.cut.values_mut() {
            block.offer(core, inflight, generation, meta);
        }
        for (index, digest) in (next..).zip(digests.iter().copied()) {
            let key = (digest, generation);
            // Inserting over a held guard would drop it, and its drop locks
            // the in-flight map this caller already holds.
            if !self.uncut.contains_key(&index) && !inflight.map.contains_key(&key) {
                self.uncut
                    .insert(index, inflight.insert(core, key, Slot::Pending));
            }
        }
    }
}

#[derive(Debug)]
struct CutBlock {
    digest: Digest,
    bytes: Bytes,
    slot: Option<SlotGuard>,
}

impl CutBlock {
    /// Offers the block unless a read already leads it. It is not offered
    /// again if that read fails: the next read then fetches the block, as it
    /// would without the queue.
    fn offer(
        &mut self,
        core: &Arc<Core>,
        inflight: &mut InFlight,
        generation: u64,
        meta: &Arc<StoredMeta>,
    ) {
        let key = (self.digest, generation);
        if self.slot.is_none() && !inflight.map.contains_key(&key) {
            let ready = Slot::Ready(self.bytes.clone(), Arc::clone(meta), Origin::Queued);
            self.slot = Some(inflight.insert(core, key, ready));
        }
    }
}

#[derive(Debug)]
struct CutBlockGuard {
    offered: Arc<Mutex<Offered>>,
    index: u64,
}

impl Drop for CutBlockGuard {
    fn drop(&mut self) {
        self.offered.lock().cut.remove(&self.index);
    }
}

struct FeedingGuard {
    offered: Arc<Mutex<Offered>>,
    ticket: Arc<Ticket>,
}

impl Drop for FeedingGuard {
    fn drop(&mut self) {
        let mut offered = self.offered.lock();
        offered.feeder = FeederState::Ended;
        offered.release_uncut();
        offered.feeding = None;
    }
}

#[derive(Clone)]
struct UploadFeeder {
    offered: Arc<Mutex<Offered>>,
    lane: mpsc::Sender<WriteJob>,
}

impl UploadFeeder {
    fn cut(&self, job: &mut WriteJob, index: u64) {
        let mut offered = self.offered.lock();
        if offered.invalidated || job.ticket.core.is_closed() {
            return;
        }
        offered.next = index + 1;
        let mut block = CutBlock {
            digest: job.key.digest(),
            bytes: job.bytes.clone(),
            slot: offered.uncut.remove(&index),
        };
        if let Some(meta) = job.ticket.committed.get() {
            if let Some(slot) = &block.slot {
                slot.ready(block.bytes.clone(), meta, Origin::Queued);
            } else {
                let core = &job.ticket.core;
                block.offer(
                    core,
                    &mut core.inflight.lock(),
                    job.ticket.generation(),
                    meta,
                );
            }
        }
        offered.cut.insert(index, block);
        job.offered = Some(CutBlockGuard {
            offered: Arc::clone(&self.offered),
            index,
        });
    }

    async fn send(&self, mut job: WriteJob, index: u64) -> bool {
        self.cut(&mut job, index);
        match self.lane.try_reserve() {
            Ok(permit) => permit.send(job),
            Err(mpsc::error::TrySendError::Full(())) => {
                {
                    let mut offered = self.offered.lock();
                    offered.feeder = FeederState::WaitingForLane;
                    offered.release_uncut();
                }
                // With `test-util`, a wait for the lane is counted when it
                // starts, so a wait still running shows, and timed.
                #[cfg(feature = "test-util")]
                let wait_started = {
                    add(&job.ticket.core.diag.lane_waits, 1);
                    Instant::now()
                };
                let reserved = self.lane.reserve().await;
                #[cfg(feature = "test-util")]
                add(
                    &job.ticket.core.diag.lane_wait_us,
                    micros_since(wait_started),
                );
                let Ok(permit) = reserved else {
                    return false;
                };
                self.offered.lock().feeder = FeederState::Cutting;
                permit.send(job);
            }
            Err(mpsc::error::TrySendError::Closed(())) => return false,
        }
        tokio::task::consume_budget().await;
        true
    }
}

#[cfg(feature = "test-util")]
async fn pause_cut(core: &Core, index: u64, stage: UploadCutStage) {
    let pause = {
        let mut hook = core.upload_cut_pause.lock();
        if hook
            .as_ref()
            .is_some_and(|p| p.index == index && p.stage == stage)
        {
            hook.take()
        } else {
            None
        }
    };
    if let Some(pause) = pause {
        pause.reached.notify_one();
        pause.resume.notified().await;
    }
}

/// Turns an upload's payloads, in the order they were fed, into entry
/// writes of `object`'s blocks under `ticket`: every block as soon as the
/// bytes after it arrive, with no metadata, and the last one once the upload
/// completes, with the object's size and version. Bytes are copied into
/// blocks (at most one block is kept between payloads) and each payload is
/// released once its blocks are queued; the upload lane's bound is the
/// back-pressure. The blocks overlapping a gap are dropped and counted.
/// Ends when the upload is complete, or when it ends otherwise (the channel
/// closes), dropping the block it kept.
async fn feed_upload(
    core: Arc<Core>,
    object: ObjectKey,
    feeder: UploadFeeder,
    feeding: FeedingGuard,
    mut fed: mpsc::UnboundedReceiver<Feed>,
) {
    tokio::select! {
        biased;
        () = core.closed.cancelled() => {}
        () = cut_upload(&core, &object, &feeding.ticket, &feeder, &mut fed) => {}
    }
}

async fn cut_upload(
    core: &Arc<Core>,
    object: &ObjectKey,
    ticket: &Arc<Ticket>,
    feeder: &UploadFeeder,
    fed: &mut mpsc::UnboundedReceiver<Feed>,
) {
    let b = core.tuning.block_bytes;
    let mut carry = BytesMut::new();
    let mut carry_index = 0;
    // Bytes before this offset belong to a block a gap cut short.
    let mut skip_to = 0;
    let emit = |index: u64, bytes: Bytes, meta: Arc<StoredMeta>| WriteJob {
        key: object.block(index),
        bytes,
        meta,
        ticket: Arc::clone(ticket),
        cause: WriteCause::Upload,
        _slot: None,
        offered: None,
        _pending: Pending::new(core),
        #[cfg(feature = "test-util")]
        committed: None,
    };
    let none = Arc::new(StoredMeta::NONE);
    while let Some(item) = fed.recv().await {
        match item {
            Feed::Bytes {
                offset, payload, ..
            } => {
                let mut at = offset;
                for piece in &payload {
                    let mut rest: &[u8] = piece;
                    while !rest.is_empty() {
                        if at < skip_to {
                            let n = to_usize(skip_to - at).min(rest.len());
                            core.count_dropped(DroppedReason::QueueFull, n as u64);
                            core.diagnose_queue_full(QueueFull::AfterGap, n as u64);
                            at += n as u64;
                            rest = &rest[n..];
                            continue;
                        }
                        if carry.len() as u64 == b {
                            let block = std::mem::take(&mut carry).freeze();
                            if !feeder
                                .send(emit(carry_index, block, Arc::clone(&none)), carry_index)
                                .await
                            {
                                return;
                            }
                        }
                        if carry.is_empty() {
                            carry_index = at / b;
                            #[cfg(feature = "test-util")]
                            pause_cut(core, carry_index, UploadCutStage::BeforeCopy).await;
                        }
                        let n = to_usize(b - carry.len() as u64).min(rest.len());
                        carry.extend_from_slice(&rest[..n]);
                        #[cfg(feature = "test-util")]
                        pause_cut(core, carry_index, UploadCutStage::AfterCopy).await;
                        at += n as u64;
                        rest = &rest[n..];
                    }
                }
            }
            Feed::Gap { offset, len, .. } => {
                // A whole block before the gap is kept; a part of one is not.
                if carry.len() as u64 == b {
                    let block = std::mem::take(&mut carry).freeze();
                    if !feeder
                        .send(emit(carry_index, block, Arc::clone(&none)), carry_index)
                        .await
                    {
                        return;
                    }
                }
                core.count_dropped(DroppedReason::QueueFull, carry.len() as u64);
                core.diagnose_queue_full(QueueFull::AfterGap, carry.len() as u64);
                carry.clear();
                skip_to = offset.saturating_add(len).div_ceil(b).saturating_mul(b);
            }
            Feed::Last {
                meta,
                #[cfg(feature = "test-util")]
                committed,
                ..
            } => {
                let end = carry_index * b + carry.len() as u64;
                if !carry.is_empty() && meta.size == Some(end) {
                    let block = std::mem::take(&mut carry).freeze();
                    #[cfg_attr(
                        not(feature = "test-util"),
                        expect(unused_mut, reason = "stamped only with `test-util`")
                    )]
                    let mut job = emit(carry_index, block, meta);
                    #[cfg(feature = "test-util")]
                    {
                        job.committed = Some(committed);
                    }
                    feeder.send(job, carry_index).await;
                }
                return;
            }
        }
    }
}

/// Whether `gate` admits an entry write under `ticket`: the object was not
/// evicted since the ticket was taken, is held only by the hold an upload's
/// ticket owns, and its namespace is on.
fn admits_put(gate: &Gate, ticket: &Ticket) -> bool {
    gate.generation == ticket.generation()
        && gate.held == ticket.owned_holds()
        && !ticket.ns.is_disabled()
}

/// Bytes of the write-through backlog one payload holds, released when
/// dropped.
struct Backlog {
    core: Arc<Core>,
    bytes: u64,
}

impl Drop for Backlog {
    fn drop(&mut self) {
        self.core
            .write_through_backlog
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// An upload through the wrapper, from its start until the store answers:
/// its path is held, so reads of it go to the store, and its bytes are
/// written to the cache as blocks while it runs (see
/// [`NodeCache::begin_upload`]). Completing it serves those blocks at once;
/// failing or dropping it removes them.
pub(crate) struct Upload {
    core: Arc<Core>,
    /// Taken when the upload ends.
    hold: Option<Hold>,
    path: Arc<str>,
    object: ObjectKey,
    feeder: UploadFeeder,
    /// Kept through cleanup of the feeder's claims.
    ticket: Arc<Ticket>,
    /// Closed when the upload ends.
    feed: Option<mpsc::UnboundedSender<Feed>>,
    /// Bytes fed so far: the offset of the next payload.
    fed: u64,
    /// The namespace was off once the upload's path was evicted, so none of
    /// its blocks are written and ending it has nothing to remove.
    refused: bool,
}

impl Upload {
    /// Feeds the upload's next `payload` to the cache: it is held in the
    /// write-through backlog until its blocks are queued, or dropped and
    /// counted when the backlog has no room for it.
    pub(crate) fn feed(&mut self, payload: PutPayload) {
        let offset = self.fed;
        let len = payload.content_length() as u64;
        self.fed = self.fed.saturating_add(len);
        let Some(feed) = self
            .feed
            .as_ref()
            .filter(|_| self.core.tuning.writes_through())
        else {
            return;
        };
        if len == 0 {
            return;
        }
        let pending = Pending::new(&self.core);
        let item = if let Some(backlog) = self.core.reserve_backlog(len) {
            Feed::Bytes {
                offset,
                payload,
                _backlog: backlog,
                _pending: pending,
            }
        } else {
            self.feeder.offered.lock().dropped_payload = true;
            self.core.count_dropped(DroppedReason::QueueFull, len);
            self.core.diagnose_queue_full(QueueFull::Backlog, len);
            Feed::Gap {
                offset,
                len,
                _pending: pending,
            }
        };
        // The feeding task ends only once the sender is dropped.
        let _ = feed.send(item);
    }

    /// The store holds the upload, as `put` says: the blocks already written
    /// are served at once with the upload's size and version, and the last
    /// block follows. When another change of the path came between, the
    /// upload fails instead.
    pub(crate) async fn complete(mut self, put: &PutResult) {
        let meta = Arc::new(StoredMeta {
            e_tag: put.e_tag.clone(),
            last_modified: None,
            version: put.version.clone(),
            size: Some(self.fed),
        });
        let end = self.fed.div_ceil(self.core.tuning.block_bytes);
        let max_window = self.feeder.lane.max_capacity() as u64 + 1;
        let first = self.feeder.offered.lock().next;
        let prepared = PreparedClaims {
            first,
            end,
            // With write-through off nothing cuts these blocks, so a claim
            // would only fail the reads that wait on it.
            digests: if self.core.tuning.writes_through() {
                (first..end.min(first.saturating_add(max_window)))
                    .map(|index| self.object.block(index).digest())
                    .collect()
            } else {
                Vec::new()
            },
        };
        let committed = self
            .hold
            .as_ref()
            .is_some_and(|hold| hold.release_to_upload(&self, &meta, &prepared));
        if !committed {
            self.fail().await;
            return;
        }
        if let Some(feed) = self.feed.take() {
            let _ = feed.send(Feed::Last {
                meta,
                _pending: Pending::new(&self.core),
                #[cfg(feature = "test-util")]
                committed: Instant::now(),
            });
        }
        self.hold = None;
    }

    /// The upload failed or was aborted: its blocks are removed before this
    /// returns.
    pub(crate) async fn fail(mut self) {
        if let Some(done) = self.spawn_fail() {
            let _ = done.await;
        }
    }

    /// Stops feeding, then removes the upload's blocks on the cache's
    /// runtime: it evicts the path again under the hold, which refuses the
    /// blocks still queued, then releases it.
    fn spawn_fail(&mut self) -> Option<JoinHandle<()>> {
        let hold = self.hold.take()?;
        self.feed = None;
        if self.refused {
            return None;
        }
        let path = Arc::clone(&self.path);
        let ticket = Arc::clone(&self.ticket);
        let pending = Pending::new(&self.core);
        Some(self.core.runtime.spawn(async move {
            let _pending = pending;
            let _evicted = hold.evict(vec![path]).await;
            drop(hold);
            drop(ticket);
        }))
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        // Dropped before the store answered: what it holds is unknown.
        drop(self.spawn_fail());
    }
}

impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upload")
            .field("path", &self.path)
            .field("fed", &self.fed)
            .finish_non_exhaustive()
    }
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

/// With the discard marker in the blocks' folder `dir`, removes every entry,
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
    let path = dir.join(crate::block_store::slab::SLAB_DIR);
    not_found_ok(std::fs::remove_dir_all(&path)).context(IoSnafu {
        action: "discard the entries in",
        path,
    })?;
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
    if let Some(bytes) = config.file_bytes {
        ensure!(
            bytes >= entry_len(tuning.block_bytes)
                && bytes <= config.budget_bytes / 8
                && bytes % HEADER_LEN as u64 == 0,
            InvalidConfigSnafu {
                reason: format!(
                    "a slab file of {bytes} bytes must hold one entry, be at most an eighth of the budget (a reclaim frees a whole file), and be a multiple of 4 KiB"
                ),
            }
        );
    }
    #[cfg(any(test, feature = "test-util"))]
    validate_streams(config, tuning)?;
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

/// The test-only stream count and slab size overrides.
#[cfg(any(test, feature = "test-util"))]
fn validate_streams(config: &NodeCacheConfig, tuning: &Tuning) -> Result<()> {
    ensure!(
        matches!(tuning.streams, 1 | 2),
        InvalidConfigSnafu {
            reason: format!("{} write streams; 1 or 2 are supported", tuning.streams),
        }
    );
    ensure!(
        tuning
            .slab_bytes
            .into_iter()
            .chain(tuning.fill_slab_bytes)
            .all(|s| {
                s >= entry_len(tuning.block_bytes)
                    && s <= config.budget_bytes / 2
                    && s % HEADER_LEN as u64 == 0
            }),
        InvalidConfigSnafu {
            reason: "a slab must hold one entry, be at most half the budget (a reclaim \
                     frees a whole slab), and be a multiple of 4 KiB"
                .to_string(),
        }
    );
    Ok(())
}

/// Each stream's slab size: `config.file_bytes`, else [`slab_bytes`] of the
/// budget, unless a test overrides it.
#[cfg(unix)]
fn slab_layout(config: &NodeCacheConfig, tuning: &Tuning) -> crate::block_store::slab::Layout {
    use crate::block_store::slab::Layout;
    let block = tuning.block_bytes;
    let default = config.file_bytes.map_or_else(
        || slab_bytes(config.budget_bytes, block),
        |bytes| aligned_slab_bytes(bytes, block),
    );
    #[cfg(any(test, feature = "test-util"))]
    {
        let upload_slab_bytes = tuning
            .slab_bytes
            .map_or(default, |bytes| aligned_slab_bytes(bytes, block));
        Layout {
            upload_slab_bytes,
            fill_slab_bytes: tuning
                .fill_slab_bytes
                .map_or(upload_slab_bytes, |bytes| aligned_slab_bytes(bytes, block)),
            one_stream: tuning.streams == 1,
        }
    }
    #[cfg(not(any(test, feature = "test-util")))]
    Layout {
        upload_slab_bytes: default,
        fill_slab_bytes: default,
    }
}

/// The size in bytes of each slab file a cache of `budget_bytes` uses when
/// `NodeCacheConfig::file_bytes` is unset.
#[must_use]
pub fn default_file_bytes(budget_bytes: u64) -> u64 {
    slab_bytes(budget_bytes, BLOCK_BYTES)
}

/// The slab size of each write stream: [`SLAB_BYTES`], at most an eighth of
/// `budget`, at least one entry of `block_bytes`. Both streams' active slabs
/// count against the budget and cannot be reclaimed while written, so a
/// budget under 128 MiB takes an eighth, as that leaves six sealed slabs to
/// reclaim from. Slabs already on disk keep their size: only new slabs take
/// a new one.
fn slab_bytes(budget: u64, block_bytes: u64) -> u64 {
    aligned_slab_bytes(SLAB_BYTES.min(budget / 8), block_bytes)
}

/// The same at every budget, so nodes with different volumes evict alike. A
/// reclaim frees a whole slab: a small one costs few hot blocks, and more
/// files.
const SLAB_BYTES: u64 = 16 << 20;

/// `bytes` down to a whole number of 4 KiB pages, at least one entry of
/// `block_bytes`.
fn aligned_slab_bytes(bytes: u64, block_bytes: u64) -> u64 {
    let aligned = bytes - bytes % HEADER_LEN as u64;
    aligned.max(entry_len(block_bytes))
}

/// The error recorded when the discard marker cannot be written in `blocks`.
fn discard_marker_failed_message(
    blocks: &std::path::Path,
    source: &dyn std::fmt::Display,
) -> String {
    format!(
        "Failed to record in {} that the warm tier's blocks must be discarded when it next opens, so after a restart it may list blocks of objects it could not evict. Check that the disk that holds the warm tier is writable: {source}",
        blocks.display()
    )
}

/// The error recorded when evicting the objects of namespace `ns` failed.
fn eviction_failed_message(ns: &str, cause: &dyn std::fmt::Display) -> String {
    format!(
        "Failed to evict objects of namespace '{ns}' from the warm tier's blocks, so the warm tier serves nothing for that namespace until it is opened again: {cause}"
    )
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;

    #[test]
    fn eviction_error_messages_name_the_warm_tier_in_full() {
        assert_eq!(
            discard_marker_failed_message(
                std::path::Path::new("/srv/.spice/data/warm/blocks"),
                &"disk full"
            ),
            "Failed to record in /srv/.spice/data/warm/blocks that the warm tier's blocks must be discarded when it next opens, so after a restart it may list blocks of objects it could not evict. Check that the disk that holds the warm tier is writable: disk full"
        );
        assert_eq!(
            eviction_failed_message("s3://bucket/state/", &"disk full"),
            "Failed to evict objects of namespace 's3://bucket/state/' from the warm tier's blocks, so the warm tier serves nothing for that namespace until it is opened again: disk full"
        );
    }

    fn meta(e_tag: &str) -> StoredMeta {
        StoredMeta {
            e_tag: Some(e_tag.to_string()),
            ..StoredMeta::NONE
        }
    }

    #[tokio::test]
    async fn offering_a_cut_block_keeps_its_existing_slot() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache = NodeCache::open(NodeCacheConfig::new(tmp.path(), 64 << 20))
            .await
            .expect("cache");
        let core = &cache.core;
        let ns = core.namespace("s3://bucket/");
        let digest = object_key(
            &ns,
            &Path::from("t/AlreadyOffered.vortex"),
            core.tuning.block_bytes,
        )
        .block(0)
        .digest();
        let key = (digest, 7);
        let mut inflight = core.inflight.lock();
        let mut slot = inflight.insert(core, key, Slot::Pending);
        let original = slot.id;
        slot.unlist(&mut inflight);
        // Model an empty map entry without letting an incorrect replacement
        // deadlock the test by dropping a listed guard under this lock.
        slot.listed = false;
        let mut block = CutBlock {
            digest,
            bytes: Bytes::from_static(b"queued"),
            slot: Some(slot),
        };
        block.offer(core, &mut inflight, key.1, &Arc::new(meta("etag")));
        let listed = inflight.map.contains_key(&key);
        drop(inflight);
        assert_eq!(block.slot.as_ref().expect("existing slot").id, original);
        assert!(!listed, "the call must not publish a replacement slot");
    }

    /// A slab size override, of either stream, is at most half the budget
    /// with one stream or two: a reclaim frees a whole slab.
    #[test]
    fn slab_size_overrides_are_bounded_by_the_budget() {
        let config = NodeCacheConfig::new("/nonexistent", 64 << 20);
        let check = |streams: usize, slab: Option<u64>, fill: Option<u64>| {
            validate(
                &config,
                &Tuning {
                    streams,
                    slab_bytes: slab,
                    fill_slab_bytes: fill,
                    ..Tuning::default()
                },
            )
            .is_ok()
        };
        assert!(check(2, Some(32 << 20), Some(32 << 20)));
        assert!(!check(2, Some((32 << 20) + 4096), None));
        assert!(!check(2, None, Some((32 << 20) + 4096)));
        assert!(check(1, Some(32 << 20), None));
        assert!(!check(1, Some((32 << 20) + 4096), None));
    }

    /// Each stream's slab is 16 MiB at any budget that holds eight of them
    /// (128 MiB), an eighth of a smaller budget, at least one entry, on
    /// 4 KiB pages. Expected values are worked by hand.
    #[test]
    fn slab_size_is_fixed_unless_the_budget_is_small() {
        let block = 1 << 20;
        for budget in [128 << 20, 1 << 30, 6 << 30, 64 << 30, 1 << 40] {
            assert_eq!(slab_bytes(budget, block), 16 << 20, "budget {budget}");
        }
        assert_eq!(slab_bytes((128 << 20) - 1, block), (16 << 20) - 4096);
        assert_eq!(slab_bytes(64 << 20, block), 8 << 20);
        assert_eq!(slab_bytes((64 << 20) + 4095, block), 8 << 20);
        assert_eq!(slab_bytes(1 << 20, block), entry_len(block));
        assert_eq!(aligned_slab_bytes((8 << 20) + 4095, block), 8 << 20);
        assert_eq!(aligned_slab_bytes(4096, block), entry_len(block));
    }

    /// A late block of an upload, written after a read filled the block with
    /// the store's e-tag, takes the upload's committed identity, proves the
    /// same version and is skipped. With no committed identity it names no
    /// version and replaces the copy.
    #[tokio::test]
    async fn late_upload_block_takes_the_committed_identity() {
        let tmp = tempfile::tempdir().expect("tempdir");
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
        let bytes = Bytes::from(vec![5u8; to_usize(b)]);
        let mut outcomes = Vec::new();
        for committed in [true, false] {
            let path = Path::from(format!("t/late-{committed}.vortex"));
            let object = object_key(&ns, &path, b);
            // The read's fill of block 0, with the store's identity.
            core.store
                .put(&object.block(0), bytes.clone(), &meta("A"), Stream::Fill)
                .await
                .expect("read fill");
            let ticket = core.enter(&ns, path.as_ref());
            if committed {
                ticket.committed.set(Arc::new(meta("A"))).expect("commit");
            }
            outcomes.push(
                core.put_entry(
                    &ticket,
                    &object.block(0),
                    bytes.clone(),
                    &StoredMeta::NONE,
                    Stream::Upload,
                )
                .await
                .expect("late block"),
            );
        }
        assert_eq!(outcomes, [Put::Skipped, Put::Written]);
    }

    /// A write of a block already listed from a copy of the same version
    /// reports `Skipped`, which `write` does not count as bytes added.
    #[tokio::test]
    async fn entry_write_of_a_listed_block_of_the_same_version_is_skipped() {
        let tmp = tempfile::tempdir().expect("tempdir");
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
        let path = Path::from("t/skipped.vortex");
        let object = object_key(&ns, &path, b);
        let ticket = core.enter(&ns, path.as_ref());
        let bytes = Bytes::from(vec![4u8; to_usize(b)]);
        let mut outcomes = Vec::new();
        for m in [meta("A"), meta("A"), StoredMeta::NONE] {
            outcomes.push(
                core.put_entry(&ticket, &object.block(0), bytes.clone(), &m, Stream::Fill)
                    .await
                    .expect("entry write"),
            );
        }
        assert_eq!(outcomes, [Put::Written, Put::Skipped, Put::Written]);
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
                Stream::Fill,
            )
            .await
            .expect("put block 0");
        let ticket = core.enter(&ns, resident.as_ref());
        let put = |ticket: Arc<Ticket>, key: BlockKey, meta: StoredMeta| async move {
            core.put_entry(
                &ticket,
                &key,
                Bytes::from(vec![2u8; to_usize(b)]),
                &meta,
                Stream::Fill,
            )
            .await
            .expect("entry write")
                != Put::Refused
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
            let own = core.as_ref().map_or(0, |c| c.store.disk_bytes());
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
                        let target = core.store.disk_bytes() - 1;
                        core.reclaim_while(|c| c.store.disk_bytes() > target).await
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
                            assert_ne!(
                                core.put_entry(
                                    &ticket,
                                    &object.block(i),
                                    bytes,
                                    &meta("R"),
                                    Stream::Fill
                                )
                                .await
                                .expect("refill write"),
                                Put::Refused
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
            file_bytes: None,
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
            assert_ne!(
                core.put_entry(&ticket, &object.block(i), bytes, &meta("A"), Stream::Fill)
                    .await
                    .expect("entry write"),
                Put::Refused
            );
        }
        drop(ticket);

        // Only the first read overlaps a reclaim, then every read does.
        for (round, (armed, want_reads)) in [(1, 2), (u64::MAX, 3)].into_iter().enumerate() {
            let reads = volume.reads.load(Ordering::SeqCst);
            let used_before = core.store.disk_bytes();
            volume.armed.store(armed, Ordering::SeqCst);
            let marks = core.watermarks(true).await;
            volume.armed.store(0, Ordering::SeqCst);
            assert!(
                freed.load(Ordering::SeqCst) > 0,
                "round {round}: a slab was reclaimed"
            );
            assert_eq!(
                core.store.disk_bytes(),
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

    /// An in-memory store that counts GETs (not HEADs) and the bytes they
    /// return.
    #[derive(Debug, Default)]
    struct CountingStore {
        inner: object_store::memory::InMemory,
        gets: AtomicU64,
        bytes: AtomicU64,
    }

    impl fmt::Display for CountingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("CountingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let head = options.head;
            let got = self.inner.get_opts(location, options).await?;
            if !head {
                self.gets.fetch_add(1, Ordering::SeqCst);
                self.bytes
                    .fetch_add(got.range.end - got.range.start, Ordering::SeqCst);
            }
            Ok(got)
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            let got = self.inner.get_ranges(location, ranges).await?;
            self.gets.fetch_add(1, Ordering::SeqCst);
            self.bytes.fetch_add(
                got.iter().map(|b| b.len() as u64).sum::<u64>(),
                Ordering::SeqCst,
            );
            Ok(got)
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A read that started without the object's size, but whose blocks were
    /// written by another read before it claimed them, is served from those
    /// blocks: the object's record names the size once they are claimed, so
    /// no block is fetched twice. Calls `read` with no size while the record
    /// is there, which is where a read lands when another read's fill writes
    /// the blocks between the wrapper's record check and the claim.
    #[tokio::test]
    async fn read_without_size_serves_blocks_written_before_its_claim() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache = NodeCache::open(NodeCacheConfig {
            volume: Arc::new(crate::Space {
                total: 1 << 40,
                available: 1 << 40,
            }),
            ..NodeCacheConfig::new(tmp.path(), 1 << 30)
        })
        .await
        .expect("open");
        let ns = cache.core.namespace("s3://bucket/");
        let b = cache.core.tuning.block_bytes;
        let path = Path::from("t/probed.vortex");
        // Two whole blocks and a part of a third.
        let len = 2 * b + b / 2;
        let body: Bytes = (0..len).map(|i| (i % 251) as u8).collect();
        let store = Arc::new(CountingStore::default());
        store
            .inner
            .put_opts(
                &path,
                PutPayload::from_bytes(body.clone()),
                object_store::PutOptions::default(),
            )
            .await
            .expect("put object");
        let inner: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let object = cache.object_key(&ns, &path);
        let pin = Pin::default();
        let read = |size: Option<u64>| {
            let cache = &cache;
            let (ns, path, object, inner, pin) = (&ns, &path, &object, &inner, &pin);
            async move {
                let ctx = ReadCtx {
                    ns,
                    path,
                    size,
                    object,
                    inner,
                    pin,
                };
                let stamp = cache.stamp(ns, path);
                let served = cache.read(&ctx, 0..len, &stamp).await.expect("read");
                served.parts.concat()
            }
        };

        // The first read knows the size, fetches every block once and writes
        // them; the record then names the size.
        assert_eq!(read(Some(len)).await, body.as_ref(), "first read");
        cache.wait_idle().await;
        let fetched = (
            store.gets.load(Ordering::SeqCst),
            store.bytes.load(Ordering::SeqCst),
        );
        assert_eq!(fetched.1, len, "the first read fetched each byte once");
        assert_eq!(
            cache
                .resident_info(&ns.name, &path)
                .and_then(|i| i.meta.size),
            Some(len),
            "the record names the size"
        );

        assert_eq!(read(None).await, body.as_ref(), "read without the size");
        assert_eq!(
            (
                store.gets.load(Ordering::SeqCst),
                store.bytes.load(Ordering::SeqCst)
            ),
            fetched,
            "GETs and bytes fetched: the read without the size fetched no block"
        );
    }

    /// A volume whose reads, once armed, block until released.
    #[derive(Debug, Default)]
    struct GatedVolume {
        armed: AtomicBool,
        entered: AtomicBool,
        released: std::sync::Mutex<bool>,
        release: std::sync::Condvar,
    }

    impl GatedVolume {
        fn open(&self) {
            self.armed.store(false, Ordering::SeqCst);
            *self.released.lock().expect("gate") = true;
            self.release.notify_all();
        }
    }

    /// Opens the gate when dropped, so a failed assertion does not leave a
    /// blocking thread waiting on it.
    struct OpenOnDrop(Arc<GatedVolume>);

    impl Drop for OpenOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    impl VolumeSpace for GatedVolume {
        fn space(&self, _dir: &std::path::Path) -> std::io::Result<Space> {
            if self.armed.load(Ordering::SeqCst) {
                self.entered.store(true, Ordering::SeqCst);
                let mut released = self.released.lock().expect("gate");
                while !*released {
                    released = self.release.wait(released).expect("gate");
                }
            }
            Ok(Space {
                total: 1 << 40,
                available: 1 << 40,
            })
        }
    }

    /// A budget check holds the cache's core, and with it the directory
    /// lock, while it reads the volume. `close` waits for a check in
    /// progress, so once it returns the cache's last reference releases the
    /// lock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_waits_for_a_budget_check_in_progress() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let volume = Arc::new(GatedVolume::default());
        let cache = open_with(
            NodeCacheConfig {
                volume: Arc::clone(&volume) as Arc<dyn VolumeSpace>,
                ..NodeCacheConfig::new(tmp.path(), 1 << 30)
            },
            Tuning {
                budget_check_interval: Duration::from_millis(10),
                ..Tuning::default()
            },
        )
        .await
        .expect("open");
        let gate = OpenOnDrop(Arc::clone(&volume));
        volume.armed.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !volume.entered.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline, "no budget check read the volume");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let mut closing = tokio::spawn({
            let cache = Arc::clone(&cache);
            async move { cache.close().await }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut closing)
                .await
                .is_err(),
            "the close returned while a budget check was reading the volume"
        );
        drop(gate);
        closing
            .await
            .expect("the close does not panic")
            .expect("close");

        drop(cache);
        // No await since the drop.
        let lock = std::fs::File::open(tmp.path().join("lock")).expect("open the lock file");
        lock.try_lock()
            .expect("the closed and dropped cache released the directory lock");
    }
}
