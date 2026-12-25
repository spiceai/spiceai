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

//! Packed slab files: `<dir>/slabs/slab-<id>.dat`, append-only, each entry in
//! the shared format (4 KiB header page, then the data padded to 4 KiB). A
//! node cache's `<dir>` is the blocks' folder in its directory, `blocks/`.
//!
//! - **Writes** reserve an offset in their stream's active slab under a lock
//!   and write outside it, so writes run concurrently. Uploads and read fills
//!   ([`Stream`]) each append to their own active slab, so a slab of blocks
//!   written once is reclaimed without the blocks reads filled. A full slab
//!   is sealed: once its last reserved write completes, its index
//!   (`slab-<id>.idx`: the objects its entries belong to, and the digest,
//!   offset, length and object of every entry, with a CRC32C) is written to
//!   a temporary name and renamed into place.
//! - **Open** loads every sealed slab's `.idx` (one read per slab) and scans
//!   a slab without one (a slab active at a crash) from its start, following
//!   entry lengths. An entry is listed only if its header, key and data CRC32C
//!   verify, so a torn entry is never listed, and the scan stops at the first
//!   entry that does not (a torn write, or a write that failed after
//!   reserving its region): past it, entry boundaries cannot be trusted. The
//!   entries after it are dropped. The scanned slab is then sealed and its
//!   `.idx` written; when that write fails, the slab is served from the scan
//!   and scanned again at the next open. Slabs are never appended to after a
//!   reopen, and each counts its whole file length on disk.
//! - **Quarantine.** A slab whose `.idx` does not verify, or whose `.del`
//!   holds a record that does not verify (a torn append included), is dropped
//!   at open, its `.dat` deleted first, and the other slabs open normally. An
//!   unverifiable tombstone file fails closed: skipping the bad record could
//!   bring a removed block back. A slab whose files cannot be read (an I/O
//!   error, too many open files, a permission) fails the open and keeps
//!   every file, so the cache stays off for the run and the next open tries
//!   again: serving without it would leave its entries out of the budget and
//!   out of every removal made meanwhile. Slab numbers are never reused, so a
//!   slab whose deletion failed is retried at the next open rather than
//!   overwritten.
//! - **Removal is durable.** `remove`, `remove_objects`, an entry found
//!   corrupt on read, and a copy of a block superseded by a newer copy append
//!   the entry's offset to the slab's tombstone file (`slab-<id>.del`, 12-byte
//!   records with a CRC32C each, synced, and its directory synced when the
//!   append created it), and open drops tombstoned entries. The bytes stay on
//!   disk until the slab is reclaimed, which deletes its tombstones with it.
//!   A slab whose tombstones cannot be appended is dropped whole instead, its
//!   `.dat` first, so no entry forgotten in memory is listed again at the next
//!   open. A write still running in a dropped slab neither recreates its
//!   `.dat` nor lists its entry, and the slab's bytes stay counted until the
//!   last such write ends.
//! - **Owner only.** The directory is mode `0700` and every file `0600`,
//!   whatever the process umask.
//! - **Space** is reclaimed by whole slab: [`BlockStore::reclaim`] drops the
//!   slabs with no write pending, sealed or a stream's active one, whose live
//!   entries are worth the least per byte of their file first, an entry's
//!   worth being its length times one plus its read-frequency estimate (the
//!   oldest slab on ties), with every entry still in them. A stream that
//!   stopped writing so keeps no cold blocks while the other stream's read
//!   ones go, and a cache that stopped writing can still shrink. The slabs
//!   are weighed once per call, off the async threads, and again only once
//!   that order is used up. A slab left with no live entry is deleted at
//!   once, active or not. A slab stays listed, entries and all, until its
//!   `.dat` is gone, so a removal meanwhile still tombstones its entries.
//!   There is no compaction (copying live entries out of a mostly dead
//!   slab).
//! - **CPU work runs off the async threads.** Encoding an entry and checking
//!   its CRC32C run in the same blocking task as the file I/O.
//! - **Objects.** The store keeps the digests of each object's resident
//!   blocks (namespace, path, block size) and the object's metadata, size
//!   included, rebuilt at open from the `.idx` object tables, so the node
//!   cache finds an object's size after a restart without asking the object
//!   store, and removing an object looks at its own entries only. An object
//!   table's metadata counts only for objects with a live entry in that slab,
//!   so a slab whose entries of an object were all removed never lends the
//!   object an old size or version.
//! - **One version per object at open.** Slab numbers do not follow write
//!   order across streams, and offsets within a slab follow reservation, not
//!   admission, so neither can tell which of two versions the store admitted
//!   when a crash beat a refused entry's tombstone. An object whose live
//!   entries name more than one version at open, in any slabs, keeps none of
//!   them, and nor does one with two copies of a block not both known to be
//!   of one version: a miss rather than a version the store may have
//!   refused. Their entries are tombstoned slab by slab before any scanned
//!   slab's `.idx` is written. A second crash part way through those
//!   tombstones can leave one version's entries listed at the next open, the
//!   refused one among them: still one version per object, each entry with
//!   its own bytes.
//! - **Format versions.** A slab written by another entry or index version
//!   is quarantined at open: an `.idx` of another version does not verify,
//!   and a slab without one whose first entry does not decode is dropped
//!   rather than left on disk unlisted.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
#[cfg(feature = "test-util")]
use futures::future::BoxFuture;
use lru::LruCache;
use parking_lot::{Mutex, RwLock};
use snafu::{OptionExt, ResultExt, ensure};

use super::codec::{self, HEADER_LEN, entry_len};
use super::objects::Objects;
use super::read_pool::ReadPool;
use super::{
    BlockHeat, BlockKey, BlockStore, Digest, ObjectInfo, ObjectKey, Parts, PartsError, Reclaimed,
    StoreCounters, StoredMeta, Stream,
};
use crate::Result;
use crate::error::{
    BlockTooLargeSnafu, IoSnafu, JoinSnafu, NoSlabIdSnafu, OtherVersionSnafu, ReadThreadSnafu,
};
use crate::util::{not_found_ok, owner_dir, owner_open, remove_if_exists, sync_dir, to_usize};

/// Write streams, each with its own active slab.
const STREAMS: usize = 2;

/// The slab size of each write stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    /// Slab size of the upload stream, and of the only stream when
    /// `one_stream` is set.
    pub upload_slab_bytes: u64,
    pub fill_slab_bytes: u64,
    /// Fills append to the upload stream's slab: every write shares one
    /// active slab. Only tests and benchmarks set it, to compare with two.
    #[cfg(any(test, feature = "test-util"))]
    pub one_stream: bool,
}

impl Layout {
    /// Two streams, each with slabs of `slab_bytes`.
    #[must_use]
    #[cfg(any(test, feature = "test-util"))]
    pub fn uniform(slab_bytes: u64) -> Self {
        Self {
            upload_slab_bytes: slab_bytes,
            fill_slab_bytes: slab_bytes,
            one_stream: false,
        }
    }
}

/// The slab store's subdirectory of the directory it opens in.
pub const SLAB_DIR: &str = "slabs";
/// Slab indexes loaded concurrently at open.
const OPEN_CONCURRENCY: usize = 8;
/// Most open slab descriptors kept: 8,192 slabs of 16 MiB cover 128 GiB. Reads
/// of a larger warm tier reopen the files outside the most recently used ones.
const OPEN_SLAB_FILES_MAX: u64 = 8192;
/// Fewest open slab descriptors kept, however low the open-file limit is.
const OPEN_SLAB_FILES_MIN: u64 = 16;
/// Open slab descriptors kept when the open-file limit cannot be read.
const OPEN_SLAB_FILES_UNKNOWN_LIMIT: usize = 512;

/// How many slab descriptors the store keeps open: half the process's soft
/// open-file limit, at most [`OPEN_SLAB_FILES_MAX`] and at least
/// [`OPEN_SLAB_FILES_MIN`].
///
/// A read of a slab with no open descriptor reopens the file, so the more of
/// the warm tier these cover the better; 8,192 slabs of 16 MiB are 128 GiB. Half the
/// limit leaves the other half to connections and data files; a soft limit of
/// 1,024 gives 512. `spiced` raises its soft limit to the hard limit at
/// startup, so there the result is usually the maximum.
fn open_slab_files(open_file_limit: Option<u64>) -> NonZeroUsize {
    let count = open_file_limit.map_or(OPEN_SLAB_FILES_UNKNOWN_LIMIT, |limit| {
        let clamped = (limit / 2).clamp(OPEN_SLAB_FILES_MIN, OPEN_SLAB_FILES_MAX);
        usize::try_from(clamped).unwrap_or(OPEN_SLAB_FILES_UNKNOWN_LIMIT)
    });
    NonZeroUsize::new(count).unwrap_or(NonZeroUsize::MIN)
}

/// The soft open-file limit this process runs under; `None` where it cannot be
/// read.
fn soft_open_file_limit() -> Option<u64> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `limit` is a valid, writable `rlimit` that outlives the call.
        let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) };
        (rc == 0).then_some(limit.rlim_cur)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}
const IDX_MAGIC: [u8; 4] = *b"OSCI";
const IDX_VERSION: u16 = 5;
/// Most reader-thread jobs one `get_parts` call spreads its independent reads
/// over.
const READ_TASKS: usize = 16;
/// Jobs waiting for a reader thread at most, per thread; a call that finds
/// the queue full waits for room within its caller's deadline.
const READ_QUEUE_PER_THREAD: usize = 16;
/// The reader threads' name.
const READ_THREAD_NAME: &str = "warm-tier-read";
/// Digest, offset, data length, object ordinal.
const IDX_ENTRY: usize = 16 + 8 + 4 + 4;
/// Offset and its CRC32C.
const TOMBSTONE: usize = 8 + 4;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Loc {
    slab: u32,
    offset: u64,
    data_len: u32,
    object: Arc<ObjectKey>,
}

impl Loc {
    /// True when this is the copy at `offset` of slab `slab`.
    fn is_copy(&self, slab: u32, offset: u64) -> bool {
        self.slab == slab && self.offset == offset
    }
}

#[derive(Debug, Clone)]
struct IdxEntry {
    digest: Digest,
    offset: u64,
    data_len: u32,
    object: Arc<ObjectKey>,
}

/// A sealed slab with no write pending, and its entries: ready for its `.idx`.
type ReadyIdx = Option<(u32, Arc<Vec<IdxEntry>>)>;

/// A slab's entries and the metadata of the objects they belong to.
type Listed = (Vec<IdxEntry>, Vec<(Arc<ObjectKey>, StoredMeta)>);

/// A slab a reclaim may take: its number, bytes on disk and entries.
type Candidate = (u32, u64, Arc<Vec<IdxEntry>>);

/// Where a slab is in its life. A slab's `.idx` is written only once it is
/// sealed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Takes appends: a stream's active slab.
    #[default]
    Open,
    /// Takes no more appends; its `.idx` is not written yet.
    Sealed,
    /// Its `.idx` is written, or being written.
    Indexed,
}

#[derive(Debug, Default)]
struct SlabState {
    /// End of the reserved region (only an active slab grows it).
    reserved_end: u64,
    /// Reserved writes not yet finished.
    pending: usize,
    phase: Phase,
    /// A reclaim is deleting the slab's files; no other reclaim takes it.
    reclaiming: bool,
    /// Being dropped whole ([`SlabStore::discard_slab`]), or dropped while
    /// writes were pending in it: its `.dat` is deleted and it lists no new
    /// entry. A slab dropped with writes pending leaves the map when the last
    /// of them ends.
    discarded: bool,
    /// Entries whose write completed, in completion order. Shared, so a
    /// reclaim weighs sealed slabs without copying their entries.
    entries: Arc<Vec<IdxEntry>>,
    /// Data bytes of entries the index still points at in this slab.
    live_bytes: u64,
}

impl SlabState {
    fn is_sealed(&self) -> bool {
        self.phase != Phase::Open
    }

    /// No write pending in it, and no reclaim or discard taking it.
    fn is_idle(&self) -> bool {
        self.pending == 0 && !self.reclaiming && !self.discarded
    }

    /// Stops appends to the slab.
    fn seal(&mut self) {
        if self.phase == Phase::Open {
            self.phase = Phase::Sealed;
        }
    }

    /// The slab's entries for its `.idx`, once: when it is sealed and no write
    /// is pending in it.
    fn take_ready(&mut self, id: u32) -> ReadyIdx {
        if self.phase != Phase::Sealed || self.pending > 0 || self.discarded {
            return None;
        }
        self.phase = Phase::Indexed;
        Some((id, Arc::clone(&self.entries)))
    }
}

#[derive(Debug, Default)]
struct Slabs {
    map: BTreeMap<u32, SlabState>,
    /// The active slab of each stream ([`SlabStore::lane`]).
    active: [Option<u32>; STREAMS],
    /// The next slab number; past `u32::MAX` no slab can be created.
    next_id: u64,
}

impl Slabs {
    /// Stops slab `id` being a stream's active slab.
    fn deactivate(&mut self, id: u32) {
        for active in &mut self.active {
            if *active == Some(id) {
                *active = None;
            }
        }
    }

    /// Ends one write reserved in slab `id`. Returns the slab when that was
    /// the last write of a discarded slab, which leaves the map with it: the
    /// caller stops counting its bytes on disk.
    fn end_write(&mut self, id: u32) -> Option<SlabState> {
        let state = self.map.get_mut(&id)?;
        state.pending = state.pending.saturating_sub(1);
        if state.discarded && state.pending == 0 {
            self.map.remove(&id)
        } else {
            None
        }
    }
}

/// A reserved region of a slab whose write is not recorded yet. It moves into
/// the blocking write and comes back with the result. Dropped unrecorded (the
/// `put` was cancelled, or its write panicked), it still ends the reservation,
/// after the write itself finished, so the slab can be reclaimed but is never
/// deleted under a running write.
/// Bytes on disk, and the bytes given back since the open. `freed` never
/// decreases, so a reader comparing two of its values knows whether, and by
/// how much at most, the use went down between them.
#[derive(Debug, Default)]
struct DiskUse {
    used: AtomicU64,
    /// Bytes of `used` whose files are being removed: counted in `freed`
    /// already, and still in `used` until the slab's entries are unlisted.
    freeing: AtomicU64,
    freed: AtomicU64,
}

impl DiskUse {
    fn add(&self, bytes: u64) {
        self.used.fetch_add(bytes, Ordering::SeqCst);
    }

    /// `used` goes down before `freed` goes up: a reader that loads `freed`
    /// first, then `used`, never sees the drop without the count.
    fn sub(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::SeqCst);
        self.freed.fetch_add(bytes, Ordering::SeqCst);
    }

    /// Called before a slab's files are removed: its bytes count as freed,
    /// so a volume read that sees them gone also sees them counted, and as
    /// freeing, so the capacity's reading of the use leaves them out.
    fn start_free(&self, bytes: u64) {
        self.freeing.fetch_add(bytes, Ordering::SeqCst);
        self.freed.fetch_add(bytes, Ordering::SeqCst);
    }

    /// Called once the slab's entries are unlisted. `used` goes down first,
    /// so `used - freeing` is never larger than the use.
    fn finish_free(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::SeqCst);
        self.freeing.fetch_sub(bytes, Ordering::SeqCst);
    }

    /// The files were not removed, or the slab was discarded meanwhile (which
    /// counted its bytes itself). `freed` stays: a reader then counts the use
    /// as smaller, never larger.
    fn abort_free(&self, bytes: u64) {
        self.freeing.fetch_sub(bytes, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct Reservation {
    slabs: Arc<Mutex<Slabs>>,
    disk: Arc<DiskUse>,
    id: u32,
    open: bool,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.open
            && let Some(gone) = self.slabs.lock().end_write(self.id)
        {
            self.disk.sub(gone.reserved_end);
        }
    }
}

/// An entry whose write succeeded, to list.
struct Written<'a> {
    key: &'a BlockKey,
    meta: &'a StoredMeta,
    digest: Digest,
    offset: u64,
    data_len: u32,
}

/// What listing a finished write leaves to do.
#[derive(Debug, Default)]
struct Completed {
    /// The entry was listed; false when its slab was discarded meanwhile or
    /// it was refused.
    listed: bool,
    /// The entry names another version than the object's blocks listed
    /// meanwhile: it was not listed, and is tombstoned.
    refused: bool,
    /// The older copy of the block the entry superseded (slab, offset), to
    /// tombstone.
    superseded: Option<(u32, u64)>,
    /// The slab, if it is now ready for its `.idx`.
    ready: ReadyIdx,
}

/// A put point exposed only to integration tests that reproduce a process
/// stopping between a slab write and its bookkeeping.
#[cfg(feature = "test-util")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlabPutEvent {
    Written(StoredMeta),
    Refused,
}

/// An asynchronous integration-test hook at [`SlabPutEvent`] points.
#[cfg(feature = "test-util")]
#[derive(Clone, Default)]
pub struct SlabPutHook(
    pub Option<Arc<dyn Fn(SlabPutEvent) -> BoxFuture<'static, ()> + Send + Sync>>,
);

#[cfg(feature = "test-util")]
impl std::fmt::Debug for SlabPutHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_some() {
            "SlabPutHook(set)"
        } else {
            "SlabPutHook(none)"
        })
    }
}

#[cfg(feature = "test-util")]
impl SlabPutHook {
    async fn run(&self, event: SlabPutEvent) {
        if let Some(hook) = &self.0 {
            hook(event).await;
        }
    }
}

/// Locks are taken in the order `slabs`, `index`, `objects`: none is taken
/// while one after it is held. `fds` and `tombstones` are taken with none of
/// the others held.
#[derive(Debug)]
pub struct SlabStore {
    root: PathBuf,
    /// Slab size per lane ([`SlabStore::lane`]).
    slab_bytes: [u64; STREAMS],
    #[cfg(any(test, feature = "test-util"))]
    one_stream: bool,
    /// Shared, so a reclaim weighs slabs off the async threads.
    index: Arc<RwLock<HashMap<Digest, Loc>>>,
    /// Objects with resident blocks.
    objects: Arc<Mutex<Objects>>,
    slabs: Arc<Mutex<Slabs>>,
    /// Open slab files, the least recently used closed first.
    fds: Arc<Mutex<LruCache<u32, Arc<File>>>>,
    /// Held across each batch of tombstone appends, so an append that finds
    /// a slab's `.del` already there knows the append that created it synced
    /// its directory entry.
    tombstones: Arc<Mutex<()>>,
    resident: AtomicU64,
    /// Sum of every slab's reserved region: bytes on disk, dead entries and
    /// padding included. Shared with reservations: the last write of a
    /// discarded slab stops counting it.
    disk: Arc<DiskUse>,
    /// The part of `disk` reserved by puts that have not returned.
    pending: AtomicU64,
    corrupt: AtomicU64,
    /// Block bytes of the entries counted in `corrupt`.
    corrupt_bytes: AtomicU64,
    /// Slabs dropped at open because a file of theirs did not verify or could
    /// not be read.
    quarantined: u64,
    /// Slabs loaded at open by scanning their `.dat`, having no `.idx`.
    rescanned: u64,
    /// Slabs found at open, quarantined ones included.
    slabs_at_open: u64,
    /// Slabs rescanned at open whose `.idx` could not be written, and the
    /// first such error's message.
    unindexed: u64,
    unindexed_cause: Option<String>,
    /// Entries [`BlockStore::remove_objects`] looked at.
    #[cfg(test)]
    removal_visits: AtomicU64,
    /// The threads that run reads, so the blocking reads in flight at most
    /// across every call: a stalled disk holds at most this many threads, and
    /// a call waits for one within its caller's deadline. Sized from the CPU
    /// budget, because a read of a cached block is CPU work, and more
    /// runnable threads than cores stall reads behind the scheduler.
    reads: ReadPool,
    #[cfg(feature = "test-util")]
    put_hook: Mutex<SlabPutHook>,
    #[cfg(feature = "test-util")]
    read_hook: Mutex<Option<ReadHook>>,
    #[cfg(feature = "test-util")]
    reclaim_hook: Mutex<Option<ReadHook>>,
    /// Reclaim the slab read longest ago first, by the heat as a read clock.
    #[cfg(feature = "test-util")]
    least_recently_read: std::sync::atomic::AtomicBool,
}

/// Runs on the reader thread before each blocking read of a `get_parts`
/// call: integration tests stall the disk with it.
#[cfg(feature = "test-util")]
#[derive(Clone)]
pub struct ReadHook(pub Arc<dyn Fn() + Send + Sync>);

#[cfg(feature = "test-util")]
impl std::fmt::Debug for ReadHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadHook")
    }
}

/// Hooks an open of a slab directory runs once it has tombstoned the entries
/// it drops, before it writes the `.idx` of scanned slabs: integration tests
/// stop the open there.
#[cfg(feature = "test-util")]
static SETTLE_HOOKS: Mutex<Vec<(PathBuf, ReadHook)>> = Mutex::new(Vec::new());

/// A put's reserved bytes, counted in [`SlabStore::pending_bytes`] until the
/// put returns or is dropped.
struct PendingBytes<'a> {
    counter: &'a AtomicU64,
    bytes: u64,
}

impl Drop for PendingBytes<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

fn dat_path(root: &Path, id: u32) -> PathBuf {
    root.join(format!("slab-{id:08}.dat"))
}

fn idx_path(root: &Path, id: u32) -> PathBuf {
    root.join(format!("slab-{id:08}.idx"))
}

fn del_path(root: &Path, id: u32) -> PathBuf {
    root.join(format!("slab-{id:08}.del"))
}

/// The offsets tombstoned in slab `id`. Every record must be complete and
/// verify; otherwise the caller discards the slab.
fn read_tombstones(root: &Path, id: u32) -> std::io::Result<HashSet<u64>> {
    let path = del_path(root, id);
    let buf = match std::fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashSet::new()),
        Err(e) => return Err(e),
    };
    let (records, remainder) = buf.as_chunks::<TOMBSTONE>();
    if !remainder.is_empty()
        || records
            .iter()
            .any(|record| codec::crc32c(&record[..8]).to_le_bytes() != record[8..])
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid tombstone record in {}", path.display()),
        ));
    }
    Ok(records
        .iter()
        .map(|record| {
            let [o0, o1, o2, o3, o4, o5, o6, o7, ..] = *record;
            u64::from_le_bytes([o0, o1, o2, o3, o4, o5, o6, o7])
        })
        .collect())
}

/// Appends tombstones for `offsets` of slab `id` in one write and syncs them,
/// and the directory when this append created the file. Callers serialize
/// appends (`SlabStore::tombstones`), and open syncs the directory, so a
/// `.del` found in place already has a durable directory entry.
///
/// A torn earlier append (a partial record at the end) is cut off first, so
/// the new records start on a record boundary instead of being misread. If
/// the slab was reclaimed meanwhile, the file this created is removed again:
/// a reclaim removes the `.dat` before the `.del`, so checking for the `.dat`
/// after the append leaves no tombstones without their slab, whichever ran
/// first.
fn append_tombstones(root: &Path, id: u32, offsets: &[u64]) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut buf = Vec::with_capacity(offsets.len() * TOMBSTONE);
    for o in offsets {
        let b = o.to_le_bytes();
        buf.extend_from_slice(&b);
        buf.extend_from_slice(&codec::crc32c(&b).to_le_bytes());
    }
    let path = del_path(root, id);
    let created = match std::fs::symlink_metadata(&path) {
        Ok(_) => false,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => return Err(e),
    };
    let mut f = owner_open(OpenOptions::new().create(true).append(true), &path)?;
    let len = f.metadata()?.len();
    let torn = len % TOMBSTONE as u64;
    if torn != 0 {
        f.set_len(len - torn)?;
    }
    f.write_all(&buf)?;
    f.sync_data()?;
    if created {
        sync_dir(root)?;
    }
    remove_if_slab_gone(root, id, &path)
}

/// Removes `path`, a file of slab `id` just written, when the slab's `.dat`
/// is gone: a reclaim removes the `.dat` first, so checking for it after the
/// write leaves no file without its slab, whichever ran first.
fn remove_if_slab_gone(root: &Path, id: u32, path: &Path) -> std::io::Result<()> {
    if dat_path(root, id).exists() {
        return Ok(());
    }
    remove_if_exists(path)
}

/// The error of a write into a slab dropped while the write ran.
fn discarded_error(dat: PathBuf) -> crate::Error {
    crate::Error::Io {
        action: "write",
        path: dat,
        source: std::io::Error::other(
            "the slab was dropped while the entry was written, after its tombstones could not be written",
        ),
    }
}

fn open_slab(
    fds: &Mutex<LruCache<u32, Arc<File>>>,
    root: &Path,
    id: u32,
    create: bool,
) -> std::io::Result<Arc<File>> {
    if let Some(f) = fds.lock().get(&id) {
        return Ok(Arc::clone(f));
    }
    let path = dat_path(root, id);
    let file = owner_open(
        OpenOptions::new().read(true).write(true).create(create),
        &path,
    )?;
    let file = Arc::new(file);
    let mut map = fds.lock();
    // A reclaim unlinks the slab before it drops the slab's descriptor from
    // the cache (`drop_dat`), so a file still linked here is either cached
    // before that drop or not at all. A descriptor of an unlinked file kept in
    // the cache would hold its space on the volume. The check
    // therefore runs under the lock: before it, a reclaim could unlink and drop
    // in between, and this insert would then cache the unlinked file.
    if file.metadata()?.nlink() == 0 {
        return Ok(file);
    }
    if let Some(cached) = map.get(&id) {
        return Ok(Arc::clone(cached));
    }
    map.put(id, Arc::clone(&file));
    Ok(file)
}

/// The `.idx` format (version 5), little-endian:
///
/// ```text
/// magic "OSCI", version u16, reserved u16, entry count u32, object count u32
/// objects: store length u32, store, path length u32, path, block size u64,
///          metadata (StoredMeta::encode)
/// entries: digest [16], offset u64, data length u32, object ordinal u32
/// CRC32C u32 of everything before it
/// ```
fn encode_idx(entries: &[IdxEntry], meta_of: impl Fn(&ObjectKey) -> StoredMeta) -> Vec<u8> {
    let mut ordinals: HashMap<&ObjectKey, u32> = HashMap::new();
    let mut objects: Vec<&ObjectKey> = Vec::new();
    for e in entries {
        ordinals.entry(&e.object).or_insert_with(|| {
            objects.push(&e.object);
            u32::try_from(objects.len() - 1).unwrap_or(u32::MAX)
        });
    }
    let u32_len = |n: usize| u32::try_from(n).unwrap_or(u32::MAX).to_le_bytes();
    let mut out = Vec::with_capacity(16 + objects.len() * 96 + entries.len() * IDX_ENTRY + 4);
    out.extend_from_slice(&IDX_MAGIC);
    out.extend_from_slice(&IDX_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&u32_len(entries.len()));
    out.extend_from_slice(&u32_len(objects.len()));
    for o in &objects {
        for s in [&o.store, &o.path] {
            out.extend_from_slice(&u32_len(s.len()));
            out.extend_from_slice(s.as_bytes());
        }
        out.extend_from_slice(&o.block_size.to_le_bytes());
        meta_of(o).encode_into(&mut out);
    }
    for e in entries {
        out.extend_from_slice(&e.digest.0);
        out.extend_from_slice(&e.offset.to_le_bytes());
        out.extend_from_slice(&e.data_len.to_le_bytes());
        out.extend_from_slice(&ordinals.get(&*e.object).copied().unwrap_or(0).to_le_bytes());
    }
    let crc = codec::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// A cursor over a buffer that returns `None` instead of reading past its
/// end.
struct Reader<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let out = self.buf.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(out)
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
    fn string(&mut self) -> Option<&'a str> {
        let len = self.u32()? as usize;
        std::str::from_utf8(self.take(len)?).ok()
    }
}

/// `None` for an index that does not verify or has another version; the slab
/// is then scanned.
fn decode_idx(buf: &[u8]) -> Option<Listed> {
    if buf.len() < 20 || buf[0..4] != IDX_MAGIC || buf[4..6] != IDX_VERSION.to_le_bytes() {
        return None;
    }
    let (body, crc) = buf.split_at(buf.len() - 4);
    if codec::crc32c(body).to_le_bytes() != crc {
        return None;
    }
    let mut r = Reader { buf: body, at: 8 };
    let count = r.u32()? as usize;
    let object_count = r.u32()? as usize;
    let mut objects = Vec::with_capacity(object_count.min(1 << 16));
    let mut metas = Vec::with_capacity(object_count.min(1 << 16));
    for _ in 0..object_count {
        let store = Arc::from(r.string()?);
        let path = Arc::from(r.string()?);
        let key = Arc::new(ObjectKey {
            store,
            path,
            block_size: r.u64()?,
        });
        let (meta, used) = StoredMeta::decode(r.buf.get(r.at..)?)?;
        r.at += used;
        if !meta.is_empty() {
            metas.push((Arc::clone(&key), meta));
        }
        objects.push(key);
    }
    let rest = r.take(count.checked_mul(IDX_ENTRY)?)?;
    if r.at != body.len() {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for chunk in rest.as_chunks::<IDX_ENTRY>().0 {
        let mut d = [0u8; 16];
        d.copy_from_slice(&chunk[0..16]);
        let ordinal = u32::from_le_bytes(chunk[28..32].try_into().ok()?) as usize;
        out.push(IdxEntry {
            digest: Digest(d),
            offset: u64::from_le_bytes(chunk[16..24].try_into().ok()?),
            data_len: u32::from_le_bytes(chunk[24..28].try_into().ok()?),
            object: Arc::clone(objects.get(ordinal)?),
        });
    }
    Some((out, metas))
}

fn write_idx(
    root: &Path,
    id: u32,
    entries: &[IdxEntry],
    meta_of: impl Fn(&ObjectKey) -> StoredMeta,
) -> std::io::Result<()> {
    let final_path = idx_path(root, id);
    let tmp = root.join(format!("slab-{id:08}.idx.tmp"));
    let written = owner_open(
        OpenOptions::new().write(true).create(true).truncate(true),
        &tmp,
    )
    .and_then(|mut file| {
        use std::io::Write as _;
        file.write_all(&encode_idx(entries, meta_of))?;
        // Synced before the rename, so a crash never leaves an `.idx` in
        // place whose contents are not on disk.
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, &final_path)?;
        sync_dir(root)
    });
    if let Err(e) = written {
        // A temporary left behind is counted in no budget and removed only
        // by the next open. (A directory in its place is not removed.)
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    // The slab may have been reclaimed while its index was written.
    remove_if_slab_gone(root, id, &final_path)
}

/// True when the data of the entry whose header `h` sits at `offset` matches
/// the header's CRC32C.
fn data_verifies(file: &File, offset: u64, h: &codec::Header) -> std::io::Result<bool> {
    let mut data = vec![0u8; h.data_len];
    file.read_exact_at(&mut data, offset + HEADER_LEN as u64)?;
    Ok(codec::crc32c(&data) == h.data_crc)
}

/// Walks the entries of a slab with no `.idx` from its start, following entry
/// lengths, and returns them with the file's length. An entry is listed only
/// if its header, its key and its data CRC32C verify, with its data inside
/// the file, so a torn entry (a crash mid-write) is not listed and cannot come
/// back on a later open.
///
/// The walk stops at the first entry that does not verify (a torn write, or a
/// write that failed after reserving its region). Past it, entry boundaries
/// cannot be trusted: a complete entry stored inside another entry's data
/// verifies as well as a real one, and would serve bytes that were never
/// written under its key. The entries after it are dropped, so they are
/// later misses; the file still counts its whole length on disk.
///
/// An object's metadata is its entries' merged; one whose entries name two
/// versions is listed with both, so the open drops it (see
/// [`SlabStore::assemble`]) whichever slabs hold its versions.
///
/// A slab whose first header is of another format version is an
/// [`std::io::ErrorKind::InvalidData`] error, and is quarantined: another
/// release wrote it, and nothing in it would be listed. A first entry that
/// does not verify otherwise is a write torn by a crash, like a torn tail:
/// nothing is listed and the slab is kept.
fn scan_slab(path: &Path, dead: &HashSet<u64>) -> std::io::Result<(Listed, u64)> {
    let file = owner_open(OpenOptions::new().read(true).write(true), path)?;
    let len = file.metadata()?.len();
    let page_len = HEADER_LEN as u64;
    let mut scanned = Vec::new();
    // Per object: its shared key, its entries' merged metadata, and a version
    // found to differ from it.
    let mut objects: HashMap<ObjectKey, (Arc<ObjectKey>, StoredMeta, Option<StoredMeta>)> =
        HashMap::new();
    let mut offset = 0u64;
    let mut page = vec![0u8; HEADER_LEN];
    while offset + page_len <= len {
        file.read_exact_at(&mut page, offset)?;
        let header =
            codec::decode_header(&page).filter(|h| offset + page_len + h.data_len as u64 <= len);
        let key = header
            .as_ref()
            .and_then(|h| BlockKey::decode(&codec::header_key(&page, h)));
        let (Some(h), Some(key)) = (header, key) else {
            break;
        };
        if !data_verifies(&file, offset, &h)? {
            break;
        }
        let entry_len = entry_len(h.data_len as u64);
        let object = key.object().clone();
        let meta = StoredMeta::decode(codec::header_meta(&page, &h)).map_or_default(|(m, _)| m);
        if !dead.contains(&offset) {
            let slot = objects
                .entry(object.clone())
                .or_insert_with(|| (Arc::new(object), StoredMeta::NONE, None));
            if !slot.1.same_version(&meta) {
                slot.2.get_or_insert(meta);
            } else if !meta.is_empty() {
                slot.1 = slot.1.merged(&meta);
            }
            scanned.push(IdxEntry {
                digest: key.digest(),
                offset,
                data_len: u32::try_from(h.data_len).unwrap_or(u32::MAX),
                object: Arc::clone(&slot.0),
            });
        }
        offset += entry_len;
    }
    if offset == 0 && len >= page_len {
        file.read_exact_at(&mut page, 0)?;
        if codec::other_version(&page) {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
    }
    let mut metas = Vec::with_capacity(objects.len());
    for (key, merged, other) in objects.into_values() {
        if let Some(other) = other {
            metas.push((Arc::clone(&key), other));
        }
        if !merged.is_empty() {
            metas.push((key, merged));
        }
    }
    Ok(((scanned, metas), len))
}

/// One slab found at open.
struct Loaded {
    id: u32,
    /// Its entries, tombstoned ones dropped.
    entries: Vec<IdxEntry>,
    /// The metadata of their objects; two for an object found with two
    /// versions in a scanned slab.
    metas: Vec<(Arc<ObjectKey>, StoredMeta)>,
    /// Its `.dat` file's length.
    len: u64,
    /// Scanned for want of an `.idx`: its `.idx` is written once the open
    /// has settled its entries.
    scanned: bool,
}

/// Deletes a slab's files, the `.dat` first. If the `.dat` cannot be deleted,
/// its `.idx` and `.del` stay too, so the next open quarantines it again
/// instead of loading its entries without their tombstones.
fn quarantine_slab(root: &Path, id: u32) {
    let gone = |path: PathBuf| remove_if_exists(&path).is_ok();
    if gone(dat_path(root, id)) {
        gone(idx_path(root, id));
        gone(del_path(root, id));
    }
}

/// One slab, from its `.idx` or by scanning its `.dat`. An `.idx` or `.del`
/// that does not verify is an [`std::io::ErrorKind::InvalidData`] error, and
/// the caller quarantines the slab; a file that cannot be read is any other
/// error, and fails the open.
fn load_slab(root: &Path, id: u32) -> Result<Loaded> {
    let idx = idx_path(root, id);
    let dat = dat_path(root, id);
    let dead = read_tombstones(root, id).context(IoSnafu {
        action: "read",
        path: del_path(root, id),
    })?;
    let from_idx = match std::fs::read(&idx) {
        Ok(buf) => Some(
            decode_idx(&buf)
                .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::InvalidData))
                .context(IoSnafu {
                    action: "verify",
                    path: &idx,
                })?,
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => {
            return Err(e).context(IoSnafu {
                action: "read",
                path: idx,
            });
        }
    };
    let indexed = from_idx.is_some();
    let ((mut entries, metas), len) = if let Some(listed) = from_idx {
        let len = std::fs::metadata(&dat)
            .context(IoSnafu {
                action: "stat",
                path: dat,
            })?
            .len();
        (listed, len)
    } else {
        scan_slab(&dat, &dead).context(IoSnafu {
            action: "scan",
            path: dat,
        })?
    };
    if indexed && !dead.is_empty() {
        entries.retain(|entry| !dead.contains(&entry.offset));
    }
    Ok(Loaded {
        id,
        entries,
        metas,
        len,
        scanned: !indexed,
    })
}

/// The slabs of `ids` that load; a slab whose files do not verify is
/// quarantined. The first slab that could not be read is an error, and its
/// files are left in place, since the error may pass.
fn load_slabs(root: &Path, ids: &[u32]) -> Result<Vec<Loaded>> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        match load_slab(root, id) {
            Ok(loaded) => out.push(loaded),
            Err(crate::Error::Io { source, .. })
                if source.kind() == std::io::ErrorKind::InvalidData =>
            {
                quarantine_slab(root, id);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(out)
}

/// The entry index, the older copies to tombstone per slab, and the objects
/// whose copies differ ([`index_copies`]).
type Indexed = (
    HashMap<Digest, Loc>,
    BTreeMap<u32, Vec<u64>>,
    HashSet<ObjectKey>,
);

/// The index of `loaded`'s entries, the older copies of blocks listed in
/// more than one slab (to tombstone), and the objects with two copies of a
/// block not known to be of one version.
///
/// Copies agree only when both slabs name a version for the object and the
/// two are the same version: their bytes then match, and the newest slab's
/// is kept. Otherwise they may hold different bytes: an upload's copy names
/// no version until the upload completes, so it matches any, and the slab
/// numbers of two streams do not tell which copy was written last. Such an
/// object keeps no entry: a miss, never another version's bytes.
fn index_copies(loaded: &[Loaded]) -> Indexed {
    let listed: usize = loaded.iter().map(|slab| slab.entries.len()).sum();
    let mut index: HashMap<Digest, Loc> = HashMap::with_capacity(listed);
    let mut superseded: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
    let mut differing = HashSet::new();
    let slab_meta = |id: u32, object: &ObjectKey| {
        // `loaded` is sorted by slab number.
        loaded
            .binary_search_by_key(&id, |slab| slab.id)
            .ok()
            .and_then(|at| loaded.get(at))
            .and_then(|slab| slab.metas.iter().find(|(key, _)| **key == *object))
            .map_or(&StoredMeta::NONE, |(_, meta)| meta)
    };
    for slab in loaded {
        for e in &slab.entries {
            let old = index.insert(
                e.digest,
                Loc {
                    slab: slab.id,
                    offset: e.offset,
                    data_len: e.data_len,
                    object: Arc::clone(&e.object),
                },
            );
            if let Some(old) = old {
                let (a, b) = (
                    slab_meta(old.slab, &e.object),
                    slab_meta(slab.id, &e.object),
                );
                // The rule a put skips a listed block by: an equal size
                // alone proves nothing.
                if !a.proves_same_version(b) {
                    differing.insert((*e.object).clone());
                }
                superseded.entry(old.slab).or_default().push(old.offset);
            }
        }
    }
    (index, superseded, differing)
}

impl SlabStore {
    /// The first error writing the `.idx` of a slab rescanned at open, when
    /// one could not be written ([`StoreCounters::unindexed_slabs`]).
    #[must_use]
    pub fn unindexed_cause(&self) -> Option<&str> {
        self.unindexed_cause.as_deref()
    }

    /// [`Self::open_with_layout`] with two streams of `slab_bytes` slabs.
    ///
    /// # Errors
    ///
    /// See [`Self::open_with_layout`].
    #[cfg(any(test, feature = "test-util"))]
    pub async fn open(dir: &Path, slab_bytes: u64) -> Result<Arc<Self>> {
        Self::open_with_layout(dir, Layout::uniform(slab_bytes)).await
    }

    /// Opens (creating if needed) the store under `dir`, with a slab size per
    /// stream, and rebuilds the index from the slab indexes, scanning any
    /// slab without one. A slab whose files do not verify is quarantined (see
    /// the module documentation).
    ///
    /// # Errors
    ///
    /// An I/O error creating or listing the slab directory, or reading a
    /// slab's files; the files are kept for the next open.
    pub async fn open_with_layout(dir: &Path, layout: Layout) -> Result<Arc<Self>> {
        let root = dir.join(SLAB_DIR);
        let r = root.clone();
        let ids = tokio::task::spawn_blocking(move || -> Result<Vec<u32>> {
            owner_dir(&r).context(IoSnafu {
                action: "create",
                path: r.clone(),
            })?;
            let mut ids = Vec::new();
            for entry in std::fs::read_dir(&r).context(IoSnafu {
                action: "list",
                path: r.clone(),
            })? {
                let entry = entry.context(IoSnafu {
                    action: "list",
                    path: r.clone(),
                })?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.ends_with(".tmp") {
                    let _ = std::fs::remove_file(entry.path());
                } else if let Some(id) = name
                    .strip_prefix("slab-")
                    .and_then(|s| s.strip_suffix(".dat"))
                {
                    if let Ok(id) = id.parse::<u32>() {
                        ids.push(id);
                    }
                } else if let Some(id) = name
                    .strip_prefix("slab-")
                    .and_then(|s| s.strip_suffix(".idx").or_else(|| s.strip_suffix(".del")))
                    && id.parse::<u32>().is_ok_and(|id| !dat_path(&r, id).exists())
                {
                    // An index or tombstones whose slab is gone (a reclaim
                    // raced their write): a later slab with the same number
                    // must not inherit them.
                    let _ = std::fs::remove_file(entry.path());
                }
            }
            // So a `.del` created before a crash has a durable directory
            // entry before an append finds it in place (see
            // `append_tombstones`).
            sync_dir(&r).context(IoSnafu {
                action: "sync",
                path: r,
            })?;
            ids.sort_unstable();
            Ok(ids)
        })
        .await
        .context(JoinSnafu)??;

        let per_task = ids.len().div_ceil(OPEN_CONCURRENCY).max(1);
        let mut tasks = Vec::new();
        for group in ids.chunks(per_task) {
            let group = group.to_vec();
            let r = root.clone();
            tasks.push(tokio::task::spawn_blocking(move || load_slabs(&r, &group)));
        }
        let mut loaded = Vec::with_capacity(ids.len());
        let mut unreadable = None;
        // Every load ends before the open returns, so none runs on after it.
        for t in tasks {
            match t.await.context(JoinSnafu)? {
                Ok(group) => loaded.extend(group),
                Err(error) => unreadable = unreadable.or(Some(error)),
            }
        }
        if let Some(error) = unreadable {
            return Err(error);
        }
        // Building the maps of a full cache of small entries takes seconds of
        // CPU, and settling the slabs writes files, so it runs on a blocking
        // thread like the loads, as does starting the reader threads.
        tokio::task::spawn_blocking(move || {
            // Resolving the budget the first time reads `/proc` and cgroup
            // files.
            let threads = cpu_budget::cpu_budget().warm_tier_reader_threads();
            let reads = ReadPool::new(threads, threads * READ_QUEUE_PER_THREAD, READ_THREAD_NAME)
                .context(IoSnafu {
                action: "start reader threads for",
                path: root.clone(),
            })?;
            Ok(Arc::new(Self::assemble(root, layout, &ids, loaded, reads)))
        })
        .await
        .context(JoinSnafu)?
    }

    /// The store [`Self::open_with_layout`] builds from the slabs `loaded` of
    /// the slab numbers `ids`: the entry index, the object table and the slab
    /// table. Entries that cannot be trusted are tombstoned first, and only
    /// then are the `.idx` of scanned slabs written, so a crash in between
    /// scans them again rather than listing those entries from an `.idx`.
    fn assemble(
        root: PathBuf,
        layout: Layout,
        ids: &[u32],
        mut loaded: Vec<Loaded>,
        reads: ReadPool,
    ) -> Self {
        loaded.sort_unstable_by_key(|slab| slab.id);
        let mut quarantined = (ids.len() - loaded.len()) as u64;
        let rescanned = loaded.iter().filter(|slab| slab.scanned).count() as u64;
        // Past every slab found, quarantined ones included: a slab whose
        // files could not be deleted keeps its number.
        let mut slabs = Slabs {
            next_id: ids.last().map_or(0, |&id| u64::from(id) + 1),
            ..Slabs::default()
        };

        // Object metadata, merged over the slabs that list it. A slab's object
        // table counts only for objects it still holds an entry of: one whose
        // entries of the object were all removed (an overwrite's eviction)
        // would otherwise lend the object the size and version of what it
        // was.
        //
        // A crash can leave a refused entry without its tombstone, in either
        // stream's slab, so neither slab numbers nor offsets tell which
        // version the store admitted. An object whose entries name more than
        // one version keeps none: each is tombstoned below, so none comes back
        // once the slab holding the other version is reclaimed. Comparing
        // with the merged metadata finds every pair of versions that differ.
        let mut metas: HashMap<ObjectKey, StoredMeta> = HashMap::new();
        let mut conflicted: HashSet<ObjectKey> = HashSet::new();
        for slab in &loaded {
            let live: HashSet<&ObjectKey> = slab.entries.iter().map(|e| &*e.object).collect();
            for (key, meta) in &slab.metas {
                if !live.contains(&**key) {
                    continue;
                }
                match metas.get_mut(&**key) {
                    Some(seen) if !seen.same_version(meta) => {
                        conflicted.insert((**key).clone());
                    }
                    Some(seen) => *seen = seen.merged(meta),
                    None => {
                        metas.insert((**key).clone(), meta.clone());
                    }
                }
            }
        }
        let mut dead: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
        let mut index: HashMap<Digest, Loc>;
        loop {
            if !conflicted.is_empty() {
                metas.retain(|key, _| !conflicted.contains(key));
                for slab in &mut loaded {
                    slab.entries.retain(|entry| {
                        let keep = !conflicted.contains(&*entry.object);
                        if !keep {
                            dead.entry(slab.id).or_default().push(entry.offset);
                        }
                        keep
                    });
                }
            }
            let (built, superseded, differing) = index_copies(&loaded);
            index = built;
            if differing.is_empty() {
                for (id, offsets) in superseded {
                    dead.entry(id).or_default().extend(offsets);
                }
                break;
            }
            // Dropping the objects whose copies differ leaves no copies of
            // theirs, so the next pass finds none.
            conflicted = differing;
        }
        if !dead.is_empty() {
            // A slab whose dropped entries cannot be tombstoned is
            // quarantined, so none of them can come back.
            let mut failed = Vec::new();
            for (id, offsets) in dead {
                if append_tombstones(&root, id, &offsets).is_err() {
                    quarantine_slab(&root, id);
                    failed.push(id);
                }
            }
            if !failed.is_empty() {
                quarantined += failed.len() as u64;
                loaded.retain(|slab| !failed.contains(&slab.id));
                index.retain(|_, loc| !failed.contains(&loc.slab));
            }
        }
        #[cfg(feature = "test-util")]
        {
            let hook = SETTLE_HOOKS
                .lock()
                .iter()
                .find(|(dir, _)| *dir == root)
                .map(|(_, hook)| hook.clone());
            if let Some(hook) = hook {
                (hook.0)();
            }
        }
        // A scanned slab whose `.idx` cannot be written is served from the
        // scan, and scanned again at the next open.
        let unindexed: Vec<crate::Error> = loaded
            .iter()
            .filter(|slab| slab.scanned)
            .filter_map(|slab| {
                let by_object: HashMap<&ObjectKey, &StoredMeta> = slab
                    .metas
                    .iter()
                    .map(|(key, meta)| (&**key, meta))
                    .collect();
                write_idx(&root, slab.id, &slab.entries, |object| {
                    by_object.get(object).map_or_default(|meta| (*meta).clone())
                })
                .context(IoSnafu {
                    action: "write",
                    path: idx_path(&root, slab.id),
                })
                .err()
            })
            .collect();
        let mut live: HashMap<u32, u64> = HashMap::new();
        let mut resident = 0u64;
        // Entries of one object in one slab share that slab's key: gather the
        // resident blocks' digests per such key (hashed by address, not by strings),
        // then look each up once in the object table, which hands out one
        // shared key per object.
        let mut per_key: HashMap<*const ObjectKey, (Arc<ObjectKey>, Vec<Digest>)> = HashMap::new();
        for (digest, loc) in &index {
            *live.entry(loc.slab).or_default() += u64::from(loc.data_len);
            resident += u64::from(loc.data_len);
            per_key
                .entry(Arc::as_ptr(&loc.object))
                .or_insert_with(|| (Arc::clone(&loc.object), Vec::new()))
                .1
                .push(*digest);
        }
        let mut objects = Objects::default();
        let shared: HashMap<*const ObjectKey, Arc<ObjectKey>> = per_key
            .into_iter()
            .map(|(ptr, (o, digests))| {
                let meta = metas.get(&*o).unwrap_or(&StoredMeta::NONE);
                let key = objects.acquire(&o.store, &o.path, o.block_size, digests, meta);
                (ptr, key)
            })
            .collect();
        for loc in index.values_mut() {
            if let Some(key) = shared.get(&Arc::as_ptr(&loc.object)) {
                loc.object = Arc::clone(key);
            }
        }
        let mut disk = 0u64;
        for Loaded {
            id, entries, len, ..
        } in loaded
        {
            // A reopened slab is sealed; its size on disk is its file's
            // length, holes, a torn tail and a larger earlier slab size
            // included.
            let reserved_end = len;
            disk += reserved_end;
            slabs.map.insert(
                id,
                SlabState {
                    reserved_end,
                    pending: 0,
                    phase: Phase::Indexed,
                    reclaiming: false,
                    discarded: false,
                    entries: Arc::new(entries),
                    live_bytes: live.get(&id).copied().unwrap_or(0),
                },
            );
        }
        Self {
            root,
            slab_bytes: [layout.upload_slab_bytes, layout.fill_slab_bytes],
            #[cfg(any(test, feature = "test-util"))]
            one_stream: layout.one_stream,
            index: Arc::new(RwLock::new(index)),
            objects: Arc::new(Mutex::new(objects)),
            slabs: Arc::new(Mutex::new(slabs)),
            fds: Arc::new(Mutex::new(LruCache::new(open_slab_files(
                soft_open_file_limit(),
            )))),
            tombstones: Arc::new(Mutex::new(())),
            resident: AtomicU64::new(resident),
            disk: Arc::new(DiskUse {
                used: AtomicU64::new(disk),
                freeing: AtomicU64::new(0),
                freed: AtomicU64::new(0),
            }),
            pending: AtomicU64::new(0),
            corrupt: AtomicU64::new(0),
            corrupt_bytes: AtomicU64::new(0),
            quarantined,
            rescanned,
            slabs_at_open: ids.len() as u64,
            unindexed: unindexed.len() as u64,
            unindexed_cause: unindexed.first().map(ToString::to_string),
            #[cfg(test)]
            removal_visits: AtomicU64::new(0),
            reads,
            #[cfg(feature = "test-util")]
            put_hook: Mutex::new(SlabPutHook::default()),
            #[cfg(feature = "test-util")]
            read_hook: Mutex::new(None),
            #[cfg(feature = "test-util")]
            reclaim_hook: Mutex::new(None),
            #[cfg(feature = "test-util")]
            least_recently_read: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Takes slabs by the latest read clock (the heat) of their live
    /// entries, oldest first, instead of by worth per byte.
    #[cfg(feature = "test-util")]
    pub fn set_least_recently_read(&self, on: bool) {
        self.least_recently_read.store(on, Ordering::Relaxed);
    }

    /// Installs a fault-injection hook for put crash-window tests.
    #[cfg(feature = "test-util")]
    pub fn set_put_hook(&self, hook: SlabPutHook) {
        *self.put_hook.lock() = hook;
    }

    /// Installs, or with `None` removes, the hook an open of the cache
    /// directory `dir` runs between tombstoning the entries it drops and
    /// writing the `.idx` of scanned slabs.
    #[cfg(feature = "test-util")]
    pub fn set_settle_hook(dir: &Path, hook: Option<ReadHook>) {
        let root = dir.join(SLAB_DIR);
        let mut hooks = SETTLE_HOOKS.lock();
        hooks.retain(|(at, _)| *at != root);
        if let Some(hook) = hook {
            hooks.push((root, hook));
        }
    }

    /// The threads that run this store's reads: the blocking reads in flight
    /// at most.
    #[cfg(feature = "test-util")]
    #[must_use]
    pub fn reader_threads(&self) -> usize {
        self.reads.threads()
    }

    /// Installs a hook run before each blocking read.
    #[cfg(feature = "test-util")]
    pub fn set_read_hook(&self, hook: Option<ReadHook>) {
        *self.read_hook.lock() = hook;
    }

    /// Installs a hook run by a reclaim right after it removed a slab's
    /// files.
    #[cfg(feature = "test-util")]
    pub fn set_reclaim_hook(&self, hook: Option<ReadHook>) {
        *self.reclaim_hook.lock() = hook;
    }

    /// Number of slab files.
    #[must_use]
    #[cfg(any(test, feature = "test-util"))]
    pub fn slab_count(&self) -> usize {
        self.slabs.lock().map.len()
    }

    /// The slab file and offset of the entry's first data byte. Exposed for
    /// corruption tests.
    #[must_use]
    #[cfg(any(test, feature = "test-util"))]
    pub fn data_location(&self, key: &BlockKey) -> Option<(PathBuf, u64)> {
        let loc = self.index.read().get(&key.digest())?.clone();
        Some((
            dat_path(&self.root, loc.slab),
            loc.offset + HEADER_LEN as u64,
        ))
    }

    /// Accounts for block `digest` at `loc` having left the index: one
    /// resident block of its object less, and its data bytes off `resident`
    /// and, given the slab table, off its slab's live bytes.
    fn unlisted(
        &self,
        objects: &mut Objects,
        slabs: Option<&mut Slabs>,
        digest: &Digest,
        loc: &Loc,
    ) {
        objects.release(&loc.object, digest);
        self.resident
            .fetch_sub(u64::from(loc.data_len), Ordering::Relaxed);
        if let Some(s) = slabs.and_then(|slabs| slabs.map.get_mut(&loc.slab)) {
            s.live_bytes = s.live_bytes.saturating_sub(u64::from(loc.data_len));
        }
    }

    /// Drops from the index each of `digests` whose listed copy `listed`
    /// accepts, under one hold of the locks, and returns the copies dropped.
    fn forget_where<'a>(
        &self,
        digests: impl IntoIterator<Item = &'a Digest>,
        listed: impl Fn(&Loc) -> bool,
    ) -> Vec<Loc> {
        let mut slabs = self.slabs.lock();
        let mut index = self.index.write();
        let mut objects = self.objects.lock();
        digests
            .into_iter()
            .filter_map(|d| self.unlist(&mut index, &mut objects, Some(&mut *slabs), d, &listed))
            .collect()
    }

    /// Drops `digest` from the index while it lists a copy `listed` accepts,
    /// and returns that copy. The caller holds the locks in their order.
    fn unlist(
        &self,
        index: &mut HashMap<Digest, Loc>,
        objects: &mut Objects,
        slabs: Option<&mut Slabs>,
        digest: &Digest,
        listed: impl Fn(&Loc) -> bool,
    ) -> Option<Loc> {
        if !index.get(digest).is_some_and(listed) {
            return None;
        }
        let loc = index.remove(digest)?;
        self.unlisted(objects, slabs, digest, &loc);
        Some(loc)
    }

    /// Drops the block from the index only while it still lists the copy at
    /// `read` (same slab and offset). A read that found its copy gone or
    /// corrupt must not drop a newer copy written since it looked the block
    /// up (after a reclaim took the old slab, say).
    fn forget_copy(&self, d: &Digest, read: &Loc) -> Option<Loc> {
        self.forget_where([d], |l| l.is_copy(read.slab, read.offset))
            .pop()
    }

    /// Forgets the entries, whichever copy the index lists, records their
    /// tombstones (one synced append per slab), and deletes slabs left with
    /// nothing live. Every entry is forgotten in memory whatever fails;
    /// returns the block bytes forgotten, or the first error.
    async fn forget_durably(&self, digests: &[Digest]) -> Result<u64> {
        let forgotten = self.forget_where(digests, |_| true);
        let bytes = forgotten.iter().map(|loc| u64::from(loc.data_len)).sum();
        let mut by_slab: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
        for loc in forgotten {
            by_slab.entry(loc.slab).or_default().push(loc.offset);
        }
        self.tombstone(by_slab).await?;
        Ok(bytes)
    }

    /// Records tombstones for entries no longer in the index (every slab's
    /// append in one blocking task, each synced) and deletes slabs left with
    /// nothing live. A slab whose tombstones cannot be appended is dropped
    /// whole ([`SlabStore::discard_slab`]): its entries, forgotten in memory,
    /// would otherwise be listed again at the next open. Returns the first
    /// error of a slab that could not be made durable either way.
    async fn tombstone(&self, by_slab: BTreeMap<u32, Vec<u64>>) -> Result<()> {
        if by_slab.is_empty() {
            return Ok(());
        }
        let ids: Vec<u32> = by_slab.keys().copied().collect();
        let root = self.root.clone();
        let serial = Arc::clone(&self.tombstones);
        let joined = tokio::task::spawn_blocking(move || {
            let _one = serial.lock();
            by_slab
                .into_iter()
                .map(|(id, offsets)| (id, append_tombstones(&root, id, &offsets)))
                .collect::<Vec<_>>()
        })
        .await;
        // A panicked batch leaves every slab of it unknown, so each is
        // dropped as if its append failed.
        let appended = joined.unwrap_or_else(|e| {
            ids.into_iter()
                .map(|id| (id, Err(std::io::Error::other(e.to_string()))))
                .collect()
        });
        let mut first_err = None;
        for (id, appended) in appended {
            if let Err(source) = appended {
                if self.discard_slab(id).await.is_err() {
                    first_err.get_or_insert(crate::Error::Io {
                        action: "write",
                        path: del_path(&self.root, id),
                        source,
                    });
                }
                continue;
            }
            if let Err(e) = self.delete_if_dead(id).await {
                first_err.get_or_insert(e);
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Drops slab `id` whole: deletes its `.dat` (see
    /// [`SlabStore::drop_dat`]), then forgets every entry the index lists in
    /// it, and the slab. Its `.idx` and `.del` are deleted too, or else by the
    /// next open, which deletes those of a slab without a `.dat`. A slab with
    /// writes pending stays in the map, discarded, until the last of them
    /// ends; none of them recreates its `.dat` or lists its entry (see
    /// [`BlockStore::put`]). An error deleting the `.dat` leaves the slab as
    /// it was.
    async fn discard_slab(&self, id: u32) -> Result<()> {
        // Marked before the `.dat` goes, so a write that opens the slab after
        // the delete (and so creates the file again) finds the mark.
        if let Some(s) = self.slabs.lock().map.get_mut(&id) {
            s.discarded = true;
        }
        if let Err(e) = self.drop_dat(id).await {
            if let Some(s) = self.slabs.lock().map.get_mut(&id) {
                s.discarded = false;
            }
            return Err(e);
        }
        for path in [idx_path(&self.root, id), del_path(&self.root, id)] {
            let _ = tokio::fs::remove_file(path).await;
        }
        let gone = {
            let mut slabs = self.slabs.lock();
            slabs.deactivate(id);
            let gone = match slabs.map.get_mut(&id) {
                Some(s) if s.pending > 0 => {
                    s.seal();
                    None
                }
                Some(_) => slabs.map.remove(&id),
                None => None,
            };
            let mut index = self.index.write();
            let mut objects = self.objects.lock();
            index.retain(|d, loc| {
                if loc.slab != id {
                    return true;
                }
                self.unlisted(&mut objects, None, d, loc);
                false
            });
            gone
        };
        if let Some(state) = gone {
            self.disk.sub(state.reserved_end);
        }
        Ok(())
    }

    /// Deletes a slab with no write pending and no live bytes left, sealing
    /// it if it was a stream's active slab. Its bytes
    /// stay counted until its files are gone (counted as freed before, see
    /// [`DiskUse::start_free`]); if removing them fails, the slab goes back
    /// with nothing live in it, so the next reclaim retries it first.
    async fn delete_if_dead(&self, id: u32) -> Result<()> {
        let dead = {
            let mut slabs = self.slabs.lock();
            // An active slab too: a stream that stopped writing would
            // otherwise keep the bytes of its removed entries.
            let dead = slabs
                .map
                .get(&id)
                .is_some_and(|s| s.is_idle() && s.live_bytes == 0);
            if dead {
                slabs.deactivate(id);
                slabs.map.remove(&id).map(|mut s| {
                    s.seal();
                    s
                })
            } else {
                None
            }
        };
        let Some(mut state) = dead else {
            return Ok(());
        };
        self.disk.start_free(state.reserved_end);
        if let Err(e) = self.drop_files(id).await {
            self.disk.abort_free(state.reserved_end);
            state.live_bytes = 0;
            self.slabs.lock().map.insert(id, state);
            return Err(e);
        }
        self.disk.finish_free(state.reserved_end);
        Ok(())
    }

    /// Removes the slab's `.dat`, and only then its cached descriptor, so a
    /// read opening the slab meanwhile never caches a descriptor of the
    /// removed file (see `open_slab`). Both run on a blocking thread: closing
    /// the last descriptor of the removed file frees its blocks, and the
    /// descriptor is dropped after the cache's lock is released.
    async fn drop_dat(&self, id: u32) -> Result<()> {
        let path = dat_path(&self.root, id);
        let fds = Arc::clone(&self.fds);
        tokio::task::spawn_blocking(move || {
            not_found_ok(std::fs::remove_file(&path)).context(IoSnafu {
                action: "remove",
                path,
            })?;
            let descriptor = fds.lock().pop(&id);
            drop(descriptor);
            Ok(())
        })
        .await
        .context(JoinSnafu)?
    }

    /// Removes the slab's files, the `.dat` first ([`SlabStore::drop_dat`]).
    async fn drop_files(&self, id: u32) -> Result<()> {
        self.drop_dat(id).await?;
        for path in [idx_path(&self.root, id), del_path(&self.root, id)] {
            not_found_ok(tokio::fs::remove_file(&path).await).context(IoSnafu {
                action: "remove",
                path,
            })?;
        }
        Ok(())
    }

    /// The slabs a reclaim may take, sealed or a stream's active one, each
    /// with no write pending, in the order it takes them: the least worth per
    /// byte of file first, the oldest on ties. An active slab is weighed like
    /// a sealed one, so a stream that stopped writing does not keep cold
    /// blocks while the other stream's read ones go. A slab's worth is that
    /// of its live entries, each entry's data length times one plus its
    /// read-frequency estimate; a slab of dead entries is worth 0. Weighed on
    /// a blocking thread: it reads every entry of every candidate. Each slab
    /// comes with its length when weighed. With the test-only least recently
    /// read order, the slab whose newest read is oldest goes first instead.
    async fn reclaim_order(&self, heat: BlockHeat) -> Result<VecDeque<(u32, u64)>> {
        let candidates: Vec<Candidate> = self
            .slabs
            .lock()
            .map
            .iter()
            .filter(|(_, s)| s.is_idle())
            .map(|(id, s)| (*id, s.reserved_end, Arc::clone(&s.entries)))
            .collect();
        if candidates.is_empty() {
            return Ok(VecDeque::new());
        }
        let index = Arc::clone(&self.index);
        #[cfg(feature = "test-util")]
        let by_recency = self.least_recently_read.load(Ordering::Relaxed);
        #[cfg(not(feature = "test-util"))]
        let by_recency = false;
        tokio::task::spawn_blocking(move || {
            // (value, the bytes it is compared per, id, bytes on disk).
            let mut weighed: Vec<(u128, u64, u32, u64)> = candidates
                .iter()
                .map(|(id, disk, entries)| {
                    // The index lock is taken per slab, never across the whole
                    // walk, so reads and fills are not held up behind it.
                    let index = index.read();
                    let live = entries.iter().filter(|e| {
                        index
                            .get(&e.digest)
                            .is_some_and(|l| l.is_copy(*id, e.offset))
                    });
                    if by_recency {
                        let last = live.map(|e| u128::from(heat(&e.digest))).max();
                        return (last.unwrap_or(0), 1, *id, *disk);
                    }
                    let value: u128 = live
                        .map(|e| u128::from(e.data_len) * (1 + u128::from(heat(&e.digest))))
                        .sum();
                    (value, *disk, *id, *disk)
                })
                .collect();
            // Value per byte, compared by cross-multiplying.
            weighed.sort_unstable_by(|a, b| {
                let lhs = a.0.saturating_mul(u128::from(b.1.max(1)));
                let rhs = b.0.saturating_mul(u128::from(a.1.max(1)));
                lhs.cmp(&rhs).then(a.2.cmp(&b.2))
            });
            weighed
                .into_iter()
                .map(|(_, _, id, disk)| (id, disk))
                .collect()
        })
        .await
        .context(JoinSnafu)
    }

    /// [`BlockStore::reclaim`], adding what each slab frees to `reclaimed`;
    /// stops at the first slab that fails to go.
    async fn reclaim_into(
        &self,
        heat: &BlockHeat,
        over: &(dyn Fn() -> bool + Send + Sync),
        reclaimed: &mut Reclaimed,
    ) -> Result<()> {
        let mut order = VecDeque::new();
        loop {
            if !over() {
                return Ok(());
            }
            let mut weighed = false;
            let taken = loop {
                if let Some((id, weighed_end)) = order.pop_front() {
                    match self.reclaim_slab(id, weighed_end).await? {
                        Some(bytes) => break Some(bytes),
                        None => continue,
                    }
                }
                if weighed {
                    break None;
                }
                weighed = true;
                order = self.reclaim_order(Arc::clone(heat)).await?;
            };
            match taken {
                Some((freed, evicted)) => {
                    reclaimed.freed += freed;
                    reclaimed.evicted_bytes += evicted;
                }
                None => return Ok(()),
            }
        }
    }

    /// Reclaims slab `id`, sealed or a stream's active one, dropping every
    /// entry still in it, if it is still idle (no write pending, no other
    /// reclaim on it) and still `weighed_end` long, its length when weighed:
    /// an active slab written to since may hold blocks worth more.
    /// Returns the slab's bytes on disk and live block bytes evicted, or
    /// `None` when it cannot be reclaimed now.
    async fn reclaim_slab(&self, id: u32, weighed_end: u64) -> Result<Option<(u64, u64)>> {
        let size = {
            // Marked, so no other reclaim takes it. A sealed slab takes no new
            // writes. An active slab stops being active in the same step, so
            // its stream's next write starts a new slab.
            let mut slabs = self.slabs.lock();
            let active = slabs.active.contains(&Some(id));
            let Some(state) = slabs.map.get_mut(&id).filter(|s| {
                s.is_idle() && (s.is_sealed() || active) && s.reserved_end == weighed_end
            }) else {
                return Ok(None);
            };
            state.seal();
            state.reclaiming = true;
            // Idle and sealed, so the length no longer changes.
            let size = state.reserved_end;
            slabs.deactivate(id);
            size
        };
        self.disk.start_free(size);
        // The files go first, the slab and its entries after: until the `.dat`
        // is gone, a removal still finds the entries and tombstones them, so
        // none comes back at the next open if the delete fails or the process
        // dies first.
        // A slab whose files stay is left sealed, for a later reclaim; if it
        // was active it has no `.idx` yet, and the close writes it.
        if let Err(e) = self.drop_files(id).await {
            self.disk.abort_free(size);
            if let Some(s) = self.slabs.lock().map.get_mut(&id) {
                s.reclaiming = false;
            }
            return Err(e);
        }
        #[cfg(feature = "test-util")]
        if let Some(hook) = self.reclaim_hook.lock().clone() {
            (hook.0)();
        }
        let mut slabs = self.slabs.lock();
        let Some(state) = slabs.map.remove(&id) else {
            // Discarded meanwhile, which forgot it and counted its bytes.
            self.disk.abort_free(size);
            return Ok(None);
        };
        let evicted = {
            let mut index = self.index.write();
            let mut objects = self.objects.lock();
            state
                .entries
                .iter()
                .filter_map(|e| {
                    self.unlist(&mut index, &mut objects, None, &e.digest, |l| {
                        l.is_copy(id, e.offset)
                    })
                })
                .map(|loc| u64::from(loc.data_len))
                .sum()
        };
        drop(slabs);
        self.disk.finish_free(size);
        Ok(Some((size, evicted)))
    }

    /// The lane of `stream`: the index of its active slab and slab size.
    #[cfg_attr(
        not(any(test, feature = "test-util")),
        expect(
            clippy::unused_self,
            reason = "only the test-only one-stream mode reads `self`"
        )
    )]
    fn lane(&self, stream: Stream) -> usize {
        #[cfg(any(test, feature = "test-util"))]
        if self.one_stream {
            return 0;
        }
        match stream {
            Stream::Upload => 0,
            Stream::Fill => 1,
        }
    }

    /// Reserves space for an entry of `entry_len` bytes in the active slab of
    /// `lane`; returns the reservation, the offset, and a slab that was sealed
    /// by this call and is ready for its `.idx` (no writes pending).
    fn reserve(&self, entry_len: u64, lane: usize) -> Result<(Reservation, u64, ReadyIdx)> {
        let mut slabs = self.slabs.lock();
        let mut ready = None;
        let fits = slabs.active[lane]
            .and_then(|id| slabs.map.get(&id))
            .is_some_and(|s| s.reserved_end + entry_len <= self.slab_bytes[lane]);
        if !fits {
            let id = u32::try_from(slabs.next_id)
                .ok()
                .context(NoSlabIdSnafu { path: &self.root })?;
            if let Some(old) = slabs.active[lane].take()
                && let Some(s) = slabs.map.get_mut(&old)
            {
                s.seal();
                ready = s.take_ready(old);
            }
            slabs.next_id += 1;
            slabs.map.insert(id, SlabState::default());
            slabs.active[lane] = Some(id);
        }
        let id = slabs.active[lane].unwrap_or_default();
        let state = slabs.map.entry(id).or_default();
        let offset = state.reserved_end;
        state.reserved_end += entry_len;
        self.disk.add(entry_len);
        state.pending += 1;
        let reservation = Reservation {
            slabs: Arc::clone(&self.slabs),
            disk: Arc::clone(&self.disk),
            id,
            open: true,
        };
        Ok((reservation, offset, ready))
    }

    /// Ends the write of `reservation` and lists `written`, the entry when its
    /// write succeeded: in the slab's entries and in the index, its object
    /// counted resident and an older copy of the block unlisted. Listing
    /// happens under the slab table's lock, so a discard of the slab either
    /// comes after it and forgets the entry, or before it, and the entry is
    /// not listed.
    fn complete(&self, mut reservation: Reservation, written: Option<Written<'_>>) -> Completed {
        reservation.open = false;
        let id = reservation.id;
        let mut out = Completed::default();
        let mut slabs = self.slabs.lock();
        let discarded = slabs.map.get(&id).is_none_or(|s| s.discarded);
        if let Some(w) = written.filter(|_| !discarded) {
            let object = 'listed: {
                let mut index = self.index.write();
                let mut objects = self.objects.lock();
                let k = w.key.object();
                if !objects.admits(k, w.meta) {
                    out.refused = true;
                    break 'listed None;
                }
                // The older copy is unlisted before the new one is recorded:
                // both carry the same digest. Unlisting it may drop the
                // object's record, so the metadata recorded is carried over.
                let mut kept = None;
                if let Some(old) = index.remove(&w.digest) {
                    kept = objects.meta_of(k);
                    self.unlisted(&mut objects, Some(&mut *slabs), &w.digest, &old);
                    out.superseded = Some((old.slab, old.offset));
                }
                let object = objects.acquire(&k.store, &k.path, k.block_size, [w.digest], w.meta);
                if let Some(kept) = kept {
                    objects.note_meta(k, &kept);
                }
                index.insert(
                    w.digest,
                    Loc {
                        slab: id,
                        offset: w.offset,
                        data_len: w.data_len,
                        object: Arc::clone(&object),
                    },
                );
                self.resident
                    .fetch_add(u64::from(w.data_len), Ordering::Relaxed);
                Some(object)
            };
            if let Some(object) = object {
                if let Some(state) = slabs.map.get_mut(&id) {
                    state.live_bytes += u64::from(w.data_len);
                    Arc::make_mut(&mut state.entries).push(IdxEntry {
                        digest: w.digest,
                        offset: w.offset,
                        data_len: w.data_len,
                        object,
                    });
                }
                out.listed = true;
            }
        }
        if let Some(gone) = slabs.end_write(id) {
            self.disk.sub(gone.reserved_end);
        }
        out.ready = slabs.map.get_mut(&id).and_then(|s| s.take_ready(id));
        out
    }

    /// Reads and verifies the copy of block `key` (digest `d`) at `loc`,
    /// which must be `expected` bytes long, off the async threads. A copy
    /// whose slab is gone or cut short is forgotten, and a corrupt one is
    /// tombstoned, each only while the index still lists that copy.
    #[cfg(any(test, feature = "test-util"))]
    async fn get_copy(
        &self,
        key: &BlockKey,
        d: &Digest,
        loc: Loc,
        expected: u64,
    ) -> Result<Option<Bytes>> {
        let part = 0..to_usize(expected);
        let mut parts = self
            .read_planned(1, vec![plan(0, key, *d, loc, part, expected)])
            .await;
        if let Some(failed) = parts.errors.into_iter().next() {
            return Err(failed.error);
        }
        Ok(parts.found.pop().flatten())
    }

    /// Reads the `planned` parts (positions below `n`) and settles what the
    /// reads found: copies whose slab is gone are forgotten, and corrupt ones
    /// are tombstoned together, in one durable write per slab.
    async fn read_planned(&self, n: usize, planned: Vec<Planned>) -> Parts {
        let mut parts = Parts {
            found: vec![None; n],
            ..Parts::default()
        };
        let mut corrupt = Vec::new();
        let mut plans = Vec::with_capacity(planned.len());
        for p in planned {
            match p {
                Planned::Read(plan) => plans.push(plan),
                Planned::Corrupt(digest, loc) => corrupt.push((digest, loc)),
                Planned::Invalid => {}
            }
        }
        for run in self.read_runs(coalesce(plans)).await {
            match run.read {
                Ok(reads) => {
                    for (plan, read) in run.plans.into_iter().zip(reads) {
                        match read {
                            PartRead::Verified(bytes) => parts.found[plan.pos] = Some(bytes),
                            PartRead::Gone => {
                                self.forget_copy(&plan.digest, &plan.loc);
                            }
                            PartRead::Corrupt => corrupt.push((plan.digest, plan.loc)),
                        }
                    }
                }
                Err(error) => parts.errors.push(PartsError {
                    parts: run.parts,
                    error,
                }),
            }
        }
        if let Err(error) = self.forget_corrupt(&corrupt).await {
            parts.errors.push(PartsError { parts: 0, error });
        }
        parts
    }

    /// Counts and tombstones corrupt copies, each only while the index still
    /// lists it. Tombstoned, not only forgotten, so a sealed slab's `.idx`
    /// does not list the entry again after a restart.
    async fn forget_corrupt(&self, corrupt: &[(Digest, Loc)]) -> Result<()> {
        let mut by_slab: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
        for (digest, loc) in corrupt {
            self.corrupt.fetch_add(1, Ordering::Relaxed);
            if let Some(forgotten) = self.forget_copy(digest, loc) {
                // Only the read that evicts the copy counts its bytes, so two
                // reads of one corrupt copy evict its bytes once.
                self.corrupt_bytes
                    .fetch_add(u64::from(forgotten.data_len), Ordering::Relaxed);
                by_slab
                    .entry(forgotten.slab)
                    .or_default()
                    .push(forgotten.offset);
            }
        }
        self.tombstone(by_slab).await
    }

    /// Runs `runs` as at most [`READ_TASKS`] jobs on the reader threads,
    /// each job reading its share of the runs in turn. A job whose call was
    /// dropped before it started is skipped, and one dropped mid-job stops
    /// before its next run. A run that fails, or whose job panicked, fails
    /// alone. The caller bounds the wait for a thread.
    async fn read_runs(&self, runs: Vec<Vec<PartPlan>>) -> Vec<RunRead> {
        if runs.is_empty() {
            return Vec::new();
        }
        let per_task = runs.len().div_ceil(runs.len().min(READ_TASKS));
        let mut tasks = Vec::with_capacity(runs.len().div_ceil(per_task));
        let mut runs = runs.into_iter().peekable();
        while runs.peek().is_some() {
            let share: Vec<Vec<PartPlan>> = runs.by_ref().take(per_task).collect();
            let fds = Arc::clone(&self.fds);
            let root = self.root.clone();
            let parts: usize = share.iter().map(Vec::len).sum();
            #[cfg(feature = "test-util")]
            let hook = self.read_hook.lock().clone();
            let job = self.reads.run(move |cancelled| {
                #[cfg(feature = "test-util")]
                if let Some(hook) = hook {
                    (hook.0)();
                }
                let mut reads = Vec::with_capacity(share.len());
                for run in share {
                    if cancelled() {
                        break;
                    }
                    reads.push(read_one_run(&fds, &root, run));
                }
                reads
            });
            tasks.push(async move { (parts, job.await) });
        }
        let mut out = Vec::new();
        for (parts, answered) in futures::future::join_all(tasks).await {
            match answered {
                Ok(reads) => out.extend(reads),
                Err(_) => out.push(RunRead {
                    plans: Vec::new(),
                    parts,
                    read: ReadThreadSnafu.fail(),
                }),
            }
        }
        out
    }

    async fn persist_idx(&self, ready: ReadyIdx) -> Result<()> {
        let Some((id, entries)) = ready else {
            return Ok(());
        };
        let root = self.root.clone();
        let objects = Arc::clone(&self.objects);
        tokio::task::spawn_blocking(move || {
            // An object whose blocks all left meanwhile has no metadata to
            // record; its entries are gone from the index too.
            write_idx(&root, id, &entries, |o| {
                objects.lock().meta_of(o).unwrap_or_default()
            })
        })
        .await
        .context(JoinSnafu)?
        .context(IoSnafu {
            action: "write",
            path: idx_path(&self.root, id),
        })
    }
}

/// One requested part of a located copy, checked.
enum Planned {
    Read(PartPlan),
    /// The index lists a copy of the wrong length.
    Corrupt(Digest, Loc),
    /// A part the block does not hold: a caller error, so not a reason to
    /// drop the copy.
    Invalid,
}

/// Checks `part` of block `key` (digest `digest`), whose copy is at `loc`,
/// against the block's length `expected` before any read, so a copy that
/// cannot be read is never coalesced with its neighbours. `pos` is the
/// part's position in its call.
fn plan(
    pos: usize,
    key: &BlockKey,
    digest: Digest,
    loc: Loc,
    part: Range<usize>,
    expected: u64,
) -> Planned {
    if part.start > part.end || part.end as u64 > expected {
        return Planned::Invalid;
    }
    if u64::from(loc.data_len) != expected {
        return Planned::Corrupt(digest, loc);
    }
    let Some(covering) = codec::covering(loc.data_len as usize, &part) else {
        return Planned::Invalid;
    };
    Planned::Read(PartPlan {
        pos,
        enc: Arc::clone(key.encoded()),
        digest,
        loc,
        part,
        covering,
    })
}

/// A checked part read: `part` lies within the copy at `loc`, whose length
/// is the block's, and `covering` is its chunk-aligned range.
struct PartPlan {
    pos: usize,
    enc: Arc<[u8]>,
    digest: Digest,
    loc: Loc,
    part: Range<usize>,
    covering: Range<usize>,
}

enum PartRead {
    Gone,
    Corrupt,
    Verified(Bytes),
}

/// What one run's read found, one result per plan.
struct RunRead {
    plans: Vec<PartPlan>,
    /// The parts the run covers. A task that panicked reports its runs as
    /// one, with their plans lost.
    parts: usize,
    read: Result<Vec<PartRead>>,
}

/// Groups plans, in order, into runs of adjacent entries of one slab, each
/// read with one spanning read.
fn coalesce(plans: Vec<PartPlan>) -> Vec<Vec<PartPlan>> {
    let mut runs: Vec<Vec<PartPlan>> = Vec::new();
    for plan in plans {
        if let Some(run) = runs.last_mut()
            && let Some(previous) = run.last()
            && previous.pos + 1 == plan.pos
            && previous.loc.slab == plan.loc.slab
            && previous.loc.offset + entry_len(u64::from(previous.loc.data_len)) == plan.loc.offset
        {
            run.push(plan);
        } else {
            runs.push(vec![plan]);
        }
    }
    runs
}

fn read_one_run(fds: &Mutex<LruCache<u32, Arc<File>>>, root: &Path, run: Vec<PartPlan>) -> RunRead {
    let Some(slab) = run.first().map(|plan| plan.loc.slab) else {
        return RunRead {
            plans: run,
            parts: 0,
            read: Ok(Vec::new()),
        };
    };
    let read = match open_slab(fds, root, slab, false) {
        Ok(file) => read_run(&file, &run),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(run.iter().map(|_| PartRead::Gone).collect())
        }
        Err(e) => Err(e),
    };
    RunRead {
        parts: run.len(),
        read: read.with_context(|_| IoSnafu {
            action: "read",
            path: dat_path(root, slab),
        }),
        plans: run,
    }
}

/// `len` bytes at `offset`, in a buffer of exactly that size, so a slice of it
/// holds only what was read; `None` when the file ends first.
fn read_buffer(file: &File, len: usize, offset: u64) -> std::io::Result<Option<Bytes>> {
    let mut buffer = vec![0u8; len];
    match file.read_exact_at(&mut buffer, offset) {
        Ok(()) => Ok(Some(Bytes::from(buffer))),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
        Err(e) => Err(e),
    }
}

/// Reads adjacent entries with a header read followed by one read spanning
/// only the chunks that cover their requested parts. Every returned
/// slice is backed by that spanning buffer.
/// Each entry is verified on its own, so one that does not verify leaves its
/// neighbours' results intact.
fn read_run(file: &File, run: &[PartPlan]) -> std::io::Result<Vec<PartRead>> {
    let (Some(first), Some(last)) = (run.first(), run.last()) else {
        return Ok(Vec::new());
    };

    let mut first_page = [0u8; HEADER_LEN];
    match file.read_exact_at(&mut first_page, first.loc.offset) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && run.len() > 1 => {
            return read_separately(file, run);
        }
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Ok(vec![PartRead::Corrupt]);
        }
        Err(e) => return Err(e),
    }
    let region_start = first
        .loc
        .offset
        .checked_add(HEADER_LEN as u64)
        .and_then(|at| at.checked_add(first.covering.start as u64))
        .ok_or_else(|| std::io::Error::other("read offset is out of range"))?;
    let region_end = last
        .loc
        .offset
        .checked_add(HEADER_LEN as u64)
        .and_then(|at| at.checked_add(last.covering.end as u64))
        .ok_or_else(|| std::io::Error::other("read offset is out of range"))?;
    let region_len = usize::try_from(region_end.saturating_sub(region_start))
        .map_err(|_| std::io::Error::other("read length is out of range"))?;
    let Some(region) = read_buffer(file, region_len, region_start)? else {
        if run.len() > 1 {
            return read_separately(file, run);
        }
        return Ok(vec![PartRead::Corrupt]);
    };
    Ok(run
        .iter()
        .enumerate()
        .map(|(index, plan)| {
            let page = if index == 0 {
                Some(&first_page[..])
            } else {
                plan.loc
                    .offset
                    .checked_sub(region_start)
                    .and_then(|at| usize::try_from(at).ok())
                    .and_then(|start| region.get(start..start.checked_add(HEADER_LEN)?))
            };
            page.and_then(|page| verified_part(page, &region, region_start, plan))
                .map_or(PartRead::Corrupt, PartRead::Verified)
        })
        .collect())
}

/// The requested part of `plan`'s entry, whose header page is `page` and
/// whose covering chunks lie in `region` (read from slab offset
/// `region_start`), when the header and those chunks verify.
fn verified_part(page: &[u8], region: &Bytes, region_start: u64, plan: &PartPlan) -> Option<Bytes> {
    let header = codec::decode_header(page)?;
    if header.data_len != plan.loc.data_len as usize {
        return None;
    }
    let data_start = plan
        .loc
        .offset
        .checked_add(HEADER_LEN as u64)?
        .checked_add(plan.covering.start as u64)?
        .checked_sub(region_start)
        .and_then(|at| usize::try_from(at).ok())?;
    let data = region.get(data_start..data_start.checked_add(plan.covering.len())?)?;
    if !codec::verify_part(page, &header, &plan.enc, &plan.covering, data) {
        return None;
    }
    let from = data_start + plan.part.start - plan.covering.start;
    let to = from.checked_add(plan.part.len())?;
    (to <= region.len()).then(|| region.slice(from..to))
}

fn read_separately(file: &File, run: &[PartPlan]) -> std::io::Result<Vec<PartRead>> {
    let mut out = Vec::with_capacity(run.len());
    for plan in run {
        let mut read = read_run(file, std::slice::from_ref(plan))?;
        out.push(read.pop().unwrap_or(PartRead::Corrupt));
    }
    Ok(out)
}

#[async_trait]
impl BlockStore for SlabStore {
    async fn put(
        &self,
        key: &BlockKey,
        bytes: Bytes,
        meta: &StoredMeta,
        stream: Stream,
    ) -> Result<bool> {
        let enc = Arc::clone(key.encoded());
        let entry_len = entry_len(bytes.len() as u64);
        let lane = self.lane(stream);
        let slab_bytes = self.slab_bytes[lane];
        ensure!(
            entry_len <= slab_bytes,
            BlockTooLargeSnafu {
                len: bytes.len(),
                max: to_usize(slab_bytes) - HEADER_LEN,
            }
        );
        codec::check_entry(enc.len(), bytes.len())?;
        {
            // Index before objects, the order `complete` takes them in.
            let index = self.index.read();
            let mut objects = self.objects.lock();
            // Checked again when the entry is listed: a put of another version
            // may be listed while this one is written.
            ensure!(
                objects.admits(key.object(), meta),
                OtherVersionSnafu {
                    path: &*key.object().path,
                }
            );
            // The object's recorded version is proven to be this write's (an
            // e-tag or a version named on both sides, equal) and the listed
            // copy has this write's length: a read filled the block while an
            // upload's copy was queued. The copy is kept: another would only
            // supersede it at the cost of a synced tombstone. The bytes
            // themselves are not compared; any other case is replaced.
            if index
                .get(&key.digest())
                .is_some_and(|loc| loc.data_len as usize == bytes.len())
                && objects
                    .meta_of(key.object())
                    .is_some_and(|m| m.proves_same_version(meta))
            {
                objects.note_meta(key.object(), meta);
                return Ok(false);
            }
        }
        let data_len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        let meta_enc = meta.encode();
        // No await between reserving and handing the reservation to the
        // blocking write: whatever happens to this future, the reservation
        // ends once the write does. A slab this call sealed gets its index
        // after the write.
        let (reservation, offset, sealed) = self.reserve(entry_len, lane)?;
        let id = reservation.id;
        // Held to the end of this call, so a caller that admitted the entry
        // counts it once while the call runs.
        self.pending.fetch_add(entry_len, Ordering::Relaxed);
        let _pending = PendingBytes {
            counter: &self.pending,
            bytes: entry_len,
        };

        let fds = Arc::clone(&self.fds);
        let slabs = Arc::clone(&self.slabs);
        let root = self.root.clone();
        let joined = tokio::task::spawn_blocking(move || {
            // Encoded here rather than on the async thread: it copies the
            // block and checksums it. `check_entry` above means it cannot fail.
            // One positional write per entry: header, data and padding
            // together, page-aligned at both ends.
            let written = codec::encode_entry(&enc, &meta_enc, &bytes).and_then(|entry| {
                drop(bytes);
                let dat = dat_path(&root, id);
                let file = open_slab(&fds, &root, id, true).context(IoSnafu {
                    action: "write",
                    path: &dat,
                })?;
                // A discard marks the slab before it deletes the `.dat`, so a
                // write that opened it after the delete (creating it again)
                // sees the mark, and removes what it created.
                if slabs.lock().map.get(&id).is_none_or(|s| s.discarded) {
                    drop(file);
                    let _ = std::fs::remove_file(&dat);
                    fds.lock().pop(&id);
                    return Err(discarded_error(dat));
                }
                file.write_all_at(&entry, offset).context(IoSnafu {
                    action: "write",
                    path: dat,
                })
            });
            (written, reservation)
        })
        .await;
        // A panicked write dropped its reservation, which ended it.
        let (written, reservation) = match joined {
            Ok((written, reservation)) => (written, Some(reservation)),
            Err(e) => (Err(e).context(JoinSnafu), None),
        };

        #[cfg(feature = "test-util")]
        if written.is_ok() {
            let hook = self.put_hook.lock().clone();
            hook.run(SlabPutEvent::Written(meta.clone())).await;
        }

        let entry = written.is_ok().then(|| Written {
            key,
            meta,
            digest: key.digest(),
            offset,
            data_len,
        });
        let completed = reservation.map(|r| self.complete(r, entry));
        let refused = completed.as_ref().is_some_and(|c| c.refused);
        #[cfg(feature = "test-util")]
        if refused {
            let hook = self.put_hook.lock().clone();
            hook.run(SlabPutEvent::Refused).await;
        }
        let written = match &completed {
            Some(c) if written.is_ok() && !c.listed && !refused => {
                Err(discarded_error(dat_path(&self.root, id)))
            }
            _ => written,
        };
        let (ready, superseded) = completed.map_or((None, None), |c| (c.ready, c.superseded));
        let ready_idx = self.persist_idx(ready).await;
        let sealed_idx = self.persist_idx(sealed).await;
        // The older copy is tombstoned, so it cannot come back after a restart
        // once this copy is removed; a refused entry too, so a rescan of its
        // slab does not list it.
        let mut dead = BTreeMap::<u32, Vec<u64>>::new();
        for (slab, offset) in superseded
            .into_iter()
            .chain(refused.then_some((id, offset)))
        {
            dead.entry(slab).or_default().push(offset);
        }
        let tombstoned = self.tombstone(dead).await;
        let listed = if refused {
            OtherVersionSnafu {
                path: &*key.object().path,
            }
            .fail()
        } else {
            Ok(true)
        };
        // The first error: the entry's own write, then the index writes, then
        // the tombstone, then the refusal. An index that failed is rebuilt by
        // scanning the slab at the next open.
        written
            .and(ready_idx)
            .and(sealed_idx)
            .and(tombstoned)
            .and(listed)
    }

    #[cfg(any(test, feature = "test-util"))]
    fn contains(&self, key: &BlockKey) -> bool {
        self.index.read().contains_key(&key.digest())
    }

    #[cfg(any(test, feature = "test-util"))]
    async fn get(&self, key: &BlockKey) -> Result<Option<Bytes>> {
        let d = key.digest();
        let Some(loc) = self.index.read().get(&d).cloned() else {
            return Ok(None);
        };
        let stored = u64::from(loc.data_len);
        self.get_copy(key, &d, loc, stored).await
    }

    async fn get_parts(
        &self,
        size: u64,
        reads: &[(BlockKey, Range<u64>)],
        located_out: &AtomicUsize,
    ) -> Parts {
        let located: Vec<Option<(Digest, Loc)>> = {
            let index = self.index.read();
            let objects = self.objects.lock();
            reads
                .iter()
                .map(|(key, part)| {
                    // An empty part is a caller error, never a reason to read.
                    if part.start >= part.end {
                        return None;
                    }
                    // Blocks of an object whose size is not known (an upload
                    // that has not completed, or was cut short) or is another
                    // one are never served.
                    if objects.size_of(key.object()) != Some(size) {
                        return None;
                    }
                    let digest = key.digest();
                    index.get(&digest).map(|loc| (digest, loc.clone()))
                })
                .collect()
        };
        located_out.store(located.iter().flatten().count(), Ordering::Relaxed);
        let planned = reads
            .iter()
            .zip(located)
            .enumerate()
            .filter_map(|(pos, ((key, part), located))| {
                let (digest, loc) = located?;
                let part = usize::try_from(part.start).ok()?..usize::try_from(part.end).ok()?;
                let start = key.index().saturating_mul(key.object().block_size);
                let expected = start
                    .saturating_add(key.object().block_size)
                    .min(size)
                    .saturating_sub(start);
                Some(plan(pos, key, digest, loc, part, expected))
            })
            .collect();
        self.read_planned(reads.len(), planned).await
    }

    #[cfg(any(test, feature = "test-util"))]
    async fn remove(&self, key: &BlockKey) -> Result<()> {
        self.forget_durably(&[key.digest()]).await.map(|_| ())
    }

    /// Finds the objects' entries from the per-object digests, so the cost is
    /// that of the objects' own entries, not of the whole store.
    async fn remove_objects(&self, objects: &[ObjectKey]) -> Result<u64> {
        if objects.is_empty() {
            return Ok(0);
        }
        let digests: Vec<Digest> = {
            let table = self.objects.lock();
            objects.iter().flat_map(|o| table.digests_of(o)).collect()
        };
        #[cfg(test)]
        self.removal_visits
            .fetch_add(digests.len() as u64, Ordering::Relaxed);
        self.forget_durably(&digests).await
    }

    fn resident_bytes(&self) -> u64 {
        self.resident.load(Ordering::Relaxed)
    }

    fn len(&self) -> u64 {
        self.index.read().len() as u64
    }

    #[cfg(any(test, feature = "test-util"))]
    fn is_empty(&self) -> bool {
        self.index.read().is_empty()
    }

    fn disk_bytes(&self) -> u64 {
        self.disk.used.load(Ordering::SeqCst)
    }

    fn pending_bytes(&self) -> u64 {
        self.pending.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-util"))]
    fn resident_blocks(&self, object: &ObjectKey) -> u64 {
        self.objects.lock().resident_blocks(object)
    }

    /// Takes slabs in [`SlabStore::reclaim_order`], weighed once and again
    /// only once that order is used up.
    async fn reclaim(&self, heat: BlockHeat, over: &(dyn Fn() -> bool + Send + Sync)) -> Reclaimed {
        let mut reclaimed = Reclaimed::default();
        reclaimed.error = self.reclaim_into(&heat, over, &mut reclaimed).await.err();
        reclaimed
    }

    fn paths_under(&self, store: &str, prefix: &str) -> Vec<Arc<str>> {
        self.objects.lock().paths_under(store, prefix)
    }

    fn object_keys(&self, store: &str, paths: &[Arc<str>]) -> Vec<ObjectKey> {
        let objects = self.objects.lock();
        paths
            .iter()
            .flat_map(|path| objects.of_path(store, path))
            .collect()
    }

    fn object_info(&self, store: &str, path: &str, block_size: u64) -> Option<ObjectInfo> {
        self.objects.lock().info_of(store, path, block_size)
    }

    fn note_meta(&self, object: &ObjectKey, meta: &StoredMeta) {
        self.objects.lock().note_meta(object, meta);
    }

    fn counters(&self) -> StoreCounters {
        StoreCounters {
            corrupt_reads: self.corrupt.load(Ordering::Relaxed),
            corrupt_bytes: self.corrupt_bytes.load(Ordering::Relaxed),
            quarantined_slabs: self.quarantined,
            rescanned_slabs: self.rescanned,
            slabs_at_open: self.slabs_at_open,
            unindexed_slabs: self.unindexed,
            freed_bytes: self.disk.freed.load(Ordering::SeqCst),
            freeing_bytes: self.disk.freeing.load(Ordering::SeqCst),
        }
    }

    /// Seals every stream's active slab and writes the `.idx` of each sealed
    /// slab without one once its writes finish (an active slab, or one whose
    /// reclaim could not remove its files), so a clean reopen reads indexes
    /// only.
    async fn close(&self) -> Result<()> {
        let ready: Vec<(u32, Arc<Vec<IdxEntry>>)> = {
            let mut slabs = self.slabs.lock();
            for id in std::mem::take(&mut slabs.active).into_iter().flatten() {
                if let Some(s) = slabs.map.get_mut(&id) {
                    s.seal();
                }
            }
            slabs
                .map
                .iter_mut()
                .filter(|(_, s)| !s.reclaiming)
                .filter_map(|(id, s)| s.take_ready(*id))
                .collect()
        };
        let mut first_err = Ok(());
        for ready in ready {
            let persisted = self.persist_idx(Some(ready)).await;
            first_err = first_err.and(persisted);
        }
        first_err
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_slab_files_is_half_the_limit_within_bounds() {
        let cases: [(Option<u64>, usize); 11] = [
            (None, 512),
            (Some(0), 16),
            (Some(31), 16),
            (Some(32), 16),
            (Some(34), 17),
            (Some(256), 128),
            (Some(1024), 512),
            (Some(16_384), 8192),
            (Some(16_386), 8192),
            (Some(1_048_576), 8192),
            (Some(u64::MAX), 8192),
        ];
        for (limit, want) in cases {
            assert_eq!(open_slab_files(limit).get(), want, "limit {limit:?}");
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn soft_open_file_limit_matches_the_shell() {
        let out = std::process::Command::new("sh")
            .args(["-c", "ulimit -n"])
            .output()
            .expect("run sh");
        assert!(out.status.success(), "sh failed: {out:?}");
        let text = String::from_utf8(out.stdout).expect("utf8 output");
        let text = text.trim();
        let want = if text == "unlimited" {
            libc::RLIM_INFINITY
        } else {
            text.parse::<u64>().expect("numeric ulimit")
        };
        assert_eq!(soft_open_file_limit(), Some(want), "ulimit -n said {text}");
    }

    #[tokio::test]
    async fn the_store_keeps_as_many_slab_files_open_as_the_limit_allows() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 << 20).await.expect("open");
        assert_eq!(
            store.fds.lock().cap(),
            open_slab_files(soft_open_file_limit())
        );
    }

    /// The lengths of `found`, which print far shorter than the bytes.
    fn lens(found: &[Option<Bytes>]) -> Vec<Option<usize>> {
        found.iter().map(|b| b.as_ref().map(Bytes::len)).collect()
    }

    fn object(path: &str, block_size: u64) -> ObjectKey {
        ObjectKey {
            store: "s3://bucket/".into(),
            path: path.into(),
            block_size,
        }
    }

    /// Block `i` of a 1 GiB object of 1 MiB blocks.
    fn key(i: u64) -> BlockKey {
        object("t/a.vortex", 1 << 20).block(i)
    }

    const KEY_OBJECT_SIZE: u64 = 1 << 30;

    /// Metadata naming only the object's size.
    fn sized(size: u64) -> StoredMeta {
        StoredMeta {
            size: Some(size),
            ..StoredMeta::NONE
        }
    }

    /// Block 0 of a 2 MiB object stored at 512 KiB instead of 1 MiB, then a
    /// valid block 1 right after it in the same slab: a read of both drops
    /// only block 0, durably, and serves block 1.
    #[tokio::test]
    async fn wrong_length_entry_does_not_poison_an_adjacent_entry() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 << 20).await.expect("open");
        let block = |index| object("t/a.vortex", 1 << 20).block(index);
        let (first, second) = (block(0), block(1));
        let meta = sized(2 << 20);
        let valid = Bytes::from(
            (0..1 << 20)
                .map(|i| u8::try_from(i % 241).expect("byte"))
                .collect::<Vec<_>>(),
        );
        store
            .put(
                &first,
                Bytes::from(vec![0x51; 512 << 10]),
                &meta,
                Stream::Fill,
            )
            .await
            .expect("put short entry");
        store
            .put(&second, valid.clone(), &meta, Stream::Fill)
            .await
            .expect("put valid entry");
        let (a, b) = {
            let index = store.index.read();
            let a = index.get(&first.digest()).cloned().expect("first listed");
            let b = index.get(&second.digest()).cloned().expect("second listed");
            (a, b)
        };
        assert_eq!(a.slab, b.slab, "both entries are in one slab");
        assert_eq!(
            a.offset + entry_len(u64::from(a.data_len)),
            b.offset,
            "the entries are adjacent"
        );

        let parts = store
            .get_parts(
                2 << 20,
                &[(first.clone(), 0..1 << 20), (second.clone(), 0..1 << 20)],
                &AtomicUsize::new(0),
            )
            .await;

        assert!(parts.errors.is_empty(), "{:?}", parts.errors);
        assert_eq!(lens(&parts.found), vec![None, Some(1 << 20)]);
        assert!(
            parts.found[1] == Some(valid.clone()),
            "block 1 bytes differ"
        );
        assert_eq!(store.counters().corrupt_reads, 1);
        assert_eq!(store.counters().corrupt_bytes, 512 << 10, "the short entry");
        // Another read that found the same corrupt copy evicts nothing more.
        store
            .forget_corrupt(&[(first.digest(), a)])
            .await
            .expect("forget the copy again");
        assert_eq!(store.counters().corrupt_bytes, 512 << 10, "counted once");
        assert!(!store.contains(&first));
        assert!(store.contains(&second));
        store.close().await.expect("close");
        drop(store);
        let reopened = SlabStore::open(tmp.path(), 8 << 20).await.expect("reopen");
        assert!(!reopened.contains(&first), "the short entry came back");
        let found = reopened
            .get_parts(2 << 20, &[(second, 0..1 << 20)], &AtomicUsize::new(0))
            .await
            .found;
        assert!(found == vec![Some(valid)], "block 1 after reopen");
    }

    /// A run whose slab cannot be opened fails alone: the other run's part is
    /// still returned, the error names the failed slab, and nothing is
    /// dropped.
    #[tokio::test]
    async fn failed_run_does_not_fail_other_runs() {
        let tmp = tempfile::tempdir().expect("tempdir");
        // One 1 MiB entry per slab.
        let store = SlabStore::open(tmp.path(), (1 << 20) + 8192)
            .await
            .expect("open");
        let bytes = Bytes::from(
            (0..1 << 20)
                .map(|i| u8::try_from(i % 233).expect("byte"))
                .collect::<Vec<_>>(),
        );
        let (bad, good) = (key(0), key(1));
        for k in [&bad, &good] {
            store
                .put(k, bytes.clone(), &sized(KEY_OBJECT_SIZE), Stream::Fill)
                .await
                .expect("put");
        }
        let slab_of = |k: &BlockKey| store.index.read().get(&k.digest()).expect("listed").slab;
        let (bad_slab, good_slab) = (slab_of(&bad), slab_of(&good));
        assert_ne!(bad_slab, good_slab, "the entries are in two slabs");
        // A directory where the slab file was: opening it fails, and not
        // as a missing file.
        store.fds.lock().pop(&bad_slab);
        let bad_path = dat_path(&store.root, bad_slab);
        std::fs::rename(&bad_path, tmp.path().join("moved.dat")).expect("move slab");
        std::fs::create_dir(&bad_path).expect("dir in place of slab");

        let parts = store
            .get_parts(
                KEY_OBJECT_SIZE,
                &[(bad.clone(), 0..4096), (good.clone(), 4096..8192)],
                &AtomicUsize::new(0),
            )
            .await;

        assert_eq!(lens(&parts.found), vec![None, Some(4096)]);
        assert!(
            parts.found[1] == Some(bytes.slice(4096..8192)),
            "good bytes"
        );
        assert_eq!(parts.errors.len(), 1, "{:?}", parts.errors);
        assert_eq!(parts.errors[0].parts, 1);
        let message = parts.errors[0].error.to_string();
        assert!(
            message.contains(&bad_path.display().to_string()),
            "{message}"
        );
        assert_eq!(store.counters().corrupt_reads, 0);
        assert!(store.contains(&bad), "a failed read dropped the block");
    }

    /// Empty, inverted and past-the-end parts are caller errors: they read
    /// nothing and drop nothing, alone or beside a valid part.
    #[tokio::test]
    #[expect(
        clippy::reversed_empty_ranges,
        reason = "an inverted part is under test"
    )]
    async fn invalid_parts_do_not_tombstone_entries() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 << 20).await.expect("open");
        let bytes = Bytes::from(
            (0..1 << 20)
                .map(|i| u8::try_from(i % 239).expect("byte"))
                .collect::<Vec<_>>(),
        );
        let keys = [key(0), key(1), key(2)];
        for k in &keys {
            store
                .put(k, bytes.clone(), &sized(KEY_OBJECT_SIZE), Stream::Fill)
                .await
                .expect("put");
        }

        let parts = store
            .get_parts(
                KEY_OBJECT_SIZE,
                &[
                    (keys[0].clone(), 17..17),
                    (keys[1].clone(), 23..11),
                    (keys[2].clone(), 0..(1 << 20) + 1),
                ],
                &AtomicUsize::new(0),
            )
            .await;
        assert!(parts.errors.is_empty(), "{:?}", parts.errors);
        assert_eq!(lens(&parts.found), vec![None, None, None]);
        let parts = store
            .get_parts(
                KEY_OBJECT_SIZE,
                &[(keys[0].clone(), 5..5), (keys[1].clone(), 100..200)],
                &AtomicUsize::new(0),
            )
            .await;
        assert_eq!(lens(&parts.found), vec![None, Some(100)]);
        assert!(parts.found[1] == Some(bytes.slice(100..200)), "valid part");

        assert_eq!(store.counters().corrupt_reads, 0);
        for k in &keys {
            assert!(store.contains(k));
            assert_eq!(store.get(k).await.expect("get"), Some(bytes.clone()));
        }
        store.close().await.expect("close");
        drop(store);
        let reopened = SlabStore::open(tmp.path(), 8 << 20).await.expect("reopen");
        assert_eq!(reopened.len(), 3, "an invalid part tombstoned an entry");
    }

    /// A small hit holds only the chunks it read, not a large shared buffer.
    #[tokio::test]
    async fn small_hit_holds_only_the_chunks_it_read() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 << 20).await.expect("open");
        let bytes = Bytes::from(
            (0..1 << 20)
                .map(|i| u8::try_from(i % 251).expect("byte"))
                .collect::<Vec<_>>(),
        );
        let key = key(0);
        store
            .put(&key, bytes.clone(), &sized(KEY_OBJECT_SIZE), Stream::Fill)
            .await
            .expect("put");
        let mut got = store
            .get_parts(
                KEY_OBJECT_SIZE,
                &[(key.clone(), 70_000..71_024)],
                &AtomicUsize::new(0),
            )
            .await
            .found;
        let got = got.pop().flatten().expect("resident part");
        assert_eq!(got, bytes.slice(70_000..71_024));
        let held = got
            .try_into_mut()
            .expect("the part owns its buffer outright");
        // At most two 64 KiB chunks cover a 1 KiB part.
        assert!(
            held.capacity() <= 128 << 10,
            "a 1 KiB hit holds {} bytes",
            held.capacity()
        );
    }

    /// A read that looked a block up, then found that copy's slab gone or the
    /// copy corrupt, drops the block only while the index still lists that
    /// copy. A newer copy written in between (after a reclaim took the old
    /// slab, say) stays listed and served. The read is driven from the stale
    /// location directly, so the interleaving is exact.
    #[tokio::test]
    async fn stale_read_does_not_forget_a_newer_copy() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 8 << 20).await.expect("open");
        let k = key(1);
        let d = k.digest();
        let new = Bytes::from(vec![2u8; 10_000]);
        store
            .put(
                &k,
                Bytes::from(vec![1u8; 10_000]),
                &StoredMeta::NONE,
                Stream::Fill,
            )
            .await
            .expect("put");
        let stale = store.index.read().get(&d).cloned().expect("listed");
        store
            .put(&k, new.clone(), &StoredMeta::NONE, Stream::Fill)
            .await
            .expect("put again");
        let current = store.index.read().get(&d).cloned().expect("listed");
        assert_ne!(
            (stale.slab, stale.offset),
            (current.slab, current.offset),
            "the second put wrote a second copy"
        );

        // The stale copy's slab is gone.
        let gone = Loc {
            slab: stale.slab + 1000,
            ..stale.clone()
        };
        assert_eq!(
            store.get_copy(&k, &d, gone, 10_000).await.expect("read"),
            None
        );
        assert_eq!(store.len(), 1, "a vanished stale copy dropped the block");

        // The stale copy is corrupt.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dat_path(&store.root, stale.slab))
            .expect("open slab");
        let at = stale.offset + HEADER_LEN as u64;
        let mut byte = [0u8; 1];
        file.read_exact_at(&mut byte, at).expect("read byte");
        byte[0] ^= 0xFF;
        file.write_all_at(&byte, at).expect("corrupt byte");
        drop(file);
        assert_eq!(
            store.get_copy(&k, &d, stale, 10_000).await.expect("read"),
            None
        );
        assert_eq!(
            store.counters().corrupt_reads,
            1,
            "the corrupt copy was seen"
        );

        assert_eq!(store.len(), 1, "a corrupt stale copy dropped the block");
        assert_eq!(store.get(&k).await.expect("get"), Some(new));

        // Nor did the corrupt stale copy tombstone the new one. Closed, so the
        // reopen reads the index (a rescan stops at the corrupt first entry).
        store.close().await.expect("close");
        drop(store);
        let reopened = SlabStore::open(tmp.path(), 8 << 20).await.expect("reopen");
        assert_eq!(reopened.len(), 1);
        assert_eq!(reopened.counters().quarantined_slabs, 0);
    }

    /// Removing an object looks at its own entries only, however many other
    /// objects' entries the store holds, before and after a reopen; a block
    /// written twice is one entry. Every other entry stays listed.
    #[tokio::test]
    async fn removing_an_object_visits_only_its_entries() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = SlabStore::open(tmp.path(), 64 << 10).await.expect("open");
        let block = |path: &str, index| object(path, 1 << 10).block(index);
        let others = 2_000u64;
        for i in 0..others {
            store
                .put(
                    &block(&format!("t/o{i}.vortex"), 0),
                    Bytes::from(vec![1u8; 64]),
                    &StoredMeta::NONE,
                    Stream::Fill,
                )
                .await
                .expect("put other");
        }
        for (path, index) in [
            ("t/a.vortex", 0),
            ("t/a.vortex", 1),
            ("t/a.vortex", 0),
            ("t/a.vortex", 2),
            ("t/b.vortex", 5),
            ("t/b.vortex", 6),
        ] {
            store
                .put(
                    &block(path, index),
                    Bytes::from(vec![2u8; 100]),
                    &StoredMeta::NONE,
                    Stream::Fill,
                )
                .await
                .expect("put");
        }
        assert_eq!(store.len(), others + 5);
        let object = |path: &str| {
            let keys = store.object_keys("s3://bucket/", &[path.into()]);
            assert_eq!(keys.len(), 1, "one object at {path}");
            keys
        };

        let a = object("t/a.vortex");
        store.removal_visits.store(0, Ordering::Relaxed);
        let removed = store.remove_objects(&a).await.expect("remove a");
        assert_eq!(removed, 300, "the three blocks of a");
        assert_eq!(
            store.removal_visits.load(Ordering::Relaxed),
            3,
            "entries looked at"
        );
        assert_eq!(store.len(), others + 2);
        assert!(!store.contains(&block("t/a.vortex", 0)));
        assert!(store.contains(&block("t/o0.vortex", 0)));

        store.close().await.expect("close");
        drop(store);
        let store = SlabStore::open(tmp.path(), 64 << 10).await.expect("reopen");
        assert_eq!(store.len(), others + 2);
        let b = store.object_keys("s3://bucket/", &["t/b.vortex".into()]);
        store.removal_visits.store(0, Ordering::Relaxed);
        let removed = store.remove_objects(&b).await.expect("remove b");
        assert_eq!(removed, 200, "the two blocks of b");
        assert_eq!(
            store.removal_visits.load(Ordering::Relaxed),
            2,
            "entries looked at after a reopen"
        );
        assert_eq!(store.len(), others);
        assert_eq!(
            store
                .object_keys("s3://bucket/", &["t/b.vortex".into()])
                .len(),
            0
        );
    }
}
