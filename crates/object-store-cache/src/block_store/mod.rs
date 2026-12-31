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

//! Where the warm tier's blocks live on disk. [`crate::NodeCache`] uses
//! append-only slab files ([`slab::SlabStore`]). The `NodeCache` above a store
//! owns admission,
//! the budget and the read-frequency estimate; a store keeps, returns and
//! verifies bytes, makes removals durable, and picks what to reclaim in its
//! own unit by that estimate.

pub(crate) mod codec;
#[cfg(unix)]
pub(crate) mod objects;
#[cfg(unix)]
pub(crate) mod read_pool;
#[cfg(unix)]
pub(crate) mod slab;

use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};

use crate::Result;

/// The identity of one cached block: the object it belongs to and the
/// block's index within it. The object's size is not part of it: it is in the
/// object's metadata ([`StoredMeta::size`]), which every entry carries. Its encoding and digest are computed once, when the key
/// is built, and shared by every clone.
#[derive(Clone)]
pub struct BlockKey {
    object: ObjectKey,
    index: u64,
    enc: Arc<[u8]>,
    digest: Digest,
}

impl BlockKey {
    /// The key of block `index` of `object`.
    #[must_use]
    pub fn new(object: ObjectKey, index: u64) -> Self {
        let mut enc = Vec::with_capacity(object.store.len() + object.path.len() + 32);
        for s in [&*object.store, &*object.path] {
            enc.extend_from_slice(&(s.len() as u64).to_le_bytes());
            enc.extend_from_slice(s.as_bytes());
        }
        enc.extend_from_slice(&object.block_size.to_le_bytes());
        enc.extend_from_slice(&index.to_le_bytes());
        let hash = blake3::hash(&enc);
        let mut d = [0u8; 16];
        d.copy_from_slice(&hash.as_bytes()[..16]);
        Self {
            object,
            index,
            enc: Arc::from(enc),
            digest: Digest(d),
        }
    }

    /// The object the block belongs to.
    #[must_use]
    pub fn object(&self) -> &ObjectKey {
        &self.object
    }

    /// The block's index within its object.
    #[must_use]
    pub fn index(&self) -> u64 {
        self.index
    }

    /// Canonical byte encoding, stored in each entry and compared on read so a
    /// digest collision is a miss rather than another block's bytes: the
    /// store and path each as a u64 length and their bytes, then the block
    /// size and index, all little-endian.
    pub(crate) fn encoded(&self) -> &Arc<[u8]> {
        &self.enc
    }

    /// A copy of the canonical encoding.
    #[must_use]
    #[cfg(any(test, feature = "test-util"))]
    pub fn encode(&self) -> Vec<u8> {
        self.enc.to_vec()
    }

    /// Parses the canonical encoding; `None` for anything else.
    #[must_use]
    pub fn decode(buf: &[u8]) -> Option<Self> {
        let mut at = 0usize;
        let mut string = || -> Option<Arc<str>> {
            let len =
                usize::try_from(u64::from_le_bytes(buf.get(at..at + 8)?.try_into().ok()?)).ok()?;
            at += 8;
            let s = std::str::from_utf8(buf.get(at..at.checked_add(len)?)?).ok()?;
            at += len;
            Some(Arc::from(s))
        };
        let store = string()?;
        let path = string()?;
        let rest = buf.get(at..)?;
        if rest.len() != 16 {
            return None;
        }
        let u = |i: usize| u64::from_le_bytes(rest[i..i + 8].try_into().unwrap_or_default());
        let object = ObjectKey {
            store,
            path,
            block_size: u(0),
        };
        Some(Self::new(object, u(8)))
    }

    /// 128-bit digest of the canonical encoding, used as the file name and
    /// the in-memory index key.
    #[must_use]
    pub fn digest(&self) -> Digest {
        self.digest
    }
}

// The encoding is a function of the key's parts and parses back to them, so
// two keys are equal exactly when their encodings are.
impl PartialEq for BlockKey {
    fn eq(&self, other: &Self) -> bool {
        self.enc == other.enc
    }
}

impl Eq for BlockKey {}

impl std::hash::Hash for BlockKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.digest.hash(state);
    }
}

impl Debug for BlockKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockKey")
            .field("store", &self.object.store)
            .field("path", &self.object.path)
            .field("block_size", &self.object.block_size)
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

/// See [`BlockKey::digest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Digest(pub [u8; 16]);

impl Digest {
    #[must_use]
    #[cfg(any(test, feature = "test-util"))]
    pub fn to_hex(&self) -> String {
        use std::fmt::Write as _;
        let mut s = String::with_capacity(32);
        for b in self.0 {
            let _ = write!(s, "{b:02x}");
        }
        s
    }

    #[must_use]
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_hex(s: &str) -> Option<Self> {
        if s.len() != 32 || !s.is_ascii() {
            return None;
        }
        let mut d = [0u8; 16];
        for (i, out) in d.iter_mut().enumerate() {
            *out = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(Digest(d))
    }
}

/// The object a block belongs to: every part of a [`BlockKey`] but the block
/// index.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObjectKey {
    pub store: Arc<str>,
    pub path: Arc<str>,
    pub block_size: u64,
}

impl ObjectKey {
    /// The key of block `index` of this object.
    #[must_use]
    pub fn block(&self, index: u64) -> BlockKey {
        BlockKey::new(self.clone(), index)
    }
}

/// The object metadata kept with every cached object, so a restarted cache
/// serves an object without asking the store: its size, e-tag, modification
/// time and version, each `None` when it is not known. A block store serves
/// an object's blocks only while its metadata holds a size.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct StoredMeta {
    pub e_tag: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
    pub version: Option<String>,
    pub size: Option<u64>,
}

impl StoredMeta {
    /// Nothing known.
    pub const NONE: StoredMeta = StoredMeta {
        e_tag: None,
        last_modified: None,
        version: None,
        size: None,
    };

    /// Appends the encoding: a flags byte (bit 0 an e-tag, bit 1 a
    /// modification time, bit 2 a version, bit 3 a size), then the time as
    /// seconds (i64) and nanoseconds (u32), then the size (u64), then the
    /// e-tag and then the version, each as a u16 length and its bytes,
    /// little-endian. With an e-tag or version
    /// longer than `u16::MAX` bytes nothing is kept (flags 0): the metadata
    /// reads back as unknown, never as an object without one.
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        fn sized(s: Option<&str>) -> Result<Option<(u16, &str)>, std::num::TryFromIntError> {
            s.map(|t| u16::try_from(t.len()).map(|len| (len, t)))
                .transpose()
        }
        let (Ok(e_tag), Ok(version)) =
            (sized(self.e_tag.as_deref()), sized(self.version.as_deref()))
        else {
            out.push(0);
            return;
        };
        let mut flags = 0u8;
        if e_tag.is_some() {
            flags |= 1;
        }
        if self.last_modified.is_some() {
            flags |= 2;
        }
        if version.is_some() {
            flags |= 4;
        }
        if self.size.is_some() {
            flags |= 8;
        }
        out.push(flags);
        if let Some(t) = self.last_modified {
            out.extend_from_slice(&t.timestamp().to_le_bytes());
            out.extend_from_slice(&t.timestamp_subsec_nanos().to_le_bytes());
        }
        if let Some(size) = self.size {
            out.extend_from_slice(&size.to_le_bytes());
        }
        for (len, t) in [e_tag, version].into_iter().flatten() {
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(t.as_bytes());
        }
    }

    /// True when both name an e-tag or both a version, those that are named
    /// on both sides are equal, and any sizes named on both sides are equal:
    /// the two are proven to be one version, not merely not known to differ.
    #[must_use]
    pub fn proves_same_version(&self, other: &StoredMeta) -> bool {
        let both = |a: &Option<String>, b: &Option<String>| a.is_some() && b.is_some();
        (both(&self.e_tag, &other.e_tag) || both(&self.version, &other.version))
            && self.same_version(other)
    }

    /// False when `other` reports a size, an e-tag or a version that
    /// differs from one this metadata reports: the two name different
    /// versions.
    #[must_use]
    pub fn same_version(&self, other: &StoredMeta) -> bool {
        let same = |a: &Option<String>, b: &Option<String>| match (a, b) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        let same_size = match (self.size, other.size) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        same_size && same(&self.e_tag, &other.e_tag) && same(&self.version, &other.version)
    }

    /// This metadata with every field `other` names and this one does not.
    #[must_use]
    pub fn merged(&self, other: &StoredMeta) -> StoredMeta {
        StoredMeta {
            e_tag: self.e_tag.clone().or_else(|| other.e_tag.clone()),
            last_modified: self.last_modified.or(other.last_modified),
            version: self.version.clone().or_else(|| other.version.clone()),
            size: self.size.or(other.size),
        }
    }

    /// The encoding alone.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    /// Parses one encoding at the start of `buf`; returns it and the number
    /// of bytes it took, or `None` for anything else.
    pub(crate) fn decode(buf: &[u8]) -> Option<(Self, usize)> {
        let flags = *buf.first()?;
        if flags & !15 != 0 {
            return None;
        }
        let mut at = 1usize;
        let mut meta = StoredMeta::NONE;
        if flags & 2 != 0 {
            let secs = i64::from_le_bytes(buf.get(at..at + 8)?.try_into().ok()?);
            let nanos = u32::from_le_bytes(buf.get(at + 8..at + 12)?.try_into().ok()?);
            meta.last_modified = Some(DateTime::<Utc>::from_timestamp(secs, nanos)?);
            at += 12;
        }
        if flags & 8 != 0 {
            meta.size = Some(u64::from_le_bytes(buf.get(at..at + 8)?.try_into().ok()?));
            at += 8;
        }
        let text = |at: &mut usize| -> Option<String> {
            let len = usize::from(u16::from_le_bytes(buf.get(*at..*at + 2)?.try_into().ok()?));
            *at += 2;
            let s = std::str::from_utf8(buf.get(*at..at.checked_add(len)?)?).ok()?;
            *at += len;
            Some(s.to_owned())
        };
        if flags & 1 != 0 {
            meta.e_tag = Some(text(&mut at)?);
        }
        if flags & 4 != 0 {
            meta.version = Some(text(&mut at)?);
        }
        Some((meta, at))
    }

    /// True when none of the size, the e-tag, the modification time and the
    /// version is known.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.e_tag.is_none()
            && self.last_modified.is_none()
            && self.version.is_none()
            && self.size.is_none()
    }
}

/// What a store knows about an object it holds blocks of: its metadata,
/// merged from every entry and index that named it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    pub meta: Arc<StoredMeta>,
    /// Number of this object's blocks in the index.
    pub blocks: u64,
}

/// Which write stream an entry comes from. Each stream appends to its own
/// open slab, so a reclaim of a slab of blocks uploaded once does not take
/// blocks that reads filled, which are read again more often.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stream {
    /// A copy of a block written through the cache to the object store.
    Upload,
    /// A block a read fetched from the object store.
    Fill,
}

/// An estimate of how often a block is read: the node cache's frequency
/// sketch. A store keeps what is read often over what is not when it chooses
/// what to reclaim. Shared, so a store can weigh its entries off the async
/// threads.
pub type BlockHeat = Arc<dyn Fn(&Digest) -> u32 + Send + Sync>;

/// What one [`BlockStore::reclaim`] call freed: bytes on disk, live block
/// bytes evicted with them, and the error that stopped it early, if any.
#[derive(Debug, Default)]
pub struct Reclaimed {
    /// Bytes freed on disk, including headers, padding and dead space.
    pub freed: u64,
    /// Live block payload bytes evicted.
    pub evicted_bytes: u64,
    pub error: Option<crate::Error>,
}

/// What one [`BlockStore::get_parts`] call read.
#[derive(Debug, Default)]
pub struct Parts {
    /// One entry per requested part, in request order: the verified bytes,
    /// or `None` for a block that is not resident, did not verify (and was
    /// dropped), was asked for an empty or out-of-range part, or was in a
    /// read that failed.
    pub found: Vec<Option<Bytes>>,
    /// The errors of the call: reads that failed, each with the number of
    /// parts it left `None`, and removals of corrupt entries that could not
    /// be made durable (zero parts).
    pub errors: Vec<PartsError>,
}

/// One error of a [`BlockStore::get_parts`] call.
#[derive(Debug)]
pub struct PartsError {
    /// Parts the error left unread.
    pub parts: usize,
    pub error: crate::Error,
}

/// Counters every store reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreCounters {
    /// Entries whose checksum, length or key did not verify on read; each was
    /// returned as a miss and dropped.
    pub corrupt_reads: u64,
    /// Block bytes of the entries evicted because they did not verify, each
    /// copy once however many reads found it.
    pub corrupt_bytes: u64,
    /// Slabs dropped at open because one of their files did not verify. A
    /// slab whose files could not be read fails the open instead.
    pub quarantined_slabs: u64,
    /// Slabs loaded at open by scanning their data, having no index: the slab
    /// being written when the process last stopped without closing the store.
    pub rescanned_slabs: u64,
    /// Slabs found at open, quarantined ones included.
    pub slabs_at_open: u64,
    /// Slabs rescanned at open whose index could not be written: they are
    /// served from the rescan, and rescanned again at the next open.
    pub unindexed_slabs: u64,
    /// Bytes of [`BlockStore::disk_bytes`] given back since the open; never
    /// decreases. Counted before the files holding them are removed.
    pub freed_bytes: u64,
    /// Bytes of [`BlockStore::disk_bytes`] whose files are being removed:
    /// counted in `freed_bytes` already, and in `disk_bytes` until removed.
    pub freeing_bytes: u64,
}

/// A place to keep immutable blocks on local disk.
///
/// Every `get` verifies the entry (key, length, CRC32C of the data) and returns
/// `Ok(None)` for an entry that does not verify, after dropping it. An `Err`
/// is an I/O failure the caller counts and serves from the object store.
///
/// No method has a default: a wrapper must forward every one.
#[async_trait]
pub trait BlockStore: Send + Sync + Debug {
    /// Stores `bytes` under `key`, with the metadata of the object the block
    /// belongs to. Returns once the entry is written. An object's resident
    /// blocks are of one version: an entry whose `meta` names another version
    /// than theirs ([`StoredMeta::same_version`]) is refused with
    /// [`Error::OtherVersion`](crate::Error::OtherVersion) and never listed.
    /// `stream` picks the open slab the entry is appended to. Returns `false`
    /// when nothing was written because the block is already listed from a
    /// copy proven to be of the same object version.
    async fn put(
        &self,
        key: &BlockKey,
        bytes: Bytes,
        meta: &StoredMeta,
        stream: Stream,
    ) -> Result<bool>;

    /// The block's bytes, verified, or `None`. The entry is returned at the
    /// length it was stored with, whatever its object's metadata holds.
    #[cfg(any(test, feature = "test-util"))]
    async fn get(&self, key: &BlockKey) -> Result<Option<Bytes>>;

    /// For each `(key, part)`, the bytes of `part` of the block of an object
    /// of `size` bytes, verified chunk by chunk, in input order. A block is
    /// served only while its object's metadata holds exactly that size; any
    /// other block is a miss, a block of an object whose size is not known
    /// among them. An entry whose length is not the block's length in an
    /// object of `size` bytes is corrupt and dropped. A failed read leaves
    /// only its own parts unread; parts that verified are still returned.
    /// `located` is set to how many of `reads` the index lists before any
    /// disk read starts, so a caller that stops waiting knows how many
    /// resident blocks it gave up on.
    async fn get_parts(
        &self,
        size: u64,
        reads: &[(BlockKey, Range<u64>)],
        located: &AtomicUsize,
    ) -> Parts;

    /// True when the index lists the block. Reads nothing from disk, so the
    /// block may still fail verification on `get`.
    #[cfg(any(test, feature = "test-util"))]
    fn contains(&self, key: &BlockKey) -> bool;

    /// Drops the entry if present. The removal survives a restart.
    #[cfg(any(test, feature = "test-util"))]
    async fn remove(&self, key: &BlockKey) -> Result<()>;

    /// Drops every resident block of `objects`, as one batch, and returns
    /// the block bytes dropped. The removal survives a restart. Blocks
    /// written after it returns are kept.
    async fn remove_objects(&self, objects: &[ObjectKey]) -> Result<u64>;

    /// Blocks of `object` the index lists. Reads nothing from disk.
    #[cfg(any(test, feature = "test-util"))]
    fn resident_blocks(&self, object: &ObjectKey) -> u64;

    /// Bytes of block data the index holds (headers and padding excluded).
    fn resident_bytes(&self) -> u64;

    /// Entries the index holds.
    fn len(&self) -> u64;

    #[cfg(any(test, feature = "test-util"))]
    fn is_empty(&self) -> bool;

    /// Bytes the store occupies on disk, headers, padding and space not yet
    /// reclaimed included: what a budget is checked against.
    fn disk_bytes(&self) -> u64;

    /// The part of [`BlockStore::disk_bytes`] reserved by `put` calls that
    /// have not returned yet. A caller that admits each put's bytes before
    /// calling it subtracts these, so a put in progress is counted once.
    fn pending_bytes(&self) -> u64;

    /// Frees space in the store's own unit (one entry, or one whole slab with
    /// every entry still in it), one unit each time `over()` holds, the units
    /// whose entries are worth the least per byte on disk by `heat` first.
    /// Stops once `over()` does not hold, nothing more can be freed now, or a
    /// unit fails to go (the error is returned with the bytes freed before
    /// it).
    async fn reclaim(&self, heat: BlockHeat, over: &(dyn Fn() -> bool + Send + Sync)) -> Reclaimed;

    /// The paths of namespace `store`, at `prefix` or under it on a segment
    /// boundary (every path for an empty prefix), the store holds at least one
    /// block of.
    fn paths_under(&self, store: &str, prefix: &str) -> Vec<Arc<str>>;
    /// The objects at `paths` of namespace `store` the store holds at least
    /// one block of: one per block size held at a path (normally one).
    fn object_keys(&self, store: &str, paths: &[Arc<str>]) -> Vec<ObjectKey>;

    /// The metadata of object `path` of namespace `store` whose blocks of
    /// `block_size` bytes the store holds.
    fn object_info(&self, store: &str, path: &str, block_size: u64) -> Option<ObjectInfo>;

    /// Merges the fields of `meta` the object's metadata does not hold into
    /// it, in memory, when the store holds blocks of the object and `meta`
    /// names the same version ([`StoredMeta::same_version`]); the next index
    /// written for the object's blocks persists it. The caller vouches that
    /// `meta` describes the object's resident blocks: a size given here makes
    /// blocks written without one servable.
    fn note_meta(&self, object: &ObjectKey, meta: &StoredMeta);

    fn counters(&self) -> StoreCounters;

    /// Flushes buffered state: seals the slabs being written and writes their
    /// indexes once their writes finish, so a clean reopen reads indexes only.
    async fn close(&self) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        bytes.iter().fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
    }

    /// The key encoding is stored in every entry and its digest names the
    /// entry in the index, so both must stay byte for byte what they are: the
    /// store and path each as a u64 length and their bytes, then the block
    /// size and index, all little-endian. The encodings are written from that
    /// layout and the digests computed with an independent BLAKE3
    /// implementation (Python `blake3`), first 16 bytes.
    #[test]
    fn block_key_encoding_and_digest_are_pinned() {
        for (store, path, block_size, index, enc, digest) in [
            (
                "s3://bucket/",
                "t/a.vortex",
                1u64 << 20,
                2u64,
                "0c0000000000000073333a2f2f6275636b65742f0a00000000000000742f612e766f7274657800001000000000000200000000000000",
                "621422f64b5b54bc3031e5f8498fc395",
            ),
            (
                "",
                "",
                1,
                0,
                "0000000000000000000000000000000001000000000000000000000000000000",
                "41a958f52de61aa7fb082b3f240f529a",
            ),
            (
                "gs://b/p/",
                "d/\u{e9} x.parquet",
                1 << 20,
                (1 << 44) - 1,
                "090000000000000067733a2f2f622f702f0e00000000000000642fc3a920782e706172717565740000100000000000ffffffffff0f0000",
                "20d5af7ed10552b0f816eeb2b3b7249c",
            ),
        ] {
            let object = ObjectKey {
                store: Arc::from(store),
                path: Arc::from(path),
                block_size,
            };
            let key = object.block(index);
            assert_eq!(hex(&key.encode()), enc, "{store:?} {path:?}");
            assert_eq!(key.digest().to_hex(), digest, "{store:?} {path:?}");
            assert_eq!(
                BlockKey::decode(&key.encode()),
                Some(key),
                "{store:?} {path:?}"
            );
        }
    }
}
