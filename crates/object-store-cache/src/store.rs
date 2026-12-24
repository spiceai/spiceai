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

//! The [`ObjectStore`] [`NodeCache::wrap`] returns.
//!
//! Reads of paths the `cacheable` predicate accepts go through the node
//! cache. Everything else is passed to the wrapped store unchanged: lists;
//! HEAD requests; conditions other than a single matching `If-Match`;
//! reads of rejected paths; empty or invalid
//! ranges and `get_ranges` ranges that end past the object, so the wrapped
//! store produces its own result or error; and every read of a namespace the
//! cache is off for.
//!
//! Writes, deletes, copies and renames go to the wrapped store after the
//! wrapper evicts each cacheable path they change (a delete's and a rename's
//! source, a rename's, copy's or upload's target) durably, and no fill of
//! the path is written until the store's call returns (an upload: until it
//! completes or is aborted or dropped). A deleted, renamed or overwritten
//! object is never served from blocks of what it was, before or after a
//! restart. An eviction that cannot be made durable turns the cache off for
//! the namespace and writes a discard marker, so the next open starts empty;
//! the store's call goes ahead either way, even when the marker cannot be
//! written: the cache never blocks a change. See [`Cacheable`] for what the
//! cache relies on instead.
//!
//! Write-through caching (cache on write): blocks written from an upload's
//! bytes are served only once the store holds the upload. A successful put
//! or completed multipart upload of a cacheable path serves those blocks,
//! with the object's size and the e-tag and version the store reported,
//! unless another change of the path overlapped the upload. A multipart
//! upload's blocks are written as its parts arrive, and are removed unless
//! every part it started resolved successfully and it completed; a put's
//! blocks are written once the store holds it. Neither an upload nor a read
//! waits on the cache's disk: an upload's bytes beyond the write-through
//! backlog are dropped, and a lookup of resident blocks the disk does not
//! answer in time reads the store instead. A read the store answers with
//! `NotFound`, or with another size or version than the one the read is
//! pinned to, evicts the path: its blocks are forgotten.
//!
//! Blocks are keyed by path, and each object's size is part of the
//! metadata its blocks carry, which the block store keeps per object (the
//! object's record). A read of an object whose record holds a size uses it
//! and looks its blocks up. A read of an object with no such record (no
//! resident blocks, or only blocks of an upload that has not completed)
//! looks nothing up: its first GET, which it sends anyway, is block-aligned
//! and may end past the object, which the store clamps to it, and the size
//! the store reports is the read's. Blocks whose object has no size are
//! never served. A read whose first GET fails goes to the wrapped store,
//! which returns its own answer. A `get_ranges` call learns the size from its
//! first range, and goes to the store when any range ends past the object.
//! Every fill checks the size the store reports, so a size that is no longer
//! right only sends the read to the store.
//!
//! Reads served from the cache return the object's metadata as its record
//! holds it, or as the GET that fetched its blocks reported it, and no
//! attributes. A record without a modification time (an upload reports none,
//! and an entry whose metadata did not fit beside its key has none) is
//! returned with the Unix epoch as its modification time, so a read whose
//! blocks are all resident asks the store nothing, even during an outage; a
//! read with no record at all (none to take a size from) asks it with a HEAD.
//!
//! A `get_opts` read of any size streams in chunks of one GET
//! ([`NodeCache::chunk_bytes`]), from disk or from the store. It reads the
//! first chunk before it returns, then keeps up to `gets_in_flight` chunks in
//! flight ahead of the caller and hands each out in order as it lands, so its
//! memory is bounded whatever its size and a slow consumer stops further
//! fetches. Every read is pinned to one version of
//! the object: its GETs ask for the size, e-tag and version it started on
//! (from the object's record, or its first GET), its GETs, the blocks other reads fetched for it and the object's
//! resident blocks must all name one version, and before each chunk is
//! handed out the read checks that no change of the path through the
//! wrapper started. A check that fails before any byte was
//! handed out sends the read to the store; one that fails later ends the
//! stream with an error, never with bytes of two versions. A reconcile that
//! evicts the path, or the cache turning off for the namespace, is not a
//! change: the stream reads its remaining chunks from the store, pinned, and
//! admits none of them. `get_ranges` reads its ranges a few at a time, and
//! sends the call to the store when they are of different versions.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, Result, UploadPart,
};
use parking_lot::Mutex;

use crate::block_store::{ObjectKey, StoredMeta};
use crate::node_cache::{
    Hold, Namespace, NodeCache, Pin, ReadCtx, ReadError, ReadStamp, Served, Upload,
};

/// Decides which paths of a wrapped store hold immutable objects the cache
/// may keep.
///
/// The contract: a path accepted here is written once and never overwritten
/// in place, so its bytes never change while it exists. The cache relies on
/// it and does not check cached blocks against the store again. Writes,
/// deletes, copies and renames through the wrapper evict what they change.
/// A change made around the wrapper (another process, another client of the
/// store) is seen only when a read sends a GET: its other size or version
/// evicts the path. A read served wholly from resident blocks asks the
/// store nothing, so a same-size rewrite would be served from old blocks.
/// Reject every path that can be rewritten in place (table heads, manifests,
/// logs).
///
/// The wrapper never refuses or delays a change to keep that promise: when
/// an eviction and the discard marker both fail, the change is forwarded and
/// the entries it could not remove may be listed again after a restart.
/// Under the contract they are blocks of a path that is never written again,
/// so they are never served as another object's bytes; they stay until the
/// caller's next [`NodeCache::evict_unreferenced`] or a reclaim removes them.
///
/// Uploads rely on it too. An upload's blocks are written while it runs, so
/// a crash before it completes leaves blocks with no size, which are never
/// served until a read learns the object's size from the store. If the
/// store holds other bytes at the path after the crash, whatever their size,
/// a read that learns their size is then served each of those blocks that is
/// a full block of that object, as its bytes: this needs an overwrite of the
/// path, through the wrapper or around it, followed by a crash mid-upload.
/// Cayenne never overwrites a
/// cacheable path: data files get fresh `UUIDv7` names
/// (`crates/vortex/src/persistent/sink.rs:628`, `1651-1654`) and deletion
/// vectors are `delete_{uuidv7}.arrow`
/// (`crates/cayenne/src/provider/delete/vector_io.rs:737`).
///
/// [`NodeCache::evict_unreferenced`]: crate::NodeCache::evict_unreferenced
pub type Cacheable = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// Paths one delete evicts at once: one durable removal per batch.
const DELETE_BATCH: usize = 1024;

/// Ranges of one `get_ranges` call read at once.
const RANGES_IN_FLIGHT: usize = 4;

pub(crate) struct CachedObjectStore {
    cache: Arc<NodeCache>,
    /// The caller's namespace for `inner`, which every block key carries.
    ns: Arc<Namespace>,
    inner: Arc<dyn ObjectStore>,
    cacheable: Cacheable,
}

/// The metadata of a record, or none when it has no modification time and
/// `epoch_if_unknown` is not set.
fn object_meta(
    location: &Path,
    size: u64,
    stored: &StoredMeta,
    epoch_if_unknown: bool,
) -> Option<ObjectMeta> {
    let last_modified = match stored.last_modified {
        Some(t) => t,
        None if epoch_if_unknown => chrono::DateTime::UNIX_EPOCH,
        None => return None,
    };
    Some(ObjectMeta {
        location: location.clone(),
        last_modified,
        size,
        e_tag: stored.e_tag.clone(),
        version: stored.version.clone(),
    })
}

impl CachedObjectStore {
    pub(crate) fn new(
        cache: Arc<NodeCache>,
        ns: Arc<Namespace>,
        inner: Arc<dyn ObjectStore>,
        cacheable: Cacheable,
    ) -> Self {
        Self {
            cache,
            ns,
            inner,
            cacheable,
        }
    }

    /// True for a read the cache may serve: a cacheable path of a namespace
    /// the cache is on for.
    fn serves(&self, location: &Path) -> bool {
        !self.ns.is_disabled() && (self.cacheable)(location)
    }

    /// The metadata of the object's resident blocks: its record.
    fn record(&self, location: &Path) -> Option<Arc<StoredMeta>> {
        self.cache
            .resident_info(&self.ns.name, location)
            .map(|info| info.meta)
    }

    /// A HEAD of the object, passed to the store and not counted.
    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        Ok(self
            .head_opts(location, GetOptions::new().with_head(true), false)
            .await?
            .meta)
    }

    /// A HEAD request, passed to the store; counted as a bypass when `count`.
    async fn head_opts(
        &self,
        location: &Path,
        options: GetOptions,
        count: bool,
    ) -> Result<GetResult> {
        if count {
            self.cache.count_bypass();
        }
        self.inner.get_opts(location, options).await
    }

    /// Forgets everything known of an object the store reported missing,
    /// or of another size or version than the cache holds: it was deleted or
    /// rewritten around the wrapper. Its blocks are evicted.
    async fn forget_object(&self, location: &Path) {
        self.cache.forget(&self.ns, location).await;
    }

    async fn get_opts_inner(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            return self.head_opts(location, options, true).await;
        }
        if requires_store(&options) || !self.serves(location) {
            return self.pass(location, options).await;
        }
        // Taken before any metadata is read: a change of the path through
        // the wrapper (an upload's admission among them) that starts after it
        // fails every later check.
        let stamp = self.cache.stamp(&self.ns, location);
        let record = self.record(location);
        let mut pin = record.as_deref().map_or_default(Pin::of_stored);
        if let Some(tag) = &options.if_match {
            if record.is_some() && pin.e_tag.as_ref() != Some(tag) {
                return self.pass(location, options).await;
            }
            // A cold fill must send the same condition as any fallback.
            if record.is_none() {
                pin.e_tag.clone_from(&options.if_match);
            }
            pin.caller_if_match = true;
        }
        let mut read = self.pinned(location, pin, stamp);
        let (size, range, first, served) = if let Some(size) = read.size {
            let range = match &options.range {
                None => 0..size,
                Some(r) => match r.as_range(size) {
                    Ok(r) => r,
                    Err(_) => return self.pass(location, options).await,
                },
            };
            if range.is_empty() {
                return self.pass(location, options).await;
            }
            let first = window_end(
                range.start,
                range.end,
                self.cache.chunk_bytes(),
                self.cache.block_bytes(),
            );
            match read.read_cached(range.start..first).await {
                Ok(served) => (size, range, first, served),
                Err(ReadError::Store(e)) => return Err(e),
                // The read forgot the object.
                Err(ReadError::Changed) => return self.pass(location, options).await,
            }
        } else {
            // No size known: the first chunk's GET tells it. A suffix needs
            // the size first, so it goes to the store.
            let (start, end) = match &options.range {
                None => (0, u64::MAX),
                Some(GetRange::Offset(o)) => (*o, u64::MAX),
                Some(GetRange::Bounded(r)) => (r.start, r.end),
                Some(GetRange::Suffix(_)) => return self.pass(location, options).await,
            };
            if start >= end {
                return self.pass(location, options).await;
            }
            let probed = window_end(
                start,
                end,
                self.cache.chunk_bytes(),
                self.cache.block_bytes(),
            );
            // A 412 already answers the caller's condition. Other failures
            // can be specific to the block-aligned probe.
            let served = match read.read_cached(start..probed).await {
                Ok(served) => served,
                Err(ReadError::Store(e @ object_store::Error::Precondition { .. })) => {
                    return Err(e);
                }
                Err(_) => return self.pass(location, options).await,
            };
            let Some(size) = served.version.size else {
                return self.pass(location, options).await;
            };
            let range = match &options.range {
                None => 0..size,
                Some(r) => match r.as_range(size) {
                    Ok(r) => r,
                    Err(_) => return self.pass(location, options).await,
                },
            };
            if range.is_empty() {
                return self.pass(location, options).await;
            }
            // The parts cover `start` up to the chunk's end or the object's.
            let first = probed.min(range.end);
            read.size = Some(size);
            (size, range, first, served)
        };
        let Served {
            parts,
            fetched_meta,
            warm,
            ..
        } = served;
        let stored = record.filter(|r| r.size == Some(size));
        // An upload records no modification time and a record can lack one, so
        // the epoch stands in, as Cayenne does for unknown times
        // (`crates/cayenne` `provider/table.rs`, `optimizer_rules.rs`): its
        // readers use only the size and payload, and a HEAD would fail a read
        // whose blocks are all on disk while the store is down.
        let with_time = |m: &StoredMeta| object_meta(location, size, m, false);
        let known = stored
            .as_deref()
            .and_then(with_time)
            .or_else(|| fetched_meta.as_deref().and_then(with_time))
            .or_else(|| {
                let m = stored.as_deref().or(fetched_meta.as_deref())?;
                object_meta(location, size, m, true)
            });
        let meta = if let Some(meta) = known {
            meta
        } else if options.if_match.is_some() {
            return self.pass(location, options).await;
        } else {
            self.head(location).await?
        };
        // Nothing has been handed out yet: any sign of another version sends
        // the whole read to the store. The rest of the read is pinned to the
        // metadata returned with it.
        read.pin = Pin::of(&meta, options.if_match.is_some());
        if meta.size != size || !read.agree(&read.pin) {
            self.forget_object(location).await;
            return self.pass(location, options).await;
        }
        if !self.cache.is_current(&read.stamp) {
            return self.pass(location, options).await;
        }
        // The first chunk is counted here, before the body returns it: a read
        // the checks above sent to the store is counted there instead, once.
        self.cache.count_served(&parts, warm);
        let rest = Remaining {
            read: Arc::new(read),
            next: first,
            end: range.end,
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                stream::iter(parts.into_iter().map(Ok))
                    .chain(rest.into_stream())
                    .boxed(),
            ),
            meta,
            range,
            attributes: Attributes::default(),
        })
    }

    async fn get_ranges_inner(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        // An empty list goes to the store too: whether it is an error (a
        // missing object, an unreachable store) is the store's answer.
        if ranges.is_empty() || !self.serves(location) {
            return self.pass_ranges(location, ranges).await;
        }
        let stamp = self.cache.stamp(&self.ns, location);
        let pin = self
            .record(location)
            .as_deref()
            .map_or_default(Pin::of_stored);
        let mut read = self.pinned(location, pin, stamp);
        // No size known: the first range's GET tells it.
        let mut probed = None;
        if read.size.is_none() {
            let first = ranges[0].clone();
            if first.start >= first.end {
                return self.pass_ranges(location, ranges).await;
            }
            let Ok(served) = read.read_cached(first).await else {
                return self.pass_ranges(location, ranges).await;
            };
            read.size = served.version.size;
            probed = Some(served);
        }
        let Some(size) = read.size else {
            return self.pass_ranges(location, ranges).await;
        };
        // A range that ends past the object goes to the store unchanged: some
        // stores return what there is, others an error.
        if ranges.iter().any(|r| r.start >= r.end || r.end > size) {
            return self.pass_ranges(location, ranges).await;
        }
        let rest = &ranges[usize::from(probed.is_some())..];
        // Ranges fetched by separate GETs agree on one version, or the read
        // forgets the object.
        let served: Result<Vec<Served>, ReadError> = stream::iter(rest.iter().cloned())
            .map(|r| read.read_cached(r))
            .buffered(RANGES_IN_FLIGHT)
            .try_collect()
            .await;
        let served = match served {
            Ok(served) => probed.into_iter().chain(served).collect::<Vec<_>>(),
            Err(ReadError::Store(e)) => return Err(e),
            Err(ReadError::Changed) => return self.pass_ranges(location, ranges).await,
        };
        // No change of the path started meanwhile.
        if !self.cache.is_current(&read.stamp) {
            return self.pass_ranges(location, ranges).await;
        }
        for s in &served {
            self.cache.count_served(&s.parts, s.warm);
        }
        Ok(served.into_iter().map(|s| concat(s.parts)).collect())
    }

    /// Passes a read to the store, its bytes streamed from the store and
    /// none admitted, counted as a bypass. The bytes of a cacheable path are
    /// counted as read from the store as its stream yields them. Every caller
    /// passes a read before handing out any of its bytes, so a read is
    /// counted here or as served, never both.
    async fn pass(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.cache.count_bypass();
        let mut result = self.inner.get_opts(location, options).await;
        if let Ok(got) = &mut result
            && (self.cacheable)(location)
        {
            let payload = std::mem::replace(
                &mut got.payload,
                GetResultPayload::Stream(stream::empty().boxed()),
            );
            got.payload = match payload {
                GetResultPayload::Stream(body) => {
                    let cache = Arc::clone(&self.cache);
                    GetResultPayload::Stream(
                        body.inspect_ok(move |bytes| cache.count_passed(bytes.len() as u64))
                            .boxed(),
                    )
                }
                // A file body is read by the caller, unobserved: counted by
                // the range the store reports.
                file @ GetResultPayload::File(..) => {
                    self.cache
                        .count_passed(got.range.end.saturating_sub(got.range.start));
                    file
                }
            };
        }
        result
    }

    /// [`CachedObjectStore::pass`] for `get_ranges`.
    async fn pass_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.cache.count_bypass();
        let result = self.inner.get_ranges(location, ranges).await;
        if let Ok(got) = &result
            && (self.cacheable)(location)
        {
            self.cache
                .count_passed(got.iter().map(|b| b.len() as u64).sum());
        }
        result
    }

    /// A read of `location` pinned to `pin`, of the size it names (none
    /// known: the read's first GET tells it), under `stamp`.
    fn pinned(&self, location: &Path, pin: Pin, stamp: ReadStamp) -> PinnedRead {
        PinnedRead {
            cache: Arc::clone(&self.cache),
            ns: Arc::clone(&self.ns),
            inner: Arc::clone(&self.inner),
            path: location.clone(),
            size: pin.size,
            object: self.cache.object_key(&self.ns, location),
            agreed: Mutex::new(pin.clone()),
            pin,
            stamp,
        }
    }

    /// Holds the cacheable paths of `paths` and evicts them durably. A
    /// failed eviction is counted, recorded and has turned the cache off for
    /// the namespace; the caller's change goes ahead either way.
    async fn hold(&self, paths: &[&Path]) -> Hold {
        let hold = self.cache.hold(&self.ns);
        let cacheable: Vec<Arc<str>> = paths
            .iter()
            .filter(|p| (self.cacheable)(p))
            .map(|p| Arc::from(p.as_ref()))
            .collect();
        let _evicted = hold.evict(cacheable).await;
        hold
    }
}

fn is_not_found<T>(result: &Result<T>) -> bool {
    matches!(result, Err(object_store::Error::NotFound { .. }))
}

fn requires_store(options: &GetOptions) -> bool {
    options
        .if_match
        .as_deref()
        .is_some_and(|tag| tag == "*" || tag.contains(','))
        || options.if_none_match.is_some()
        || options.if_modified_since.is_some()
        || options.if_unmodified_since.is_some()
        || options.version.is_some()
}

/// The end of the chunk of a read at `start`: at most `window` bytes on,
/// on a block boundary unless that is `end`, and past `start`.
fn window_end(start: u64, end: u64, window: u64, block: u64) -> u64 {
    let to = start.saturating_add(window);
    let aligned = to - to % block;
    if aligned > start {
        aligned.min(end)
    } else {
        to.min(end)
    }
}

/// The chunks of a streamed read after its first. Up to `gets_in_flight`
/// chunks of one GET each are read ahead of the caller, and each is handed
/// out, in order, as soon as it and the chunks before it landed, under the
/// read's stamp and pin. Each chunk is read by a task of its own, so a
/// caller that stops polling holds no block claim; dropping the stream
/// aborts the chunks not yet handed out.
struct Remaining {
    read: Arc<PinnedRead>,
    next: u64,
    end: u64,
}

/// One read of an object under one stamp: a `get_opts` (its first chunk and
/// its stream) or a `get_ranges`. Every range it reads is pinned to `pin`
/// and must be of the version the ranges read before it are of; a range of
/// another version means the object changed, and the read forgets it.
struct PinnedRead {
    cache: Arc<NodeCache>,
    ns: Arc<Namespace>,
    inner: Arc<dyn ObjectStore>,
    path: Path,
    /// `None` until the read learned the object's size.
    size: Option<u64>,
    object: ObjectKey,
    /// The version each GET asks for.
    pin: Pin,
    /// The version of every range read so far, as far as it is known.
    agreed: Mutex<Pin>,
    stamp: ReadStamp,
}

impl PinnedRead {
    fn ctx(&self) -> ReadCtx<'_> {
        ReadCtx {
            ns: &self.ns,
            path: &self.path,
            size: self.size,
            object: &self.object,
            inner: &self.inner,
            pin: &self.pin,
        }
    }

    /// Reads `range` through the cache.
    async fn read_cached(&self, range: Range<u64>) -> Result<Served, ReadError> {
        let read = self.cache.read(&self.ctx(), range, &self.stamp).await;
        self.settle(read).await
    }

    /// Reads `range` through the cache while the stamp is current; once the
    /// cache dropped the object's blocks or turned off, from the store.
    async fn read(&self, range: Range<u64>) -> Result<Served, ReadError> {
        if self.cache.is_current(&self.stamp) {
            return self.read_cached(range).await;
        }
        let read = self.cache.read_uncached(&self.ctx(), range).await;
        self.settle(read).await
    }

    /// `read`, unless it is of another version than the ranges read before
    /// it; the object is forgotten when the read shows it changed.
    async fn settle(&self, read: Result<Served, ReadError>) -> Result<Served, ReadError> {
        let read = read.and_then(|served| {
            if self.agree(&served.version) {
                Ok(served)
            } else {
                Err(ReadError::Changed)
            }
        });
        if matches!(read, Err(ReadError::Changed))
            || (self.size.is_some()
                && matches!(
                    read,
                    Err(ReadError::Store(object_store::Error::Precondition { .. }))
                ))
        {
            self.cache.forget(&self.ns, &self.path).await;
        }
        read
    }

    /// Narrows the version every range read so far is of to `version`:
    /// false when it names another one.
    fn agree(&self, version: &Pin) -> bool {
        self.agreed.lock().narrow_pin(version)
    }
}

/// A spawned chunk read, aborted when dropped.
struct ChunkTask(tokio::task::JoinHandle<Result<Served, ReadError>>);

impl std::future::Future for ChunkTask {
    type Output = Result<Served, ReadError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx).map(|joined| {
            joined.unwrap_or_else(|e| Err(ReadError::Store(crate::node_cache::join_error(&e))))
        })
    }
}

impl Drop for ChunkTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Remaining {
    fn into_stream(self) -> BoxStream<'static, Result<Bytes>> {
        let Self { read, next, end } = self;
        let (chunk, block) = (read.cache.chunk_bytes(), read.cache.block_bytes());
        let ahead = read.cache.gets_in_flight();
        let chunks = stream::unfold(next, move |at| async move {
            (at < end).then(|| {
                let to = window_end(at, end, chunk, block);
                (at..to, to)
            })
        });
        let checked = Arc::clone(&read);
        let path = read.path.clone();
        chunks
            .map(move |range| {
                let read = Arc::clone(&read);
                ChunkTask(tokio::spawn(async move { read.read(range).await }))
            })
            .buffered(ahead)
            // Bytes were handed out already: the stream ends at the first error.
            .scan(false, move |failed, read| {
                if *failed {
                    return futures::future::ready(None);
                }
                // Checked when handed out, not when read: a change that started
                // while later chunks were in flight still ends the stream.
                let read = match read {
                    Ok(_) if checked.cache.is_changed(&checked.stamp) => Err(ReadError::Changed),
                    other => other,
                };
                *failed = read.is_err();
                futures::future::ready(Some(match read {
                    Ok(served) => {
                        checked.cache.count_served(&served.parts, served.warm);
                        Ok(served.parts)
                    }
                    Err(ReadError::Store(e)) => Err(e),
                    // A later chunk may have detected the replacement first.
                    Err(ReadError::Changed) if checked.pin.caller_if_match => {
                        Err(object_store::Error::Precondition {
                            path: path.to_string(),
                            source: Box::new(changed_error(&path)),
                        })
                    }
                    Err(ReadError::Changed) => Err(changed_error(&path)),
                }))
            })
            .map_ok(|parts| stream::iter(parts.into_iter().map(Ok)))
            .try_flatten()
            .boxed()
    }
}

/// The error a streamed read ends with when its object changed after part
/// of it was handed out.
fn changed_error(path: &Path) -> object_store::Error {
    object_store::Error::Generic {
        store: "NodeCache",
        source: format!(
            "'{path}' changed while it was read, so the read stopped rather than return bytes of two versions"
        )
        .into(),
    }
}

fn concat(parts: Vec<Bytes>) -> Bytes {
    if parts.len() == 1 {
        return parts.into_iter().next().unwrap_or_default();
    }
    let mut out = BytesMut::with_capacity(parts.iter().map(Bytes::len).sum());
    for p in parts {
        out.extend_from_slice(&p);
    }
    out.freeze()
}

impl fmt::Display for CachedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NodeCache({})", self.inner)
    }
}

impl fmt::Debug for CachedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedObjectStore")
            .field("store", &self.ns.name)
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

/// The parts of a multipart upload through the wrapper, for write-through.
#[derive(Debug, Default)]
struct UploadParts {
    /// Parts started and not yet resolved.
    in_flight: usize,
    /// Set when a part failed or its future was dropped before it resolved
    /// (what the store holds is then unknown): the upload then admits nothing.
    failed: bool,
}

/// One part's upload in progress. Dropped before it resolved, it marks the
/// upload failed.
struct PartGuard {
    parts: Arc<Mutex<UploadParts>>,
    resolved: bool,
}

impl PartGuard {
    fn resolve(&mut self, ok: bool) {
        self.resolved = true;
        let mut parts = self.parts.lock();
        // Saturating: a part resolving after `complete` took the counts sees
        // fresh ones.
        parts.in_flight = parts.in_flight.saturating_sub(1);
        if !ok {
            parts.failed = true;
        }
    }
}

impl Drop for PartGuard {
    fn drop(&mut self) {
        if !self.resolved {
            self.parts.lock().failed = true;
        }
    }
}

/// A multipart upload through the wrapper: its path stays held until the
/// upload completes, is aborted or is dropped, and each part is written to
/// the cache as blocks while it uploads ([`Upload`]). A completed upload
/// whose every part resolved successfully serves those blocks at once; any
/// other end removes them.
#[derive(Debug)]
struct HeldUpload {
    inner: Box<dyn MultipartUpload>,
    /// Taken by `complete` or `abort`; dropped with the upload otherwise.
    upload: Option<Upload>,
    parts: Arc<Mutex<UploadParts>>,
}

#[async_trait]
impl MultipartUpload for HeldUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        {
            let mut parts = self.parts.lock();
            parts.in_flight += 1;
        }
        // A refcounted clone, released once its blocks are queued. The part
        // never waits for it; the write-through backlog bounds what is held.
        if let Some(upload) = &mut self.upload {
            upload.feed(data.clone());
        }
        let part = self.inner.put_part(data);
        let mut guard = PartGuard {
            parts: Arc::clone(&self.parts),
            resolved: false,
        };
        async move {
            let done = part.await;
            guard.resolve(done.is_ok());
            done
        }
        .boxed()
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let done = self.inner.complete().await;
        let parts = std::mem::take(&mut *self.parts.lock());
        if let Some(upload) = self.upload.take() {
            match &done {
                Ok(put) if !parts.failed && parts.in_flight == 0 => upload.complete(put).await,
                _ => upload.fail().await,
            }
        }
        done
    }

    async fn abort(&mut self) -> Result<()> {
        let aborted = self.inner.abort().await;
        if let Some(upload) = self.upload.take() {
            upload.fail().await;
        }
        aborted
    }
}

#[async_trait]
impl ObjectStore for CachedObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if !(self.cacheable)(location) {
            return self.inner.put_opts(location, payload, opts).await;
        }
        let mut upload = self.cache.begin_upload(&self.ns, location).await;
        // A refcounted clone of the caller's payload, not a copy, fed to the
        // cache only once the store holds it.
        let kept = payload.clone();
        let put = self.inner.put_opts(location, payload, opts).await;
        match &put {
            Ok(result) => {
                upload.feed(kept);
                upload.complete(result).await;
            }
            Err(_) => upload.fail().await,
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        if !(self.cacheable)(location) {
            return self.inner.put_multipart_opts(location, opts).await;
        }
        let upload = self.cache.begin_upload(&self.ns, location).await;
        let inner = match self.inner.put_multipart_opts(location, opts).await {
            Ok(inner) => inner,
            Err(e) => {
                upload.fail().await;
                return Err(e);
            }
        };
        Ok(Box::new(HeldUpload {
            inner,
            upload: Some(upload),
            parts: Arc::new(Mutex::new(UploadParts::default())),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let result = self.get_opts_inner(location, options).await;
        if is_not_found(&result) && self.serves(location) {
            self.forget_object(location).await;
        }
        result
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let result = self.get_ranges_inner(location, ranges).await;
        if is_not_found(&result) && self.serves(location) {
            self.forget_object(location).await;
        }
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        // Each batch of paths is evicted durably before the store sees it, and
        // stays held (nothing of it filled) until the store reports it
        // deleted or the response stream is dropped.
        let hold = Arc::new(self.cache.hold(&self.ns));
        let cacheable = Arc::clone(&self.cacheable);
        let evicting = {
            let hold = Arc::clone(&hold);
            locations
                .ready_chunks(DELETE_BATCH)
                .then(move |batch| {
                    let hold = Arc::clone(&hold);
                    let cacheable = Arc::clone(&cacheable);
                    async move {
                        let paths: Vec<Arc<str>> = batch
                            .iter()
                            .filter_map(|r| r.as_ref().ok())
                            .filter(|p| cacheable(p))
                            .map(|p| Arc::from(p.as_ref()))
                            .collect();
                        // A failure has turned the namespace off; the delete
                        // goes ahead.
                        let _evicted = hold.evict(paths).await;
                        stream::iter(batch)
                    }
                })
                .flatten()
                .boxed()
        };
        self.inner
            .delete_stream(evicting)
            .inspect(move |deleted| {
                if let Ok(p) = deleted {
                    hold.release(p.as_ref());
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let _hold = self.hold(&[to]).await;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let _hold = self.hold(&[from, to]).await;
        self.inner.rename_opts(from, to, options).await
    }
}
