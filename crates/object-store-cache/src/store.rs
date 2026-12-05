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
//! HEAD requests (but see write-through below); reads with any precondition (`If-Match`, `If-None-Match`,
//! modified-since, version); reads of rejected paths; empty or invalid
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
//! Write-through caching (cache on write): the store write completes first;
//! only then are the bytes admitted. A successful put or completed multipart
//! upload of a cacheable path records the object's size and the e-tag and
//! version the store reported, and admits the uploaded bytes as its blocks,
//! unless another change of the path overlapped the upload. A multipart
//! upload is admitted only when every part it started resolved successfully.
//! Neither an upload nor a read waits on the cache's disk: a multipart
//! upload's parts are staged in the background, a put's blocks are copied
//! from its payload, and a lookup of resident blocks the disk does not
//! answer in time reads the store instead. A HEAD of such an object with
//! no precondition, range or extension is answered without the store once the
//! store's own answer to an earlier HEAD matched the upload's size, e-tag and
//! version; nothing about it is persisted, so after a restart HEADs go to the
//! store. A read the store answers with `NotFound`, or with another size or
//! version than the one the read is pinned to, evicts the path: its size,
//! upload and blocks are forgotten.
//!
//! Blocks are keyed by object size, so the wrapper needs each object's size
//! before it can look a block up. Sizes come from [`NodeCache::note_size`],
//! from uploads, and from listings; for an object
//! with resident blocks, from their keys (so a restarted cache serves it
//! without asking the store); otherwise from a HEAD on the first read of the
//! object in this process. They are kept per namespace, shared by every
//! wrapper of it, and dropped when the wrapper writes, deletes, copies onto
//! or renames the path. Noted sizes of live files are all kept until a
//! reconcile ([`NodeCache::evict_unreferenced`]) drops the file; at most
//! [`MAX_SIZES`] other objects' sizes are kept per namespace, the least
//! recently used dropped first. A read whose HEAD fails
//! goes to the wrapped store. Every fill checks the size the store reports,
//! so a size that is no longer right only sends the read to the store.
//!
//! Reads served from the cache return the object's metadata as of the HEAD
//! or listing that sized it, or as the GET that fetched its blocks reported
//! it, and no attributes. An object sized from its resident blocks reports
//! the e-tag and modification time stored with them (no version). Stored
//! metadata without a modification time is not complete (an entry whose
//! metadata did not fit beside its key has none): a read that returns
//! metadata (`get_opts`) whose blocks were all resident then asks the store
//! with a HEAD, and still serves the bytes from the cache; `get_ranges`,
//! which returns bytes only, needs only the size. A modification time is
//! never made up.
//!
//! A `get_opts` read of any size streams in chunks of one GET
//! ([`NodeCache::chunk_bytes`]), from disk or from the store. It reads the
//! first chunk before it returns, then keeps up to `gets_in_flight` chunks in
//! flight ahead of the caller and hands each out in order as it lands, so its
//! memory is bounded whatever its size and a slow consumer stops further
//! fetches. Every read is pinned to one version of
//! the object: its GETs ask for the e-tag and version it started on (from a
//! HEAD, a listing or an earlier GET; for `get_opts` also its resident
//! blocks), its GETs, the blocks other reads fetched for it and the object's
//! resident blocks must all name one version, and before each chunk is
//! handed out the read checks that no change of the path through the
//! wrapper started. A check that fails before any byte was
//! handed out sends the read to the store; one that fails later ends the
//! stream with an error, never with bytes of two versions. A reconcile that
//! evicts the path, or the cache turning off for the namespace, is not a
//! change: the stream reads its remaining chunks from the store, pinned, and
//! admits none of them. `get_ranges` reads its ranges a few at a time, and
//! sends the call to the store when they are of different versions.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::fmt;
use std::ops::{Bound, Range};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result, UploadPart,
};
use parking_lot::Mutex;

use crate::block_store::StoredMeta;
use crate::lru::Lru;
use crate::node_cache::{
    Hold, Namespace, NodeCache, Pin, ReadCtx, ReadError, ReadStamp, Served, Staging, UploadBytes,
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
/// [`NodeCache::evict_unreferenced`]: crate::NodeCache::evict_unreferenced
pub type Cacheable = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// Objects whose sizes one namespace keeps beyond those noted for live
/// files; a forgotten size costs one HEAD on the object's next read.
pub(crate) const MAX_SIZES: usize = 65_536;

/// Paths one delete evicts at once: one durable removal per batch.
const DELETE_BATCH: usize = 1024;

/// Ranges of one `get_ranges` call read at once.
const RANGES_IN_FLIGHT: usize = 4;

/// What is known of an object: its size, and its full metadata when a HEAD,
/// a listing, a GET or its resident blocks reported it.
#[derive(Debug, Clone)]
pub(crate) struct Known {
    size: u64,
    meta: Option<ObjectMeta>,
}

/// Known objects by path. Sizes noted for live files ([`NodeCache::note_size`])
/// are all kept, until the path changes through the wrapper or
/// [`NodeCache::evict_unreferenced`] drops it; other paths' sizes are kept
/// for at most [`MAX_SIZES`] objects, least recently used dropped first.
#[derive(Debug)]
pub(crate) struct Sizes {
    /// In path order, so a reconcile of one prefix visits only its paths.
    noted: BTreeMap<NotedPath, Known>,
    others: Lru<Path, Known>,
}

/// A noted path, looked up by its string: [`Path`] orders by its string, so
/// borrowing it as `str` keeps the map's order and allows string ranges.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct NotedPath(Path);

impl Borrow<str> for NotedPath {
    fn borrow(&self) -> &str {
        self.0.as_ref()
    }
}

impl Default for Sizes {
    fn default() -> Self {
        Self {
            noted: BTreeMap::new(),
            others: Lru::new(MAX_SIZES),
        }
    }
}

impl Sizes {
    fn get(&mut self, location: &Path) -> Option<Known> {
        match self.noted.get(location.as_ref()) {
            Some(known) => Some(known.clone()),
            None => self.others.get(location).cloned(),
        }
    }

    /// The object's size, without its metadata.
    fn size_of(&mut self, location: &Path) -> Option<u64> {
        self.get(location).map(|known| known.size)
    }

    /// Records what a HEAD, listing, GET or resident blocks reported, where
    /// the path's size is kept.
    fn insert_meta(&mut self, meta: ObjectMeta) {
        let known = Known {
            size: meta.size,
            meta: Some(meta),
        };
        let location = known.meta.as_ref().map(|m| m.location.clone());
        let Some(location) = location else {
            return;
        };
        match self.noted.get_mut(location.as_ref()) {
            Some(noted) => *noted = known,
            None => self.others.insert(location, known),
        }
    }

    /// Records the size, keeping the metadata already known for that size.
    pub(crate) fn insert_size(&mut self, location: &Path, size: u64) {
        let known = |meta: Option<&ObjectMeta>| Known {
            size,
            meta: meta.filter(|m| m.size == size).cloned(),
        };
        if let Some(noted) = self.noted.get_mut(location.as_ref()) {
            *noted = known(noted.meta.as_ref());
        } else {
            let next = known(self.others.peek(location).and_then(|k| k.meta.as_ref()));
            self.others.insert(location.clone(), next);
        }
    }

    /// Records the size of a live file, kept until the path changes through
    /// the wrapper or a reconcile drops it.
    pub(crate) fn note(&mut self, location: &Path, size: u64) {
        let meta = self
            .noted
            .get(location.as_ref())
            .or_else(|| self.others.peek(location))
            .and_then(|k| k.meta.clone().filter(|m| m.size == size));
        self.others.remove(location);
        self.noted
            .insert(NotedPath(location.clone()), Known { size, meta });
    }

    /// Drops noted sizes under `prefix` for which `keep` returns false.
    /// Visits only the entries under `prefix`, and returns how many.
    pub(crate) fn retain_noted(&mut self, prefix: &Path, keep: impl Fn(&Path) -> bool) -> usize {
        let mut visited = 0;
        let mut gone = Vec::new();
        let mut visit = |key: &NotedPath| {
            visited += 1;
            if !keep(&key.0) {
                gone.push(key.clone());
            }
        };
        if prefix.is_root() {
            self.noted.keys().for_each(&mut visit);
        } else {
            // Paths under `prefix` sort as `prefix` itself, then `prefix/...`,
            // which ends before `prefix0` ('0' follows '/').
            let p = prefix.as_ref();
            let (lower, upper) = (format!("{p}/"), format!("{p}0"));
            self.noted
                .get_key_value(p)
                .into_iter()
                .chain(self.noted.range::<str, _>((
                    Bound::Included(lower.as_str()),
                    Bound::Excluded(upper.as_str()),
                )))
                .for_each(|(key, _)| visit(key));
        }
        for key in gone {
            self.noted.remove(key.0.as_ref());
        }
        visited
    }

    fn remove(&mut self, location: &Path) {
        self.noted.remove(location.as_ref());
        self.others.remove(location);
    }

    pub(crate) fn remove_str(&mut self, location: &str) {
        if let Ok(p) = Path::parse(location) {
            self.remove(&p);
        }
    }
}

pub(crate) struct CachedObjectStore {
    cache: Arc<NodeCache>,
    /// The caller's namespace for `inner`, which every block key carries.
    ns: Arc<Namespace>,
    inner: Arc<dyn ObjectStore>,
    cacheable: Cacheable,
}

/// An object's metadata for a read, as far as it is known without asking
/// the store.
enum MetaFor {
    Full(ObjectMeta),
    /// The size alone: the metadata comes from the read's GET, or a HEAD.
    Size(u64),
}

fn object_meta(location: &Path, size: u64, stored: &StoredMeta) -> Option<ObjectMeta> {
    stored.last_modified.map(|last_modified| ObjectMeta {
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

    /// The object's size: noted, listed or from an earlier HEAD; else, for an
    /// object with resident blocks (after a restart), the size their keys
    /// carry; else a HEAD.
    async fn size(&self, location: &Path) -> Result<u64> {
        if let Some(size) = self.ns.sizes.lock().size_of(location) {
            return Ok(size);
        }
        if let Some(info) = self.cache.resident_info(&self.ns.name, location) {
            return Ok(info.size);
        }
        Ok(self.head(location).await?.size)
    }

    /// The object's metadata: listed or from an earlier HEAD; else its noted
    /// size with the metadata its resident blocks carry when it is complete
    /// (has a modification time), or the size alone; else, for an object
    /// with resident blocks, the size their keys carry and the metadata
    /// stored with them when it is complete; else a HEAD.
    async fn meta(&self, location: &Path) -> Result<MetaFor> {
        let known = self.ns.sizes.lock().get(location);
        if let Some(Known {
            meta: Some(meta), ..
        }) = known
        {
            return Ok(MetaFor::Full(meta));
        }
        let resident = self.cache.resident_info(&self.ns.name, location);
        if let Some(Known { size, .. }) = known {
            if let Some(meta) = resident
                .filter(|info| info.size == size)
                .and_then(|info| object_meta(location, size, &info.meta))
            {
                self.ns.sizes.lock().insert_meta(meta.clone());
                return Ok(MetaFor::Full(meta));
            }
            return Ok(MetaFor::Size(size));
        }
        if let Some(meta) = resident.and_then(|info| object_meta(location, info.size, &info.meta)) {
            self.ns.sizes.lock().insert_meta(meta.clone());
            return Ok(MetaFor::Full(meta));
        }
        self.head(location).await.map(MetaFor::Full)
    }

    /// A HEAD of the object, remembered.
    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        let meta = self
            .head_opts(location, GetOptions::new().with_head(true), false)
            .await?
            .meta;
        self.ns.sizes.lock().insert_meta(meta.clone());
        Ok(meta)
    }

    /// A HEAD request: answered from the upload that admitted the object
    /// when the store already confirmed what it reported, otherwise passed
    /// to the store, whose answer is kept for the upload when it matches.
    /// A HEAD passed to the store is counted as a bypass when `count`.
    async fn head_opts(
        &self,
        location: &Path,
        options: GetOptions,
        count: bool,
    ) -> Result<GetResult> {
        let plain = is_plain(&options) && self.serves(location);
        if plain && let Some((meta, attributes)) = self.ns.local_head(location) {
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::empty().boxed()),
                range: 0..meta.size,
                meta,
                attributes,
            });
        }
        if count {
            self.cache.count_bypass();
        }
        if !plain {
            return self.inner.get_opts(location, options).await;
        }
        let id = self.ns.upload_id(location);
        let result = self.inner.get_opts(location, options).await?;
        if let Some(id) = id {
            self.ns
                .learn_head(location, id, &result.meta, &result.attributes);
        }
        Ok(result)
    }

    /// Forgets everything known of an object the store reported missing,
    /// or of another size or version than the cache holds: it was deleted or
    /// rewritten around the wrapper. Its size, upload and blocks are evicted.
    async fn forget_object(&self, location: &Path) {
        drop(self.hold(&[location]).await);
    }

    async fn get_opts_inner(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            return self.head_opts(location, options, true).await;
        }
        if is_conditional(&options) || !self.serves(location) {
            return self.pass(location, options).await;
        }
        // An upload of the path admitted during the read means the bytes and
        // the metadata may be of different versions.
        let upload = self.ns.upload_id(location);
        // Taken before the first lookup: a change of the path through the
        // wrapper that starts after it fails every later check.
        let stamp = self.cache.stamp(&self.ns, location);
        // Without the object's size no block can be found: the store serves
        // the read, or returns its own error.
        let Ok(known) = self.meta(location).await else {
            return self.pass(location, options).await;
        };
        let (size, pin) = match &known {
            MetaFor::Full(meta) => (meta.size, Pin::of(meta)),
            MetaFor::Size(size) => (*size, Pin::default()),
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
        let first = window_end(
            range.start,
            range.end,
            self.cache.chunk_bytes(),
            self.cache.block_bytes(),
        );
        let Served {
            parts,
            fetched_meta,
            ..
        } = match self
            .cache
            .read(&self.ctx(location, size, &pin), range.start..first, &stamp)
            .await
        {
            Ok(served) => served,
            Err(ReadError::Store(e)) => return Err(e),
            Err(ReadError::SizeChanged | ReadError::Changed) => {
                self.forget_object(location).await;
                return self.pass(location, options).await;
            }
        };
        let meta = match known {
            MetaFor::Full(meta) => meta,
            MetaFor::Size(_) => {
                let reported = fetched_meta
                    .and_then(|m| object_meta(location, size, &m))
                    .or_else(|| {
                        self.cache
                            .resident_info(&self.ns.name, location)
                            .filter(|info| info.size == size)
                            .and_then(|info| object_meta(location, size, &info.meta))
                    });
                match reported {
                    Some(meta) => {
                        self.ns.sizes.lock().insert_meta(meta.clone());
                        meta
                    }
                    None => self.head(location).await?,
                }
            }
        };
        // Nothing has been handed out yet: any sign of another version sends
        // the whole read to the store.
        if meta.size != size {
            self.forget_object(location).await;
            return self.pass(location, options).await;
        }
        if self.ns.upload_id(location) != upload || !self.cache.is_current(&stamp) {
            return self.pass(location, options).await;
        }
        let rest = Remaining {
            read: Arc::new(StreamedRead {
                cache: Arc::clone(&self.cache),
                ns: Arc::clone(&self.ns),
                inner: Arc::clone(&self.inner),
                path: location.clone(),
                size,
                pin: Pin::of(&meta),
                stamp,
            }),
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
        let Ok(size) = self.size(location).await else {
            return self.pass_ranges(location, ranges).await;
        };
        // A range that ends past the object goes to the store unchanged: some
        // stores return what there is, others an error.
        if ranges.iter().any(|r| r.start >= r.end || r.end > size) {
            return self.pass_ranges(location, ranges).await;
        }
        let pin = match self.ns.sizes.lock().get(location) {
            Some(Known {
                meta: Some(meta), ..
            }) if meta.size == size => Pin::of(&meta),
            _ => Pin::default(),
        };
        let ctx = self.ctx(location, size, &pin);
        let read: Result<Vec<Served>, ReadError> = stream::iter(ranges.iter().cloned())
            .map(|r| self.cache.read(&ctx, r, &stamp))
            .buffered(RANGES_IN_FLIGHT)
            .try_collect()
            .await;
        let served = match read {
            Ok(served) => served,
            Err(ReadError::Store(e)) => return Err(e),
            Err(ReadError::SizeChanged | ReadError::Changed) => {
                self.forget_object(location).await;
                return self.pass_ranges(location, ranges).await;
            }
        };
        // Ranges fetched by separate GETs agree on one version.
        if !one_version(&served, &pin) {
            self.forget_object(location).await;
            return self.pass_ranges(location, ranges).await;
        }
        // No change of the path started meanwhile.
        if !self.cache.is_current(&stamp) {
            return self.pass_ranges(location, ranges).await;
        }
        // Later reads are pinned to the version this one fetched.
        if pin == Pin::default()
            && let Some(meta) = served
                .iter()
                .find_map(|s| s.fetched_meta.as_ref())
                .and_then(|m| object_meta(location, size, m))
        {
            self.ns.sizes.lock().insert_meta(meta);
        }
        Ok(served.into_iter().map(|s| concat(s.parts)).collect())
    }

    /// Passes a read to the store, its bytes streamed from the store and
    /// none admitted, counted as a bypass.
    async fn pass(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.cache.count_bypass();
        self.inner.get_opts(location, options).await
    }

    /// [`CachedObjectStore::pass`] for `get_ranges`.
    async fn pass_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.cache.count_bypass();
        self.inner.get_ranges(location, ranges).await
    }

    fn ctx<'a>(&'a self, location: &'a Path, size: u64, pin: &'a Pin) -> ReadCtx<'a> {
        ReadCtx {
            ns: &self.ns,
            path: location,
            size,
            inner: &self.inner,
            pin,
        }
    }

    /// `listed`, with the size and metadata of each cacheable object it lists
    /// remembered.
    fn remembering(
        &self,
        listed: BoxStream<'static, Result<ObjectMeta>>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let ns = Arc::clone(&self.ns);
        let cacheable = Arc::clone(&self.cacheable);
        listed
            .inspect(move |m| {
                if let Ok(m) = m {
                    remember(&ns, &cacheable, m);
                }
            })
            .boxed()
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

fn remember(ns: &Namespace, cacheable: &Cacheable, meta: &ObjectMeta) {
    if cacheable(&meta.location) {
        ns.sizes.lock().insert_meta(meta.clone());
    }
}

/// A HEAD the upload that admitted an object may answer: no precondition,
/// no range and no extension.
fn is_plain(options: &GetOptions) -> bool {
    options.head
        && !is_conditional(options)
        && options.range.is_none()
        && options.extensions.is_empty()
}

fn is_not_found<T>(result: &Result<T>) -> bool {
    matches!(result, Err(object_store::Error::NotFound { .. }))
}

fn is_conditional(options: &GetOptions) -> bool {
    options.if_match.is_some()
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

/// True when the reads' blocks are all of the version (e-tag and version)
/// `pin` names, or, unpinned, of one version.
fn one_version(served: &[Served], pin: &Pin) -> bool {
    let mut version = pin.clone();
    served.iter().all(|s| version.narrow_pin(&s.version))
}

/// The chunks of a streamed read after its first. Up to `gets_in_flight`
/// chunks of one GET each are read ahead of the caller, and each is handed
/// out, in order, as soon as it and the chunks before it landed, under the
/// read's stamp and pin. Each chunk is read by a task of its own, so a
/// caller that stops polling holds no block claim; dropping the stream
/// aborts the chunks not yet handed out.
struct Remaining {
    read: Arc<StreamedRead>,
    next: u64,
    end: u64,
}

/// What every chunk of a streamed read shares.
struct StreamedRead {
    cache: Arc<NodeCache>,
    ns: Arc<Namespace>,
    inner: Arc<dyn ObjectStore>,
    path: Path,
    size: u64,
    pin: Pin,
    stamp: ReadStamp,
}

impl StreamedRead {
    /// Reads `range` through the cache while the stamp is current; once the
    /// cache dropped the object's blocks or turned off, from the store, pinned
    /// to the version the read started on.
    async fn read_chunk(&self, range: Range<u64>) -> Result<Served, ReadError> {
        let ctx = ReadCtx {
            ns: &self.ns,
            path: &self.path,
            size: self.size,
            inner: &self.inner,
            pin: &self.pin,
        };
        let read = if self.cache.is_current(&self.stamp) {
            self.cache.read(&ctx, range, &self.stamp).await
        } else {
            self.cache.read_uncached(&ctx, range).await
        };
        if matches!(read, Err(ReadError::SizeChanged | ReadError::Changed)) {
            // The store holds another version: what the cache holds of the
            // object is evicted, as `CachedObjectStore::forget_object` does.
            let hold = self.cache.hold(&self.ns);
            let _evicted = hold.evict(vec![Arc::from(self.path.as_ref())]).await;
        }
        read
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
                ChunkTask(tokio::spawn(async move { read.read_chunk(range).await }))
            })
            .buffered(ahead)
            // Checked when handed out, not when read: a change that started
            // while later chunks were in flight still ends the stream.
            .map(move |read| match read {
                Ok(_) if checked.cache.is_changed(&checked.stamp) => Err(ReadError::Changed),
                other => other,
            })
            // Bytes were handed out already: the stream ends at the first error.
            .scan(false, |failed, read| {
                let item = (!*failed).then(|| {
                    *failed = read.is_err();
                    read
                });
                futures::future::ready(item)
            })
            .map(move |read| match read {
                Ok(served) => Ok(served.parts),
                Err(ReadError::Store(e)) => Err(e),
                Err(ReadError::SizeChanged | ReadError::Changed) => Err(changed_error(&path)),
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
    /// Bytes of every part started: the next part's offset.
    size: u64,
    started: usize,
    /// Parts whose upload resolved successfully.
    succeeded: usize,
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
        if ok {
            parts.succeeded += 1;
        } else {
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
/// upload completes, is aborted or is dropped. Each part is staged on disk
/// in the background as its upload runs, and its payload released once
/// staged; a completed upload whose every part resolved successfully is
/// admitted from the staged bytes ([`NodeCache::admit_upload`]) once every
/// staging write landed, and admits no bytes if one was skipped or failed.
#[derive(Debug)]
struct HeldUpload {
    inner: Box<dyn MultipartUpload>,
    cache: Arc<NodeCache>,
    ns: Arc<Namespace>,
    location: Path,
    hold: Option<Hold>,
    parts: Arc<Mutex<UploadParts>>,
    /// Taken by `complete` or `abort`.
    staging: Option<Arc<Staging>>,
}

#[async_trait]
impl MultipartUpload for HeldUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let offset = {
            let mut parts = self.parts.lock();
            parts.started += 1;
            let offset = parts.size;
            parts.size = parts.size.saturating_add(data.content_length() as u64);
            offset
        };
        // A refcounted clone, held until it is staged. The part never waits
        // for it; the staging backlog bounds what is held after the part.
        if let Some(staging) = &self.staging {
            staging.start_write(offset, data.clone());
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
        let staging = self.staging.take();
        if let (Ok(put), Some(hold)) = (&done, &self.hold)
            && !parts.failed
            && parts.succeeded == parts.started
        {
            // Caching already given up claims no blocks, so no read waits on it.
            let bytes = match staging {
                Some(staging) if staging.is_abandoned() => {
                    self.cache.count_dropped_upload(parts.size);
                    None
                }
                staging => staging.map(UploadBytes::Staged),
            };
            self.cache
                .admit_upload(&self.ns, hold, &self.location, parts.size, put, bytes);
        }
        self.hold = None;
        done
    }

    async fn abort(&mut self) -> Result<()> {
        let aborted = self.inner.abort().await;
        self.parts.lock().failed = true;
        self.staging = None;
        self.hold = None;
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
        let hold = self.hold(&[location]).await;
        let size = payload.content_length() as u64;
        // A refcounted clone of the caller's payload, not a copy.
        let kept = (size > 0).then(|| UploadBytes::Payload(payload.clone()));
        let put = self.inner.put_opts(location, payload, opts).await;
        if let Ok(result) = &put {
            self.cache
                .admit_upload(&self.ns, &hold, location, size, result, kept);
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
        let hold = self.hold(&[location]).await;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        let staging = Some(self.cache.begin_staging());
        Ok(Box::new(HeldUpload {
            inner,
            cache: Arc::clone(&self.cache),
            ns: Arc::clone(&self.ns),
            location: location.clone(),
            hold: Some(hold),
            parts: Arc::new(Mutex::new(UploadParts::default())),
            staging,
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
        self.remembering(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.remembering(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let listed = self.inner.list_with_delimiter(prefix).await?;
        for m in &listed.objects {
            remember(&self.ns, &self.cacheable, m);
        }
        Ok(listed)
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

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;
    use crate::NodeCacheConfig;

    #[test]
    fn reconciling_one_table_visits_only_its_noted_sizes() {
        // Table names that share a string prefix ("t1", "t10") must not be
        // visited for each other.
        let (tables, files) = (40, 25);
        let path = |t: usize, f: usize| Path::from(format!("tables/t{t}/f-{f}.vortex"));
        let mut sizes = Sizes::default();
        for t in 0..tables {
            for f in 0..files {
                sizes.note(&path(t, f), 100);
            }
        }
        let visited = sizes.retain_noted(&Path::from("tables/t1"), |p| p == &path(1, 0));
        assert_eq!(visited, files, "entries visited");
        assert_eq!(sizes.size_of(&path(1, 0)), Some(100));
        for f in 1..files {
            assert_eq!(sizes.size_of(&path(1, f)), None, "t1 f-{f} kept");
        }
        for t in (0..tables).filter(|t| *t != 1) {
            for f in 0..files {
                assert_eq!(sizes.size_of(&path(t, f)), Some(100), "t{t} f-{f} dropped");
            }
        }
        // The empty prefix reconciles the whole namespace.
        let visited = sizes.retain_noted(&Path::from(""), |p| p.as_ref().starts_with("tables/t2/"));
        assert_eq!(visited, (tables - 1) * files + 1, "entries visited");
        assert_eq!(sizes.noted.len(), files);
        assert_eq!(sizes.size_of(&path(2, 3)), Some(100));
        assert_eq!(sizes.size_of(&path(3, 3)), None);
    }

    #[tokio::test]
    async fn remembered_sizes_are_bounded() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cache = NodeCache::open(NodeCacheConfig::new(tmp.path(), 1 << 30))
            .await
            .expect("open");
        let inner = Arc::new(InMemory::new());
        let bound = 65_536;
        let n = bound + 4_464;
        for i in 0..n {
            inner
                .put(
                    &Path::from(format!("t/obj-{i:06}")),
                    PutPayload::from_static(b"x"),
                )
                .await
                .expect("put");
        }
        let store = cache.wrap("s3://bucket/", inner, Arc::new(|_| true));
        let listed = store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list");
        assert_eq!(listed.len(), n);
        let ns = cache.namespace_for_test("s3://bucket/");
        let mut metas = ns.sizes.lock();
        assert_eq!(bound, MAX_SIZES);
        // Exactly the bound is kept: the `bound` most recently listed objects
        // (the in-memory store lists in path order), none listed before them.
        assert_eq!(metas.others.len(), bound, "sizes remembered");
        let name = |i: usize| Path::from(format!("t/obj-{i:06}"));
        for i in [n - bound - 1, n - bound - 2, 0] {
            assert!(metas.get(&name(i)).is_none(), "obj-{i:06} kept");
        }
        for i in [n - bound, n - bound + 1, n - bound / 2, n - 1] {
            assert_eq!(
                metas.get(&name(i)).map(|m| m.size),
                Some(1),
                "obj-{i:06} dropped"
            );
        }
    }
}
