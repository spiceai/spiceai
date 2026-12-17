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

//! Test doubles and helpers the test modules share: an object store and a
//! block store with injectable faults, a volume of set size, the
//! default cache config, deterministic data, polling, and reclaiming one slab
//! at a time.

use std::fmt;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use object_store_cache::testing::{
    self, BlockHeat, BlockKey, BlockStore, ObjectInfo, ObjectKey, Parts, PartsError, Reclaimed,
    StoreCounters, StoredMeta, Stream, Tuning,
};
use object_store_cache::{Cacheable, Error, NodeCache, NodeCacheConfig, Space, VolumeSpace};
use parking_lot::Mutex;
use tokio::sync::Notify;

/// A block store over another that forwards every call, with faults a test
/// turns on:
///
/// - each `put` waits `put_delay` first, and, while `gate_puts` is set,
///   signals `put_started` and waits for `release_puts`;
/// - each `get` and `get_parts` call waits `get_delay` first while
///   `slow_gets` is set (a `get_parts` call reports that wait as its slowest
///   read), and fails with an I/O error while `fail_gets` is set;
/// - `remove_objects` fails, removing nothing, while `fail_remove` is set.
#[derive(Debug)]
pub(crate) struct FaultStore {
    pub(crate) inner: Arc<dyn BlockStore>,
    pub(crate) put_delay: Duration,
    pub(crate) gate_puts: AtomicBool,
    pub(crate) put_started: Notify,
    pub(crate) release_puts: Notify,
    /// `put` calls made.
    pub(crate) puts_started: AtomicU64,
    /// `put` calls that waited at the gate.
    pub(crate) gated_puts: AtomicU64,
    pub(crate) get_delay: Duration,
    pub(crate) slow_gets: AtomicBool,
    pub(crate) fail_gets: AtomicBool,
    pub(crate) fail_remove: AtomicBool,
}

impl FaultStore {
    /// `inner` with every fault off.
    pub(crate) fn new(inner: Arc<dyn BlockStore>) -> Self {
        Self {
            inner,
            put_delay: Duration::ZERO,
            gate_puts: AtomicBool::new(false),
            put_started: Notify::new(),
            release_puts: Notify::new(),
            puts_started: AtomicU64::new(0),
            gated_puts: AtomicU64::new(0),
            get_delay: Duration::ZERO,
            slow_gets: AtomicBool::new(false),
            fail_gets: AtomicBool::new(false),
            fail_remove: AtomicBool::new(false),
        }
    }

    /// Opens the gate and releases the puts waiting at it.
    pub(crate) fn open_gate(&self) {
        self.gate_puts.store(false, Ordering::SeqCst);
        self.release_puts.notify_waiters();
    }

    pub(crate) async fn wait_for_gated_puts(&self, count: u64) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let started = self.put_started.notified();
                tokio::pin!(started);
                started.as_mut().enable();
                if self.gated_puts.load(Ordering::SeqCst) >= count {
                    return;
                }
                started.await;
            }
        })
        .await
        .expect("puts reached the disk gate");
    }
}

fn injected(action: &'static str, path: &str, what: &str) -> Error {
    Error::Io {
        action,
        path: PathBuf::from(path),
        source: std::io::Error::other(format!("injected {what} failure")),
    }
}

#[async_trait]
impl BlockStore for FaultStore {
    async fn put(
        &self,
        key: &BlockKey,
        bytes: Bytes,
        meta: &StoredMeta,
        stream: Stream,
    ) -> object_store_cache::Result<bool> {
        self.puts_started.fetch_add(1, Ordering::SeqCst);
        let released = self.release_puts.notified();
        let mut released = std::pin::pin!(released);
        released.as_mut().enable();
        if self.gate_puts.load(Ordering::SeqCst) {
            self.gated_puts.fetch_add(1, Ordering::SeqCst);
            self.put_started.notify_waiters();
            released.await;
        }
        if !self.put_delay.is_zero() {
            tokio::time::sleep(self.put_delay).await;
        }
        self.inner.put(key, bytes, meta, stream).await
    }
    async fn get(&self, key: &BlockKey) -> object_store_cache::Result<Option<Bytes>> {
        if self.slow_gets.load(Ordering::SeqCst) {
            tokio::time::sleep(self.get_delay).await;
        }
        if self.fail_gets.load(Ordering::SeqCst) {
            return Err(injected("read", "blocks/slabs/slab-00000000.dat", "read"));
        }
        self.inner.get(key).await
    }
    async fn get_parts(
        &self,
        size: u64,
        reads: &[(BlockKey, Range<u64>)],
        located: &AtomicUsize,
    ) -> Parts {
        if self.slow_gets.load(Ordering::SeqCst) {
            // A stalled disk: the index answers, the read does not.
            let listed = reads.iter().filter(|(key, _)| self.inner.contains(key));
            located.store(listed.count(), Ordering::SeqCst);
            tokio::time::sleep(self.get_delay).await;
        }
        if self.fail_gets.load(Ordering::SeqCst) {
            return Parts {
                found: vec![None; reads.len()],
                errors: vec![PartsError {
                    parts: reads.len(),
                    error: injected("read", "blocks/slabs/slab-00000000.dat", "read"),
                }],
            };
        }
        self.inner.get_parts(size, reads, located).await
    }
    fn contains(&self, key: &BlockKey) -> bool {
        self.inner.contains(key)
    }
    async fn remove(&self, key: &BlockKey) -> object_store_cache::Result<()> {
        self.inner.remove(key).await
    }
    async fn remove_objects(&self, objects: &[ObjectKey]) -> object_store_cache::Result<u64> {
        if self.fail_remove.load(Ordering::SeqCst) {
            return Err(injected(
                "write",
                "blocks/slabs/slab-00000000.del",
                "tombstone",
            ));
        }
        self.inner.remove_objects(objects).await
    }
    fn resident_blocks(&self, object: &ObjectKey) -> u64 {
        self.inner.resident_blocks(object)
    }
    fn resident_bytes(&self) -> u64 {
        self.inner.resident_bytes()
    }
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
    fn disk_bytes(&self) -> u64 {
        self.inner.disk_bytes()
    }
    fn pending_bytes(&self) -> u64 {
        self.inner.pending_bytes()
    }
    async fn reclaim(&self, heat: BlockHeat, over: &(dyn Fn() -> bool + Send + Sync)) -> Reclaimed {
        self.inner.reclaim(heat, over).await
    }
    fn paths_under(&self, store: &str, prefix: &str) -> Vec<Arc<str>> {
        self.inner.paths_under(store, prefix)
    }
    fn object_keys(&self, store: &str, paths: &[Arc<str>]) -> Vec<ObjectKey> {
        self.inner.object_keys(store, paths)
    }
    fn object_info(&self, store: &str, path: &str, block_size: u64) -> Option<ObjectInfo> {
        self.inner.object_info(store, path, block_size)
    }
    fn note_meta(&self, object: &ObjectKey, meta: &StoredMeta) {
        self.inner.note_meta(object, meta);
    }
    fn counters(&self) -> StoreCounters {
        self.inner.counters()
    }
    async fn close(&self) -> object_store_cache::Result<()> {
        self.inner.close().await
    }
}

/// A volume of `total` bytes with `available` free whose reads fail while
/// `fail` is set; `calls` counts reads.
#[derive(Debug)]
pub(crate) struct TestVolume {
    pub(crate) total: u64,
    pub(crate) available: AtomicU64,
    pub(crate) fail: AtomicBool,
    pub(crate) calls: AtomicU64,
}

impl TestVolume {
    pub(crate) fn new(total: u64, available: u64) -> Self {
        Self {
            total,
            available: AtomicU64::new(available),
            fail: AtomicBool::new(false),
            calls: AtomicU64::new(0),
        }
    }

    /// A volume with plenty of room, so the configured budget alone applies.
    pub(crate) fn roomy() -> Self {
        Self::new(1 << 40, 1 << 40)
    }
}

impl VolumeSpace for TestVolume {
    fn space(&self, _dir: &std::path::Path) -> std::io::Result<Space> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("statvfs failed"));
        }
        Ok(Space {
            total: self.total,
            available: self.available.load(Ordering::SeqCst),
        })
    }
}

/// Bytes the files under `dir` hold on disk: their allocated blocks, as a
/// volume's free space counts them, so a sparse file counts what was written.
pub(crate) fn allocated_under(dir: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    let mut total = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            match e.metadata() {
                Ok(m) if m.is_dir() => stack.push(e.path()),
                Ok(m) => total += m.blocks() * 512,
                Err(_) => {}
            }
        }
    }
    total
}

/// A volume of `capacity` bytes whose used space is what the files under
/// `root` hold on disk ([`allocated_under`]).
#[derive(Debug)]
pub(crate) struct AllocatedVolume {
    pub(crate) root: PathBuf,
    pub(crate) capacity: u64,
}

impl VolumeSpace for AllocatedVolume {
    fn space(&self, _dir: &std::path::Path) -> std::io::Result<Space> {
        Ok(Space {
            total: self.capacity,
            available: self.capacity.saturating_sub(allocated_under(&self.root)),
        })
    }
}

/// Polls `cond` every 5 ms until it holds; fails after `timeout`.
pub(crate) async fn poll_until(timeout: Duration, what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what}: not reached within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Opens a cache with `config` and `tuning`. A cache dropped just before
/// releases the directory once its last write has finished, so `Locked` is
/// retried for a bounded time.
pub(crate) async fn open_retrying(config: NodeCacheConfig, tuning: Tuning) -> Arc<NodeCache> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match testing::open_with(config.clone(), tuning.clone()).await {
            Ok(cache) => return cache,
            Err(Error::Locked { .. }) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(e) => panic!("open cache: {e:?}"),
        }
    }
}

/// Reclaims one unit of `store`, every block equally cold: the bytes freed,
/// `None` when nothing could be freed, or the error.
pub(crate) async fn reclaim_one(store: &dyn BlockStore) -> object_store_cache::Result<Option<u64>> {
    let once = AtomicBool::new(true);
    let reclaimed = store
        .reclaim(Arc::new(|_| 0), &|| once.swap(false, Ordering::SeqCst))
        .await;
    match reclaimed.error {
        Some(e) => Err(e),
        None => Ok((reclaimed.freed > 0).then_some(reclaimed.freed)),
    }
}

/// A gate that blocks threads (the cache's staging file operations, through
/// its hook) until it is opened. A thread waits at most a minute, so a test
/// that fails before opening it never leaves the runtime unable to shut down.
#[derive(Debug, Default)]
pub(crate) struct ThreadGate {
    open: std::sync::Mutex<bool>,
    opened: std::sync::Condvar,
    /// Threads that reached the gate.
    pub(crate) arrivals: AtomicU64,
}

impl ThreadGate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn wait(&self) {
        self.arrivals.fetch_add(1, Ordering::SeqCst);
        let open = self.open.lock().expect("gate lock");
        let _open = self
            .opened
            .wait_timeout_while(open, Duration::from_secs(60), |open| !*open)
            .expect("gate lock");
    }

    pub(crate) fn open(&self) {
        *self.open.lock().expect("gate lock") = true;
        self.opened.notify_all();
    }

    /// Opens the gate when the returned guard is dropped, also on a panic.
    pub(crate) fn open_on_drop(self: &Arc<Self>) -> OpenOnDrop {
        OpenOnDrop(Arc::clone(self))
    }
}

pub(crate) struct OpenOnDrop(Arc<ThreadGate>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

pub(crate) const MIB: u64 = 1 << 20;

/// Called with each path as it reaches [`TestStore`]'s delete.
pub(crate) type DeleteHook = Arc<dyn Fn(&Path) + Send + Sync>;

/// An in-memory store that counts GETs and HEADs, and can fail every call,
/// fail only HEADs, fail deletes, delay every GET, or stall the first GET (or
/// `get_ranges`, or, with `stall_heads`, HEAD) of one path until released (and
/// then fail it, with `fail_stalled`). A delete hook sees each path as its
/// delete arrives.
#[derive(Default)]
pub(crate) struct TestStore {
    pub(crate) inner: InMemory,
    pub(crate) gets: AtomicU64,
    pub(crate) heads: AtomicU64,
    pub(crate) fail: AtomicBool,
    pub(crate) fail_heads: AtomicBool,
    pub(crate) fail_stalled: AtomicBool,
    pub(crate) stall_heads: AtomicBool,
    pub(crate) get_delay: Mutex<Duration>,
    pub(crate) stall: Mutex<Option<(Path, Arc<Notify>)>>,
    pub(crate) get_started: Notify,
    pub(crate) fail_deletes: AtomicBool,
    pub(crate) delete_hook: Mutex<Option<DeleteHook>>,
    /// `(n, path, bytes)`: the `n`th GET (counting every GET) first replaces
    /// `path` with `bytes` behind the wrapper's back, then is served.
    pub(crate) swap_before_get: Mutex<Option<(u64, Path, Bytes)>>,
    /// Reports a version for every object (`v` and its e-tag), as a
    /// versioned bucket does, and serves a GET pinned to another version as
    /// a precondition failure.
    pub(crate) versioned: AtomicBool,
    /// Refuses a GET that names a version, as S3 does for a role without
    /// `s3:GetObjectVersion`.
    pub(crate) deny_version_gets: AtomicBool,
    /// GETs that named a version.
    pub(crate) version_gets: AtomicU64,
    /// When set, each GET's body is served as one buffer of its own whose
    /// bytes this counts while any slice of the buffer is alive.
    pub(crate) live_get_bytes: Mutex<Option<Arc<AtomicU64>>>,
    /// When set, each GET's body is served in chunks of this shape.
    pub(crate) body: Mutex<Option<BodyShape>>,
}

/// A GET body served as chunks of `chunk` bytes, ending with an error after
/// `fail_after` chunks when set.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BodyShape {
    pub(crate) chunk: usize,
    pub(crate) fail_after: Option<usize>,
}

/// A GET body's buffer that counts its bytes in `live` until dropped.
struct TrackedBuffer {
    bytes: Vec<u8>,
    live: Arc<AtomicU64>,
}

impl TrackedBuffer {
    fn new_bytes(bytes: &[u8], live: Arc<AtomicU64>) -> Bytes {
        live.fetch_add(bytes.len() as u64, Ordering::SeqCst);
        Bytes::from_owner(Self {
            bytes: bytes.to_vec(),
            live,
        })
    }
}

impl AsRef<[u8]> for TrackedBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for TrackedBuffer {
    fn drop(&mut self) {
        self.live
            .fetch_sub(self.bytes.len() as u64, Ordering::SeqCst);
    }
}

impl TestStore {
    fn check(&self) -> object_store::Result<()> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "TestStore",
                source: "store unreachable".into(),
            });
        }
        Ok(())
    }

    pub(crate) fn gets(&self) -> u64 {
        self.gets.load(Ordering::SeqCst)
    }

    /// Waits for the release if this is the stalled call; signals
    /// `get_started` first.
    async fn stall_point(&self, location: &Path) -> object_store::Result<()> {
        self.get_started.notify_waiters();
        let gate = {
            let mut stall = self.stall.lock();
            if stall.as_ref().is_some_and(|(p, _)| p == location) {
                stall.take().map(|(_, n)| n)
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.notified().await;
            if self.fail_stalled.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "TestStore",
                    source: "stalled GET failed".into(),
                });
            }
        }
        Ok(())
    }
}

impl fmt::Display for TestStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TestStore")
    }
}

impl fmt::Debug for TestStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TestStore")
    }
}

#[async_trait]
impl ObjectStore for TestStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.check()?;
        let mut result = self.inner.put_opts(location, payload, opts).await?;
        if self.versioned.load(Ordering::SeqCst) {
            result.version = result.e_tag.as_ref().map(|tag| format!("v{tag}"));
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.check()?;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.check()?;
        if options.head {
            self.heads.fetch_add(1, Ordering::SeqCst);
            if self.fail_heads.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "TestStore",
                    source: "HEAD refused".into(),
                });
            }
            if self.stall_heads.load(Ordering::SeqCst) {
                self.stall_point(location).await?;
            }
        } else {
            if options.version.is_some() {
                self.version_gets.fetch_add(1, Ordering::SeqCst);
                if self.deny_version_gets.load(Ordering::SeqCst) {
                    return Err(object_store::Error::PermissionDenied {
                        path: location.to_string(),
                        source: "AccessDenied: s3:GetObjectVersion".into(),
                    });
                }
            }
            let n = self.gets.fetch_add(1, Ordering::SeqCst) + 1;
            let swap = {
                let mut swap = self.swap_before_get.lock();
                if swap.as_ref().is_some_and(|(at, _, _)| *at == n) {
                    swap.take()
                } else {
                    None
                }
            };
            if let Some((_, path, bytes)) = swap {
                self.inner.put(&path, PutPayload::from_bytes(bytes)).await?;
            }
            self.stall_point(location).await?;
            let delay = *self.get_delay.lock();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }
        let shape = *self.body.lock();
        if let Some(shape) = shape.filter(|_| !options.head) {
            let result = self.inner.get_opts(location, options).await?;
            let (meta, range, attributes) = (
                result.meta.clone(),
                result.range.clone(),
                result.attributes.clone(),
            );
            let body = result.bytes().await?;
            let mut chunks: Vec<object_store::Result<Bytes>> = (0..body.len())
                .step_by(shape.chunk)
                .map(|at| Ok(body.slice(at..(at + shape.chunk).min(body.len()))))
                .collect();
            if let Some(n) = shape.fail_after {
                chunks.truncate(n);
                chunks.push(Err(object_store::Error::Generic {
                    store: "TestStore",
                    source: "body failed".into(),
                }));
            }
            return Ok(GetResult {
                payload: object_store::GetResultPayload::Stream(
                    futures::stream::iter(chunks).boxed(),
                ),
                meta,
                range,
                attributes,
            });
        }
        let tracked = self.live_get_bytes.lock().clone();
        if let Some(live) = tracked.filter(|_| !options.head) {
            let result = self.inner.get_opts(location, options).await?;
            let (meta, range, attributes) = (
                result.meta.clone(),
                result.range.clone(),
                result.attributes.clone(),
            );
            let body = TrackedBuffer::new_bytes(&result.bytes().await?, live);
            return Ok(GetResult {
                payload: object_store::GetResultPayload::Stream(
                    futures::stream::once(async move { Ok(body) }).boxed(),
                ),
                meta,
                range,
                attributes,
            });
        }
        if !self.versioned.load(Ordering::SeqCst) {
            return self.inner.get_opts(location, options).await;
        }
        let mut options = options;
        let pinned = options.version.take();
        let mut result = self.inner.get_opts(location, options).await?;
        let version = result.meta.e_tag.as_ref().map(|t| format!("v{t}"));
        if pinned.is_some() && pinned != version {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: "another version".into(),
            });
        }
        result.meta.version = version;
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.check()?;
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.stall_point(location).await?;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let hook = self.delete_hook.lock().clone();
        let fail = self.fail_deletes.load(Ordering::SeqCst);
        let locations = locations
            .map(move |location| {
                let location = location?;
                if let Some(hook) = &hook {
                    hook(&location);
                }
                if fail {
                    return Err(object_store::Error::Generic {
                        store: "TestStore",
                        source: format!("delete of {location} refused").into(),
                    });
                }
                Ok(location)
            })
            .boxed();
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.check()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.check()?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.check()?;
        self.inner.rename_opts(from, to, options).await
    }
}

/// A 1 GiB cache in `dir`, with the default 1 MiB blocks, on a volume with
/// plenty of room (the volume a test runs on may be short of the free space
/// the cache keeps for other writers).
pub(crate) fn config(dir: &std::path::Path) -> NodeCacheConfig {
    NodeCacheConfig {
        dir: dir.to_path_buf(),
        budget_bytes: 1 << 30,
        volume: Arc::new(TestVolume::roomy()),
        in_container: false,
        file_bytes: None,
    }
}

pub(crate) fn all_paths() -> Cacheable {
    Arc::new(|_| true)
}

/// Deterministic bytes (splitmix64 of `seed`).
pub(crate) fn data(seed: u64, len: u64) -> Bytes {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
    let len = usize::try_from(len).expect("len");
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        out.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    out.truncate(len);
    Bytes::from(out)
}

/// Panics with a short message (not the 1 MiB values) when the two differ.
pub(crate) fn assert_same(got: &Bytes, want: &Bytes, what: &str) {
    if got != want {
        let first_diff = got.iter().zip(want.iter()).position(|(a, b)| a != b);
        panic!(
            "{what}: got {} bytes, want {} bytes, first differing byte at {first_diff:?}",
            got.len(),
            want.len()
        );
    }
}

pub(crate) async fn put(store: &TestStore, path: &str, bytes: &Bytes) {
    store
        .inner
        .put(&Path::from(path), PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("put");
}

/// The slab directory of the slab store in `dir`; a cache's slab store is in
/// its [`blocks_dir`].
pub(crate) fn slab_dir(dir: &std::path::Path) -> PathBuf {
    dir.join(testing::SLAB_DIR)
}

/// The folder of the blocks in the cache directory `dir`.
pub(crate) fn blocks_dir(dir: &std::path::Path) -> PathBuf {
    dir.join(testing::BLOCKS_DIR)
}

/// Sorted names of the entries in `dir`.
pub(crate) fn names_in(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("list")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Sorted names of the entries in `dir`'s slab directory.
pub(crate) fn slab_names(dir: &std::path::Path) -> Vec<String> {
    names_in(&slab_dir(dir))
}

/// The entries in `dir`'s slab directory with the extension `ext`, sorted,
/// with their lengths.
pub(crate) fn slab_files(dir: &std::path::Path, ext: &str) -> Vec<(PathBuf, u64)> {
    let mut files: Vec<(PathBuf, u64)> = std::fs::read_dir(slab_dir(dir))
        .expect("list slabs")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().is_some_and(|e| e == ext))
        .map(|p| {
            let len = std::fs::metadata(&p).expect("stat").len();
            (p, len)
        })
        .collect();
    files.sort();
    files
}

/// Sum of the lengths of the slab data files under `dir`.
pub(crate) fn dat_bytes(dir: &std::path::Path) -> u64 {
    slab_files(dir, "dat").iter().map(|(_, len)| len).sum()
}

/// The only file in `dir` (with the extension `ext`, when given) holding
/// `needle`, and the offset of its first byte; fails with `what` otherwise.
pub(crate) fn find_once(
    dir: &std::path::Path,
    ext: Option<&str>,
    needle: &[u8],
    what: &str,
) -> (PathBuf, u64) {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).expect("list slabs") {
        let path = entry.expect("entry").path();
        if ext.is_some_and(|ext| path.extension().is_none_or(|e| e != ext)) {
            continue;
        }
        let hay = std::fs::read(&path).expect("read slab");
        let mut at = 0;
        while let Some(pos) = hay[at..].windows(needle.len()).position(|w| w == needle) {
            found.push((path.clone(), (at + pos) as u64));
            at += pos + 1;
        }
    }
    assert_eq!(found.len(), 1, "{what}, found {found:?}");
    found.remove(0)
}

/// The slab file holding `needle` and the offset of its first byte.
pub(crate) fn find_in_slabs(dir: &std::path::Path, needle: &[u8]) -> (PathBuf, u64) {
    find_once(
        &slab_dir(dir),
        Some("dat"),
        needle,
        "expected one copy of the block in the slabs",
    )
}

/// XORs the byte at `offset` of `path` with `mask`, in place.
pub(crate) fn flip_byte(path: &std::path::Path, offset: u64, mask: u8) {
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open");
    let mut b = [0u8; 1];
    f.read_exact_at(&mut b, offset).expect("read byte");
    b[0] ^= mask;
    f.write_all_at(&b, offset).expect("write byte");
}

pub(crate) fn is_not_found(e: &object_store::Error) -> bool {
    matches!(e, object_store::Error::NotFound { .. })
}

pub(crate) fn to_usize(n: u64) -> usize {
    usize::try_from(n).expect("usize")
}

/// The bytes of `b` in `r`.
pub(crate) fn slice(b: &Bytes, r: Range<u64>) -> Bytes {
    b.slice(usize::try_from(r.start).expect("start")..usize::try_from(r.end).expect("end"))
}
