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

//! Write-through caching: a successful upload through the wrapper is served
//! without the store's GETs; nothing is admitted when the upload or one of
//! its parts failed, was dropped or aborted, or another change of the path
//! overlapped it; a change of the path afterwards leaves nothing stale;
//! every HEAD is the store's; and a read the store answers with `NotFound`
//! forgets the object.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    UpdateVersion, UploadPart,
};
use object_store_cache::testing::{
    self, BlockStore, Reserve, SlabStore, StagingHook, StagingOp, Tuning, entry_len,
};
use object_store_cache::{Cacheable, NodeCache, NodeCacheConfig};
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::support::{
    AllocatedVolume, FaultStore, MIB, TestStore, ThreadGate, allocated_under, assert_same, config,
    data, is_not_found, open_retrying, poll_until, put, slice, to_usize,
};

const NS: &str = "s3://bucket/";

type PutHook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// [`TestStore`] with upload faults: a put runs `put_hook` before it reaches
/// the store; a multipart upload's part `fail_part` fails without reaching
/// the store, and part `stall_part` reaches it only once `release` is
/// notified (so dropping its future means it never does); with
/// `fail_complete` set, completing an upload fails. Parts reach the store as
/// copies, so the store never keeps the caller's payload alive.
#[derive(Default)]
struct UploadStore {
    inner: Arc<TestStore>,
    put_hook: Mutex<Option<PutHook>>,
    fail_part: Mutex<Option<usize>>,
    stall_part: Mutex<Option<usize>>,
    fail_complete: Mutex<bool>,
    release: Arc<Notify>,
}

impl fmt::Display for UploadStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UploadStore")
    }
}

impl fmt::Debug for UploadStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UploadStore")
    }
}

struct FaultyUpload {
    inner: Box<dyn MultipartUpload>,
    next: usize,
    fail_part: Option<usize>,
    stall_part: Option<usize>,
    fail_complete: bool,
    release: Arc<Notify>,
}

impl fmt::Debug for FaultyUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultyUpload")
    }
}

#[async_trait]
impl MultipartUpload for FaultyUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let index = self.next;
        self.next += 1;
        if self.fail_part == Some(index) {
            return async {
                Err(object_store::Error::Generic {
                    store: "UploadStore",
                    source: "part refused".into(),
                })
            }
            .boxed();
        }
        if self.stall_part == Some(index) {
            // The part never reaches the store: the future waits for the
            // release, so a dropped future uploads nothing.
            let release = Arc::clone(&self.release);
            return async move {
                release.notified().await;
                Err(object_store::Error::Generic {
                    store: "UploadStore",
                    source: "stalled part released".into(),
                })
            }
            .boxed();
        }
        let mut copy = Vec::with_capacity(data.content_length());
        for chunk in &data {
            copy.extend_from_slice(chunk);
        }
        self.inner.put_part(PutPayload::from(copy))
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.fail_complete {
            return Err(object_store::Error::Generic {
                store: "UploadStore",
                source: "complete refused".into(),
            });
        }
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for UploadStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let hook = self.put_hook.lock().clone();
        if let Some(hook) = hook {
            hook().await;
        }
        // Copied, as a remote store sends the bytes rather than keep them.
        let copied: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
        drop(payload);
        self.inner
            .put_opts(location, PutPayload::from(Bytes::from(copied)), opts)
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(FaultyUpload {
            inner,
            next: 0,
            fail_part: *self.fail_part.lock(),
            stall_part: *self.stall_part.lock(),
            fail_complete: *self.fail_complete.lock(),
            release: Arc::clone(&self.release),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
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
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

async fn open(dir: &std::path::Path) -> Arc<NodeCache> {
    testing::open_with(config(dir), Tuning::default())
        .await
        .expect("open cache")
}

fn wrap(cache: &Arc<NodeCache>, store: &Arc<UploadStore>) -> Arc<dyn ObjectStore> {
    let cacheable: Cacheable = Arc::new(|p: &Path| p.as_ref().ends_with(".vortex"));
    cache.wrap(NS, Arc::clone(store) as Arc<dyn ObjectStore>, cacheable)
}

fn heads(store: &UploadStore) -> u64 {
    store.inner.heads.load(Ordering::SeqCst)
}

fn gets(store: &UploadStore) -> u64 {
    store.inner.gets()
}

async fn get_all(cached: &Arc<dyn ObjectStore>, p: &Path) -> Bytes {
    cached
        .get(p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes")
}

/// Uploads `parts` to `p` as one multipart upload; returns their bytes.
async fn upload(cached: &Arc<dyn ObjectStore>, p: &Path, parts: &[Bytes]) -> Bytes {
    let mut upload = cached.put_multipart(p).await.expect("multipart");
    let mut all = BytesMut::new();
    for part in parts {
        all.extend_from_slice(part);
        upload
            .put_part(PutPayload::from_bytes(part.clone()))
            .await
            .expect("part");
    }
    upload.complete().await.expect("complete");
    all.freeze()
}

/// A put is served whole and in ranges without a GET, both while its entry
/// writes may still be queued and once they are on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_is_served_without_a_get() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/put.vortex");
    let bytes = data(1, 2 * MIB + 117);
    cached
        .put(&p, PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("put");

    for round in ["right after the put", "after the entry writes"] {
        assert_same(&get_all(&cached, &p).await, &bytes, round);
        for r in [0..1, MIB - 31..MIB + 79, 2 * MIB..2 * MIB + 117] {
            let got = cached.get_range(&p, r.clone()).await.expect("range");
            assert_same(&got, &slice(&bytes, r), round);
        }
        let got = cached
            .get_ranges(&p, &[3..9, MIB + 1..2 * MIB + 2])
            .await
            .expect("ranges");
        assert_same(&got[0], &slice(&bytes, 3..9), round);
        assert_same(&got[1], &slice(&bytes, MIB + 1..2 * MIB + 2), round);
        cache.wait_idle().await;
    }
    assert_eq!(gets(&store), 0, "GETs");
    let stats = cache.stats();
    assert_eq!(stats.entries, 3, "{stats:?}");
    assert_eq!(stats.written_through_bytes, bytes.len() as u64, "{stats:?}");
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
}

/// A multipart upload with parts that do not line up with blocks is served
/// without a GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_is_served_without_a_get() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/multipart.vortex");
    let all = upload(
        &cached,
        &p,
        &[data(2, MIB - 7), data(3, MIB + 19), data(4, 73)],
    )
    .await;
    assert_eq!(all.len() as u64, 2 * MIB + 85);
    let r = MIB - 10..MIB + 30;
    assert_same(
        &cached.get_range(&p, r.clone()).await.expect("range"),
        &slice(&all, r),
        "across the first part's end",
    );
    cache.wait_idle().await;
    assert_same(&get_all(&cached, &p).await, &all, "from disk");
    assert_eq!(gets(&store), 0, "GETs");
    assert_eq!(cache.stats().written_through_bytes, all.len() as u64);
}

/// Every HEAD of an uploaded object is answered by the store, with the
/// store's own answer: the cache keeps no HEAD answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn head_after_an_upload_asks_the_store_each_time() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let single = Path::from("t/single.vortex");
    let multi = Path::from("t/multi.vortex");

    let put = cached
        .put(&single, PutPayload::from_static(b"single"))
        .await
        .expect("put");
    upload(
        &cached,
        &multi,
        &[Bytes::from_static(b"one"), Bytes::from_static(b"two-two")],
    )
    .await;

    for (p, size) in [(&single, 6), (&multi, 10)] {
        let truth = store.inner.inner.head(p).await.expect("store head");
        let before = heads(&store);
        for i in 1..=3 {
            let got = cached.head(p).await.expect("head");
            assert_eq!(heads(&store), before + i, "{p}: HEAD {i} asks the store");
            assert_eq!(got, truth, "{p}");
            assert_eq!(got.size, size, "{p}");
        }
    }
    assert_eq!(
        cached.head(&single).await.expect("head").e_tag,
        put.e_tag,
        "the e-tag the put reported"
    );
}

/// A HEAD with a precondition, a range or an extension asks the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn head_with_a_precondition_or_range_asks_the_store() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/cond.vortex");
    cached
        .put(&p, PutPayload::from_bytes(data(6, 1000)))
        .await
        .expect("put");
    let meta = cached.head(&p).await.expect("head");
    cached.head(&p).await.expect("head");
    let local = heads(&store);
    let e_tag = meta.e_tag.clone().expect("the store reports an e-tag");
    let mut extensions = object_store::Extensions::new();
    extensions.insert(7_u32);
    let variants = [
        GetOptions::new()
            .with_head(true)
            .with_if_match(Some(e_tag.clone())),
        GetOptions {
            if_none_match: Some("other".to_string()),
            ..GetOptions::new().with_head(true)
        },
        GetOptions {
            if_modified_since: Some(meta.last_modified - chrono::Duration::seconds(1)),
            ..GetOptions::new().with_head(true)
        },
        GetOptions {
            if_unmodified_since: Some(meta.last_modified),
            ..GetOptions::new().with_head(true)
        },
        GetOptions::new().with_head(true).with_range(Some(0..10)),
        GetOptions::new()
            .with_head(true)
            .with_extensions(extensions),
    ];
    for (i, options) in variants.into_iter().enumerate() {
        let before = heads(&store);
        let got = cached
            .get_opts(&p, options)
            .await
            .expect("conditional head");
        assert_eq!(heads(&store), before + 1, "variant {i} asks the store");
        assert_eq!(got.meta.size, 1000);
    }
    assert!(heads(&store) > local);
}

/// A multipart upload one of whose parts failed admits nothing, even when
/// the caller completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_part_admits_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    *store.fail_part.lock() = Some(1);
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/failed-part.vortex");
    let mut up = cached.put_multipart(&p).await.expect("multipart");
    up.put_part(PutPayload::from_bytes(data(7, MIB)))
        .await
        .expect("part 0");
    up.put_part(PutPayload::from_bytes(data(8, MIB)))
        .await
        .expect_err("part 1 fails");
    up.put_part(PutPayload::from_bytes(data(9, 10)))
        .await
        .expect("part 2");
    up.complete().await.expect("complete");
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        (stats.written_through_bytes, stats.entries),
        (0, 0),
        "{stats:?}"
    );
    // The store holds parts 0 and 2 only; a read gets exactly that.
    let want = store
        .inner
        .inner
        .get(&p)
        .await
        .expect("get")
        .bytes()
        .await
        .expect("bytes");
    assert_eq!(want.len() as u64, MIB + 10);
    assert_same(&get_all(&cached, &p).await, &want, "the store's bytes");
}

/// A part whose future is dropped before it resolved never reaches the
/// store, so the upload admits nothing: what it kept is not what the store
/// holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_part_future_admits_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    *store.stall_part.lock() = Some(1);
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/dropped-part.vortex");
    let first = data(10, MIB + 5);
    let mut up = cached.put_multipart(&p).await.expect("multipart");
    up.put_part(PutPayload::from_bytes(first.clone()))
        .await
        .expect("part 0");
    let stalled = up.put_part(PutPayload::from_bytes(data(11, MIB)));
    // Polled once, then dropped: the part never reaches the store.
    tokio::time::timeout(Duration::from_millis(20), stalled)
        .await
        .expect_err("the stalled part does not resolve");
    up.complete().await.expect("complete");
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        (stats.written_through_bytes, stats.entries),
        (0, 0),
        "{stats:?}"
    );
    assert_same(&get_all(&cached, &p).await, &first, "only part 0 is stored");
}

/// An aborted upload admits nothing, and a later put of the path is admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_upload_admits_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/aborted.vortex");
    let mut up = cached.put_multipart(&p).await.expect("multipart");
    up.put_part(PutPayload::from_bytes(data(12, MIB)))
        .await
        .expect("part");
    up.abort().await.expect("abort");
    cache.wait_idle().await;
    assert_eq!(cache.stats().written_through_bytes, 0);
    let e = cached.get(&p).await.expect_err("nothing stored");
    assert!(is_not_found(&e), "{e}");

    let bytes = data(13, 100);
    cached
        .put(&p, PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("put");
    cache.wait_idle().await;
    assert_eq!(cache.stats().written_through_bytes, 100);
    assert_same(&get_all(&cached, &p).await, &bytes, "the later put");
}

/// A put the store refuses (`Create` of an existing object, `Update` with a
/// stale version) admits nothing, and reads get the stored object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_create_and_update_admit_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/existing.vortex");
    let old = data(14, MIB + 1);
    let first = cached
        .put(&p, PutPayload::from_bytes(old.clone()))
        .await
        .expect("put");
    cache.wait_idle().await;
    let admitted = cache.stats().written_through_bytes;
    assert_eq!(admitted, old.len() as u64);

    let new = data(15, MIB + 1);
    let e = cached
        .put_opts(
            &p,
            PutPayload::from_bytes(new.clone()),
            PutOptions::from(PutMode::Create),
        )
        .await
        .expect_err("create of an existing object");
    assert!(
        matches!(e, object_store::Error::AlreadyExists { .. }),
        "{e}"
    );
    let e = cached
        .put_opts(
            &p,
            PutPayload::from_bytes(new.clone()),
            PutOptions::from(PutMode::Update(UpdateVersion {
                e_tag: Some("stale".to_string()),
                version: None,
            })),
        )
        .await
        .expect_err("update with a stale e-tag");
    assert!(matches!(e, object_store::Error::Precondition { .. }), "{e}");
    cache.wait_idle().await;
    assert_eq!(cache.stats().written_through_bytes, admitted);
    assert_same(&get_all(&cached, &p).await, &old, "the stored object");

    // An update with the current e-tag is admitted.
    cached
        .put_opts(
            &p,
            PutPayload::from_bytes(new.clone()),
            PutOptions::from(PutMode::Update(UpdateVersion {
                e_tag: first.e_tag.clone(),
                version: None,
            })),
        )
        .await
        .expect("update");
    cache.wait_idle().await;
    assert_eq!(
        cache.stats().written_through_bytes,
        admitted + new.len() as u64
    );
    let before = gets(&store);
    assert_same(&get_all(&cached, &p).await, &new, "the update");
    assert_eq!(gets(&store), before, "the update is served from the cache");
}

/// A delete, rename or copy onto an uploaded path leaves no stale HEAD and
/// no stale bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_after_an_upload_serves_nothing_stale() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let (a, b, c) = (
        Path::from("t/a.vortex"),
        Path::from("t/b.vortex"),
        Path::from("t/c.vortex"),
    );
    let (a_bytes, c_bytes) = (data(16, MIB + 9), data(17, MIB + 9));
    for (p, bytes) in [(&a, &a_bytes), (&c, &c_bytes)] {
        cached
            .put(p, PutPayload::from_bytes(bytes.clone()))
            .await
            .expect("put");
        // HEADs after the upload, as a reader would send them.
        cached.head(p).await.expect("head");
        cached.head(p).await.expect("head");
    }

    // Copy c onto a (same size, other bytes).
    cached.copy(&c, &a).await.expect("copy");
    for round in ["right after the copy", "after the entry writes"] {
        assert_same(&get_all(&cached, &a).await, &c_bytes, round);
        let truth = store.inner.inner.head(&a).await.expect("store head");
        assert_eq!(cached.head(&a).await.expect("head"), truth, "{round}");
        cache.wait_idle().await;
    }

    // Rename a to b: a is gone, b holds c's bytes.
    cached.rename(&a, &b).await.expect("rename");
    for round in ["right after the rename", "after the entry writes"] {
        let e = cached.head(&a).await.expect_err("renamed away");
        assert!(is_not_found(&e), "{round}: {e}");
        let e = cached.get_range(&a, 0..10).await.expect_err("renamed away");
        assert!(is_not_found(&e), "{round}: {e}");
        assert_same(&get_all(&cached, &b).await, &c_bytes, round);
        cache.wait_idle().await;
    }

    // Delete c.
    cached.delete(&c).await.expect("delete");
    for round in ["right after the delete", "after the entry writes"] {
        let e = cached.head(&c).await.expect_err("deleted");
        assert!(is_not_found(&e), "{round}: {e}");
        let e = cached.get(&c).await.expect_err("deleted");
        assert!(is_not_found(&e), "{round}: {e}");
        let e = cached.get_range(&c, 0..10).await.expect_err("deleted");
        assert!(is_not_found(&e), "{round}: {e}");
        cache.wait_idle().await;
    }
}

/// A read the store answers with `NotFound` (the object was deleted around
/// the wrapper) forgets it: later reads of ranges that were resident, and
/// HEADs, ask the store instead of serving what was cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn not_found_from_the_store_forgets_the_object() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);

    // Read through: block 0 resident.
    let read = Path::from("t/read.vortex");
    store
        .inner
        .inner
        .put(&read, PutPayload::from_bytes(data(18, 2 * MIB)))
        .await
        .expect("put");
    cached.get_range(&read, 0..10).await.expect("fill block 0");
    cache.wait_idle().await;
    // Uploaded: every block resident.
    let up = Path::from("t/uploaded.vortex");
    cached
        .put(&up, PutPayload::from_bytes(data(19, 2 * MIB)))
        .await
        .expect("put");
    cached.head(&up).await.expect("head");
    cache.wait_idle().await;

    for p in [&read, &up] {
        store
            .inner
            .inner
            .delete(p)
            .await
            .expect("delete around the wrapper");
    }
    // A read the cache cannot serve alone reaches the store.
    let e = cached
        .get_range(&read, MIB..MIB + 10)
        .await
        .expect_err("block 1 is not resident");
    assert!(is_not_found(&e), "{e}");
    let e = cached
        .get_opts(&up, GetOptions::new().with_if_none_match(Some("x")))
        .await
        .expect_err("a conditional read reaches the store");
    assert!(is_not_found(&e), "{e}");

    for p in [&read, &up] {
        let e = cached.get_range(p, 0..10).await.expect_err("forgotten");
        assert!(is_not_found(&e), "{p}: {e}");
        let e = cached.head(p).await.expect_err("forgotten");
        assert!(is_not_found(&e), "{p}: {e}");
    }
    assert_eq!(cache.stats().entries, 0, "{:?}", cache.stats());
}

/// An upload reports no modification time, so the first read of its
/// resident blocks that returns metadata asks the store for it, once: the
/// answer is kept with the blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn get_opts_of_an_uploaded_object_heads_once() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/put.vortex");
    let bytes = data(2, 2 * MIB + 117);
    cached
        .put(&p, PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("put");
    cache.wait_idle().await;
    let want = store.inner.inner.head(&p).await.expect("store head");
    let h = heads(&store);
    for n in 0..2 {
        let result = cached.get(&p).await.expect("get");
        assert_eq!(result.meta, want, "get {n}: metadata");
        assert_same(&result.bytes().await.expect("bytes"), &bytes, "get");
        let got = cached.get_range(&p, MIB..MIB + 5).await.expect("range");
        assert_same(&got, &slice(&bytes, MIB..MIB + 5), "range");
    }
    assert_eq!(heads(&store) - h, 1, "HEADs");
    assert_eq!(gets(&store), 0, "GETs");
}

/// The metadata a HEAD added to an uploaded object's blocks is kept on disk:
/// after a restart, reads of the object need neither a HEAD nor a GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploaded_object_metadata_survives_a_restart() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let p = Path::from("t/put.vortex");
    let bytes = data(3, MIB + 117);
    let want = {
        let cache = open(tmp.path()).await;
        let cached = wrap(&cache, &store);
        cached
            .put(&p, PutPayload::from_bytes(bytes.clone()))
            .await
            .expect("put");
        cache.wait_idle().await;
        let meta = cached.get(&p).await.expect("get").meta;
        assert_eq!(heads(&store), 1, "HEADs before the restart");
        cache.close().await.expect("close");
        meta
    };
    let cache = open_retrying(config(tmp.path()), Tuning::default()).await;
    let cached = wrap(&cache, &store);
    store.inner.fail_heads.store(true, Ordering::SeqCst);
    let result = cached.get(&p).await.expect("get after the restart");
    assert_eq!(result.meta, want, "metadata after the restart");
    assert_same(&result.bytes().await.expect("bytes"), &bytes, "bytes");
    assert_eq!((heads(&store), gets(&store)), (1, 0), "(HEADs, GETs)");
}

/// Metadata a read learns by HEAD while the upload's entries are still being
/// written is kept with them once they land: later reads, after a restart
/// too, need neither a HEAD nor a GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metadata_learned_before_the_entries_land_is_kept() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let p = Path::from("t/put.vortex");
    let bytes = data(4, MIB + 117);
    let want = {
        let slabs = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slabs");
        let gated = Arc::new(FaultStore::new(slabs));
        gated.gate_puts.store(true, Ordering::SeqCst);
        let cache = testing::with_block_store(
            config(tmp.path()),
            Tuning::default(),
            Arc::clone(&gated) as Arc<dyn BlockStore>,
        )
        .expect("cache");
        let cached = wrap(&cache, &store);
        cached
            .put(&p, PutPayload::from_bytes(bytes.clone()))
            .await
            .expect("put");
        let result = cached.get(&p).await.expect("get while the entries wait");
        let meta = result.meta.clone();
        assert_same(&result.bytes().await.expect("bytes"), &bytes, "bytes");
        assert_eq!(cache.stats().entries, 0, "an entry passed the gate");
        assert_eq!(heads(&store), 1, "HEADs");
        gated.open_gate();
        cache.wait_idle().await;
        cache.close().await.expect("close");
        meta
    };
    let cache = open_retrying(config(tmp.path()), Tuning::default()).await;
    assert_eq!(cache.stats().entries, 2, "{:?}", cache.stats());
    let cached = wrap(&cache, &store);
    store.inner.fail_heads.store(true, Ordering::SeqCst);
    let result = cached.get(&p).await.expect("get after the restart");
    assert_eq!(result.meta, want, "metadata after the restart");
    assert_same(&result.bytes().await.expect("bytes"), &bytes, "bytes");
    assert_eq!((heads(&store), gets(&store)), (1, 0), "(HEADs, GETs)");
}

/// A delete of the path while a multipart upload of it is in progress
/// leaves the upload unadmitted, and so does one during a put: which change
/// the store applied last is unknown to the cache, so not even the size is
/// recorded and the next read asks the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_during_an_upload_admits_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);

    let multi = Path::from("t/raced-multi.vortex");
    let bytes = data(20, MIB + 9);
    let mut up = cached.put_multipart(&multi).await.expect("multipart");
    up.put_part(PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("part");
    let _ = cached.delete(&multi).await;
    up.complete().await.expect("complete");

    let single = Path::from("t/raced-put.vortex");
    let single_bytes = data(21, MIB + 7);
    let hook: PutHook = {
        let cached = Arc::clone(&cached);
        let single = single.clone();
        Arc::new(move || {
            let (cached, single) = (Arc::clone(&cached), single.clone());
            async move {
                let _ = cached.delete(&single).await;
            }
            .boxed()
        })
    };
    *store.put_hook.lock() = Some(hook);
    cached
        .put(&single, PutPayload::from_bytes(single_bytes.clone()))
        .await
        .expect("put");
    *store.put_hook.lock() = None;
    cache.wait_idle().await;

    let stats = cache.stats();
    assert_eq!(stats.written_through_bytes, 0, "{stats:?}");
    assert_eq!(stats.entries, 0, "{stats:?}");
    // The store holds both uploads (each completed after its delete); each
    // read learns the size and the bytes from one GET, with no HEAD.
    for (p, want) in [(&multi, &bytes), (&single, &single_bytes)] {
        let (h, g) = (heads(&store), gets(&store));
        assert_same(&get_all(&cached, p).await, want, "read from the store");
        assert_eq!((heads(&store) - h, gets(&store) - g), (0, 1), "{p}");
    }
}

/// Objects far larger than 64 MiB, put whole or uploaded in parts, are
/// admitted whole and served without a GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_puts_and_multipart_uploads_are_admitted() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let single = Path::from("t/large.vortex");
    let multi = Path::from("t/large-multi.vortex");
    let bytes = data(22, 80 * MIB + 1);
    cached
        .put(&single, PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("put");
    let parts = [
        data(23, 30 * MIB + 7),
        data(24, 30 * MIB),
        data(27, 30 * MIB - 3),
    ];
    let all = upload(&cached, &multi, &parts).await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        stats.written_through_bytes,
        (bytes.len() + all.len()) as u64,
        "{stats:?}"
    );
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
    // 80 MiB + 1 byte is 81 blocks; the parts, 90 MiB + 4 bytes, are 91.
    assert_eq!(stats.entries, 81 + 91, "{stats:?}");
    for (p, want) in [(&single, &bytes), (&multi, &all)] {
        assert_same(&get_all(&cached, p).await, want, "whole object");
    }
    let r = 30 * MIB - 11..30 * MIB + 13;
    let got = cached.get_range(&multi, r.clone()).await.expect("range");
    assert_same(&got, &slice(&all, r), "across a part boundary");
    assert_eq!(gets(&store), 0, "served from the cache");
}

/// An overwrite with other bytes of the same size is served the new bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_size_overwrite_serves_the_new_bytes() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/overwrite.vortex");
    let (old, new) = (data(25, MIB + 23), data(26, MIB + 23));
    cached
        .put(&p, PutPayload::from_bytes(old.clone()))
        .await
        .expect("put");
    assert_same(&get_all(&cached, &p).await, &old, "old");
    cached
        .put(&p, PutPayload::from_bytes(new.clone()))
        .await
        .expect("overwrite");
    for round in ["right after the overwrite", "after the entry writes"] {
        assert_same(&get_all(&cached, &p).await, &new, round);
        cache.wait_idle().await;
    }
    assert_eq!(gets(&store), 0, "GETs");
    assert_eq!(cache.stats().entries, 2, "only the new object's blocks");
}

/// Many uploads at once, together far more blocks than the upload lane
/// holds, are all admitted: each block waits for room rather than drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_largest_uploads_are_admitted_or_counted() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let put = |i: u64| {
        let cached = Arc::clone(&cached);
        async move {
            cached
                .put(
                    &Path::from(format!("t/big-{i}.vortex")),
                    PutPayload::from_bytes(data(30 + i, 8 * MIB)),
                )
                .await
                .expect("put");
        }
    };
    futures::future::join(put(0), put(1)).await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.written_through_bytes, 16 * MIB, "{stats:?}");
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");

    futures::future::join_all((2..22).map(put)).await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.written_through_bytes, 22 * 8 * MIB, "{stats:?}");
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
}

/// Every version the concurrent test writes to path `c-{index}`, as
/// `(seed, len)`.
fn versions(index: u64) -> impl Iterator<Item = (u64, u64)> {
    (0..8_u64).flat_map(move |t| {
        (0..12_u64)
            .filter(move |round| (t + round) % 5 == index)
            .map(move |round| {
                (
                    t * 1000 + round,
                    MIB / 2 + (t * 7919 + round * 104_729) % (3 * MIB),
                )
            })
    })
}

/// Puts, reads and HEADs of the same objects from many tasks at once all
/// return the right bytes and sizes, and finish in bounded time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_puts_reads_and_heads_stay_correct() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let tasks = (0..8_u64).map(|t| {
        let cached = Arc::clone(&cached);
        async move {
            for round in 0..12_u64 {
                let p = Path::from(format!("t/c-{}.vortex", (t + round) % 5));
                let len = MIB / 2 + (t * 7919 + round * 104_729) % (3 * MIB);
                let bytes = data(t * 1000 + round, len);
                cached
                    .put(&p, PutPayload::from_bytes(bytes.clone()))
                    .await
                    .expect("put");
                // Another task may overwrite the path meanwhile: whatever is
                // read must be one whole version, and its HEAD must agree.
                let got = cached.get(&p).await.expect("get");
                let size = got.meta.size;
                let read = got.bytes().await.expect("bytes");
                assert_eq!(read.len() as u64, size, "{p}");
                assert!(
                    versions((t + round) % 5)
                        .any(|(seed, len)| len == size && data(seed, len) == read),
                    "{p}: the read is not one whole version written"
                );
                let head = cached.head(&p).await.expect("head");
                assert!(head.size > 0, "{p}");
                let r = cached.get_range(&p, 0..64).await.expect("range");
                assert_eq!(r.len(), 64, "{p}");
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(60), futures::future::join_all(tasks))
        .await
        .expect("bounded");
    cache.wait_idle().await;
    // Each final object reads back as the store holds it.
    for i in 0..5 {
        let p = Path::from(format!("t/c-{i}.vortex"));
        let want = store
            .inner
            .inner
            .get(&p)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes");
        assert_same(&get_all(&cached, &p).await, &want, "final version");
        assert_eq!(
            cached.head(&p).await.expect("head"),
            store.inner.inner.head(&p).await.expect("store head")
        );
    }
}

/// The files under the cache's `staging/` directory, by name.
fn staging_files(dir: &std::path::Path) -> Vec<String> {
    match std::fs::read_dir(dir.join("staging")) {
        Ok(entries) => entries
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("read staging: {e}"),
    }
}

/// Bytes whose owner records when the last reference to them is dropped.
struct Tracked {
    bytes: Vec<u8>,
    dropped: Arc<AtomicBool>,
}

impl AsRef<[u8]> for Tracked {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A part's payload is released once the part succeeded, before the upload
/// completes, and the completed upload is still admitted whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn part_payload_is_released_once_the_part_succeeds() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/released.vortex");
    let parts = [
        data(40, 5 * MIB + 3),
        data(41, 5 * MIB),
        data(42, 2 * MIB + 9),
    ];
    let mut upload = cached.put_multipart(&p).await.expect("multipart");
    let mut all = BytesMut::new();
    for (i, part) in parts.iter().enumerate() {
        all.extend_from_slice(part);
        let dropped = Arc::new(AtomicBool::new(false));
        let payload = PutPayload::from_bytes(Bytes::from_owner(Tracked {
            bytes: part.to_vec(),
            dropped: Arc::clone(&dropped),
        }));
        upload.put_part(payload).await.expect("part");
        poll_until(
            Duration::from_secs(5),
            &format!("part {i}'s payload released before complete()"),
            || dropped.load(Ordering::SeqCst),
        )
        .await;
    }
    upload.complete().await.expect("complete");
    cache.wait_idle().await;
    let all = all.freeze();
    assert_eq!(cache.stats().written_through_bytes, all.len() as u64);
    assert_same(&get_all(&cached, &p).await, &all, "whole object");
    assert_eq!(gets(&store), 0, "served from the cache");
    poll_until(Duration::from_secs(5), "staging removed", || {
        staging_files(tmp.path()).is_empty()
    })
    .await;
}

/// A staging hook that blocks every `stalled` operation at `gate`.
fn stall(gate: &Arc<ThreadGate>, stalled: &[StagingOp]) -> StagingHook {
    let gate = Arc::clone(gate);
    let stalled = stalled.to_vec();
    StagingHook(Some(Arc::new(move |op| {
        if stalled.contains(&op) {
            gate.wait();
        }
    })))
}

/// An upload never waits on the cache's disk. With the staging file's create
/// or its writes stuck and the staging backlog full, the upload starts,
/// uploads its parts and completes at once, caches nothing, counts its
/// blocks, and a read right after it goes to the store at once rather than
/// wait on blocks that will never be written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_upload_does_not_wait_for_staging() {
    for stalled in [StagingOp::Create, StagingOp::Write] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(UploadStore::default());
        let gate = ThreadGate::new();
        let _open = gate.open_on_drop();
        let cache = testing::open_with(
            config(tmp.path()),
            Tuning {
                // The backlog holds the first part only.
                stage_backlog_bytes: 6 * MIB,
                staging_hook: stall(&gate, &[stalled]),
                ..Tuning::default()
            },
        )
        .await
        .expect("cache");
        let cached = wrap(&cache, &store);
        let p = Path::from("t/unstaged.vortex");
        let parts = [data(60, 5 * MIB + 3), data(61, 2 * MIB)];
        let all: Bytes = parts.concat().into();
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut upload = cached.put_multipart(&p).await.expect("multipart");
            upload
                .put_part(PutPayload::from_bytes(parts[0].clone()))
                .await
                .expect("part");
            // The first part's staging is stuck on the disk before the
            // second part arrives.
            poll_until(
                Duration::from_secs(5),
                &format!("{stalled:?} stalled: the staging disk reached"),
                || gate.arrivals.load(Ordering::SeqCst) > 0,
            )
            .await;
            upload
                .put_part(PutPayload::from_bytes(parts[1].clone()))
                .await
                .expect("part");
            upload.complete().await.expect("complete");
        })
        .await
        .expect("the upload finishes although its parts cannot be staged");
        let upload_took = started.elapsed();
        assert!(
            upload_took < Duration::from_secs(1),
            "{stalled:?} stalled: the upload waited {upload_took:?}"
        );
        let started = std::time::Instant::now();
        let got = get_all(&cached, &p).await;
        let took = started.elapsed();
        assert_same(&got, &all, "whole object, from the store");
        let stats = cache.stats();
        assert_eq!(stats.shared_wait_timeouts, 0, "{stalled:?}: {stats:?}");
        assert!(
            took < Duration::from_millis(500),
            "{stalled:?} stalled: the read waited {took:?}"
        );
        assert_eq!(stats.written_through_bytes, 0, "{stalled:?}: {stats:?}");
        assert!(gets(&store) > 0, "served by the store");
        cache.wait_idle().await;
        let stats = cache.stats();
        // The read's own fills are admitted; the upload's bytes are all counted.
        assert_eq!(stats.written_through_bytes, 0, "{stalled:?}: {stats:?}");
        assert_eq!(
            stats.dropped_bytes_queue_full,
            all.len() as u64,
            "{stalled:?} stalled: every byte of the upload is counted: {stats:?}"
        );
        gate.open();
        poll_until(
            Duration::from_secs(5),
            &format!("{stalled:?} stalled: staging removed"),
            || staging_files(tmp.path()).is_empty(),
        )
        .await;
    }
}

/// Multipart staging shares the cache's capacity: crossing it abandons and
/// removes the staged file without delaying or failing the object-store upload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_staging_cannot_exceed_the_cache_capacity() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let mut cache_config = config(tmp.path());
    cache_config.budget_bytes = 6 * MIB;
    let cache = testing::open_with(cache_config, Tuning::default())
        .await
        .expect("cache");
    let cached = wrap(&cache, &store);
    let p = Path::from("t/capacity.vortex");
    let first = data(62, 5 * MIB);
    let second = data(63, 2 * MIB);
    let all: Bytes = [&first[..], &second[..]].concat().into();
    let mut upload = cached.put_multipart(&p).await.expect("multipart");

    upload
        .put_part(PutPayload::from_bytes(first))
        .await
        .expect("first part");
    poll_until(Duration::from_secs(5), "first part staged", || {
        !staging_files(tmp.path()).is_empty()
    })
    .await;
    poll_until(
        Duration::from_secs(5),
        "the staged part counted in the cache's use",
        || cache.stats().used_bytes == 5 * MIB,
    )
    .await;
    upload
        .put_part(PutPayload::from_bytes(second))
        .await
        .expect("second part");
    poll_until(
        Duration::from_secs(5),
        "staging removed after crossing the cache capacity",
        || staging_files(tmp.path()).is_empty(),
    )
    .await;

    upload.complete().await.expect("complete");
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.written_through_bytes, 0, "{stats:?}");
    assert_eq!(stats.entries, 0, "{stats:?}");
    assert_eq!(stats.used_bytes, 0, "staging released: {stats:?}");
    assert_eq!(
        stats.dropped_bytes_no_room,
        all.len() as u64,
        "every upload byte is counted: {stats:?}"
    );
    assert_same(&get_all(&cached, &p).await, &all, "store holds the upload");
    assert!(gets(&store) > 0, "the abandoned upload was not cached");
}

/// Staging makes room the way entry writes do: on a cache filled with other
/// objects, a multipart upload that fits evicts older entries and is
/// written through whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_upload_to_a_full_cache_is_written_through() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let mut cache_config = config(tmp.path());
    cache_config.budget_bytes = 16 * MIB;
    let cache = testing::open_with(cache_config, Tuning::default())
        .await
        .expect("cache");
    let cached = wrap(&cache, &store);
    for i in 0..7 {
        let p = Path::from(format!("t/resident-{i}.vortex"));
        cached
            .put(&p, PutPayload::from_bytes(data(70 + i, 2 * MIB)))
            .await
            .expect("put");
        cache.wait_idle().await;
    }
    let before = cache.stats();
    assert_eq!(before.written_through_bytes, 14 * MIB, "{before:?}");
    assert!(
        before.used_bytes + 2 * MIB > before.capacity_bytes,
        "the upload does not fit without evicting: {before:?}"
    );

    let p = Path::from("t/after-full.vortex");
    let all = upload(&cached, &p, &[data(80, MIB), data(81, MIB)]).await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        stats.written_through_bytes - before.written_through_bytes,
        all.len() as u64,
        "{stats:?}"
    );
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
    assert_eq!(staging_files(tmp.path()), Vec::<String>::new());
    let gets_before = gets(&store);
    assert_same(&get_all(&cached, &p).await, &all, "served from the cache");
    assert_eq!(gets(&store), gets_before, "no GET for the uploaded object");
}

/// A multipart upload needs about its own size in capacity: each block
/// leaves the staging count as its entry is admitted, so an upload of most of
/// an empty cache is written through whole. Small blocks make the upload
/// span more blocks than are queued at once, so entries are admitted while
/// the rest of the upload is still staged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_upload_of_most_of_the_cache_is_written_through() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let mut cache_config = config(tmp.path());
    cache_config.budget_bytes = 16 * MIB;
    let block = 64 * 1024;
    let cache = testing::open_with(
        cache_config,
        Tuning {
            block_bytes: block,
            max_get_bytes: 8 * block,
            ..Tuning::default()
        },
    )
    .await
    .expect("cache");
    let cached = wrap(&cache, &store);
    let p = Path::from("t/most-of-the-cache.vortex");
    let parts: Vec<Bytes> = (0..10).map(|i| data(90 + i, MIB)).collect();
    let all = upload(&cached, &p, &parts).await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.written_through_bytes, 10 * MIB, "{stats:?}");
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
    assert_eq!(staging_files(tmp.path()), Vec::<String>::new());
    assert_same(&get_all(&cached, &p).await, &all, "served from the cache");
    assert_eq!(gets(&store), 0, "no GET for the uploaded object");
}

/// A multipart upload's staging file stays on disk while its blocks are
/// admitted, so a cache bounded by its volume counts those bytes as its own
/// until the file is removed: the second copy is not read as another writer
/// filling the volume. An upload that fits once in the room over the warm
/// entries, though not twice, evicts none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_upload_on_a_volume_bound_cache_evicts_only_what_it_needs() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let block = 64 * 1024;
    let (total, reserve) = (48 * MIB, 20 * MIB);
    let cache_config = NodeCacheConfig {
        dir: tmp.path().to_path_buf(),
        budget_bytes: 1 << 30,
        volume: Arc::new(AllocatedVolume {
            root: tmp.path().to_path_buf(),
            capacity: total,
        }),
        in_container: false,
    };
    let tuning = Tuning {
        block_bytes: block,
        max_get_bytes: 8 * block,
        // Every admission reads the volume afresh.
        budget_check_interval: Duration::from_millis(1),
        volume_reserve: Some(Reserve {
            permille: 0,
            min_bytes: reserve,
            max_bytes: u64::MAX,
            refill_permille: 0,
        }),
        ..Tuning::default()
    };
    let store = Arc::new(UploadStore::default());
    let warm = Path::from("t/warm.vortex");
    let warm_bytes = data(1, 8 * MIB);
    put(&store.inner, warm.as_ref(), &warm_bytes).await;
    {
        // Closed, so the warm entries are in a sealed slab a reclaim can take.
        let cache = open_retrying(cache_config.clone(), tuning.clone()).await;
        let cached = wrap(&cache, &store);
        // A MiB at a time, so no fill finds the write queue full.
        for i in 0..8 {
            let range = i * MIB..(i + 1) * MIB;
            let got = cached
                .get_range(&warm, range.clone())
                .await
                .expect("warm read");
            assert_same(&got, &slice(&warm_bytes, range), "warm read");
            cache.wait_idle().await;
        }
        cache.close().await.expect("close");
    }
    let cache = open_retrying(cache_config, tuning).await;
    let (warm_blocks, upload_blocks) = (8 * MIB / block, 16 * MIB / block);
    assert_eq!(cache.stats().entries, warm_blocks);
    // The room over the warm entries, from the files on disk: one copy of
    // the upload fits, its staging file and its entries together do not.
    let room = total - allocated_under(tmp.path()) - reserve;
    let entries = upload_blocks * entry_len(block);
    assert!(
        entries < room && entries + 16 * MIB > room,
        "room {room}, entries {entries}"
    );
    let cached = wrap(&cache, &store);
    let p = Path::from("t/upload.vortex");
    let parts: Vec<Bytes> = (0..16).map(|i| data(10 + i, MIB)).collect();
    let all = upload(&cached, &p, &parts).await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.written_through_bytes, 16 * MIB, "{stats:?}");
    assert_eq!(
        (
            stats.dropped_bytes_queue_full,
            stats.dropped_bytes_no_room,
            stats.dropped_bytes_changed
        ),
        (0, 0, 0),
        "{stats:?}"
    );
    assert_eq!(
        stats.evicted_bytes_size, 0,
        "no warm entry evicted: {stats:?}"
    );
    assert_eq!(stats.entries, warm_blocks + upload_blocks, "{stats:?}");
    assert_eq!(staging_files(tmp.path()), Vec::<String>::new());
    let gets_before = gets(&store);
    assert_same(&get_all(&cached, &warm).await, &warm_bytes, "warm, cached");
    assert_same(&get_all(&cached, &p).await, &all, "upload, cached");
    assert_eq!(gets(&store), gets_before, "both served from the cache");
}

/// A put never waits on the cache's disk and is admitted without staging:
/// with every staging file operation stuck, the put returns at once, its
/// payload is released, and its blocks are written and served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_is_admitted_while_the_staging_disk_stalls() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let gate = ThreadGate::new();
    let _open = gate.open_on_drop();
    let cache = testing::open_with(
        config(tmp.path()),
        Tuning {
            staging_hook: stall(
                &gate,
                &[StagingOp::Create, StagingOp::Write, StagingOp::Read],
            ),
            ..Tuning::default()
        },
    )
    .await
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    let p = Path::from("t/put-unstaged.vortex");
    let bytes = data(63, 5 * MIB + 3);
    let dropped = Arc::new(AtomicBool::new(false));
    let started = std::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(10),
        cached.put(
            &p,
            PutPayload::from_bytes(Bytes::from_owner(Tracked {
                bytes: bytes.to_vec(),
                dropped: Arc::clone(&dropped),
            })),
        ),
    )
    .await
    .expect("the put returns")
    .expect("put");
    let took = started.elapsed();
    assert!(took < Duration::from_secs(1), "the put waited {took:?}");
    poll_until(
        Duration::from_secs(5),
        "the put's payload released while the staging disk is stuck",
        || dropped.load(Ordering::SeqCst),
    )
    .await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.written_through_bytes, bytes.len() as u64, "{stats:?}");
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
    assert_same(&get_all(&cached, &p).await, &bytes, "whole object");
    assert_eq!(gets(&store), 0, "served from the cache");
}

/// Payloads of puts whose blocks wait for entry writes are bounded: a put
/// that would take the admission backlog past its limit is not cached and
/// its payload is released at once, while the put already admitting keeps
/// its own; once entry writes resume, that put is cached whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_payloads_beyond_the_backlog_are_not_held() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let block = 64 * 1024;
    let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore {
        gate_puts: AtomicBool::new(true),
        ..FaultStore::new(slabs)
    });
    let gate = ThreadGate::new();
    let _open = gate.open_on_drop();
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            block_bytes: block,
            max_get_bytes: 8 * block,
            stage_backlog_bytes: 8 * MIB,
            staging_hook: stall(&gate, &[StagingOp::Create]),
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    // 96 blocks each: more than the 64 upload permits, so the first put's
    // admission waits on a stuck entry write with its payload.
    let (a, b) = (Path::from("t/held-a.vortex"), Path::from("t/held-b.vortex"));
    let (a_bytes, b_bytes) = (data(64, 6 * MIB), data(65, 6 * MIB));
    let a_dropped = Arc::new(AtomicBool::new(false));
    let b_dropped = Arc::new(AtomicBool::new(false));
    for (p, bytes, dropped) in [(&a, &a_bytes, &a_dropped), (&b, &b_bytes, &b_dropped)] {
        cached
            .put(
                p,
                PutPayload::from_bytes(Bytes::from_owner(Tracked {
                    bytes: bytes.to_vec(),
                    dropped: Arc::clone(dropped),
                })),
            )
            .await
            .expect("put");
    }
    poll_until(
        Duration::from_secs(5),
        "the second put's payload released: the backlog has no room for it",
        || b_dropped.load(Ordering::SeqCst),
    )
    .await;
    assert!(
        !a_dropped.load(Ordering::SeqCst),
        "the first put's payload is still admitting"
    );
    assert_eq!(
        cache.stats().dropped_bytes_queue_full,
        b_bytes.len() as u64,
        "the second put's bytes are counted: {:?}",
        cache.stats()
    );
    gated.open_gate();
    cache.wait_idle().await;
    assert!(a_dropped.load(Ordering::SeqCst), "admitted, then released");
    let stats = cache.stats();
    assert_eq!(
        stats.written_through_bytes,
        a_bytes.len() as u64,
        "{stats:?}"
    );
    assert_eq!(stats.entries, 96, "{stats:?}");
    assert_same(&get_all(&cached, &a).await, &a_bytes, "first put");
    assert_eq!(gets(&store), 0, "the first put is served from the cache");
    assert_same(&get_all(&cached, &b).await, &b_bytes, "second put");
    assert!(gets(&store) > 0, "the second put is read from the store");
}

/// A read of a block far past an upload's admission frontier does not wait
/// on it: the upload claims only a window of 16 blocks ahead of admission,
/// so the read fetches the block itself at once, the upload does not write
/// it again, and the object ends up cached whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_during_upload_admission_does_not_wait() {
    let block = 64 * 1024;
    let blocks = 256;
    for multipart in [false, true] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
        let slowed = Arc::new(FaultStore {
            put_delay: Duration::from_millis(10),
            ..FaultStore::new(slabs)
        });
        let cache = testing::with_block_store(
            config(tmp.path()),
            Tuning {
                block_bytes: block,
                max_get_bytes: 8 * block,
                concurrent_writes: 1,
                ..Tuning::default()
            },
            Arc::clone(&slowed) as Arc<dyn BlockStore>,
        )
        .expect("cache");
        let store = Arc::new(UploadStore::default());
        let cached = wrap(&cache, &store);
        let p = Path::from(format!("t/admitting-{multipart}.vortex"));
        let bytes = data(66, blocks * block);
        if multipart {
            let half = to_usize(blocks * block / 2);
            upload(&cached, &p, &[bytes.slice(..half), bytes.slice(half..)]).await;
        } else {
            cached
                .put(&p, PutPayload::from_bytes(bytes.clone()))
                .await
                .expect("put");
        }
        let far = (blocks - 6) * block;
        let started = std::time::Instant::now();
        let got = cached
            .get_range(&p, far + 5..far + block + 9)
            .await
            .expect("read past the frontier");
        let took = started.elapsed();
        assert_same(&got, &slice(&bytes, far + 5..far + block + 9), "far range");
        let stats = cache.stats();
        assert!(
            stats.written_through_bytes < bytes.len() as u64 - 6 * block,
            "multipart {multipart}: the read ran during admission: {stats:?}"
        );
        assert_eq!(
            stats.shared_wait_timeouts, 0,
            "multipart {multipart}: {stats:?}"
        );
        assert!(
            took < Duration::from_millis(500),
            "multipart {multipart}: the read waited {took:?}"
        );
        let mut most_pending = 0;
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while cache.stats().written_through_bytes + 2 * block < bytes.len() as u64 {
            assert!(
                std::time::Instant::now() < deadline,
                "multipart {multipart}: admission did not finish: {:?}",
                cache.stats()
            );
            most_pending = most_pending.max(testing::pending_claims(&cache));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(
            most_pending <= 16,
            "multipart {multipart}: {most_pending} blocks claimed ahead of admission"
        );
        cache.wait_idle().await;
        let stats = cache.stats();
        assert_eq!(stats.entries, blocks, "multipart {multipart}: {stats:?}");
        assert_eq!(
            stats.fill_bytes,
            bytes.len() as u64,
            "multipart {multipart}: no block written twice: {stats:?}"
        );
        let read_gets = gets(&store);
        assert_same(&get_all(&cached, &p).await, &bytes, "whole object");
        assert_eq!(
            gets(&store),
            read_gets,
            "multipart {multipart}: served from the cache"
        );
    }
}

/// A reconcile whose keep set lacks a path being uploaded (not committed
/// yet) does not drop the upload's caching, whether it runs while the parts
/// upload or while the completed upload's blocks are being written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconcile_during_an_upload_keeps_its_blocks() {
    for during_admission in [false, true] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
        let gated = Arc::new(FaultStore::new(slabs));
        let cache = testing::with_block_store(
            config(tmp.path()),
            Tuning::default(),
            Arc::clone(&gated) as Arc<dyn BlockStore>,
        )
        .expect("cache");
        let store = Arc::new(UploadStore::default());
        let cached = wrap(&cache, &store);
        let p = Path::from("t/uncommitted.vortex");
        let parts = [data(67, 3 * MIB + 1), data(68, 2 * MIB)];
        let all: Bytes = parts.concat().into();
        let mut upload = cached.put_multipart(&p).await.expect("multipart");
        for part in &parts {
            upload
                .put_part(PutPayload::from_bytes(part.clone()))
                .await
                .expect("part");
        }
        if during_admission {
            gated.gate_puts.store(true, Ordering::SeqCst);
            let started = gated.put_started.notified();
            upload.complete().await.expect("complete");
            tokio::time::timeout(Duration::from_secs(5), started)
                .await
                .expect("an entry write of the upload reached the store");
        }
        let evicted = tokio::time::timeout(
            Duration::from_secs(5),
            cache.evict_unreferenced(NS, &Path::from("t"), |_| false),
        )
        .await
        .expect("the reconcile does not wait on the upload's entry writes");
        assert_eq!(evicted, 0, "admission {during_admission}");
        if during_admission {
            gated.open_gate();
        } else {
            upload.complete().await.expect("complete");
        }
        cache.wait_idle().await;
        let stats = cache.stats();
        // 5 MiB + 1 byte: 6 blocks.
        assert_eq!(
            (
                stats.entries,
                stats.written_through_bytes,
                stats.dropped_bytes_total()
            ),
            (6, all.len() as u64, 0),
            "admission {during_admission}: {stats:?}"
        );
        assert_same(&get_all(&cached, &p).await, &all, "whole object");
        assert_eq!(
            gets(&store),
            0,
            "admission {during_admission}: served from the cache"
        );
    }
}

/// Two uploads of 90 MiB at once are both cached whole: one upload's staging
/// waits for the other's write permits instead of giving up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_large_uploads_are_both_cached() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let (a, b) = (
        Path::from("t/concurrent-a.vortex"),
        Path::from("t/concurrent-b.vortex"),
    );
    let a_parts = [
        data(70, 30 * MIB + 7),
        data(71, 30 * MIB),
        data(72, 30 * MIB - 3),
    ];
    let b_parts = [
        data(73, 30 * MIB - 5),
        data(74, 30 * MIB),
        data(75, 30 * MIB + 9),
    ];
    // Every part of both uploads is started before any is awaited, so the
    // second upload's staging starts while the first's still holds permits.
    let mut a_upload = cached.put_multipart(&a).await.expect("multipart a");
    let mut b_upload = cached.put_multipart(&b).await.expect("multipart b");
    let mut parts = Vec::new();
    for (pa, pb) in a_parts.iter().zip(&b_parts) {
        parts.push(a_upload.put_part(PutPayload::from_bytes(pa.clone())));
        parts.push(b_upload.put_part(PutPayload::from_bytes(pb.clone())));
    }
    for part in futures::future::join_all(parts).await {
        part.expect("part");
    }
    let (done_a, done_b) = futures::join!(a_upload.complete(), b_upload.complete());
    done_a.expect("complete a");
    done_b.expect("complete b");
    let a_all: Bytes = a_parts.concat().into();
    let b_all: Bytes = b_parts.concat().into();
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
    assert_eq!(
        stats.written_through_bytes,
        (a_all.len() + b_all.len()) as u64,
        "{stats:?}"
    );
    // 90 MiB + 4 bytes and 90 MiB + 4 bytes: 91 blocks each.
    assert_eq!(stats.entries, 91 + 91, "{stats:?}");
    for (p, want) in [(&a, &a_all), (&b, &b_all)] {
        assert_same(&get_all(&cached, p).await, want, "whole object");
    }
    assert_eq!(gets(&store), 0, "served from the cache");
}

/// A put's payload is released once its bytes are staged, while its blocks
/// still wait for entry writes, and the put is still admitted whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_payload_is_released_before_its_blocks_are_written() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore {
        gate_puts: AtomicBool::new(true),
        ..FaultStore::new(slabs)
    });
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning::default(),
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    let p = Path::from("t/put-released.vortex");
    let bytes = data(62, 5 * MIB + 3);
    let dropped = Arc::new(AtomicBool::new(false));
    cached
        .put(
            &p,
            PutPayload::from_bytes(Bytes::from_owner(Tracked {
                bytes: bytes.to_vec(),
                dropped: Arc::clone(&dropped),
            })),
        )
        .await
        .expect("put");
    poll_until(
        Duration::from_secs(5),
        "the put's payload released while every entry write is stuck",
        || dropped.load(Ordering::SeqCst),
    )
    .await;
    assert_eq!(
        cache.stats().written_through_bytes,
        0,
        "{:?}",
        cache.stats()
    );
    gated.open_gate();
    cache.wait_idle().await;
    assert_eq!(
        cache.stats().written_through_bytes,
        bytes.len() as u64,
        "{:?}",
        cache.stats()
    );
    assert_same(&get_all(&cached, &p).await, &bytes, "whole object");
    assert_eq!(gets(&store), 0, "served from the cache");
}

/// Parts that resolve in another order than they were started are admitted
/// at their own offsets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parts_resolved_out_of_order_are_admitted_in_order() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/out-of-order.vortex");
    let parts = [
        data(43, 3 * MIB + 5),
        data(44, 2 * MIB - 1),
        data(45, 4 * MIB),
    ];
    let mut upload = cached.put_multipart(&p).await.expect("multipart");
    let futures: Vec<_> = parts
        .iter()
        .map(|part| upload.put_part(PutPayload::from_bytes(part.clone())))
        .collect();
    for f in futures.into_iter().rev() {
        f.await.expect("part");
    }
    upload.complete().await.expect("complete");
    cache.wait_idle().await;
    let all: Bytes = parts.concat().into();
    assert_eq!(cache.stats().written_through_bytes, all.len() as u64);
    assert_same(&get_all(&cached, &p).await, &all, "whole object");
    assert_eq!(gets(&store), 0, "served from the cache");
}

/// A failed `complete()` or a dropped upload admits nothing and leaves no
/// staged bytes behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_complete_or_dropped_upload_admits_nothing() {
    for drop_it in [false, true] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(UploadStore::default());
        *store.fail_complete.lock() = !drop_it;
        let cache = open(tmp.path()).await;
        let cached = wrap(&cache, &store);
        let p = Path::from("t/never.vortex");
        let mut upload = cached.put_multipart(&p).await.expect("multipart");
        for seed in [46, 47] {
            upload
                .put_part(PutPayload::from_bytes(data(seed, 3 * MIB)))
                .await
                .expect("part");
        }
        if drop_it {
            drop(upload);
        } else {
            upload.complete().await.expect_err("complete fails");
        }
        cache.wait_idle().await;
        let stats = cache.stats();
        assert_eq!(
            (stats.written_through_bytes, stats.entries),
            (0, 0),
            "dropped: {drop_it}: {stats:?}"
        );
        poll_until(
            Duration::from_secs(5),
            &format!("staging removed, dropped: {drop_it}"),
            || staging_files(tmp.path()).is_empty(),
        )
        .await;
    }
}

/// Staged bytes left by a crash are removed when the cache opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn staging_left_by_a_crash_is_removed_at_open() {
    let tmp = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(tmp.path().join("staging")).expect("mkdir");
    std::fs::write(tmp.path().join("staging").join("7.part"), b"left over").expect("write");
    let _cache = open(tmp.path()).await;
    assert_eq!(staging_files(tmp.path()), Vec::<String>::new());
}

/// An upload's block queued behind a full fill queue is among the next entry
/// writes, not behind every queued fill: read fills do not starve uploads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_is_written_while_a_long_read_fills_the_queue() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore {
        put_delay: Duration::from_millis(20),
        gate_puts: AtomicBool::new(true),
        ..FaultStore::new(slabs)
    });
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            block_bytes: MIB,
            max_get_bytes: MIB,
            gets_in_flight: 4,
            write_queue: 4,
            concurrent_writes: 1,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let big = Path::from("t/big.vortex");
    put(&store.inner, big.as_ref(), &data(48, 64 * MIB)).await;
    let cached = wrap(&cache, &store);
    // With entry writes stuck, the read leaves one fill writing and the
    // queue's four waiting; the rest are dropped.
    assert_eq!(get_all(&cached, &big).await.len(), to_usize(64 * MIB));
    assert_eq!(
        gated.puts_started.load(Ordering::SeqCst),
        1,
        "{:?}",
        cache.stats()
    );
    let small = Path::from("t/small.vortex");
    cached
        .put(&small, PutPayload::from_bytes(data(49, MIB)))
        .await
        .expect("put");
    gated.open_gate();
    poll_until(
        Duration::from_secs(10),
        "the upload's block written",
        || cache.stats().written_through_bytes == MIB,
    )
    .await;
    // The stuck fill, at most one queued fill, the upload's block, and the
    // write that starts while this polls.
    let writes = gated.puts_started.load(Ordering::SeqCst);
    assert!(
        writes <= 4,
        "the upload's block waited behind the queued fills: {writes} writes started, {:?}",
        cache.stats()
    );
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 6, "{:?}", cache.stats());
}
