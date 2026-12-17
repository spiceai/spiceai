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
    self, BlockStore, Reserve, SlabStore, Tuning, UploadCutStage, entry_len,
};
use object_store_cache::{Cacheable, NodeCache, NodeCacheConfig};
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::support::{
    AllocatedVolume, FaultStore, MIB, TestStore, allocated_under, assert_same, blocks_dir, config,
    data, is_not_found, names_in, open_retrying, poll_until, put, slab_dir, slab_files, slice,
    to_usize,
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

struct QueuedUploadTest {
    cache: Arc<NodeCache>,
    disk: Arc<FaultStore>,
    store: Arc<UploadStore>,
    cached: Arc<dyn ObjectStore>,
    _dir: tempfile::TempDir,
}

impl QueuedUploadTest {
    async fn new(tuning: Tuning) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let slabs = SlabStore::open(&blocks_dir(dir.path()), 64 * MIB)
            .await
            .expect("slabs");
        let disk = Arc::new(FaultStore::new(slabs));
        let cache = testing::with_block_store(
            config(dir.path()),
            tuning,
            Arc::clone(&disk) as Arc<dyn BlockStore>,
        )
        .expect("cache");
        let store = Arc::new(UploadStore::default());
        let cached = wrap(&cache, &store);
        Self {
            cache,
            disk,
            store,
            cached,
            _dir: dir,
        }
    }

    async fn put(&self, p: &Path, bytes: &Bytes) -> PutResult {
        self.cached
            .put(p, PutPayload::from_bytes(bytes.clone()))
            .await
            .expect("put")
    }

    async fn read(&self, p: &Path, expected: &Bytes, put: &PutResult) {
        let got = self.cached.get(p).await.expect("get");
        assert_eq!(
            (&got.meta.e_tag, &got.meta.version),
            (&put.e_tag, &put.version)
        );
        assert_eq!(got.meta.size, expected.len() as u64);
        assert_same(&got.bytes().await.expect("bytes"), expected, "object");
    }

    fn requests(&self) -> (u64, u64) {
        (heads(&self.store), gets(&self.store))
    }

    async fn settle(&self) {
        self.disk.open_gate();
        self.cache.wait_idle().await;
        assert_eq!(testing::pending_claims(&self.cache), 0);
        assert_eq!(testing::inflight_claims(&self.cache), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_single_block_serves_through_store_failure() {
    let t = QueuedUploadTest::new(Tuning::default()).await;
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    t.store.inner.versioned.store(true, Ordering::SeqCst);
    let p = Path::from("t/QueuedSingle.vortex");
    let bytes = data(201, 273_117);
    let put = t.put(&p, &bytes).await;
    assert_eq!(put.version, put.e_tag.as_ref().map(|tag| format!("v{tag}")));
    assert!(put.version.is_some(), "the store returned a version");
    t.disk.wait_for_gated_puts(1).await;
    t.store.inner.fail.store(true, Ordering::SeqCst);
    t.read(&p, &bytes, &put).await;
    assert_eq!(t.requests(), (0, 0));
    let stats = t.cache.stats();
    assert_eq!(
        (stats.entries, stats.warm_read_bytes, stats.cold_read_bytes),
        (0, 273_117, 0)
    );
    t.settle().await;
}

/// Bytes read from a committed upload's queued copy, before they reach the
/// disk, are warm for a whole-object read and for a range read, with no store
/// request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_reads_count_as_warm() {
    let t = QueuedUploadTest::new(Tuning::default()).await;
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let p = Path::from("t/QueuedWarm.vortex");
    let bytes = data(212, 2 * MIB + 100);
    let put = t.put(&p, &bytes).await;
    t.disk.wait_for_gated_puts(1).await;
    let before = t.cache.stats();
    t.read(&p, &bytes, &put).await;
    let range = MIB + 10..MIB + 5010;
    let got = t.cached.get_range(&p, range.clone()).await.expect("range");
    assert_same(&got, &slice(&bytes, range), "range");
    assert_eq!(t.requests(), (0, 0));
    let after = t.cache.stats();
    assert_eq!(
        (
            after.warm_read_bytes - before.warm_read_bytes,
            after.cold_read_bytes - before.cold_read_bytes
        ),
        (2 * MIB + 100 + 5000, 0)
    );
    t.settle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_three_blocks_need_no_read_fill() {
    let t = QueuedUploadTest::new(Tuning {
        concurrent_writes: 1,
        ..Tuning::default()
    })
    .await;
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let p = Path::from("t/QueuedThree.vortex");
    let bytes = data(202, 2 * MIB + 100);
    let put = t.put(&p, &bytes).await;
    t.disk.wait_for_gated_puts(1).await;
    t.read(&p, &bytes, &put).await;
    assert_eq!(t.requests(), (0, 0));
    t.settle().await;
    let stats = t.cache.stats();
    assert_eq!(
        (
            stats.written_through_bytes,
            stats.read_fill_bytes,
            stats.entries
        ),
        (2 * MIB + 100, 0, 3)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_multipart_tail_and_disk_blocks_share_a_read() {
    let t = QueuedUploadTest::new(Tuning::default()).await;
    let p = Path::from("t/QueuedTail.vortex");
    let bytes = data(203, 2 * MIB + 47);
    let mut upload = upload_parts(&t.cached, &p, std::slice::from_ref(&bytes)).await;
    t.cache.wait_idle().await;
    assert_eq!(t.cache.stats().entries, 2);
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let put = upload.complete().await.expect("complete");
    t.disk.wait_for_gated_puts(1).await;
    t.read(&p, &bytes, &put).await;
    assert_eq!(t.requests(), (0, 0));
    assert_eq!(t.cache.stats().warm_read_bytes, 2 * MIB + 47);
    t.settle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_delete_fences_a_stalled_disk_write() {
    let t = QueuedUploadTest::new(Tuning::default()).await;
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let p = Path::from("t/QueuedDelete.vortex");
    let bytes = data(204, 314);
    let put = t.put(&p, &bytes).await;
    t.disk.wait_for_gated_puts(1).await;
    t.read(&p, &bytes, &put).await;
    assert_eq!(t.requests(), (0, 0));
    let before = testing::path_generation(&t.cache, NS, p.as_ref());
    let cached = Arc::clone(&t.cached);
    let path = p.clone();
    let deleted = tokio::spawn(async move { cached.delete(&path).await });
    poll_until(Duration::from_secs(5), "delete fenced the path", || {
        testing::path_generation(&t.cache, NS, p.as_ref()) > before
    })
    .await;
    assert_eq!(testing::inflight_claims(&t.cache), 1);
    // The first GET probes for the size. The held path then sends the whole
    // request to the store, which still holds the object during eviction.
    t.read(&p, &bytes, &put).await;
    assert_eq!(t.requests(), (0, 2));
    t.settle().await;
    deleted.await.expect("delete task").expect("delete");
    let e = t.cached.get(&p).await.expect_err("object was deleted");
    assert!(is_not_found(&e), "{e:?}");
    assert_eq!(t.requests(), (0, 4));
    assert_eq!(t.cache.stats().entries, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_overwrite_serves_only_the_new_version() {
    let t = QueuedUploadTest::new(Tuning::default()).await;
    let p = Path::from("t/QueuedReplace.vortex");
    let original = data(205, 27);
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let old = t.put(&p, &original).await;
    t.disk.wait_for_gated_puts(1).await;
    t.read(&p, &original, &old).await;
    assert_eq!(t.requests(), (0, 0));
    let bytes = data(206, 49);
    let before = testing::path_generation(&t.cache, NS, p.as_ref());
    let new_bytes = bytes.clone();
    let cached = Arc::clone(&t.cached);
    let path = p.clone();
    let overwrite = tokio::spawn(async move { cached.put(&path, new_bytes.into()).await });
    poll_until(Duration::from_secs(5), "overwrite fenced the path", || {
        testing::path_generation(&t.cache, NS, p.as_ref()) > before
    })
    .await;
    t.disk.open_gate();
    let new = overwrite.await.expect("overwrite task").expect("overwrite");
    assert_ne!(new.e_tag, old.e_tag);
    t.read(&p, &bytes, &new).await;
    assert_eq!(t.requests(), (0, 0));
    t.settle().await;
    assert_eq!(t.cache.stats().entries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_failure_leaves_no_offer() {
    for multipart in [false, true] {
        let t = QueuedUploadTest::new(Tuning::default()).await;
        let p = Path::from("t/QueuedFailure.vortex");
        let original = data(207, 47);
        t.disk.gate_puts.store(true, Ordering::SeqCst);
        let old = t.put(&p, &original).await;
        t.disk.wait_for_gated_puts(1).await;
        t.read(&p, &original, &old).await;
        assert_eq!(t.requests(), (0, 0));
        t.settle().await;
        let bytes = data(208, MIB + 34);
        if multipart {
            *t.store.fail_complete.lock() = true;
            let mut upload = upload_parts(&t.cached, &p, &[bytes]).await;
            assert!(matches!(
                upload.complete().await,
                Err(object_store::Error::Generic {
                    store: "UploadStore",
                    ..
                })
            ));
        } else {
            let err = t
                .cached
                .put_opts(
                    &p,
                    bytes.into(),
                    PutOptions {
                        mode: PutMode::Create,
                        ..PutOptions::default()
                    },
                )
                .await
                .expect_err("refused put");
            assert!(matches!(err, object_store::Error::AlreadyExists { .. }));
        }
        t.cache.wait_idle().await;
        assert_eq!(t.cache.stats().entries, 0);
        assert_eq!(testing::inflight_claims(&t.cache), 0);
        // Close removes read admission so this check cannot fill the entry.
        t.cache.close().await.expect("close");
        t.read(&p, &original, &old).await;
        assert_eq!(t.requests(), (0, 1));
        t.cache.wait_idle().await;
        assert_eq!(t.cache.stats().entries, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_old_and_new_versions_are_listed_together() {
    let t = QueuedUploadTest::new(Tuning {
        concurrent_writes: 1,
        ..Tuning::default()
    })
    .await;
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    t.put(&Path::from("t/Blocker.vortex"), &data(221, 10)).await;
    t.disk.wait_for_gated_puts(1).await;

    let p = Path::from("t/TwoGenerations.vortex");
    let pause = testing::pause_upload_cut(&t.cache, 1, UploadCutStage::BeforeCopy);
    let old = t.put(&p, &data(222, MIB + 10)).await;
    tokio::time::timeout(Duration::from_secs(5), pause.reached())
        .await
        .expect("old first block queued");
    assert_eq!(testing::block_claims(&t.cache, NS, &p, 0), 1);
    pause.resume();

    let bytes = data(223, 50);
    let new = t.put(&p, &bytes).await;
    assert_ne!(new.e_tag, old.e_tag);
    t.read(&p, &bytes, &new).await;
    assert_eq!(t.requests(), (0, 0));
    assert_eq!(testing::block_claims(&t.cache, NS, &p, 0), 2);
    t.settle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_failed_complete_does_not_offer_its_queued_block() {
    let t = QueuedUploadTest::new(Tuning {
        concurrent_writes: 1,
        ..Tuning::default()
    })
    .await;
    let p = Path::from("t/QueuedFailedComplete.vortex");
    let original = data(224, 48);
    let old = t.put(&p, &original).await;
    t.cache.wait_idle().await;
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    t.put(&Path::from("t/FailureBlocker.vortex"), &data(225, 11))
        .await;
    t.disk.wait_for_gated_puts(1).await;

    *t.store.fail_complete.lock() = true;
    let pause = testing::pause_upload_cut(&t.cache, 1, UploadCutStage::BeforeCopy);
    let bytes = data(228, MIB + 10);
    let mut upload = upload_parts(&t.cached, &p, &[bytes]).await;
    tokio::time::timeout(Duration::from_secs(5), pause.reached())
        .await
        .expect("failed upload's first block queued");
    let result = upload.complete().await;
    assert!(matches!(
        result,
        Err(object_store::Error::Generic {
            store: "UploadStore",
            ..
        })
    ));
    assert_eq!(testing::block_claims(&t.cache, NS, &p, 0), 0);
    assert_eq!(testing::block_claims(&t.cache, NS, &p, 1), 0);
    assert_eq!(t.disk.puts_started.load(Ordering::SeqCst), 2);
    t.read(&p, &original, &old).await;
    assert_eq!(t.requests(), (0, 1));
    pause.resume();
    t.settle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_invalidated_feeder_does_not_offer_later_cuts() {
    let t = QueuedUploadTest::new(Tuning {
        concurrent_writes: 1,
        ..Tuning::default()
    })
    .await;
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    t.put(&Path::from("t/DeleteBlocker.vortex"), &data(229, 12))
        .await;
    t.disk.wait_for_gated_puts(1).await;

    let p = Path::from("t/InvalidatedFeeder.vortex");
    let before = testing::pause_upload_cut(&t.cache, 0, UploadCutStage::BeforeCopy);
    t.put(&p, &data(230, MIB + 10)).await;
    tokio::time::timeout(Duration::from_secs(5), before.reached())
        .await
        .expect("first cut paused");
    assert_eq!(testing::pending_claims(&t.cache), 2);
    t.cached.delete(&p).await.expect("delete");
    assert_eq!(testing::pending_claims(&t.cache), 0);

    let after = testing::pause_upload_cut(&t.cache, 1, UploadCutStage::BeforeCopy);
    before.resume();
    tokio::time::timeout(Duration::from_secs(5), after.reached())
        .await
        .expect("first cut queued");
    assert_eq!(testing::block_claims(&t.cache, NS, &p, 0), 0);
    after.resume();
    t.settle().await;
    assert_eq!(t.cache.stats().entries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_backlog_gap_fetches_only_missing_blocks() {
    let t = QueuedUploadTest::new(Tuning {
        write_through_backlog_bytes: 2 * MIB,
        ..Tuning::default()
    })
    .await;
    let p = Path::from("t/QueuedGap.vortex");
    let parts = [data(209, MIB), data(210, 3 * MIB), data(211, MIB)];
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let pause = testing::pause_upload_cut(&t.cache, 4, UploadCutStage::BeforeCopy);
    let mut upload = upload_parts(&t.cached, &p, &parts).await;
    t.disk.wait_for_gated_puts(1).await;
    tokio::time::timeout(Duration::from_secs(5), pause.reached())
        .await
        .expect("pause after the gap");
    let put = upload.complete().await.expect("complete");
    assert_eq!(testing::pending_claims(&t.cache), 0);
    pause.resume();
    t.disk.wait_for_gated_puts(2).await;
    for (offset, bytes) in [(0, &parts[0]), (4 * MIB, &parts[2]), (MIB, &parts[1])] {
        let got = t
            .cached
            .get_opts(
                &p,
                GetOptions {
                    range: Some((offset..offset + bytes.len() as u64).into()),
                    ..GetOptions::default()
                },
            )
            .await
            .expect("range");
        assert_eq!(got.meta.e_tag, put.e_tag);
        assert_same(&got.bytes().await.expect("bytes"), bytes, "range");
        assert_eq!(t.requests(), (0, u64::from(offset == MIB)));
    }
    assert_eq!(t.cache.stats().dropped_bytes_queue_full, 3 * MIB);
    t.settle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_far_read_does_not_wait_for_the_feeder() {
    let block = 64 * 1024;
    let t = QueuedUploadTest::new(Tuning {
        block_bytes: block,
        max_get_bytes: 8 * block,
        concurrent_writes: 1,
        ..Tuning::default()
    })
    .await;
    let p = Path::from("t/QueuedFar.vortex");
    let bytes = data(226, 96 * block);
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let pause = testing::pause_upload_cut(&t.cache, 5, UploadCutStage::AfterCopy);
    let put = t.put(&p, &bytes).await;
    tokio::time::timeout(Duration::from_secs(5), pause.reached())
        .await
        .expect("pause after copying block 5");
    t.disk.wait_for_gated_puts(1).await;
    for (index, requests) in [(0, (0, 0)), (90, (0, 1))] {
        let range = index * block..(index + 1) * block;
        // The feeder is paused, so a read that waited on its claim would take
        // the whole shared wait (1 s).
        let got = tokio::time::timeout(
            Duration::from_millis(500),
            t.cached.get_opts(
                &p,
                GetOptions {
                    range: Some(range.clone().into()),
                    ..GetOptions::default()
                },
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("block {index} did not return within 500 ms"))
        .expect("get block");
        assert_eq!(got.meta.e_tag, put.e_tag);
        assert_same(
            &got.bytes().await.expect("bytes"),
            &slice(&bytes, range),
            "block",
        );
        assert_eq!(t.requests(), requests);
        assert_eq!(t.cache.stats().shared_wait_timeouts, 0);
    }
    pause.resume();
    t.settle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_full_lane_keeps_ready_claims_and_releases_uncut_claims() {
    let block = 64 * 1024;
    let t = QueuedUploadTest::new(Tuning {
        block_bytes: block,
        max_get_bytes: 8 * block,
        concurrent_writes: 1,
        ..Tuning::default()
    })
    .await;
    let p = Path::from("t/QueuedFull.vortex");
    let bytes = data(212, 96 * block);
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let first = testing::pause_upload_cut(&t.cache, 0, UploadCutStage::BeforeCopy);
    let put = t.put(&p, &bytes).await;
    tokio::time::timeout(Duration::from_secs(5), first.reached())
        .await
        .expect("pause before copying the first block");
    assert_eq!(testing::pending_claims(&t.cache), 65);
    // Occupy lane slots after the first upload has claimed its window, so
    // that upload has uncut claims left when it reaches the full lane.
    let competitor = Path::from("t/CompetingFeeder.vortex");
    t.put(&competitor, &data(233, 3 * block)).await;
    t.disk.wait_for_gated_puts(1).await;
    poll_until(Duration::from_secs(5), "competing blocks queued", || {
        testing::ready_claim(&t.cache, NS, &competitor, 2)
    })
    .await;
    first.resume();
    poll_until(
        Duration::from_secs(5),
        "lane full, pending claims released",
        || testing::upload_lane_full(&t.cache) && testing::pending_claims(&t.cache) == 0,
    )
    .await;
    for (index, wanted) in [(0, 0), (90, 1)] {
        let range = index * block..(index + 1) * block;
        let got = tokio::time::timeout(
            Duration::from_millis(500),
            t.cached.get_opts(
                &p,
                GetOptions {
                    range: Some(range.clone().into()),
                    ..GetOptions::default()
                },
            ),
        )
        .await
        .expect("read without waiting for disk")
        .expect("get");
        assert_eq!(got.meta.e_tag, put.e_tag);
        assert_same(
            &got.bytes().await.expect("bytes"),
            &slice(&bytes, range),
            "block",
        );
        assert_eq!(t.requests(), (0, wanted));
    }
    assert_eq!(t.cache.stats().shared_wait_timeouts, 0);
    let pause = testing::pause_upload_cut(&t.cache, 0, UploadCutStage::BeforeCopy);
    t.put(&Path::from("t/SecondFeeder.vortex"), &data(231, 12))
        .await;
    tokio::time::timeout(Duration::from_secs(5), pause.reached())
        .await
        .expect("second feeder paused with the lane full");
    assert_eq!(testing::pending_claims(&t.cache), 0);
    let later = testing::pause_upload_cut(&t.cache, 66, UploadCutStage::BeforeCopy);
    pause.resume();
    t.disk.open_gate();
    tokio::time::timeout(Duration::from_secs(5), later.reached())
        .await
        .expect("cut after advancing the lane");
    // Gate the writer again before cutting a block past the give-up frontier.
    let count = t.disk.gated_puts.load(Ordering::SeqCst);
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    later.resume();
    t.disk.wait_for_gated_puts(count + 1).await;
    poll_until(Duration::from_secs(5), "later block offered", || {
        testing::ready_claim(&t.cache, NS, &p, 66)
    })
    .await;
    let range = 66 * block..67 * block;
    assert_same(
        &t.cached
            .get_range(&p, range.clone())
            .await
            .expect("later block"),
        &slice(&bytes, range),
        "later block",
    );
    assert_eq!(t.requests(), (0, 1));
    t.settle().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_close_releases_claims() {
    let t = QueuedUploadTest::new(Tuning {
        concurrent_writes: 1,
        ..Tuning::default()
    })
    .await;
    let p = Path::from("t/QueuedClose.vortex");
    let bytes = data(213, 2 * MIB);
    t.disk.gate_puts.store(true, Ordering::SeqCst);
    let put = t.put(&p, &bytes).await;
    t.disk.wait_for_gated_puts(1).await;
    t.read(&p, &bytes, &put).await;
    assert_eq!(t.requests(), (0, 0));
    let cache = Arc::clone(&t.cache);
    let mut close = std::pin::pin!(cache.close());
    assert!(futures::poll!(&mut close).is_pending());
    t.disk.open_gate();
    close.await.expect("close");
    assert_eq!(testing::pending_claims(&t.cache), 0);
    assert_eq!(testing::inflight_claims(&t.cache), 0);
    t.read(&p, &bytes, &put).await;
    assert_eq!(t.requests(), (0, 1));
    assert_eq!(t.cache.stats().entries, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_stress_put_then_read() {
    let t = QueuedUploadTest::new(Tuning::default()).await;
    let p = Path::from("t/QueuedStress.vortex");
    let mut failures = 0;
    for round in 0..500 {
        t.disk.gate_puts.store(true, Ordering::SeqCst);
        let bytes = data(235 + round, 213);
        let put = t.put(&p, &bytes).await;
        let before = t.requests();
        t.read(&p, &bytes, &put).await;
        failures += u64::from(t.requests() != before);
        t.disk.wait_for_gated_puts(round + 1).await;
        t.settle().await;
    }
    eprintln!(
        "put-then-read failures per 500 rounds: {failures}, (HEADs, GETs): {:?}",
        t.requests()
    );
    assert_eq!(failures, 0);
    assert_eq!(t.requests(), (0, 0));
    assert_eq!(t.cache.stats().written_through_bytes, 500 * 213);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_pending_tail_resolves_on_both_sides_of_the_copy() {
    for stage in [UploadCutStage::BeforeCopy, UploadCutStage::AfterCopy] {
        let t = QueuedUploadTest::new(Tuning::default()).await;
        let p = Path::from("t/PendingTail.vortex");
        let bytes = data(215, 121);
        t.disk.gate_puts.store(true, Ordering::SeqCst);
        let pause = testing::pause_upload_cut(&t.cache, 0, stage);
        let mut upload = upload_parts(&t.cached, &p, std::slice::from_ref(&bytes)).await;
        tokio::time::timeout(Duration::from_secs(5), pause.reached())
            .await
            .expect("pause feeder");
        let put = upload.complete().await.expect("complete");
        assert_eq!(testing::pending_claims(&t.cache), 1);
        let mut read = std::pin::pin!(t.read(&p, &bytes, &put));
        assert!(futures::poll!(&mut read).is_pending());
        assert_eq!(t.requests(), (0, 0));
        pause.resume();
        read.await;
        t.disk.wait_for_gated_puts(1).await;
        assert_eq!(t.requests(), (0, 0));
        assert_eq!(t.cache.stats().shared_wait_timeouts, 0);
        t.settle().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_pending_cut_releases_on_delete_and_close() {
    for delete in [true, false] {
        let t = QueuedUploadTest::new(Tuning::default()).await;
        let p = Path::from("t/PendingChange.vortex");
        let bytes = data(216, 256);
        let pause = testing::pause_upload_cut(&t.cache, 0, UploadCutStage::BeforeCopy);
        let put = t.put(&p, &bytes).await;
        tokio::time::timeout(Duration::from_secs(5), pause.reached())
            .await
            .expect("pause feeder");
        assert_eq!(testing::pending_claims(&t.cache), 1);
        if delete {
            t.cached.delete(&p).await.expect("delete");
            assert_eq!(testing::pending_claims(&t.cache), 0);
            let e = t.cached.get(&p).await.expect_err("deleted");
            assert!(is_not_found(&e), "{e:?}");
            assert_eq!(t.requests(), (0, 2));
            pause.resume();
        } else {
            tokio::time::timeout(Duration::from_secs(5), t.cache.close())
                .await
                .expect("close with paused feeder")
                .expect("close");
            assert_eq!(testing::pending_claims(&t.cache), 0);
            t.read(&p, &bytes, &put).await;
            assert_eq!(t.requests(), (0, 1));
        }
        t.settle().await;
        assert_eq!(t.cache.stats().entries, 0);
        assert_eq!(t.cache.stats().shared_wait_timeouts, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_upload_pending_cut_falls_back_at_shared_deadline() {
    let t = QueuedUploadTest::new(Tuning::default()).await;
    let p = Path::from("t/PendingDeadline.vortex");
    let bytes = data(217, 512);
    let pause = testing::pause_upload_cut(&t.cache, 0, UploadCutStage::BeforeCopy);
    let put = t.put(&p, &bytes).await;
    tokio::time::timeout(Duration::from_secs(5), pause.reached())
        .await
        .expect("pause feeder");
    assert_eq!(testing::pending_claims(&t.cache), 1);
    let read = t.cached.get_opts(
        &p,
        GetOptions {
            range: Some((0..bytes.len() as u64).into()),
            ..GetOptions::default()
        },
    );
    let got = tokio::time::timeout(Duration::from_secs(2), read)
        .await
        .expect("shared deadline")
        .expect("get");
    assert_eq!(
        (&got.meta.e_tag, &got.meta.version),
        (&put.e_tag, &put.version)
    );
    assert_same(
        &got.bytes().await.expect("bytes"),
        &bytes,
        "timed-out block",
    );
    assert_eq!(t.requests(), (0, 1));
    assert_eq!(t.cache.stats().shared_wait_timeouts, 1);
    assert_eq!(t.cache.stats().entries, 0);
    pause.resume();
    t.settle().await;
    assert_eq!(t.cache.stats().written_through_bytes, 512);
}

/// A put is served whole and in ranges correctly while its entry writes may
/// still be queued, and from the cache without a GET once they landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_is_served_while_its_writes_queue_and_after() {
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

    // Right after the put, while entry writes may be queued: served correctly
    // from the cache or the store. Counts are asserted only below.
    let read_all = |round: &'static str| {
        let cached = Arc::clone(&cached);
        let (p, bytes) = (p.clone(), bytes.clone());
        async move {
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
        }
    };
    read_all("right after the put").await;
    cache.wait_idle().await;
    let (before, gets_before) = (cache.stats(), gets(&store));
    read_all("after the entry writes").await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(stats.fill_bytes, before.fill_bytes, "reads wrote entries");
    assert_eq!(gets(&store), gets_before, "GETs once the blocks landed");
    // Writes that overlap a read's fill of the same block may both land, so
    // the totals are not asserted here; the next test asserts them exactly.
    assert_eq!(stats.entries, 3, "{stats:?}");
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
}

/// With the put's writes landed before the first read, every block is the
/// upload's and the counts are exact.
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
    cache.wait_idle().await;

    assert_same(&get_all(&cached, &p).await, &bytes, "whole object");
    for r in [0..1, MIB - 31..MIB + 79, 2 * MIB..2 * MIB + 117] {
        let got = cached.get_range(&p, r.clone()).await.expect("range");
        assert_same(&got, &slice(&bytes, r), "range");
    }
    let got = cached
        .get_ranges(&p, &[3..9, MIB + 1..2 * MIB + 2])
        .await
        .expect("ranges");
    assert_same(&got[0], &slice(&bytes, 3..9), "ranges");
    assert_same(&got[1], &slice(&bytes, MIB + 1..2 * MIB + 2), "ranges");
    cache.wait_idle().await;
    assert_eq!(gets(&store), 0, "GETs once the blocks landed");
    let stats = cache.stats();
    assert_eq!(stats.entries, 3, "{stats:?}");
    assert_eq!(stats.written_through_bytes, bytes.len() as u64, "{stats:?}");
    assert_eq!(stats.read_fill_bytes, 0, "{stats:?}");
    assert_eq!(stats.fill_bytes, bytes.len() as u64, "{stats:?}");
    assert_eq!(stats.dropped_bytes_total(), 0, "{stats:?}");
}

/// A multipart upload with parts that do not line up with blocks is served
/// correctly at once, and without a GET once its blocks landed.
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
    let before = gets(&store);
    assert_same(&get_all(&cached, &p).await, &all, "from disk");
    assert_eq!(gets(&store), before, "GETs once the blocks landed");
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
    assert_eq!(stats.entries, 0, "{stats:?}");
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
    assert_eq!(stats.entries, 0, "{stats:?}");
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
    assert_eq!(cache.stats().entries, 0);
    let written = cache.stats().written_through_bytes;
    let e = cached.get(&p).await.expect_err("nothing stored");
    assert!(is_not_found(&e), "{e}");

    let bytes = data(13, 100);
    cached
        .put(&p, PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("put");
    cache.wait_idle().await;
    assert_eq!(cache.stats().written_through_bytes, written + 100);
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

/// An upload reports no modification time, so a read of its resident blocks
/// that returns metadata reports the epoch for it, with the size and e-tag
/// the upload recorded, and asks the store nothing: the bytes come from the
/// cache even while the store fails every request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn get_opts_of_an_uploaded_object_needs_no_store_request() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/put.vortex");
    let bytes = data(2, 2 * MIB + 117);
    let put = cached
        .put(&p, PutPayload::from_bytes(bytes.clone()))
        .await
        .expect("put");
    cache.wait_idle().await;
    let truth = store.inner.inner.head(&p).await.expect("store head");
    let (h, g) = (heads(&store), gets(&store));
    store.inner.fail.store(true, Ordering::SeqCst);
    for n in 0..2 {
        let result = cached.get(&p).await.expect("get while the store fails");
        let meta = result.meta.clone();
        assert_eq!(meta.last_modified, chrono::DateTime::UNIX_EPOCH, "get {n}");
        assert_eq!(meta.size, truth.size, "get {n}: size");
        assert_eq!(meta.e_tag, put.e_tag, "get {n}: e-tag");
        assert_same(&result.bytes().await.expect("bytes"), &bytes, "get");
        let got = cached.get_range(&p, MIB..MIB + 5).await.expect("range");
        assert_same(&got, &slice(&bytes, MIB..MIB + 5), "range");
    }
    assert_eq!(
        (heads(&store) - h, gets(&store) - g),
        (0, 0),
        "(HEADs, GETs)"
    );
}

/// The metadata of an uploaded object, epoch included, is the same after a
/// restart, and reads need no store request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploaded_object_metadata_is_the_same_after_a_restart() {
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
        assert_eq!(heads(&store), 0, "HEADs before the restart");
        cache.close().await.expect("close");
        meta
    };
    assert_eq!(want.last_modified, chrono::DateTime::UNIX_EPOCH);
    let cache = open_retrying(config(tmp.path()), Tuning::default()).await;
    let cached = wrap(&cache, &store);
    store.inner.fail.store(true, Ordering::SeqCst);
    let result = cached.get(&p).await.expect("get after the restart");
    assert_eq!(result.meta, want, "metadata after the restart");
    assert_same(&result.bytes().await.expect("bytes"), &bytes, "bytes");
    assert_eq!((heads(&store), gets(&store)), (0, 0), "(HEADs, GETs)");
}

/// Metadata a read learns while the upload's entries are still being written
/// is kept with them once they land: later reads, after a restart too, need
/// neither a HEAD nor a GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metadata_learned_before_the_entries_land_is_kept() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let p = Path::from("t/put.vortex");
    let bytes = data(4, 2 * MIB + 117);
    let want = {
        let slabs = SlabStore::open(&blocks_dir(tmp.path()), 64 * MIB)
            .await
            .expect("slabs");
        let gated = Arc::new(FaultStore::new(slabs));
        gated.gate_puts.store(true, Ordering::SeqCst);
        let cache = testing::with_block_store(
            config(tmp.path()),
            Tuning {
                write_through_backlog_bytes: MIB,
                ..Tuning::default()
            },
            Arc::clone(&gated) as Arc<dyn BlockStore>,
        )
        .expect("cache");
        let cached = wrap(&cache, &store);
        let parts = [bytes.slice(..to_usize(MIB)), bytes.slice(to_usize(MIB)..)];
        let mut upload = upload_parts(&cached, &p, &parts).await;
        let put = upload.complete().await.expect("complete");
        gated.wait_for_gated_puts(1).await;
        let result = cached.get(&p).await.expect("get while the entries wait");
        let meta = result.meta.clone();
        assert_eq!(meta.e_tag, put.e_tag);
        assert_ne!(meta.last_modified, chrono::DateTime::UNIX_EPOCH);
        assert_same(&result.bytes().await.expect("bytes"), &bytes, "bytes");
        assert_eq!(cache.stats().entries, 0, "an entry passed the gate");
        // The missing part supplies the store's modification time while the
        // first block is served from the upload's slot.
        assert_eq!((heads(&store), gets(&store)), (0, 1), "(HEADs, GETs)");
        gated.open_gate();
        cache.wait_idle().await;
        cache.close().await.expect("close");
        meta
    };
    let cache = open_retrying(config(tmp.path()), Tuning::default()).await;
    assert_eq!(cache.stats().entries, 3, "{:?}", cache.stats());
    let cached = wrap(&cache, &store);
    store.inner.fail_heads.store(true, Ordering::SeqCst);
    let result = cached.get(&p).await.expect("get after the restart");
    assert_eq!(result.meta, want, "metadata after the restart");
    assert_same(&result.bytes().await.expect("bytes"), &bytes, "bytes");
    assert_eq!(
        (heads(&store), gets(&store) - 1),
        (0, 0),
        "(HEADs, GETs) after restart"
    );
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
    let before = gets(&store);
    assert_same(&get_all(&cached, &p).await, &new, "from disk");
    assert_eq!(gets(&store), before, "GETs once the blocks landed");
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
    let gets_before = gets(&store);
    assert_same(&get_all(&cached, &p).await, &all, "served from the cache");
    assert_eq!(gets(&store), gets_before, "no GET for the uploaded object");
}

/// A multipart upload needs about its own size in capacity: an upload of
/// most of an empty cache is written through whole. Small blocks make the
/// upload span more blocks than are queued at once.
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
    assert_same(&get_all(&cached, &p).await, &all, "served from the cache");
    assert_eq!(gets(&store), 0, "no GET for the uploaded object");
}

/// A multipart upload on a cache bounded by its volume needs one copy of
/// its bytes: an upload that fits once in the room over the warm entries,
/// though not twice, evicts none of them.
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
        file_bytes: None,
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
    // the upload fits, two do not.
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
    let gets_before = gets(&store);
    assert_same(&get_all(&cached, &warm).await, &warm_bytes, "warm, cached");
    assert_same(&get_all(&cached, &p).await, &all, "upload, cached");
    assert_eq!(gets(&store), gets_before, "both served from the cache");
}

/// A put never waits on the cache's disk: with every entry write stuck, the
/// put returns at once and its payload is released once its blocks are
/// queued; when the writes resume, its blocks are written and served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_returns_while_the_cache_disk_stalls() {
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
    let p = Path::from("t/put-stalled.vortex");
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
        "the put's payload released while the cache disk is stuck",
        || dropped.load(Ordering::SeqCst),
    )
    .await;
    assert_eq!(cache.stats().entries, 0, "no entry write finished yet");
    gated.open_gate();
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
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            block_bytes: block,
            max_get_bytes: 8 * block,
            write_through_backlog_bytes: 8 * MIB,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    // 96 blocks each: more than the upload lane holds, so the first put's
    // blocks wait on a stuck entry write with its payload.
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

/// A read can use a queued block and fetch a block behind the full lane
/// without waiting for a disk write. The upload still ends up cached whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_after_complete_while_blocks_queue_fetches_at_once_and_ends_cached_whole() {
    let block = 64 * 1024;
    let blocks = 256;
    for multipart in [false, true] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let slabs = SlabStore::open(tmp.path(), 256 * MIB).await.expect("slabs");
        let slowed = Arc::new(FaultStore {
            gate_puts: AtomicBool::new(true),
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
        slowed.wait_for_gated_puts(1).await;
        poll_until(Duration::from_secs(5), "upload lane full", || {
            testing::upload_lane_full(&cache) && testing::pending_claims(&cache) == 0
        })
        .await;
        let near = cached.get_range(&p, 0..block).await.expect("queued block");
        assert_same(&near, &slice(&bytes, 0..block), "near range");
        assert_eq!((heads(&store), gets(&store)), (0, 0));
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
        assert_eq!((heads(&store), gets(&store)), (0, 1));
        slowed.open_gate();
        cache.wait_idle().await;
        let stats = cache.stats();
        assert_eq!(stats.entries, blocks, "multipart {multipart}: {stats:?}");
        assert!(
            stats.read_fill_bytes > 0,
            "multipart {multipart}: {stats:?}"
        );
        let tombstones: u64 = slab_files(tmp.path(), "del").iter().map(|(_, n)| n).sum();
        assert_eq!(tombstones, 0, "multipart {multipart}: a copy was replaced");
        // Each block is written once: a block the read filled is skipped when
        // the upload's copy, of the same committed version, lands.
        assert_eq!(
            stats.fill_bytes,
            bytes.len() as u64,
            "multipart {multipart}: {stats:?}"
        );
        assert_eq!(
            stats.written_through_bytes + stats.read_fill_bytes,
            bytes.len() as u64,
            "multipart {multipart}: {stats:?}"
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

/// A failed `complete()` or a dropped upload leaves no blocks behind.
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
        assert_eq!(stats.entries, 0, "dropped: {drop_it}: {stats:?}");
    }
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

// ---------------------------------------------------------------------------
// Uploads written as their bytes arrive
// ---------------------------------------------------------------------------

/// The entries of the cache directory other than its lock and its blocks'
/// folder, and of the blocks' folder other than its slabs.
fn files_outside_slabs(dir: &std::path::Path) -> Vec<String> {
    let in_blocks = names_in(&blocks_dir(dir))
        .into_iter()
        .filter(|n| n != testing::SLAB_DIR)
        .map(|n| format!("{}/{n}", testing::BLOCKS_DIR));
    names_in(dir)
        .into_iter()
        .filter(|n| n != testing::BLOCKS_DIR && n != "lock")
        .chain(in_blocks)
        .collect()
}

/// Copies the slab files of the cache in `from` into `to`: what a crash at
/// this moment leaves on disk, with no destructor run.
fn snapshot_slabs(from: &std::path::Path, to: &std::path::Path) {
    let (src, dst) = (slab_dir(&blocks_dir(from)), slab_dir(&blocks_dir(to)));
    std::fs::create_dir_all(&dst).expect("slab dir");
    for name in names_in(&src) {
        std::fs::copy(src.join(&name), dst.join(&name)).expect("copy slab file");
    }
}

/// Starts a multipart upload of `p` and uploads `parts`, without completing it.
async fn upload_parts(
    cached: &Arc<dyn ObjectStore>,
    p: &Path,
    parts: &[Bytes],
) -> Box<dyn MultipartUpload> {
    let mut up = cached.put_multipart(p).await.expect("multipart");
    for part in parts {
        up.put_part(PutPayload::from_bytes(part.clone()))
            .await
            .expect("part");
    }
    up
}

/// A multipart upload's blocks are written as its parts arrive, all but the
/// last before `complete`, and nowhere but the slabs; once complete, the
/// object is served whole with no GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_blocks_are_written_before_complete() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/early.vortex");
    // 6 MiB and 100 bytes: blocks 0 to 5 are whole, block 6 is the last.
    let parts: Vec<Bytes> = (0..3).map(|i| data(30 + i, 2 * MIB)).collect();
    let tail = data(33, 100);
    let mut up = upload_parts(&cached, &p, &parts).await;
    up.put_part(PutPayload::from_bytes(tail.clone()))
        .await
        .expect("tail");
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        (stats.written_through_bytes, stats.entries),
        (6 * MIB, 6),
        "before complete: {stats:?}"
    );
    assert_eq!(files_outside_slabs(tmp.path()), Vec::<String>::new());
    up.complete().await.expect("complete");
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        (stats.written_through_bytes, stats.entries),
        (6 * MIB + 100, 7),
        "after complete: {stats:?}"
    );
    let mut all = BytesMut::new();
    for part in parts.iter().chain(std::iter::once(&tail)) {
        all.extend_from_slice(part);
    }
    assert_same(&get_all(&cached, &p).await, &all.freeze(), "uploaded bytes");
    assert_eq!(gets(&store), 0, "GETs");
}

/// A crash during an upload that never committed leaves its blocks on disk;
/// the reconcile at the next open removes them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crashed_upload_blocks_are_removed_by_reconcile() {
    let (tmp, crashed) = (
        tempfile::tempdir().expect("tempdir"),
        tempfile::tempdir().expect("tempdir"),
    );
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/crashed.vortex");
    let parts: Vec<Bytes> = (0..3).map(|i| data(40 + i, MIB)).collect();
    let _up = upload_parts(&cached, &p, &parts).await;
    cache.wait_idle().await;
    snapshot_slabs(tmp.path(), crashed.path());

    let reopened = open(crashed.path()).await;
    assert_eq!(reopened.stats().entries, 2, "{:?}", reopened.stats());
    reopened
        .evict_unreferenced(NS, &Path::from(""), |_| false)
        .await;
    assert_eq!(reopened.stats().entries, 0, "{:?}", reopened.stats());
}

/// A crash after the store committed an upload and before its last block
/// landed: the blocks on disk hold no size, so the first read asks the
/// store; its fills give the object its size, and the next read is served
/// with no GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_crashed_after_commit_is_served_once_read() {
    let (tmp, crashed) = (
        tempfile::tempdir().expect("tempdir"),
        tempfile::tempdir().expect("tempdir"),
    );
    let store = Arc::new(UploadStore::default());
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let p = Path::from("t/committed.vortex");
    let parts: Vec<Bytes> = (0..3).map(|i| data(50 + i, MIB)).collect();
    let mut up = upload_parts(&cached, &p, &parts).await;
    cache.wait_idle().await;
    snapshot_slabs(tmp.path(), crashed.path());
    up.complete().await.expect("complete");
    let mut all = BytesMut::new();
    for part in &parts {
        all.extend_from_slice(part);
    }
    let all = all.freeze();

    let reopened = open(crashed.path()).await;
    assert_eq!(reopened.stats().entries, 2, "{:?}", reopened.stats());
    let again = wrap(&reopened, &store);
    let before = gets(&store);
    assert_same(&get_all(&again, &p).await, &all, "first read");
    assert!(
        gets(&store) > before,
        "the first read is served without the store"
    );
    reopened.wait_idle().await;
    let before = gets(&store);
    assert_same(&get_all(&again, &p).await, &all, "second read");
    assert_eq!(gets(&store), before, "the second read asks the store");
}

/// How an upload ends without its bytes being admitted.
#[derive(Debug, Clone, Copy)]
enum Outcome {
    Abort,
    Dropped,
    FailedComplete,
    FailedPart,
    DroppedPart,
    DeletedMeanwhile,
}

/// An upload that ends without being admitted had blocks written before it
/// ended, and leaves none once it ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_or_aborted_upload_leaves_no_blocks() {
    for outcome in [
        Outcome::Abort,
        Outcome::Dropped,
        Outcome::FailedComplete,
        Outcome::FailedPart,
        Outcome::DroppedPart,
        Outcome::DeletedMeanwhile,
    ] {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(UploadStore::default());
        match outcome {
            Outcome::FailedComplete => *store.fail_complete.lock() = true,
            Outcome::FailedPart => *store.fail_part.lock() = Some(3),
            Outcome::DroppedPart => *store.stall_part.lock() = Some(3),
            _ => {}
        }
        let cache = open(tmp.path()).await;
        let cached = wrap(&cache, &store);
        let p = Path::from("t/ended.vortex");
        let parts: Vec<Bytes> = (0..3).map(|i| data(60 + i, MIB)).collect();
        let mut up = upload_parts(&cached, &p, &parts).await;
        cache.wait_idle().await;
        let stats = cache.stats();
        assert!(
            stats.written_through_bytes >= 2 * MIB && stats.entries >= 2,
            "{outcome:?}: no block was written before the upload ended: {stats:?}"
        );
        match outcome {
            Outcome::Abort => up.abort().await.expect("abort"),
            Outcome::Dropped => drop(up),
            Outcome::FailedComplete => {
                up.complete().await.expect_err("complete fails");
            }
            Outcome::FailedPart => {
                up.put_part(PutPayload::from_bytes(data(63, MIB)))
                    .await
                    .expect_err("part 3 fails");
                up.complete().await.expect("complete");
            }
            Outcome::DroppedPart => {
                let stalled = up.put_part(PutPayload::from_bytes(data(63, MIB)));
                tokio::time::timeout(Duration::from_millis(20), stalled)
                    .await
                    .expect_err("the stalled part does not resolve");
                up.complete().await.expect("complete");
            }
            Outcome::DeletedMeanwhile => {
                cached.delete(&p).await.expect("delete");
                up.complete().await.expect("complete");
            }
        }
        cache.wait_idle().await;
        let stats = cache.stats();
        assert_eq!(stats.entries, 0, "{outcome:?}: {stats:?}");
    }
}

/// With the write-through backlog full, the payloads that do not fit are not
/// cached and counted as dropped, and every other block of the upload is
/// cached: the upload's bytes are each either written or counted dropped,
/// and a read returns them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_backlog_drops_only_the_blocks_that_do_not_fit() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let block = 64 * 1024;
    let slabs = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore::new(slabs));
    gated.gate_puts.store(true, Ordering::SeqCst);
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            block_bytes: block,
            max_get_bytes: 8 * block,
            write_through_backlog_bytes: 2 * block,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    let p = Path::from("t/backlog.vortex");
    // With entry writes stalled, the upload can hand over only so many
    // blocks; parts beyond that find the backlog full.
    let parts: Vec<Bytes> = (0..64).map(|i| data(70 + i, 2 * block)).collect();
    let mut up = upload_parts(&cached, &p, &parts).await;
    up.complete().await.expect("complete");
    gated.open_gate();
    cache.wait_idle().await;
    let stats = cache.stats();
    let total = 128 * block;
    assert!(
        stats.dropped_bytes_queue_full > 0 && stats.written_through_bytes > 0,
        "{stats:?}"
    );
    assert_eq!(
        stats.written_through_bytes + stats.dropped_bytes_queue_full,
        total,
        "{stats:?}"
    );
    assert_eq!(
        (stats.dropped_bytes_no_room, stats.dropped_bytes_changed),
        (0, 0),
        "{stats:?}"
    );
    let mut all = BytesMut::new();
    for part in &parts {
        all.extend_from_slice(part);
    }
    assert_same(&get_all(&cached, &p).await, &all.freeze(), "uploaded bytes");
}

/// The write path's diagnostics split queue-full drops by where they
/// happened, and time uploads from commit to insert. With entry writes
/// stalled, parts of a block and a half overflow a one-part backlog: the
/// parts that do not fit are the backlog's drops and the blocks they cut
/// short the gap's. A later small put's last block is inserted once after
/// its commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_path_diagnostics_split_drops_by_site() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let block = 64 * 1024;
    let slabs = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore::new(slabs));
    gated.gate_puts.store(true, Ordering::SeqCst);
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            block_bytes: block,
            max_get_bytes: 8 * block,
            write_through_backlog_bytes: 2 * block,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    let p = Path::from("t/diagnosed.vortex");
    let parts: Vec<Bytes> = (0..64).map(|i| data(170 + i, 3 * block / 2)).collect();
    let mut up = upload_parts(&cached, &p, &parts).await;
    up.complete().await.expect("complete");
    gated.open_gate();
    cache.wait_idle().await;
    let stats = cache.stats();
    let d = testing::take_write_path(&cache);
    assert!(
        d.dropped_backlog_full_bytes > 0 && d.dropped_partial_after_gap_bytes > 0,
        "{d:?}"
    );
    assert_eq!(d.dropped_fill_queue_bytes, 0, "{d:?}");
    assert_eq!(
        d.dropped_backlog_full_bytes + d.dropped_partial_after_gap_bytes,
        stats.dropped_bytes_queue_full,
        "every queue-full byte has its site: {d:?} {stats:?}"
    );
    assert_eq!(d.backlog_held_bytes, 0, "{d:?}");
    assert_eq!(
        d.backlog_peak_bytes,
        3 * block / 2,
        "one part at a time: {d:?}"
    );

    let small = Path::from("t/small.vortex");
    cached
        .put(&small, PutPayload::from(data(9, block / 2)))
        .await
        .expect("put");
    cache.wait_idle().await;
    let d = testing::take_write_path(&cache);
    assert_eq!(d.commit_to_insert_us.len(), 1, "{d:?}");
    assert_eq!(
        d.backlog_peak_bytes,
        block / 2,
        "since the last take: {d:?}"
    );
}

/// Each queue-full drop site counts exactly its own bytes. With a two-block
/// backlog and entry writes stalled: a part of three blocks never fits, so
/// the backlog site drops it whole and nothing is cut short; a half-block
/// part, then a three-block part, then a one-block part drops the big part at
/// the backlog, and the half block the gap cuts plus the half block that
/// follows it at the after-gap site.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_path_drop_sites_count_exact_bytes() {
    let block: u64 = 64 * 1024;
    let cases: [(&str, &[u64], u64, u64); 2] = [
        ("whole", &[3 * block], 3 * block, 0),
        ("cut", &[block / 2, 3 * block, block], 3 * block, block),
    ];
    for (name, sizes, backlog, after_gap) in cases {
        let tmp = tempfile::tempdir().expect("tempdir");
        let slabs = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slabs");
        let gated = Arc::new(FaultStore::new(slabs));
        gated.gate_puts.store(true, Ordering::SeqCst);
        let cache = testing::with_block_store(
            config(tmp.path()),
            Tuning {
                block_bytes: block,
                max_get_bytes: 8 * block,
                write_through_backlog_bytes: 2 * block,
                ..Tuning::default()
            },
            Arc::clone(&gated) as Arc<dyn BlockStore>,
        )
        .expect("cache");
        let store = Arc::new(UploadStore::default());
        let cached = wrap(&cache, &store);
        let p = Path::from(format!("t/{name}.vortex"));
        let parts: Vec<Bytes> = sizes
            .iter()
            .enumerate()
            .map(|(i, n)| data(200 + i as u64, *n))
            .collect();
        let mut up = upload_parts(&cached, &p, &parts).await;
        up.complete().await.expect("complete");
        gated.open_gate();
        cache.wait_idle().await;
        let d = testing::take_write_path(&cache);
        assert_eq!(
            (
                d.dropped_backlog_full_bytes,
                d.dropped_partial_after_gap_bytes
            ),
            (backlog, after_gap),
            "{name}: {d:?}"
        );
        assert_eq!(d.dropped_fill_queue_bytes, 0, "{name}: {d:?}");
    }
}

/// With entry writes stalled and room in the backlog, an upload of more
/// blocks than the upload lane holds waits for the lane, and the waits are
/// counted; nothing is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_lane_waits_are_counted() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let block = 64 * 1024;
    let slabs = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore::new(slabs));
    gated.gate_puts.store(true, Ordering::SeqCst);
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning {
            block_bytes: block,
            max_get_bytes: 8 * block,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    let p = Path::from("t/lane.vortex");
    // 128 one-block parts: twice what the lane holds.
    let parts: Vec<Bytes> = (0..128).map(|i| data(300 + i, block)).collect();
    let mut up = upload_parts(&cached, &p, &parts).await;
    poll_until(Duration::from_secs(5), "the lane is full", || {
        testing::take_write_path(&cache).upload_lane_waits > 0
    })
    .await;
    up.complete().await.expect("complete");
    gated.open_gate();
    cache.wait_idle().await;
    assert!(testing::take_write_path(&cache).upload_lane_wait_us > 0);
    let stats = cache.stats();
    assert_eq!(stats.dropped_bytes_queue_full, 0, "{stats:?}");
    assert_eq!(stats.written_through_bytes, 128 * block, "{stats:?}");
}

/// A part the backlog has no room for drops only the blocks it overlaps:
/// the whole block before it and the last block after it are still written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn part_beyond_the_backlog_keeps_the_whole_blocks_around_it() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let block = 64 * 1024;
    let cache = testing::open_with(
        config(tmp.path()),
        Tuning {
            block_bytes: block,
            max_get_bytes: 8 * block,
            // Holds the two one-block parts together, never the middle one.
            write_through_backlog_bytes: 5 * block / 2,
            ..Tuning::default()
        },
    )
    .await
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    let p = Path::from("t/gap.vortex");
    let parts = [data(90, block), data(91, 3 * block), data(92, block)];
    let all = upload(&cached, &p, &parts).await;
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        (
            stats.written_through_bytes,
            stats.dropped_bytes_queue_full,
            stats.entries
        ),
        (2 * block, 3 * block, 2),
        "{stats:?}"
    );
    assert_same(&get_all(&cached, &p).await, &all, "uploaded bytes");
}

/// Once an upload completes, reads are served from the blocks it already
/// wrote, with no GET, while its last block is still waiting to be written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_after_complete_use_the_blocks_already_written() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let slabs = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore::new(slabs));
    let cache = testing::with_block_store(
        config(tmp.path()),
        Tuning::default(),
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    let p = Path::from("t/complete.vortex");
    let parts: Vec<Bytes> = (0..3).map(|i| data(80 + i, MIB)).collect();
    let mut up = upload_parts(&cached, &p, &parts).await;
    cache.wait_idle().await;
    assert_eq!(cache.stats().entries, 2, "{:?}", cache.stats());
    gated.gate_puts.store(true, Ordering::SeqCst);
    up.complete().await.expect("complete");
    let mut first = BytesMut::new();
    first.extend_from_slice(&parts[0]);
    first.extend_from_slice(&parts[1]);
    let got = cached.get_range(&p, 10..2 * MIB).await.expect("read");
    assert_same(&got, &slice(&first.freeze(), 10..2 * MIB), "blocks 0 and 1");
    assert_eq!(gets(&store), 0, "GETs for blocks already written");
    gated.open_gate();
    cache.wait_idle().await;
}

/// Blocks an aborted upload had queued are refused before they make room: on
/// a full cache they evict none of the other objects' entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_upload_on_a_full_cache_evicts_nothing_else() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let slabs = SlabStore::open(tmp.path(), 64 * MIB).await.expect("slabs");
    let gated = Arc::new(FaultStore::new(slabs));
    let mut cache_config = config(tmp.path());
    cache_config.budget_bytes = 16 * MIB;
    let cache = testing::with_block_store(
        cache_config,
        Tuning {
            concurrent_writes: 1,
            ..Tuning::default()
        },
        Arc::clone(&gated) as Arc<dyn BlockStore>,
    )
    .expect("cache");
    let store = Arc::new(UploadStore::default());
    let cached = wrap(&cache, &store);
    for i in 0..7 {
        let p = Path::from(format!("t/resident-{i}.vortex"));
        cached
            .put(&p, PutPayload::from_bytes(data(100 + i, 2 * MIB)))
            .await
            .expect("put");
        cache.wait_idle().await;
    }
    let resident = cache.stats().entries;
    assert_eq!(resident, 14);

    // The first block's write waits at the gate; the others queue behind it.
    gated.gate_puts.store(true, Ordering::SeqCst);
    let p = Path::from("t/aborted-on-full.vortex");
    let mut up = cached.put_multipart(&p).await.expect("multipart");
    for seed in 0..4 {
        up.put_part(PutPayload::from_bytes(data(110 + seed, MIB)))
            .await
            .expect("part");
    }
    poll_until(
        Duration::from_secs(5),
        "the first block at the gate",
        || gated.gated_puts.load(Ordering::SeqCst) > 0,
    )
    .await;
    // The abort's eviction advances the path's generation before it waits for
    // the write at the gate, so the gate opens only after that.
    let before = testing::path_generation(&cache, NS, p.as_ref());
    let aborted = tokio::spawn(async move { up.abort().await });
    poll_until(
        Duration::from_secs(5),
        "the abort's eviction advanced the generation",
        || testing::path_generation(&cache, NS, p.as_ref()) > before,
    )
    .await;
    gated.open_gate();
    aborted.await.expect("abort task").expect("abort");
    cache.wait_idle().await;
    let stats = cache.stats();
    assert_eq!(
        (stats.evicted_bytes_size, stats.entries),
        (0, resident),
        "{stats:?}"
    );
}
