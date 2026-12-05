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

//! Reads through the cache stream one GET-sized chunk at a time and never hand out
//! bytes of two versions of an object.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use object_store_cache::NodeCache;
use object_store_cache::testing::{self, Tuning};

use crate::read_path::{MIB, TestStore, all_paths, config, data, put};

const SIZE: u64 = 4 * MIB;

/// One block per GET and one GET at a time: every chunk is one GET, so
/// each chunk boundary is a point where the object can change.
async fn open(dir: &std::path::Path) -> Arc<NodeCache> {
    testing::open_with(
        config(dir),
        Tuning {
            block_bytes: MIB,
            max_get_bytes: MIB,
            gets_in_flight: 1,
            ..Tuning::default()
        },
    )
    .await
    .expect("open cache")
}

fn wrap(cache: &Arc<NodeCache>, store: &Arc<TestStore>) -> Arc<dyn ObjectStore> {
    cache.wrap(
        "s3://bucket/",
        Arc::clone(store) as Arc<dyn ObjectStore>,
        all_paths(),
    )
}

/// The bytes a streamed read handed out, and whether it ended with an error.
async fn drain(cached: &Arc<dyn ObjectStore>, p: &Path) -> (Bytes, bool) {
    let mut stream = cached.get(p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => got.extend_from_slice(&chunk),
            Err(_) => return (got.freeze(), true),
        }
    }
    (got.freeze(), false)
}

/// True when `got` is all of `a`, all of `b`, or, for a read that ended with
/// an error, a prefix of one of them: never bytes of both.
fn one_version(got: &Bytes, failed: bool, a: &Bytes, b: &Bytes) -> bool {
    let whole = |v: &Bytes| got == v;
    let prefix = |v: &Bytes| failed && v.starts_with(got);
    whole(a) || whole(b) || prefix(a) || prefix(b)
}

/// A caller that takes one chunk and drops the stream fetches one GET
/// only, and the store sees no further GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_stream_stops_fetching() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let a = data(1, SIZE);
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let first = stream.next().await.expect("chunk").expect("chunk");
    assert_eq!(first, a.slice(..first.len()));
    assert_eq!(store.gets(), 1, "one GET before the first chunk");
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;
    cache.wait_idle().await;
    assert_eq!(
        store.gets(),
        1,
        "nothing fetched after the stream was dropped"
    );
    // The path is free: an overwrite through the wrapper completes and is
    // served.
    let b = data(2, SIZE);
    cached
        .put(&p, PutPayload::from_bytes(b.clone()))
        .await
        .expect("overwrite");
    assert_eq!(drain(&cached, &p).await, (b, false));
}

/// An upload of the path through the wrapper that starts while a read
/// streams ends the read with an error; it never hands out bytes of both
/// versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_during_a_streamed_read_never_mixes_versions() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(TestStore::default());
    let p = Path::from("t/a.vortex");
    let (a, b) = (data(3, SIZE), data(4, SIZE));
    put(&store, p.as_ref(), &a).await;
    let cache = open(tmp.path()).await;
    let cached = wrap(&cache, &store);
    let mut stream = cached.get(&p).await.expect("get").into_stream();
    let mut got = BytesMut::new();
    got.extend_from_slice(&stream.next().await.expect("chunk").expect("chunk"));
    cached
        .put(&p, PutPayload::from_bytes(b.clone()))
        .await
        .expect("overwrite");
    let mut failed = false;
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else {
            failed = true;
            break;
        };
        got.extend_from_slice(&chunk);
    }
    let got = got.freeze();
    assert!(
        one_version(&got, failed, &a, &b),
        "{} bytes, failed: {failed}: not one version",
        got.len()
    );
    assert!(failed, "the read stops once the object changed");
    assert_eq!(drain(&cached, &p).await, (b, false), "the next read");
}

/// A same-size overwrite behind the wrapper's back, between two GETs of
/// one streamed read, never yields bytes of both versions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_size_overwrite_between_two_gets_never_mixes_versions() {
    let (a, b) = (data(5, SIZE), data(6, SIZE));
    // The second GET of the read finds version B.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let p = Path::from("t/a.vortex");
        put(&store, p.as_ref(), &a).await;
        *store.swap_before_get.lock() = Some((2, p.clone(), b.clone()));
        let cache = open(tmp.path()).await;
        let cached = wrap(&cache, &store);
        let (got, failed) = drain(&cached, &p).await;
        assert!(
            one_version(&got, failed, &a, &b),
            "get_opts: {} bytes, failed: {failed}: not one version",
            got.len()
        );
    }
}

/// The same for `get_ranges`: two ranges fetched by separate GETs are of
/// one version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_size_overwrite_between_two_ranges_never_mixes_versions() {
    let (a, b) = (data(5, SIZE), data(6, SIZE));
    // Two ranges, each its own GET; the second finds version B.
    {
        let tmp = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(TestStore::default());
        let p = Path::from("t/a.vortex");
        put(&store, p.as_ref(), &a).await;
        let cache = open(tmp.path()).await;
        let cached = wrap(&cache, &store);
        // Sized by a HEAD first, as a reader that listed the table would be.
        cached.head(&p).await.expect("head");
        *store.swap_before_get.lock() = Some((2, p.clone(), b.clone()));
        let got = cached
            .get_ranges(&p, &[0..MIB, 2 * MIB..3 * MIB])
            .await
            .expect("ranges");
        let from = |v: &Bytes| vec![v.slice(..1 << 20), v.slice(2 << 20..3 << 20)];
        assert!(
            got == from(&a) || got == from(&b),
            "get_ranges: the ranges are of different versions"
        );
    }
}
