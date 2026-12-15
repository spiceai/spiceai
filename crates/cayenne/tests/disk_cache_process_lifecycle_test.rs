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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// A cache in `dir` of `budget` bytes on a fixed, roomy volume, so no test
/// depends on the free space of the machine it runs on.
fn cache_config(
    dir: impl Into<std::path::PathBuf>,
    budget: u64,
) -> object_store_cache::NodeCacheConfig {
    object_store_cache::NodeCacheConfig {
        volume: Arc::new(object_store_cache::Space {
            total: 1 << 40,
            available: 1 << 40,
        }),
        ..object_store_cache::NodeCacheConfig::new(dir, budget)
    }
}

/// A runtime that shuts down before any object-native catalog is created
/// disables its opener permanently.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_prevents_a_pending_disk_cache_opener_from_running() {
    crate::common::require_process_per_test("it registers the process disk cache opener");
    let calls = Arc::new(AtomicUsize::new(0));
    let opener_calls = Arc::clone(&calls);
    assert!(cayenne::disk_cache::register_opener(move || async move {
        opener_calls.fetch_add(1, Ordering::SeqCst);
    }));

    cayenne::disk_cache::close_process_disk_cache(Duration::ZERO).await;
    assert!(
        cayenne::disk_cache::process_disk_cache_or_open()
            .await
            .is_none()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// After a runtime's shutdown closes the cache its opener installed, a later
/// catalog in the same process (a runtime that registered no cache of its own)
/// gets no cache, as `process_disk_cache` reports, never the closed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_disk_cache_is_not_returned_to_later_catalogs() {
    crate::common::require_process_per_test("it registers the process disk cache opener");
    let dir = tempfile::TempDir::new().expect("cache dir");
    let cache_dir = dir.path().to_path_buf();
    assert!(cayenne::disk_cache::register_opener(move || async move {
        let cache = object_store_cache::NodeCache::open(cache_config(&cache_dir, 32 << 20))
            .await
            .expect("open cache");
        assert!(cayenne::disk_cache::install(
            cache,
            cache_dir,
            "s3://bucket/state/".to_string()
        ));
    }));
    let opened = cayenne::disk_cache::process_disk_cache_or_open()
        .await
        .expect("the opener installs the cache");

    cayenne::disk_cache::close_process_disk_cache(Duration::from_secs(5)).await;
    assert!(cayenne::disk_cache::process_disk_cache().is_none());
    let later = cayenne::disk_cache::process_disk_cache_or_open().await;
    assert!(
        later.is_none(),
        "a catalog after the close got the closed cache (same as opened: {})",
        later.is_some_and(|cache| Arc::ptr_eq(&cache, &opened))
    );
}

/// A later runtime in the same process opens the cache again in the same
/// directory once the earlier runtime's shutdown closed it and the earlier
/// runtime dropped it: the closed cache does not keep the directory locked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_runtime_reopens_the_closed_cache_directory() {
    crate::common::require_process_per_test("it registers the process disk cache opener");
    let dir = tempfile::TempDir::new().expect("cache dir");
    let register = |cache_dir: std::path::PathBuf| {
        cayenne::disk_cache::register_opener(move || async move {
            let cache = object_store_cache::NodeCache::open(cache_config(&cache_dir, 32 << 20))
                .await
                .expect("open the cache in the directory");
            assert!(cayenne::disk_cache::install(
                cache,
                cache_dir,
                "s3://bucket/state/".to_string()
            ));
        })
    };
    assert!(register(dir.path().to_path_buf()));
    let first = cayenne::disk_cache::process_disk_cache_or_open()
        .await
        .expect("the first runtime's cache");
    cayenne::disk_cache::close_process_disk_cache(Duration::from_secs(5)).await;
    drop(first);
    // No await since the drop: nothing of the closed cache still holds the
    // directory's lock.
    let lock = std::fs::File::open(dir.path().join("lock")).expect("open the lock file");
    lock.try_lock()
        .expect("the closed and dropped cache released the directory lock");
    drop(lock);

    assert!(register(dir.path().to_path_buf()));
    let second = tokio::spawn(cayenne::disk_cache::process_disk_cache_or_open())
        .await
        .expect("the second runtime's open does not panic");
    assert!(second.is_some(), "the second runtime gets an open cache");
}

/// The first catalog's creation can be cancelled while the cache opens; the
/// open still finishes, and the next catalog gets the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_first_catalog_does_not_leave_the_cache_off() {
    crate::common::require_process_per_test("it registers the process disk cache opener");
    let dir = tempfile::TempDir::new().expect("cache dir");
    let cache_dir = dir.path().to_path_buf();
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    assert!(cayenne::disk_cache::register_opener({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move || async move {
            started.notify_one();
            release.notified().await;
            let cache = object_store_cache::NodeCache::open(cache_config(&cache_dir, 32 << 20))
                .await
                .expect("open cache");
            assert!(cayenne::disk_cache::install(
                cache,
                cache_dir,
                "s3://bucket/state/".to_string()
            ));
        }
    }));
    let first = tokio::spawn(cayenne::disk_cache::process_disk_cache_or_open());
    started.notified().await;
    first.abort();
    assert!(first.await.expect_err("cancelled").is_cancelled());
    release.notify_one();

    let later = tokio::time::timeout(
        Duration::from_secs(10),
        cayenne::disk_cache::process_disk_cache_or_open(),
    )
    .await
    .expect("the next catalog's wait for the cache ends");
    assert!(later.is_some(), "the next catalog gets the cache");
}

/// The cache in `dir` can be opened: no other cache holds its lock. Polled,
/// since a refused cache is closed in the background.
async fn reopens_within(dir: &std::path::Path, within: Duration) -> bool {
    let deadline = std::time::Instant::now() + within;
    loop {
        let opened = object_store_cache::NodeCache::open(cache_config(dir, 32 << 20)).await;
        if opened.is_ok() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A shutdown during an open that never finishes waits no longer than the
/// time it gives the cache to close, then goes on. When the open ends after
/// the shutdown, its cache is not installed but closed, so it does not keep
/// the directory locked or refuse a later runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_during_a_stuck_open_returns_within_its_time() {
    crate::common::require_process_per_test("it registers the process disk cache opener");
    let dir = tempfile::TempDir::new().expect("cache dir");
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let installed = Arc::new(std::sync::atomic::AtomicBool::new(true));
    assert!(cayenne::disk_cache::register_opener({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        let installed = Arc::clone(&installed);
        let cache_dir = dir.path().to_path_buf();
        move || async move {
            started.notify_one();
            release.notified().await;
            let cache = object_store_cache::NodeCache::open(cache_config(&cache_dir, 32 << 20))
                .await
                .expect("open cache");
            installed.store(
                cayenne::disk_cache::install(cache, cache_dir, "s3://bucket/state/".to_string()),
                Ordering::SeqCst,
            );
        }
    }));
    let opening = tokio::spawn(cayenne::disk_cache::process_disk_cache_or_open());
    started.notified().await;

    let begun = std::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(5),
        cayenne::disk_cache::close_process_disk_cache(Duration::from_secs(1)),
    )
    .await
    .expect("the close returns while the open is stuck");
    assert!(
        begun.elapsed() < Duration::from_secs(3),
        "the close took {:?}",
        begun.elapsed()
    );
    assert!(cayenne::disk_cache::process_disk_cache().is_none());
    release.notify_one();
    assert!(opening.await.expect("the open ends").is_none());
    assert!(
        !installed.load(Ordering::SeqCst),
        "an open that ended after the shutdown was installed"
    );
    assert!(cayenne::disk_cache::process_disk_cache().is_none());
    assert!(
        reopens_within(dir.path(), Duration::from_secs(5)).await,
        "the late cache still holds the directory"
    );
    assert!(
        cayenne::disk_cache::register_opener(|| async {}),
        "a later runtime registers its opener"
    );
}

/// A cache `install` refuses, because the process has an open one, is
/// closed, not dropped: the slab it was writing is sealed with its index, so
/// the next open of its directory does not rescan it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_cache_is_closed() {
    use object_store::{ObjectStore, ObjectStoreExt};
    crate::common::require_process_per_test("it installs the process disk cache");
    let first_dir = tempfile::TempDir::new().expect("first dir");
    let second_dir = tempfile::TempDir::new().expect("second dir");
    let open =
        |dir: &std::path::Path| object_store_cache::NodeCache::open(cache_config(dir, 32 << 20));
    let first = open(first_dir.path()).await.expect("open the first cache");
    assert!(cayenne::disk_cache::install(
        first,
        first_dir.path().to_path_buf(),
        "s3://bucket/state/".to_string()
    ));

    let second = open(second_dir.path())
        .await
        .expect("open the second cache");
    let store = second.wrap(
        "s3://bucket/",
        Arc::new(object_store::memory::InMemory::new()) as Arc<dyn ObjectStore>,
        Arc::new(|_: &object_store::path::Path| true),
    );
    store
        .put(
            &object_store::path::Path::from("t/a.vortex"),
            object_store::PutPayload::from(vec![7u8; 1 << 20]),
        )
        .await
        .expect("put through the second cache");
    second.wait_idle().await;
    assert_eq!(second.stats().entries, 1, "the put was written through");
    drop(store);
    let idx = second_dir
        .path()
        .join("blocks")
        .join("slabs")
        .join("slab-00000000.idx");
    assert!(!idx.exists(), "the slab being written has no index yet");
    assert!(!cayenne::disk_cache::install(
        second,
        second_dir.path().to_path_buf(),
        "s3://bucket/state/".to_string()
    ));

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !idx.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the refused cache was not closed: no index for its slab"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A cache file that fails its checks when the cache opens is dropped, and
/// installing that cache logs one WARN counting it among the files found. A
/// cache file whose index cannot be rewritten at open is kept, and logs one
/// WARN with the cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn install_warns_about_cache_files_dropped_or_unindexed_at_open() {
    use object_store::{ObjectStore, ObjectStoreExt};
    #[derive(Clone)]
    struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|error| std::io::Error::other(error.to_string()))?
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    crate::common::require_process_per_test("it installs the process disk cache");
    let dir = tempfile::TempDir::new().expect("cache dir");
    // The previous run's cache lets go of the directory lock with its last
    // reference, which its background tasks drop shortly after the close.
    let open = || async {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let opened =
                object_store_cache::NodeCache::open(cache_config(dir.path(), 32 << 20)).await;
            match opened {
                Err(object_store_cache::Error::Locked { .. })
                    if std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                opened => return opened,
            }
        }
    };
    // Two runs, each sealing the file it wrote when it closes.
    for name in ["t/a.vortex", "t/b.vortex"] {
        let cache = open().await.expect("open the cache");
        let store = cache.wrap(
            "s3://bucket/",
            Arc::new(object_store::memory::InMemory::new()) as Arc<dyn ObjectStore>,
            Arc::new(|_: &object_store::path::Path| true),
        );
        store
            .put(
                &object_store::path::Path::from(name),
                object_store::PutPayload::from(vec![7u8; 1 << 20]),
            )
            .await
            .expect("put through the cache");
        cache.wait_idle().await;
        assert_eq!(cache.stats().written_through_bytes, 1 << 20, "{name}");
        drop(store);
        cache.close().await.expect("close the cache");
    }
    std::fs::write(
        dir.path()
            .join("blocks")
            .join("slabs")
            .join("slab-00000000.idx"),
        b"not a slab index",
    )
    .expect("corrupt the first file's index");
    // The second file is rescanned at open, and its index cannot be written:
    // a directory is where the index's temporary file goes.
    let slabs = dir.path().join("blocks").join("slabs");
    std::fs::remove_file(slabs.join("slab-00000001.idx")).expect("remove the second index");
    std::fs::create_dir(slabs.join("slab-00000001.idx.tmp")).expect("block the index write");

    let cache = open().await.expect("reopen the cache");
    let stats = cache.stats();
    assert_eq!(
        (
            stats.quarantined_slabs,
            stats.unindexed_slabs,
            stats.slabs_at_open
        ),
        (1, 1, 2),
        "{stats:?}"
    );
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = Capture(Arc::clone(&captured));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || writer.clone())
        .finish();
    // Registers a second dispatcher, so the WARN's callsite interest is not
    // cached from a thread without this subscriber.
    let _callsite_dispatch = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
    let installed = tracing::subscriber::with_default(subscriber, || {
        cayenne::disk_cache::install(
            cache,
            dir.path().to_path_buf(),
            "s3://bucket/state/".to_string(),
        )
    });
    assert!(installed, "the cache was installed");
    let output =
        String::from_utf8(captured.lock().expect("captured log").clone()).expect("UTF-8 log");
    let expected = format!(
        "WARN cayenne::disk_cache: The Cayenne warm tier dropped 1 of 2 files in '{}' at startup because they failed their checks, so their data will be read from the object store again. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        dir.path().join("blocks").display()
    );
    assert_eq!(output.matches(&expected).count(), 1, "{output}");
    let idx = slabs.join("slab-00000001.idx");
    let expected = format!(
        "WARN cayenne::disk_cache: The Cayenne warm tier failed to write the index of 1 file in '{dir}' at startup, so it serves that file from a scan of its contents, and every start scans it again, which takes longer. Check the disk that holds '{root}'. Cause: Failed to write warm tier file {idx}: Is a directory (os error 21). See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        dir = dir.path().join("blocks").display(),
        root = dir.path().display(),
        idx = idx.display(),
    );
    assert_eq!(output.matches(&expected).count(), 1, "{output}");
    cayenne::disk_cache::close_process_disk_cache(Duration::from_secs(5)).await;
}

/// The shutdown reports the cache's close on its own: a close that fails is
/// reported as that failure, not as a close timeout, even when the error
/// reporter runs on a runtime that is no longer polled and so never ends.
#[test]
fn a_failed_close_is_reported_even_when_the_reporter_is_never_polled() {
    use object_store::{ObjectStore, ObjectStoreExt};
    #[derive(Clone)]
    struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|error| std::io::Error::other(error.to_string()))?
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    crate::common::require_process_per_test("it installs the process disk cache");
    let dir = tempfile::TempDir::new().expect("cache dir");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let cache = runtime.block_on(async {
        let cache = object_store_cache::NodeCache::open(cache_config(dir.path(), 32 << 20))
            .await
            .expect("open the cache");
        let store = cache.wrap(
            "s3://bucket/",
            Arc::new(object_store::memory::InMemory::new()) as Arc<dyn ObjectStore>,
            Arc::new(|_: &object_store::path::Path| true),
        );
        store
            .put(
                &object_store::path::Path::from("t/a.vortex"),
                object_store::PutPayload::from(vec![7u8; 1 << 20]),
            )
            .await
            .expect("put through the cache");
        cache.wait_idle().await;
        cache
    });
    // The reporter is spawned on a runtime that is never polled again.
    let idle = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("idle runtime");
    assert!(idle.block_on(async {
        cayenne::disk_cache::install(
            cache,
            dir.path().to_path_buf(),
            "s3://bucket/state/".to_string(),
        )
    }));
    // The close cannot write the index of the file being written: a
    // directory is where the index's temporary file goes.
    std::fs::create_dir(
        dir.path()
            .join("blocks")
            .join("slabs")
            .join("slab-00000000.idx.tmp"),
    )
    .expect("block the index write");

    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = Capture(Arc::clone(&captured));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::INFO)
        .with_writer(move || writer.clone())
        .finish();
    // Registers a second dispatcher, so the WARN's callsite interest is not
    // cached from a thread without this subscriber.
    let _callsite_dispatch = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
    tracing::subscriber::with_default(subscriber, || {
        runtime.block_on(cayenne::disk_cache::close_process_disk_cache(
            Duration::from_secs(1),
        ));
    });
    let output =
        String::from_utf8(captured.lock().expect("captured log").clone()).expect("UTF-8 log");
    let failed = format!(
        "WARN cayenne::disk_cache: The Cayenne warm tier at '{}' failed to close cleanly, so the next start rescans its last file and takes longer; no data is lost. Cause: ",
        dir.path().display()
    );
    assert_eq!(output.matches(&failed).count(), 1, "{output}");
    assert_eq!(output.matches("WARN").count(), 1, "{output}");
    assert!(cayenne::disk_cache::process_disk_cache().is_none());
    drop(idle);
}

/// The warm tier's metrics follow the runtime's registration: nothing before
/// one; holds nothing from the start when the reason was logged at startup or
/// is an INFO for the first catalog; for an opener, nothing until its open
/// finishes, then holds nothing if it installed no cache, or the open cache's
/// statistics; and nothing again after the runtime's shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_tier_metrics_follow_the_registration() {
    use cayenne::disk_cache::{ProcessDiskCacheMetrics, process_disk_cache_metrics};
    crate::common::require_process_per_test("it registers the process disk cache");
    let holds_nothing = || {
        matches!(
            process_disk_cache_metrics(),
            Some(ProcessDiskCacheMetrics::HoldsNothing)
        )
    };
    assert!(process_disk_cache_metrics().is_none());

    assert!(cayenne::disk_cache::register_holds_nothing());
    assert!(holds_nothing(), "a reason logged at startup");
    assert!(
        cayenne::disk_cache::process_disk_cache_or_open()
            .await
            .is_none()
    );
    assert!(holds_nothing(), "after the first catalog");
    cayenne::disk_cache::close_process_disk_cache(Duration::ZERO).await;
    assert!(process_disk_cache_metrics().is_none(), "after the shutdown");

    assert!(cayenne::disk_cache::register_deferred_info(
        "The Cayenne warm tier holds nothing".to_string()
    ));
    assert!(holds_nothing(), "an INFO for the first catalog");
    assert!(
        cayenne::disk_cache::process_disk_cache_or_open()
            .await
            .is_none()
    );
    assert!(holds_nothing(), "after the INFO was logged");
    cayenne::disk_cache::close_process_disk_cache(Duration::ZERO).await;
    assert!(process_disk_cache_metrics().is_none(), "after the shutdown");

    // An open that finishes without installing a cache, as one that found
    // no room or failed: nothing while it runs, then holds nothing.
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    assert!(cayenne::disk_cache::register_opener({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move || async move {
            started.notify_one();
            release.notified().await;
        }
    }));
    assert!(
        process_disk_cache_metrics().is_none(),
        "before the opener runs"
    );
    let first_catalog = tokio::spawn(cayenne::disk_cache::process_disk_cache_or_open());
    started.notified().await;
    assert!(
        process_disk_cache_metrics().is_none(),
        "while the open runs"
    );
    release.notify_one();
    assert!(
        first_catalog.await.expect("first catalog").is_none(),
        "the opener installed no cache"
    );
    assert!(holds_nothing(), "after an open that installed no cache");
    cayenne::disk_cache::close_process_disk_cache(Duration::ZERO).await;
    assert!(process_disk_cache_metrics().is_none(), "after the shutdown");

    let dir = tempfile::TempDir::new().expect("cache dir");
    let cache_dir = dir.path().to_path_buf();
    assert!(cayenne::disk_cache::register_opener(move || async move {
        let cache = object_store_cache::NodeCache::open(cache_config(&cache_dir, 32 << 20))
            .await
            .expect("open cache");
        assert!(cayenne::disk_cache::install(
            cache,
            cache_dir,
            "s3://bucket/state/".to_string()
        ));
    }));
    assert!(
        process_disk_cache_metrics().is_none(),
        "before the opener runs"
    );
    cayenne::disk_cache::process_disk_cache_or_open()
        .await
        .expect("the opener installs the cache");
    match process_disk_cache_metrics() {
        Some(ProcessDiskCacheMetrics::HoldsData(stats)) => {
            assert_eq!(stats.capacity_bytes, 32 << 20, "{stats:?}");
        }
        other => panic!("expected the open cache's statistics, got {other:?}"),
    }
    cayenne::disk_cache::close_process_disk_cache(Duration::from_secs(5)).await;
    assert!(process_disk_cache_metrics().is_none(), "after the shutdown");
}

/// An open whose task is cancelled before it finishes, as when its runtime
/// shuts down, still settles the warm tier: its metrics report that it holds
/// nothing rather than nothing at all, for good.
#[test]
fn a_cancelled_open_reports_that_the_warm_tier_holds_nothing() {
    use cayenne::disk_cache::{ProcessDiskCacheMetrics, process_disk_cache_metrics};
    crate::common::require_process_per_test("it registers the process disk cache");
    let started = Arc::new(tokio::sync::Notify::new());
    assert!(cayenne::disk_cache::register_opener({
        let started = Arc::clone(&started);
        move || async move {
            started.notify_one();
            std::future::pending::<()>().await;
        }
    }));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let first_catalog = tokio::spawn(cayenne::disk_cache::process_disk_cache_or_open());
        started.notified().await;
        assert!(
            process_disk_cache_metrics().is_none(),
            "while the open runs"
        );
        first_catalog.abort();
    });
    // Shutting the runtime down cancels the open's task.
    drop(runtime);
    assert!(
        matches!(
            process_disk_cache_metrics(),
            Some(ProcessDiskCacheMetrics::HoldsNothing)
        ),
        "after the open was cancelled"
    );
}
