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

//! Real-filesystem publication interleavings that cannot be forced through SQL.
#![expect(
    clippy::expect_used,
    reason = "integration assertions describe each operation"
)]

use std::sync::Arc;
use std::time::Duration;

use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion, path::Path};
use object_store_occ::LocalConditionalPut;
use object_store_occ::{ConditionalWriteError, Expected, conditional_put, put_immutable};

pub(crate) fn hold(path: &std::path::Path) -> std::fs::File {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .expect("open publication lock");
    file.lock().expect("hold publication lock");
    file
}

fn assert_reserved(error: object_store::Error, path: &Path) {
    match error {
        object_store::Error::Generic {
            store: "LocalConditionalPut",
            source,
        } => {
            assert_eq!(
                source.to_string(),
                format!("path {path} is reserved for the conditional-write lock")
            );
        }
        other => panic!("expected a reserved-name error for {path}, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_object_lock_excludes_its_writer_without_blocking_a_sibling() {
    let directory = tempfile::tempdir().expect("directory");
    let store = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("store"));
    let key = Path::from("partition/head");
    let initial = store
        .put(&key, "before".into())
        .await
        .expect("initial head");
    let held = hold(&directory.path().join("partition/head#0"));
    let writer = Arc::clone(&store);
    let mut pending = tokio::spawn(async move {
        writer
            .put_opts(
                &Path::from("partition/head"),
                "after".into(),
                PutOptions::from(PutMode::Update(UpdateVersion::from(initial))),
            )
            .await
    });
    store
        .put(&Path::from("partition/sibling"), "sibling".into())
        .await
        .expect("sibling publication");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err(),
        "a conditional write must not publish under its held object lock"
    );
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("head")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"before"
    );
    held.unlock().expect("release object lock");
    let written = pending.await.expect("writer task").expect("publication");
    let result = store.get(&key).await.expect("new head");
    assert_eq!(written.e_tag, result.meta.e_tag);
    assert_eq!(result.bytes().await.expect("body").as_ref(), b"after");
    assert_eq!(
        store
            .get(&Path::from("partition/sibling"))
            .await
            .expect("sibling")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"sibling"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn contended_objects_do_not_exhaust_the_filesystem_workers() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let keys: Vec<_> = (0..16)
        .map(|i| Path::from(format!("partition/head-{i}")))
        .collect();
    for key in &keys {
        store.put(key, "before".into()).await.expect("initialize");
    }
    let held: Vec<_> = (0..16)
        .map(|i| hold(&directory.path().join(format!("partition/head-{i}#0"))))
        .collect();
    let mut waiting: Vec<_> = keys
        .iter()
        .map(|key| Box::pin(store.put(key, "after".into())))
        .collect();
    for write in &mut waiting {
        assert!(
            futures::poll!(write).is_pending(),
            "writer must wait for its held object lock"
        );
    }
    tokio::time::timeout(
        Duration::from_secs(2),
        store.put(&Path::from("partition/sibling"), "sibling".into()),
    )
    .await
    .expect("contended keys must not monopolize workers")
    .expect("sibling");
    for key in &keys {
        assert_eq!(
            store
                .get(key)
                .await
                .expect("held head")
                .bytes()
                .await
                .expect("body")
                .as_ref(),
            b"before"
        );
    }
    for guard in held {
        guard.unlock().expect("release");
    }
    for result in futures::future::join_all(waiting).await {
        result.expect("unblocked publication");
    }
    for key in &keys {
        assert_eq!(
            store
                .get(key)
                .await
                .expect("head")
                .bytes()
                .await
                .expect("body")
                .as_ref(),
            b"after"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lock_timeout_is_not_a_conflict_and_cannot_publish_later() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let key = Path::from("partition/head");
    let initial = store.put(&key, "before".into()).await.expect("initialize");
    let held = hold(&directory.path().join("partition/head#0"));
    let expected = Expected::at_version(UpdateVersion::from(initial)).expect("version");
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        conditional_put(&store, &key, "must-not-publish".into(), &expected),
    )
    .await
    .expect("bounded lock wait")
    .expect_err("held lock");
    match error {
        ConditionalWriteError::Store {
            source: object_store::Error::Generic { source, .. },
            ..
        } => {
            assert_eq!(
                source
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::TimedOut)
            );
        }
        other => panic!("acquisition timeout must be a storage error, not a conflict: {other:?}"),
    }
    held.unlock().expect("release");
    conditional_put(&store, &key, "acknowledged".into(), &expected)
        .await
        .expect("same-key conditional barrier must still match the initial version after timeout");
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("head")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"acknowledged"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immutable_create_bypasses_publication_locks_and_compares_exact_bytes() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    std::fs::create_dir(directory.path().join("immutable")).expect("parent");
    let guards = [
        hold(&directory.path().join(".spice-object-store-occ.lock")),
        hold(&directory.path().join("immutable/.spice-occ-lock")),
        hold(&directory.path().join("immutable/.spice-occ-lock#0")),
        hold(&directory.path().join("immutable/object#0")),
    ];
    let key = Path::from("immutable/object");
    tokio::time::timeout(
        Duration::from_secs(2),
        put_immutable(&store, &key, bytes::Bytes::from_static(b"immutable")),
    )
    .await
    .expect("immutable create must not acquire mutable publication locks")
    .expect("create");
    put_immutable(&store, &key, bytes::Bytes::from_static(b"immutable"))
        .await
        .expect("identical retry");
    assert!(matches!(
        put_immutable(&store, &key, bytes::Bytes::from_static(b"different")).await,
        Err(object_store::Error::AlreadyExists { .. })
    ));
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"immutable"
    );
    for guard in guards {
        guard.unlock().expect("release");
    }
}

#[tokio::test]
async fn generic_create_keeps_mutable_publication_exclusion() {
    let directory = tempfile::tempdir().expect("directory");
    std::fs::create_dir(directory.path().join("partition")).expect("parent");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let held = hold(&directory.path().join("partition/head#0"));
    let key = Path::from("partition/head");
    let mut create =
        Box::pin(store.put_opts(&key, "mutable".into(), PutOptions::from(PutMode::Create)));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut create)
            .await
            .is_err(),
        "generic Create must not enter the immutable bypass"
    );
    assert!(matches!(
        store.head(&key).await,
        Err(object_store::Error::NotFound { .. })
    ));
    held.unlock().expect("release");
    let created = create.await.expect("create");
    let result = store.get(&key).await.expect("get");
    assert_eq!(created.e_tag, result.meta.e_tag);
    assert_eq!(result.bytes().await.expect("body").as_ref(), b"mutable");
}

#[tokio::test]
async fn immutable_forwarding_wrapper_resolves_a_lost_durable_response() {
    use object_store_sim::{
        Op,
        fault::{Fault, FaultStore},
    };
    let directory = tempfile::tempdir().expect("directory");
    let backends: Vec<Arc<dyn ObjectStore>> = vec![
        Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("local")),
        Arc::new(object_store::memory::InMemory::new()),
    ];
    for inner in backends {
        let wrapper = FaultStore::new(Arc::clone(&inner));
        let key = Path::from("immutable/wrapped");
        wrapper.arm(Op::Create, |_| true, Fault::DropResponse);
        put_immutable(&wrapper, &key, bytes::Bytes::from_static(b"durable"))
            .await
            .expect("lost response after durable completion");
        assert_eq!(
            inner
                .get(&key)
                .await
                .expect("get")
                .bytes()
                .await
                .expect("body")
                .as_ref(),
            b"durable"
        );
    }
}

#[tokio::test]
async fn immutable_comparison_checks_every_buffer_including_the_last_byte() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let key = Path::from("immutable/multi-buffer");
    let bytes = bytes::Bytes::from(vec![b'a'; 3 * 8192 + 1]);
    put_immutable(&store, &key, bytes.clone())
        .await
        .expect("create");
    put_immutable(&store, &key, bytes.clone())
        .await
        .expect("identical buffers");
    for index in [0, 8192, bytes.len() - 1] {
        let mut changed = bytes.to_vec();
        changed[index] = b'b';
        assert!(
            matches!(
                put_immutable(&store, &key, changed.into()).await,
                Err(object_store::Error::AlreadyExists { .. })
            ),
            "mismatch at byte {index}"
        );
        assert_eq!(
            store
                .get(&key)
                .await
                .expect("get")
                .bytes()
                .await
                .expect("body"),
            bytes
        );
    }
}

#[tokio::test]
async fn object_locks_fit_the_existing_staging_filename_limit() {
    // APFS and ext4 permit a 255-byte component. Staging and the object lock
    // each append exactly two bytes to this 253-byte object name.
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let name = "x".repeat(253);
    let key = Path::from(name.as_str());
    let created = store.put(&key, "before".into()).await.expect("long name");
    let updated = store
        .put_opts(
            &key,
            "after".into(),
            PutOptions::from(PutMode::Update(UpdateVersion::from(created))),
        )
        .await
        .expect("long-name conditional update");
    let result = store.get(&key).await.expect("get");
    assert_eq!(updated.e_tag, result.meta.e_tag);
    assert_eq!(result.bytes().await.expect("body").as_ref(), b"after");
    assert!(directory.path().join(format!("{name}#0")).is_file());
}

#[tokio::test]
async fn literal_hash_object_names_do_not_collide_with_lock_files() {
    // LocalFileSystem reserves a numeric suffix after the FIRST '#'. These
    // nonnumeric suffixes are valid existing object names, including '#0'.
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let key = Path::parse("partition/head#tag").expect("literal hash key");
    let sibling = Path::parse("partition/head#tag#0").expect("literal hash sibling");
    let created = store
        .put(&key, "before".into())
        .await
        .expect("first object");
    store
        .put(&sibling, "sibling".into())
        .await
        .expect("valid pre-existing suffix must remain writable");
    let updated = store
        .put_opts(
            &key,
            "after".into(),
            PutOptions::from(PutMode::Update(UpdateVersion::from(created))),
        )
        .await
        .expect("update first object");
    let result = store.get(&key).await.expect("get");
    assert_eq!(updated.e_tag, result.meta.e_tag);
    assert_eq!(result.bytes().await.expect("body").as_ref(), b"after");
    assert_eq!(
        store
            .get(&sibling)
            .await
            .expect("sibling")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"sibling"
    );
    let mut listed = store
        .list(Some(&Path::from("partition")))
        .map_ok(|m| m.location.to_string())
        .try_collect::<Vec<_>>()
        .await
        .expect("list");
    listed.sort();
    assert_eq!(listed, vec![key.to_string(), sibling.to_string()]);
    store.delete(&key).await.expect("delete first");
    assert_eq!(
        store
            .get(&sibling)
            .await
            .expect("sibling survives")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"sibling"
    );
}

#[tokio::test]
async fn preexisting_directory_at_a_lock_sibling_is_preserved() {
    let directory = tempfile::tempdir().expect("directory");
    std::fs::create_dir_all(directory.path().join("partition/head#0"))
        .expect("existing user directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let child = Path::parse("partition/head#0/child").expect("child");
    store
        .put(&child, "child".into())
        .await
        .expect("existing directory remains usable");
    let key = Path::from("partition/head");
    let initial = store
        .put(&key, "before".into())
        .await
        .expect("head beside directory");
    store
        .put_opts(
            &key,
            "after".into(),
            PutOptions::from(PutMode::Update(UpdateVersion::from(initial))),
        )
        .await
        .expect("conditional update uses directory barrier");
    store.delete(&key).await.expect("delete head");
    assert_eq!(
        store
            .get(&child)
            .await
            .expect("child survives")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"child"
    );
    assert!(directory.path().join("partition/head#0").is_dir());
}

#[tokio::test]
async fn reservation_lock_sibling_directory_keeps_existing_objects_usable() {
    for component in [
        ".spice-occ-lock#0",
        ".SPICE-OCC-LOCK#0",
        ".\u{017f}PICE-OCC-LOC\u{212a}#0",
    ] {
        let directory = tempfile::tempdir().expect("directory");
        let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
        let child = Path::parse(format!("partition/{component}/child")).expect("child");
        store
            .put(&child, "child".into())
            .await
            .expect("existing directory remains usable");
        let key = Path::from("partition/head");
        let initial = store
            .put(&key, "before".into())
            .await
            .expect("head beside reservation-sibling directory");
        let version = UpdateVersion::from(initial);
        let updated = store
            .put_opts(
                &key,
                "after".into(),
                PutOptions::from(PutMode::Update(version.clone())),
            )
            .await
            .expect("conditional update uses directory barrier");
        let actual = store.get(&key).await.expect("updated head");
        assert_eq!(updated.e_tag, actual.meta.e_tag);
        assert_eq!(actual.bytes().await.expect("body").as_ref(), b"after");
        assert!(matches!(
            store
                .put_opts(
                    &key,
                    "stale".into(),
                    PutOptions::from(PutMode::Update(version)),
                )
                .await,
            Err(object_store::Error::Precondition { .. })
        ));
        store.delete(&key).await.expect("delete head");
        assert_eq!(
            store
                .get(&child)
                .await
                .expect("existing child survives")
                .bytes()
                .await
                .expect("child body")
                .as_ref(),
            b"child"
        );
        store.delete(&child).await.expect("delete child");
        assert!(matches!(
            store.get(&child).await,
            Err(object_store::Error::NotFound { .. })
        ));
        store
            .put(&key, "recreated".into())
            .await
            .expect("head remains writable after child deletion");
        assert_eq!(
            store
                .get(&key)
                .await
                .expect("recreated head")
                .bytes()
                .await
                .expect("recreated body")
                .as_ref(),
            b"recreated"
        );
        assert!(
            directory
                .path()
                .join(format!("partition/{component}"))
                .is_dir()
        );
    }
}

#[tokio::test]
async fn literal_hash_staging_stays_out_of_object_listings() {
    let directory = tempfile::tempdir().expect("directory");
    std::fs::create_dir(directory.path().join("partition")).expect("parent");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let held = hold(&directory.path().join("partition/.spice-occ-lock#0"));
    let key = Path::parse("partition/head#tag").expect("literal hash key");
    let mut pending = Box::pin(store.put(&key, "staged".into()));
    assert!(futures::poll!(&mut pending).is_pending());
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let staged = std::fs::read_dir(directory.path().join("partition"))
                .expect("directory")
                .map(|entry| entry.expect("entry").file_name())
                .any(|name| {
                    name.as_encoded_bytes().contains(&b'#')
                        && !name.as_encoded_bytes().ends_with(b"#0")
                });
            if staged {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("writer staged before waiting for reservation");
    let listed = store
        .list(Some(&Path::from("partition")))
        .try_collect::<Vec<_>>()
        .await
        .expect("list");
    held.unlock().expect("release");
    pending.await.expect("publication");
    assert_eq!(
        listed,
        Vec::<object_store::ObjectMeta>::new(),
        "unpublished staging is not an object"
    );
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"staged"
    );
}

#[tokio::test]
async fn immutable_reclamation_does_not_leave_per_object_locks() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    for index in 0..32 {
        let key = Path::from(format!("immutable/object-{index}"));
        put_immutable(&store, &key, bytes::Bytes::from_static(b"bytes"))
            .await
            .expect("create");
        store.delete(&key).await.expect("reclaim");
    }
    let names = std::fs::read_dir(directory.path().join("immutable"))
        .expect("directory")
        .map(|e| e.expect("entry").file_name())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![std::ffi::OsString::from(".spice-occ-lock")],
        "reclaimed immutable objects must not accumulate per-key locks"
    );
    assert_eq!(
        store
            .list(Some(&Path::from("immutable")))
            .try_collect::<Vec<_>>()
            .await
            .expect("list"),
        Vec::<object_store::ObjectMeta>::new()
    );
}

#[tokio::test]
async fn reserved_lock_aliases_cannot_replace_or_expose_internal_files() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let object = Path::from("partition/head");
    store.put(&object, "head".into()).await.expect("initialize");
    let legacy = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(directory.path().join(".spice-object-store-occ.lock"))
        .expect("legacy lock");
    legacy.lock_shared().expect("hold legacy inode shared");
    for spelling in [
        ".SPICE-OBJECT-STORE-OCC.LOCK",
        "partition/.SPICE-OCC-LOCK",
        "partition/.\u{017f}PICE-OCC-LOC\u{212a}",
        "partition/head#0",
        "partition/.SPICE-OCC-LOCK/nested",
    ] {
        let alias = Path::parse(spelling).expect("raw filesystem alias");
        let written = tokio::time::timeout(
            Duration::from_secs(1),
            store.put(&alias, "replacement".into()),
        )
        .await
        .expect("reserved aliases must not enter publication retry loops");
        assert_reserved(
            written.expect_err("reserved alias must not be writable"),
            &alias,
        );
        assert!(
            matches!(
                store.get(&alias).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "reserved alias {spelling} must not be readable"
        );
        assert!(matches!(
            store.get_ranges(&alias, &[0..1, 1..2]).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert_reserved(
            store.delete(&alias).await.expect_err("reserved delete"),
            &alias,
        );
        assert_reserved(
            store
                .copy(&object, &alias)
                .await
                .expect_err("reserved copy"),
            &alias,
        );
        assert_reserved(
            store
                .rename(&object, &alias)
                .await
                .expect_err("reserved rename"),
            &alias,
        );
        assert_reserved(
            store
                .put_multipart(&alias)
                .await
                .expect_err("reserved multipart"),
            &alias,
        );
        assert_reserved(
            put_immutable(&store, &alias, bytes::Bytes::from_static(b"replacement"))
                .await
                .expect_err("reserved immutable"),
            &alias,
        );
    }
    assert_eq!(
        std::fs::read(directory.path().join(".spice-object-store-occ.lock"))
            .expect("legacy contents"),
        b""
    );
    assert_eq!(
        std::fs::read(directory.path().join("partition/.spice-occ-lock")).expect("floor contents"),
        b""
    );
    legacy.unlock().expect("release");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            legacy.metadata().expect("locked inode").ino(),
            std::fs::metadata(directory.path().join(".spice-object-store-occ.lock"))
                .expect("current inode")
                .ino(),
            "an alias must never replace the locked inode"
        );
    }
    assert_eq!(
        store
            .get(&object)
            .await
            .expect("head")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"head"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_objects_reserve_distinct_monotonic_directory_timestamps() {
    check_concurrent_reservations(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_objects_reserve_distinct_timestamps_with_reservation_directory() {
    check_concurrent_reservations(true).await;
}

async fn check_concurrent_reservations(reservation_directory: bool) {
    let directory = tempfile::tempdir().expect("directory");
    if reservation_directory {
        std::fs::create_dir_all(directory.path().join("partition/.spice-occ-lock#0"))
            .expect("existing reservation-sibling directory");
    }
    let store = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("store"));
    let writers = (0..32).map(|index| {
        let store = Arc::clone(&store);
        async move {
            let key = Path::from(format!("partition/object-{index}"));
            let written = store
                .put(&key, format!("value-{index}").into())
                .await
                .expect("create");
            let read = store.get(&key).await.expect("get");
            assert_eq!(written.e_tag, read.meta.e_tag);
            let time = read.meta.last_modified.timestamp_micros();
            assert_eq!(
                read.bytes().await.expect("body").as_ref(),
                format!("value-{index}").as_bytes()
            );
            time
        }
    });
    let mut stamps = futures::future::join_all(writers).await;
    stamps.sort_unstable();
    stamps.dedup();
    assert_eq!(
        stamps.len(),
        32,
        "every reservation must have its own timestamp at ETag resolution"
    );
    let floor = std::fs::metadata(directory.path().join("partition/.spice-occ-lock"))
        .expect("floor")
        .modified()
        .expect("floor time");
    let latest = i64::try_from(
        floor
            .duration_since(std::time::UNIX_EPOCH)
            .expect("epoch")
            .as_micros(),
    )
    .expect("microseconds");
    assert_eq!(
        Some(&latest),
        stamps.last(),
        "the persistent floor must never move backward"
    );
}

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn child(directory: &std::path::Path, mode: &str, index: usize, tag: &str) -> ChildGuard {
    ChildGuard(
        std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "local_publication::publication_child",
                "--nocapture",
            ])
            .env("SPICE_LOCAL_PUBLICATION_CHILD", mode)
            .env("SPICE_LOCAL_PUBLICATION_DIRECTORY", directory)
            .env("SPICE_LOCAL_PUBLICATION_INDEX", index.to_string())
            .env("SPICE_LOCAL_PUBLICATION_ETAG", tag)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("publication child"),
    )
}

async fn ready(directory: &std::path::Path, count: usize) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !(0..count).all(|i| directory.join(format!("ready-{i}")).exists()) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("all children reached their publication gate");
}

async fn child_finished(child: &mut ChildGuard) -> std::process::ExitStatus {
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(status) = child.0.try_wait().expect("poll child") {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    if let Ok(status) = result {
        status
    } else {
        use std::io::Read;
        child.0.kill().expect("kill timed-out child");
        child.0.wait().expect("reap timed-out child");
        let mut stderr = String::new();
        child
            .0
            .stderr
            .as_mut()
            .expect("stderr")
            .read_to_string(&mut stderr)
            .expect("read stderr");
        panic!("publication child exceeded 20s and was killed: {stderr}");
    }
}

#[test]
fn publication_child() {
    let Ok(mode) = std::env::var("SPICE_LOCAL_PUBLICATION_CHILD") else {
        return;
    };
    let directory = std::path::PathBuf::from(
        std::env::var_os("SPICE_LOCAL_PUBLICATION_DIRECTORY").expect("directory"),
    );
    let index = std::env::var("SPICE_LOCAL_PUBLICATION_INDEX").expect("index");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let store = LocalConditionalPut::new_durable(&directory).expect("store");
    let key = Path::from("partition/head");
    std::fs::write(directory.join(format!("ready-{index}")), b"ready").expect("ready");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !directory.join("go").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "parent did not release children"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let bytes = bytes::Bytes::from(format!("value-{index}"));
    let result = runtime.block_on(async {
        if mode == "immutable" {
            put_immutable(&store, &key, bytes).await
        } else {
            store
                .put_opts(
                    &key,
                    bytes.into(),
                    PutOptions::from(PutMode::Update(UpdateVersion {
                        e_tag: Some(std::env::var("SPICE_LOCAL_PUBLICATION_ETAG").expect("tag")),
                        version: None,
                    })),
                )
                .await
                .map(|_| ())
        }
    });
    let outcome = match result {
        Ok(()) => "winner",
        Err(object_store::Error::Precondition { .. }) if mode == "cas" => "conflict",
        Err(object_store::Error::AlreadyExists { .. }) if mode == "immutable" => "conflict",
        other => panic!("unexpected child outcome: {other:?}"),
    };
    std::fs::write(directory.join(format!("outcome-{index}")), outcome).expect("outcome");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_process_cas_and_immutable_create_have_exactly_one_winner() {
    for mode in ["cas", "immutable"] {
        for round in 0..8 {
            let directory = tempfile::tempdir().expect("directory");
            let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
            let key = Path::from("partition/head");
            let tag = if mode == "cas" {
                store
                    .put(&key, "initial".into())
                    .await
                    .expect("initial")
                    .e_tag
                    .expect("tag")
            } else {
                String::new()
            };
            let mut children: Vec<_> = (0..8)
                .map(|i| child(directory.path(), mode, i, &tag))
                .collect();
            ready(directory.path(), children.len()).await;
            std::fs::write(directory.path().join("go"), b"go").expect("release");
            let mut winner = None;
            for (index, child) in children.iter_mut().enumerate() {
                let status = child_finished(child).await;
                if !status.success() {
                    use std::io::Read;
                    let mut stderr = String::new();
                    child
                        .0
                        .stderr
                        .as_mut()
                        .expect("stderr")
                        .read_to_string(&mut stderr)
                        .expect("read stderr");
                    panic!("{mode} round {round} child {index}: {status}: {stderr}");
                }
                let outcome =
                    std::fs::read_to_string(directory.path().join(format!("outcome-{index}")))
                        .expect("outcome");
                match outcome.as_str() {
                    "winner" => assert!(
                        winner.replace(index).is_none(),
                        "two winners for {mode} round {round}"
                    ),
                    "conflict" => {}
                    other => panic!("unexpected outcome: {other}"),
                }
            }
            let winner = winner.expect("one winner");
            assert_eq!(
                store
                    .get(&key)
                    .await
                    .expect("get")
                    .bytes()
                    .await
                    .expect("body")
                    .as_ref(),
                format!("value-{winner}").as_bytes(),
                "{mode} round {round}"
            );
            eprintln!("{mode} round={round} winners=1 winner={winner} exact_bytes=true");
        }
    }
}
