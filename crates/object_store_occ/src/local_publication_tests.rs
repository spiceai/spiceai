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

//! Exact filesystem interleavings and sync faults inaccessible through SQL.

use std::sync::atomic::{AtomicBool, Ordering};

use object_store::{ObjectStoreExt, UpdateVersion};

use super::*;

struct Gate {
    entered: AtomicBool,
    released: parking_lot::Mutex<bool>,
    changed: parking_lot::Condvar,
}

struct Pause(Arc<Gate>);

impl Pause {
    fn new() -> Self {
        Self(Arc::new(Gate {
            entered: AtomicBool::new(false),
            released: parking_lot::Mutex::new(false),
            changed: parking_lot::Condvar::new(),
        }))
    }

    fn options(&self, mode: PutMode, phase: PublicationPhase) -> PutOptions {
        let gate = Arc::clone(&self.0);
        let mut options = PutOptions::from(mode);
        options
            .extensions
            .insert(PublicationHook(Arc::new(move |observed| {
                if observed == phase && !gate.entered.swap(true, Ordering::SeqCst) {
                    let mut released = gate.released.lock();
                    while !*released {
                        gate.changed.wait(&mut released);
                    }
                }
                Ok(())
            })));
        options
    }

    async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !self.0.entered.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("writer reached injected pause");
    }

    fn release(&self) {
        *self.0.released.lock() = true;
        self.0.changed.notify_all();
    }
}

impl Drop for Pause {
    fn drop(&mut self) {
        self.release();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_outside_locks_rechecks_a_superseded_etag() {
    for round in 0..16 {
        let directory = tempfile::tempdir().expect("directory");
        let first = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("first"));
        let second = LocalConditionalPut::new_durable(directory.path()).expect("second");
        let key = Path::from("partition/head");
        let initial = first.put(&key, "initial".into()).await.expect("initial");
        let version = UpdateVersion::from(initial);
        let pause = Pause::new();
        let options = pause.options(
            PutMode::Update(version.clone()),
            PublicationPhase::BeforeSync,
        );
        let writer = Arc::clone(&first);
        let task = tokio::spawn(async move {
            writer
                .put_opts(&Path::from("partition/head"), "stale".into(), options)
                .await
        });
        pause.entered().await;
        first
            .put(&Path::from("partition/sibling"), "sibling".into())
            .await
            .expect("same-client sibling progresses");
        second
            .put_opts(
                &key,
                "winner".into(),
                PutOptions::from(PutMode::Update(version)),
            )
            .await
            .expect("other client takes the same head");
        pause.release();
        assert!(
            matches!(
                task.await.expect("writer"),
                Err(ObjectStoreError::Precondition { .. })
            ),
            "round {round}"
        );
        assert_eq!(
            second
                .get(&key)
                .await
                .expect("get")
                .bytes()
                .await
                .expect("body")
                .as_ref(),
            b"winner",
            "round {round}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn newer_reserved_timestamp_does_not_replace_the_final_etag_check() {
    let directory = tempfile::tempdir().expect("directory");
    let earlier = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("earlier"));
    let later = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("later"));
    let key = Path::from("head");
    let initial = earlier.put(&key, "initial".into()).await.expect("initial");
    let version = UpdateVersion::from(initial);
    let first_pause = Pause::new();
    let options = first_pause.options(
        PutMode::Update(version.clone()),
        PublicationPhase::BeforeSync,
    );
    let writer = Arc::clone(&earlier);
    let first = tokio::spawn(async move {
        writer
            .put_opts(&Path::from("head"), "winner".into(), options)
            .await
    });
    first_pause.entered().await;
    let later_pause = Pause::new();
    let options = later_pause.options(PutMode::Update(version), PublicationPhase::BeforeSync);
    let writer = Arc::clone(&later);
    let second = tokio::spawn(async move {
        writer
            .put_opts(&Path::from("head"), "stale".into(), options)
            .await
    });
    later_pause.entered().await;
    first_pause.release();
    first
        .await
        .expect("first")
        .expect("earlier reservation publishes");
    later_pause.release();
    assert!(
        matches!(
            second.await.expect("second"),
            Err(ObjectStoreError::Precondition { .. })
        ),
        "a newer reserved timestamp must not permit a stale expected ETag"
    );
    assert_eq!(
        later
            .get(&key)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"winner"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reservation_rechecks_a_floor_advanced_after_stamping() {
    let directory = tempfile::tempdir().expect("directory");
    let first = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("first"));
    let second = LocalConditionalPut::new_durable(directory.path()).expect("second");
    let pause = Pause::new();
    let options = pause.options(PutMode::Create, PublicationPhase::Stamped);
    let writer = Arc::clone(&first);
    let task = tokio::spawn(async move {
        writer
            .put_opts(&Path::from("partition/first"), "first".into(), options)
            .await
    });
    pause.entered().await;
    let key = Path::from("partition/second");
    second
        .put(&key, "second".into())
        .await
        .expect("first sibling reservation");
    second
        .put(&key, "second".into())
        .await
        .expect("advance sibling reservation again");
    let later = second.head(&key).await.expect("later sibling");
    pause.release();
    let written = task.await.expect("first").expect("restamped publication");
    let result = first
        .get(&Path::from("partition/first"))
        .await
        .expect("get");
    assert_eq!(written.e_tag, result.meta.e_tag);
    assert!(
        result.meta.last_modified > later.last_modified,
        "a stale provisional stamp must not move the floor backward"
    );
    assert_eq!(result.bytes().await.expect("body").as_ref(), b"first");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn final_check_excludes_alias_updates_and_delete_recreate() {
    for spelling in ["head", "HEAD"] {
        let directory = tempfile::tempdir().expect("directory");
        let first = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("first"));
        let second = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("second"));
        let key = Path::from("partition/head");
        let initial = first.put(&key, "initial".into()).await.expect("initial");
        let alias = if directory
            .path()
            .join(format!("partition/{spelling}"))
            .exists()
        {
            spelling
        } else {
            "head"
        };
        eprintln!("filesystem alias requested={spelling} exercised={alias}");
        let version = UpdateVersion::from(initial);
        let pause = Pause::new();
        let options = pause.options(PutMode::Update(version.clone()), PublicationPhase::Checked);
        let writer = Arc::clone(&first);
        let task = tokio::spawn(async move {
            writer
                .put_opts(&Path::from("partition/head"), "winner".into(), options)
                .await
        });
        pause.entered().await;
        let alias_key = Path::from(format!("partition/{alias}"));
        let mut contender = Box::pin(second.put_opts(
            &alias_key,
            "loser".into(),
            PutOptions::from(PutMode::Update(version.clone())),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut contender)
                .await
                .is_err(),
            "alias writer bypassed the final lock"
        );
        let deleter = Arc::clone(&second);
        let mut deletion =
            tokio::spawn(async move { deleter.delete(&Path::from("partition/head")).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut deletion)
                .await
                .is_err(),
            "delete bypassed the final lock"
        );
        pause.release();
        task.await.expect("writer").expect("winner");
        assert!(matches!(
            contender.await,
            Err(ObjectStoreError::Precondition { .. } | ObjectStoreError::NotFound { .. })
        ));
        deletion.await.expect("deleter").expect("delete");
        second
            .put_opts(&key, "recreated".into(), PutOptions::from(PutMode::Create))
            .await
            .expect("recreate");
        assert!(matches!(
            second
                .put_opts(
                    &key,
                    "stale".into(),
                    PutOptions::from(PutMode::Update(version))
                )
                .await,
            Err(ObjectStoreError::Precondition { .. })
        ));
        assert_eq!(
            second
                .get(&key)
                .await
                .expect("get")
                .bytes()
                .await
                .expect("body")
                .as_ref(),
            b"recreated"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overwritten_preparation_reserves_a_new_timestamp() {
    let directory = tempfile::tempdir().expect("directory");
    let first = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("first"));
    let second = LocalConditionalPut::new_durable(directory.path()).expect("second");
    let key = Path::from("head");
    let pause = Pause::new();
    let options = pause.options(PutMode::Overwrite, PublicationPhase::BeforeSync);
    let writer = Arc::clone(&first);
    let task = tokio::spawn(async move {
        writer
            .put_opts(&Path::from("head"), "last".into(), options)
            .await
    });
    pause.entered().await;
    let earlier = second.put(&key, "earlier".into()).await.expect("earlier");
    let before = second.head(&key).await.expect("earlier metadata");
    pause.release();
    let written = task.await.expect("writer").expect("overwrite");
    let result = first.get(&key).await.expect("get");
    assert_ne!(written.e_tag, earlier.e_tag);
    assert_eq!(written.e_tag, result.meta.e_tag);
    assert!(result.meta.last_modified > before.last_modified);
    assert_eq!(result.bytes().await.expect("body").as_ref(), b"last");
}

#[tokio::test]
async fn failed_immutable_directory_sync_cannot_be_acknowledged_by_readback() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let key = Path::from("immutable/object");
    let mut options = PutOptions::default();
    options.extensions.insert(PublicationHook(Arc::new(|phase| {
        if phase == PublicationPhase::BeforeDirectorySync {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected directory sync failure",
            ));
        }
        Ok(())
    })));
    let error =
        crate::immutable::put_immutable_opts(&store, &key, Bytes::from_static(b"bytes"), options)
            .await
            .expect_err("visible but unsynced must not be acknowledged");
    assert!(
        error
            .to_string()
            .contains("injected directory sync failure")
    );
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("linked object")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"bytes"
    );
    crate::put_immutable(&store, &key, Bytes::from_static(b"bytes"))
        .await
        .expect("retry establishes durability of matching bytes");
    let error = crate::put_immutable(&store, &key, Bytes::from_static(b"other"))
        .await
        .expect_err("different bytes");
    assert!(matches!(error, ObjectStoreError::AlreadyExists { .. }));
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"bytes"
    );
}

#[tokio::test]
async fn immutable_matching_retry_requires_its_file_sync() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    let key = Path::from("immutable/object");
    crate::put_immutable(&store, &key, Bytes::from_static(b"bytes"))
        .await
        .expect("initial immutable");
    let mut options = PutOptions::default();
    options.extensions.insert(PublicationHook(Arc::new(|phase| {
        if phase == PublicationPhase::ExistingImmutableSync {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected existing-object sync failure",
            ));
        }
        Ok(())
    })));
    let error =
        crate::immutable::put_immutable_opts(&store, &key, Bytes::from_static(b"bytes"), options)
            .await
            .expect_err("matching read cannot replace durability confirmation");
    assert!(
        error
            .to_string()
            .contains("injected existing-object sync failure")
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
        b"bytes"
    );
}

#[tokio::test]
async fn cached_ancestry_does_not_acknowledge_new_unsynced_names() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    crate::put_immutable(
        &store,
        &Path::from("parent/first"),
        Bytes::from_static(b"first"),
    )
    .await
    .expect("establish parent ancestry");
    let key = Path::from("parent/second");
    let mut options = PutOptions::default();
    options.extensions.insert(PublicationHook(Arc::new(|phase| {
        if phase == PublicationPhase::BeforeDirectorySync {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected new-entry sync failure",
            ));
        }
        Ok(())
    })));
    let error =
        crate::immutable::put_immutable_opts(&store, &key, Bytes::from_static(b"second"), options)
            .await
            .expect_err("cached ancestors do not establish a new entry's durability");
    assert!(
        error
            .to_string()
            .contains("injected new-entry sync failure")
    );
    crate::put_immutable(&store, &key, Bytes::from_static(b"second"))
        .await
        .expect("retry syncs the existing new entry");
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"second"
    );
}

#[tokio::test]
async fn cached_parent_does_not_skip_a_new_floor_directory_entry() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
    crate::put_immutable(
        &store,
        &Path::from("parent/immutable"),
        Bytes::from_static(b"bytes"),
    )
    .await
    .expect("establish ancestry without a floor");
    assert!(!directory.path().join("parent/.spice-occ-lock").exists());
    let key = Path::from("parent/head");
    let mut options = PutOptions::from(PutMode::Create);
    options.extensions.insert(PublicationHook(Arc::new(|phase| {
        if phase == PublicationPhase::FloorDirectorySync {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected floor-name sync failure",
            ));
        }
        Ok(())
    })));
    let error = store
        .put_opts(&key, "head".into(), options)
        .await
        .expect_err("a new floor name must be synced even with cached ancestry");
    assert!(
        error
            .to_string()
            .contains("injected floor-name sync failure")
    );
    assert!(matches!(
        store.head(&key).await,
        Err(ObjectStoreError::NotFound { .. })
    ));
    store
        .put(&key, "head".into())
        .await
        .expect("retry establishes floor durability before publication");
    assert_eq!(
        store
            .get(&key)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"head"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failure_before_local_delivery_still_requires_durable_readback() {
    use object_store_sim::{
        Op,
        fault::{Fault, FaultStore},
    };
    let directory = tempfile::tempdir().expect("directory");
    let store = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("store"));
    let pause = Pause::new();
    let creator_options = pause.options(PutMode::Create, PublicationPhase::Linked);
    let creator = Arc::clone(&store);
    let task = tokio::spawn(async move {
        crate::immutable::put_immutable_opts(
            creator.as_ref(),
            &Path::from("immutable/object"),
            Bytes::from_static(b"bytes"),
            creator_options,
        )
        .await
    });
    pause.entered().await;
    let inner: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let wrapper = FaultStore::new(inner);
    wrapper.arm(Op::Create, |_| true, Fault::Fail);
    let mut options = PutOptions::default();
    options.extensions.insert(PublicationHook(Arc::new(|phase| {
        if phase == PublicationPhase::BeforeDirectorySync {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected readback durability failure",
            ));
        }
        Ok(())
    })));
    let error = crate::immutable::put_immutable_opts(
        &wrapper,
        &Path::from("immutable/object"),
        Bytes::from_static(b"bytes"),
        options,
    )
    .await
    .expect_err("readback after a wrapper refused delivery must still establish local durability");
    assert!(
        error
            .to_string()
            .contains("injected readback durability failure")
    );
    pause.release();
    task.await.expect("creator").expect("create");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immutable_retry_helps_a_creator_paused_before_directory_sync() {
    let directory = tempfile::tempdir().expect("directory");
    let first = Arc::new(LocalConditionalPut::new_durable(directory.path()).expect("first"));
    let second = LocalConditionalPut::new_durable(directory.path()).expect("second");
    let pause = Pause::new();
    let options = pause.options(PutMode::Create, PublicationPhase::Linked);
    let writer = Arc::clone(&first);
    let task = tokio::spawn(async move {
        crate::immutable::put_immutable_opts(
            writer.as_ref(),
            &Path::from("new/parents/object"),
            Bytes::from_static(b"bytes"),
            options,
        )
        .await
    });
    pause.entered().await;
    crate::put_immutable(
        &second,
        &Path::from("new/parents/object"),
        Bytes::from_static(b"bytes"),
    )
    .await
    .expect("helper syncs the linked object and all ancestor entries");
    assert!(
        !task.is_finished(),
        "creator remains paused while helper acknowledges"
    );
    pause.release();
    task.await.expect("creator").expect("create");
    assert_eq!(
        second
            .get(&Path::from("new/parents/object"))
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body")
            .as_ref(),
        b"bytes"
    );
}

#[tokio::test]
async fn mutable_io_failures_preserve_known_and_unknown_publication_outcomes() {
    for phase in [
        PublicationPhase::FloorSync,
        PublicationPhase::FloorDirectorySync,
        PublicationPhase::BeforeSync,
        PublicationPhase::Checked,
        PublicationPhase::BeforeDirectorySync,
    ] {
        let directory = tempfile::tempdir().expect("directory");
        let store = LocalConditionalPut::new_durable(directory.path()).expect("store");
        let key = Path::from("head");
        let initial = store.put(&key, "initial".into()).await.expect("initial");
        let version = UpdateVersion::from(initial);
        // Exercise cold durability knowledge, including a required floor-name
        // sync, without removing any already-published object or lock.
        let store = LocalConditionalPut::new_durable(directory.path()).expect("cold writer");
        let mut options = PutOptions::from(PutMode::Update(version.clone()));
        options
            .extensions
            .insert(PublicationHook(Arc::new(move |observed| {
                if phase == observed {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "injected publication I/O failure",
                    ));
                }
                Ok(())
            })));
        let error = store
            .put_opts(&key, "attempt".into(), options)
            .await
            .expect_err("injected failure");
        assert!(matches!(error, ObjectStoreError::Generic { .. }));
        let observed = store
            .get(&key)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("body");
        if phase == PublicationPhase::BeforeDirectorySync {
            assert_eq!(
                observed.as_ref(),
                b"attempt",
                "publication happened before the failing directory sync"
            );
            assert!(matches!(
                store
                    .put_opts(
                        &key,
                        "stale".into(),
                        PutOptions::from(PutMode::Update(version))
                    )
                    .await,
                Err(ObjectStoreError::Precondition { .. })
            ));
        } else {
            assert_eq!(
                observed.as_ref(),
                b"initial",
                "prepublication failure must leave the old object untouched"
            );
            store
                .put_opts(
                    &key,
                    "successor".into(),
                    PutOptions::from(PutMode::Update(version)),
                )
                .await
                .expect("old version is still current");
            assert_eq!(
                store
                    .get(&key)
                    .await
                    .expect("get")
                    .bytes()
                    .await
                    .expect("body")
                    .as_ref(),
                b"successor"
            );
        }
    }
}

fn names_in(directory: &std::path::Path) -> Vec<String> {
    let mut names = std::fs::read_dir(directory)
        .expect("read the directory")
        .map(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

/// The staged files in `directory`: names with a `#<n>` suffix, `n` from 1.
/// `#0` is an object's lock, not a staged write.
fn staged_in(directory: &std::path::Path) -> Vec<String> {
    names_in(directory)
        .into_iter()
        .filter(|name| {
            name.rsplit_once('#')
                .and_then(|(_, number)| number.parse::<u64>().ok())
                .is_some_and(|number| number > 0)
        })
        .collect()
}

/// A create of `objects/object` under `root`, as the store queues it. The
/// receiver is returned so the reply's sender stays open.
fn create_request(
    root: &std::path::Path,
    bytes: &'static [u8],
    immutable: bool,
) -> (
    Publication,
    tokio::sync::oneshot::Receiver<Result<PutResult, ObjectStoreError>>,
) {
    let mut options = PutOptions::from(PutMode::Create);
    if immutable {
        options.extensions.insert(ImmutableCreate);
    }
    let (reply, result) = tokio::sync::oneshot::channel();
    let request = Publication {
        location: Path::from("objects/object"),
        path: root.join("objects/object"),
        payload: bytes.into(),
        options,
        prepared: None,
        lock_deadline: None,
        ready_at: Instant::now(),
        reply,
    };
    (request, result)
}

/// A write's staged file is gone once its outcome is final, while the request
/// that staged it is still alive. The worker replies after `publish` returns
/// and drops the request after replying, so a caller that lists the directory
/// as soon as its write is acknowledged must find no staged file of it. An
/// immutable create links its staged file into place and a refused one leaves
/// it, so no rename clears either. Neither takes the directory's lock, so the
/// object is the only name in its directory.
#[test]
fn a_final_outcome_leaves_no_staged_file_while_its_request_is_alive() {
    let directory = tempfile::tempdir().expect("directory");
    let root = std::fs::canonicalize(directory.path()).expect("canonical root");
    let object = root.join("objects/object");
    let durability = Durability::default();

    let (mut created, _created_reply) = create_request(&root, b"bytes", true);
    let published = publish(&root, &root, true, &durability, &mut created);
    assert!(
        matches!(
            published,
            Ok(PutResult {
                e_tag: None,
                version: None,
                extensions: _,
            })
        ),
        "an immutable create publishes without a tag or a version: {published:?}"
    );
    assert_eq!(
        names_in(&root.join("objects")),
        ["object"],
        "a published create leaves its object and nothing staged"
    );

    let (mut refused, _refused_reply) = create_request(&root, b"other", true);
    let outcome = publish(&root, &root, true, &durability, &mut refused);
    assert!(
        matches!(
            outcome,
            Err(PublishError::Store {
                source: ObjectStoreError::AlreadyExists { .. }
            })
        ),
        "different bytes at an immutable key are refused: {outcome:?}"
    );
    assert_eq!(
        names_in(&root.join("objects")),
        ["object"],
        "a refused create leaves nothing of its own"
    );
    assert_eq!(std::fs::read(&object).expect("read the object"), b"bytes");
}

/// A write that finds the directory's lock held keeps its staged file, and
/// publishes that file once the lock is free. The create is a mutable one: it
/// publishes under the directory's lock, which an immutable create never takes.
#[test]
fn a_retry_keeps_its_staged_file_and_publishes_it() {
    let directory = tempfile::tempdir().expect("directory");
    let root = std::fs::canonicalize(directory.path()).expect("canonical root");
    let durability = Durability::default();
    let (mut request, _reply) = create_request(&root, b"bytes", false);
    let lock = open_lock_file(&publication_lock_path(&root, &request.location))
        .expect("open the directory's lock");
    lock.lock().expect("hold the directory's lock");

    let waiting = publish(&root, &root, true, &durability, &mut request);
    assert!(
        matches!(waiting, Err(PublishError::Retry)),
        "a held lock asks for a retry: {waiting:?}"
    );
    assert_eq!(
        names_in(&root.join("objects")),
        [".spice-occ-lock", "object#1"],
        "the retry keeps its staged file beside the lock"
    );

    lock.unlock().expect("release the directory's lock");
    let published = publish(&root, &root, true, &durability, &mut request);
    assert!(
        matches!(
            published,
            Ok(PutResult {
                e_tag: Some(_),
                version: None,
                extensions: _,
            })
        ),
        "the retry publishes and reports the object's tag: {published:?}"
    );
    assert_eq!(
        staged_in(&root.join("objects")),
        Vec::<String>::new(),
        "the published retry leaves nothing staged"
    );
    assert_eq!(
        std::fs::read(root.join("objects/object")).expect("read the object"),
        b"bytes"
    );
}
