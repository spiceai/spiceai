/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Wrapper around [`LocalFileSystem`] that adds conditional put support.
//!
//! [`LocalFileSystem`] returns [`Error::NotImplemented`] for `PutMode::Update`,
//! which breaks any code relying on optimistic concurrency control (`ETag`s) for
//! file-based scheduler state.
//!
//! Mutable puts stage their bytes, reserve a unique timestamp, sync outside
//! publication locks, and recheck the precondition under an object lock before
//! rename/link. The directory's `.spice-occ-lock` modification time is a
//! monotonically increasing `ETag` floor, advanced under `.spice-occ-lock#0`.
//! Both are held only for reservation; fsync and coarse-clock waits hold no
//! publication lock. The floor inode and its name are synced before a durable
//! version can become visible. An overtaken same-key timestamp is reserved again.
//!
//! Each mutable key's stable lock is its literal filesystem name plus `#0`,
//! in the same parent directory. Filesystem case folding and normalization
//! therefore apply equally to objects and locks. `LocalFileSystem` staging
//! starts at `#1`; all numeric staging suffixes are excluded from listings.
//! These locks are never removed: unlinking one would allow concurrent holders
//! of different inodes. The native numeric staging suffix `#0` is reserved.
//! Roots and live directory ancestry must likewise never be moved, removed or
//! replaced. Stop all users and reopen stores after external namespace changes;
//! cached durable ancestry is valid only for that stable namespace lifetime.
//! Existing literal-`#` object names and lock-sibling directories instead use
//! the directory barrier, so the new lock name never strands their data.
//! A directory at the reservation-lock sibling uses that same exclusive
//! directory barrier for reservation, without replacing the directory.
//!
//! Lock order is legacy root shared, legacy directory shared, then either the
//! timestamp reservation exclusive or the object exclusive, never both. An old
//! writer's exclusive directory lock excludes either phase. A paused new final
//! object publisher does not exclude unrelated keys, but a paused reservation
//! holder still blocks new timestamp reservations in that directory.
//!
//! Workers reschedule contended requests without releasing their admission
//! permits or restaging bytes. Queueing is by object; each acquisition phase
//! has a five-second contention budget. This bounds lock waiting, not I/O or
//! the whole request. Accepted writes may finish after caller cancellation or
//! Tokio shutdown; only an acquisition error proves that attempt did not publish.
//!
//! [`crate::put_immutable`] explicitly opts exclusively immutable keys into
//! synced, no-replace hard-link creation without publication locks. Identical
//! retries help establish durability; different bytes are refused. A normal
//! `PutMode::Create`, including mutable heads and leases, never takes that path.
//!
//! Deletes use the same object lock. Copies, renames and multipart uploads are
//! delegated and must not mutate keys guarded by conditional puts. A durable
//! store syncs their published files/directories where supported.
//!
//! [`LocalFileSystem`]: object_store::local::LocalFileSystem
//! [`Error::NotImplemented`]: object_store::Error::NotImplemented

use std::fmt::{self, Display, Formatter};
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use snafu::Snafu;

use crate::immutable::{DurableRead, ImmutableCreate};
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as ObjectStoreError, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum PublicationPhase {
    Stamped,
    FloorSync,
    FloorDirectorySync,
    ExistingImmutableSync,
    BeforeSync,
    Checked,
    Linked,
    BeforeDirectorySync,
}

#[cfg(test)]
#[derive(Clone)]
struct PublicationHook(Arc<dyn Fn(PublicationPhase) -> io::Result<()> + Send + Sync>);

#[cfg(test)]
fn publication_hook(options: &PutOptions, phase: PublicationPhase) -> Result<(), ObjectStoreError> {
    options
        .extensions
        .get::<PublicationHook>()
        .map_or(Ok(()), |hook| (hook.0)(phase).map_err(worker_error))
}

/// Wraps a [`LocalFileSystem`] to add `PutMode::Update` support.
///
/// Mutable puts retain the ordinary local file representation and
/// `LocalFileSystem` `ETags`. Cross-process locks protect the shared timestamp
/// floor and final conditional publication; neither holds file synchronization.
/// See the module documentation for compatibility and immutable-write rules.
pub struct LocalConditionalPut {
    inner: Arc<LocalFileSystem>,
    /// The directory object keys are relative to: the store's directory, or
    /// `/` for a store keyed by absolute paths.
    root: PathBuf,
    /// The store's directory: it holds the root lock, and a put syncs the
    /// directories it created up to it.
    base: PathBuf,
    durable: bool,
    /// The queue the workers publish from.
    writes: Arc<WriteQueue>,
}

/// Filesystem workers never wait for another process's lock: a contended
/// request is rescheduled so an unrelated key can use the worker.
const WRITE_WORKERS: usize = 8;
const PENDING_PER_OBJECT: usize = WRITE_WORKERS;
const LOCK_WAIT: Duration = Duration::from_secs(5);
const LOCK_POLL: Duration = Duration::from_millis(1);

#[derive(Debug, Snafu)]
enum PublicationError {
    #[snafu(display(
        "Failed to write object '{path}': local writes remained busy for {timeout:?}. Retry after pending writes complete or stalled writers resume or exit. See https://github.com/spiceai/spiceai/blob/trunk/crates/object_store_occ/README.md#concurrency-control"
    ))]
    LockTimeout { path: String, timeout: Duration },
}

fn lock_timeout(location: &Path) -> ObjectStoreError {
    worker_error(io::Error::new(
        io::ErrorKind::TimedOut,
        PublicationError::LockTimeout {
            path: location.to_string(),
            timeout: LOCK_WAIT,
        },
    ))
}

#[derive(Debug, Snafu)]
enum PublishError {
    #[snafu(display("Publication is waiting for a lock"))]
    Retry,
    #[snafu(display("{source}"))]
    Store { source: ObjectStoreError },
}

impl From<ObjectStoreError> for PublishError {
    fn from(source: ObjectStoreError) -> Self {
        Self::Store { source }
    }
}

struct Prepared {
    staging: Staging,
    metadata: std::fs::Metadata,
    /// A globally reserved, synced timestamp, or None when preparation must
    /// be retried because a newer same-key version overtook this one.
    modified: Option<SystemTime>,
}

struct Publication {
    location: Path,
    path: PathBuf,
    payload: PutPayload,
    options: PutOptions,
    prepared: Option<Prepared>,
    lock_deadline: Option<Instant>,
    ready_at: Instant,
    reply: tokio::sync::oneshot::Sender<Result<PutResult, ObjectStoreError>>,
}

struct Queued {
    key: PathBuf,
    publication: Publication,
    // Retained through retries: rescheduling must not admit unbounded payloads.
    admitted: tokio::sync::OwnedSemaphorePermit,
}

#[derive(Default)]
struct WriteQueueState {
    queued: std::collections::VecDeque<Queued>,
    publishing: std::collections::HashSet<PathBuf>,
    closed: bool,
}

#[derive(Default)]
struct WriteQueue {
    state: parking_lot::Mutex<WriteQueueState>,
    changed: parking_lot::Condvar,
    admission: parking_lot::Mutex<std::collections::HashMap<PathBuf, Arc<tokio::sync::Semaphore>>>,
    durability: Durability,
}

/// Cache only successful directory-entry durability, never version contents.
/// Internal locks are never removed while the store is live. Including the
/// path and inode prevents unrelated aliases or directories sharing a cache
/// entry; platforms without a stable inode identity take the uncached path.
type DurableEntry = (PathBuf, u64, u64);

#[derive(Default)]
struct Durability {
    floors: parking_lot::Mutex<std::collections::HashSet<DurableEntry>>,
    directories: parking_lot::Mutex<std::collections::HashSet<DurableEntry>>,
}

impl WriteQueue {
    fn take(&self) -> Option<Queued> {
        let mut state = self.state.lock();
        loop {
            let now = Instant::now();
            let mut seen = std::collections::HashSet::new();
            let free = state.queued.iter().position(|entry| {
                // A retry keeps its position ahead of newer writes to its key.
                seen.insert(&entry.key)
                    && !state.publishing.contains(&entry.key)
                    && entry.publication.ready_at <= now
            });
            if let Some(entry) = free.and_then(|index| state.queued.remove(index)) {
                state.publishing.insert(entry.key.clone());
                return Some(entry);
            }
            if state.closed && state.queued.is_empty() {
                return None;
            }
            if let Some(next) = state
                .queued
                .iter()
                .filter(|entry| !state.publishing.contains(&entry.key))
                .map(|entry| entry.publication.ready_at)
                .min()
            {
                self.changed.wait_for(
                    &mut state,
                    next.saturating_duration_since(now).max(LOCK_POLL),
                );
            } else {
                self.changed.wait(&mut state);
            }
        }
    }

    fn admission(&self, key: &std::path::Path) -> Arc<tokio::sync::Semaphore> {
        Arc::clone(
            self.admission
                .lock()
                .entry(key.to_path_buf())
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(PENDING_PER_OBJECT))),
        )
    }

    fn release_admission(&self, key: &std::path::Path) {
        let mut admission = self.admission.lock();
        if admission.get(key).is_some_and(|bound| {
            Arc::strong_count(bound) == 1 && bound.available_permits() == PENDING_PER_OBJECT
        }) {
            admission.remove(key);
        }
    }

    fn finish(&self, key: &std::path::Path) {
        self.state.lock().publishing.remove(key);
        self.changed.notify_all();
    }

    fn retry(&self, mut entry: Queued) {
        entry.publication.ready_at = Instant::now() + LOCK_POLL;
        let mut state = self.state.lock();
        state.publishing.remove(&entry.key);
        state.queued.push_front(entry);
        self.changed.notify_all();
    }

    fn push(&self, entry: Queued) {
        self.state.lock().queued.push_back(entry);
        self.changed.notify_all();
    }

    fn close(&self) {
        self.state.lock().closed = true;
        self.changed.notify_all();
    }
}

fn worker_error(source: impl std::error::Error + Send + Sync + 'static) -> ObjectStoreError {
    ObjectStoreError::Generic {
        store: "LocalConditionalPut",
        source: Box::new(source),
    }
}

fn is_publication_lock(location: &Path) -> bool {
    // Reserve the case-equivalent spellings too, even on a case-sensitive
    // filesystem. Otherwise an alias can replace a locked inode on APFS.
    // Upper/lower expansion also covers Unicode aliases of ASCII letters,
    // including long s and the Kelvin sign. This is a conservative reservation,
    // not a general-purpose filesystem collation or object-key normalization.
    location.filename().is_some_and(|name| {
        name.split_once('#')
            .is_some_and(|(_, suffix)| suffix == "0")
    }) || location.parts().any(|part| {
        let name = part.as_ref();
        if name.is_ascii() {
            name.eq_ignore_ascii_case(".spice-occ-lock")
                || name.eq_ignore_ascii_case(".spice-object-store-occ.lock")
        } else {
            let folded: String = name
                .chars()
                .flat_map(char::to_uppercase)
                .flat_map(char::to_lowercase)
                .collect();
            matches!(
                folded.as_str(),
                ".spice-occ-lock" | ".spice-object-store-occ.lock"
            )
        }
    })
}

/// A lock name in the SAME directory follows that filesystem's case folding
/// and Unicode normalization, just as the object's name does. #0 is excluded
/// from `LocalFileSystem` listings; staging starts at #1, never #0. Its length
/// is the same as the shortest staging name, including at `NAME_MAX`.
fn object_lock_path(path: &std::path::Path) -> PathBuf {
    if has_staging_delimiter(path) {
        return path.parent().unwrap_or(path).join(".spice-occ-lock");
    }
    let mut name = path.as_os_str().to_owned();
    name.push("#0");
    PathBuf::from(name)
}

fn has_staging_delimiter(path: &std::path::Path) -> bool {
    path.file_name()
        .is_some_and(|name| name.as_encoded_bytes().contains(&b'#'))
}

fn needs_directory_barrier(path: &std::path::Path) -> bool {
    // A literal '#' before the lock suffix would put it outside the native
    // staging namespace and could collide with an existing valid object.
    // A pre-existing directory at the sibling name must remain usable too.
    has_staging_delimiter(path) || object_lock_path(path).is_dir()
}

fn try_lock_file(
    path: &std::path::Path,
    shared: bool,
    deadline: Instant,
    location: &Path,
) -> Result<std::fs::File, PublishError> {
    if Instant::now() >= deadline {
        return Err(lock_timeout(location).into());
    }
    let file = open_lock_file(path)?;
    let result = if shared {
        file.try_lock_shared()
    } else {
        file.try_lock()
    };
    match result {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(PublishError::Retry),
        Err(std::fs::TryLockError::Error(source)) => Err(worker_error(source).into()),
    }
}

fn open_lock_file(path: &std::path::Path) -> Result<std::fs::File, ObjectStoreError> {
    let open = || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
    };
    match open() {
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(worker_error)?;
            }
            open()
        }
        opened => opened,
    }
    .map_err(worker_error)
}

fn reserved_lock_error(location: &Path) -> ObjectStoreError {
    ObjectStoreError::Generic {
        store: "LocalConditionalPut",
        source: format!("path {location} is reserved for the conditional-write lock").into(),
    }
}

/// One lock file per directory. Equivalent store roots then share it, and
/// deleting an object does not leave a lock behind for every key.
fn publication_lock_path(root: &std::path::Path, location: &Path) -> PathBuf {
    let object_path = root.join(location.as_ref());
    object_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(root)
        .join(".spice-occ-lock")
}

/// Runs on its own thread with blocking filesystem calls. The lock and
/// publication have one owner, even when the caller drops its future or shuts
/// its runtime down. Closing the queue drains accepted writes and exits.
fn write_worker(root: &std::path::Path, base: &std::path::Path, durable: bool, queue: &WriteQueue) {
    while let Some(mut entry) = queue.take() {
        let result = publish(
            root,
            base,
            durable,
            &queue.durability,
            &mut entry.publication,
        );
        match result {
            Err(PublishError::Retry) => {
                entry
                    .publication
                    .lock_deadline
                    .get_or_insert_with(|| Instant::now() + LOCK_WAIT);
                queue.retry(entry);
            }
            result => {
                queue.finish(&entry.key);
                drop(entry.admitted);
                queue.release_admission(&entry.key);
                // Cancellation is an unknown outcome, not an abort.
                let _ = entry
                    .publication
                    .reply
                    .send(result.map_err(|error| match error {
                        PublishError::Store { source } => source,
                        PublishError::Retry => {
                            worker_error(io::Error::other("publication retry escaped worker"))
                        }
                    }));
            }
        }
    }
}

/// How far past the directory's last publication a staged version's
/// modification time is moved: the `ETag`'s resolution. A filesystem that
/// cannot store it waits for the clock instead.
const STAMP_STEP: Duration = Duration::from_micros(1);

/// How long a filesystem with coarse timestamps, such as FAT's two seconds,
/// may wait for the clock to pass the floor.
const COARSE_TIMESTAMP_WAIT: Duration = Duration::from_secs(5);

const COARSE_TIMESTAMP_POLL: Duration = Duration::from_millis(1);

/// A file whose modification time can be read and set: the staged file, or a
/// test double for a filesystem with coarse timestamps.
trait Timestamped {
    fn modified(&self) -> io::Result<SystemTime>;
    fn set_modified(&self, time: SystemTime) -> io::Result<()>;
}

impl Timestamped for std::fs::File {
    fn modified(&self) -> io::Result<SystemTime> {
        self.metadata()?.modified()
    }

    fn set_modified(&self, time: SystemTime) -> io::Result<()> {
        std::fs::File::set_modified(self, time)
    }
}

/// `LocalFileSystem` reads an unavailable modification time as the epoch.
fn mtime_or_epoch(metadata: &std::fs::Metadata) -> SystemTime {
    metadata.modified().unwrap_or(UNIX_EPOCH)
}

fn micros(time: SystemTime) -> u64 {
    let micros = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros();
    u64::try_from(micros).unwrap_or(u64::MAX)
}

#[cfg(unix)]
fn inode(metadata: &std::fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::ino(metadata)
}

#[cfg(not(unix))]
fn inode(_metadata: &std::fs::Metadata) -> u64 {
    0
}

/// The `ETag` `LocalFileSystem` reports for a file with this metadata and
/// modification time. `put_returns_the_etag_head_reports` pins the two
/// together.
fn local_etag(metadata: &std::fs::Metadata, modified: SystemTime) -> String {
    format!(
        "\"{:x}-{:x}-{:x}\"",
        inode(metadata),
        micros(modified),
        metadata.len()
    )
}

/// Removes a staged file when dropped, unless a rename moved it into place:
/// its name is then free for another writer's staged file.
struct Staging {
    path: PathBuf,
    renamed: bool,
}

impl Drop for Staging {
    fn drop(&mut self) {
        if !self.renamed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Writes the payload to a new `{path}#{n}` file beside the target: the name
/// `LocalFileSystem` gives its own staged uploads and leaves out of listings.
fn stage(
    path: &std::path::Path,
    payload: &PutPayload,
) -> Result<(std::fs::File, Staging, bool), ObjectStoreError> {
    // Native listings hide only a numeric suffix after the first '#'. A
    // literal '#' in an object name must not make its unpublished stage visible.
    let hidden_base = has_staging_delimiter(path).then(|| path.with_file_name(".spice-occ-lock"));
    let staging_base = hidden_base.as_deref().unwrap_or(path);
    let mut suffix = 1_u64;
    let mut created_parent = false;
    let (mut file, staging) = loop {
        let mut staging = staging_base.as_os_str().to_owned();
        staging.push(format!("#{suffix}"));
        let staging = PathBuf::from(staging);
        match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&staging)
        {
            Ok(file) => {
                break (
                    file,
                    Staging {
                        path: staging,
                        renamed: false,
                    },
                );
            }
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists => suffix += 1,
            Err(source) if source.kind() == io::ErrorKind::NotFound && !created_parent => {
                let parent = path.parent().ok_or_else(|| worker_error(source))?;
                std::fs::create_dir_all(parent).map_err(worker_error)?;
                created_parent = true;
            }
            Err(source) => return Err(worker_error(source)),
        }
    };
    payload
        .iter()
        .try_for_each(|chunk| file.write_all(chunk))
        .map_err(worker_error)?;
    Ok((file, staging, created_parent))
}

#[derive(Clone, Copy)]
enum SyncKind {
    Floor,
    FloorDirectory,
    Staged,
    PublishedDirectory,
    ExistingImmutable,
}

/// The injection surrounds the actual sync operation, so removing a required
/// sync at a call site also removes its failure and fails the regression test.
fn sync_file(
    file: &std::fs::File,
    sync: Option<(&PutOptions, SyncKind)>,
) -> Result<(), ObjectStoreError> {
    #[cfg(test)]
    if let Some((options, kind)) = sync {
        let phase = match kind {
            SyncKind::Floor => PublicationPhase::FloorSync,
            SyncKind::FloorDirectory => PublicationPhase::FloorDirectorySync,
            SyncKind::Staged => PublicationPhase::BeforeSync,
            SyncKind::PublishedDirectory => PublicationPhase::BeforeDirectorySync,
            SyncKind::ExistingImmutable => PublicationPhase::ExistingImmutableSync,
        };
        publication_hook(options, phase)?;
    }
    #[cfg(not(test))]
    let _ = sync;
    file.sync_all().map_err(worker_error)
}

/// Makes a published name durable, including every ancestor through `root`.
/// An ancestor may have been created by a different, not-yet-synced writer;
/// observing that it exists does not establish its durability.
fn sync_directories(
    root: &std::path::Path,
    path: &std::path::Path,
    sync: Option<(&PutOptions, SyncKind)>,
) -> Result<(), ObjectStoreError> {
    let canonical = path
        .parent()
        .map(std::fs::canonicalize)
        .transpose()
        .map_err(worker_error)?;
    let mut directory = canonical.as_deref();
    while let Some(current) = directory {
        let handle = std::fs::File::open(current).map_err(worker_error)?;
        sync_file(&handle, sync)?;
        if current == root || !current.starts_with(root) {
            break;
        }
        directory = current.parent();
    }
    Ok(())
}

fn durable_entry(
    path: &std::path::Path,
    file: &std::fs::File,
) -> Result<Option<DurableEntry>, ObjectStoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = file.metadata().map_err(worker_error)?;
        Ok(Some((path.to_path_buf(), metadata.dev(), metadata.ino())))
    }
    #[cfg(not(unix))]
    {
        let _ = (path, file);
        Ok(None)
    }
}

fn sync_ancestors(
    durability: &Durability,
    root: &std::path::Path,
    path: &std::path::Path,
    sync: Option<(&PutOptions, SyncKind)>,
) -> Result<(), ObjectStoreError> {
    let parent = path
        .parent()
        .ok_or_else(|| worker_error(io::Error::other("object has no parent directory")))?;
    let parent = std::fs::canonicalize(parent).map_err(worker_error)?;
    let directory = std::fs::File::open(&parent).map_err(worker_error)?;
    let identity = durable_entry(&parent, &directory)?;
    let established = identity
        .as_ref()
        .is_some_and(|id| durability.directories.lock().contains(id));
    if established {
        // The ancestry is durable, but this publication's new entry is not.
        sync_file(&directory, sync)?;
    } else {
        sync_directories(root, path, sync)?;
        if let Some(identity) = identity {
            durability.directories.lock().insert(identity);
        }
    }
    Ok(())
}

fn sync_floor(
    durability: &Durability,
    root: &std::path::Path,
    path: &std::path::Path,
    floor: &std::fs::File,
    options: &PutOptions,
) -> Result<(), ObjectStoreError> {
    // Every reserved version still requires the floor inode's latest timestamp
    // to be synced. Only its already-durable name and ancestry can be reused.
    sync_file(floor, Some((options, SyncKind::Floor)))?;
    let identity = durable_entry(path, floor)?;
    let established = identity
        .as_ref()
        .is_some_and(|id| durability.floors.lock().contains(id));
    if !established {
        sync_ancestors(
            durability,
            root,
            path,
            Some((options, SyncKind::FloorDirectory)),
        )?;
        if let Some(identity) = identity {
            durability.floors.lock().insert(identity);
        }
    }
    Ok(())
}

/// Moves the staged file's stored modification time, `written`, past `floor`
/// at the `ETag`'s microsecond resolution, and returns the stored time.
fn stamp(
    staged: &impl Timestamped,
    written: SystemTime,
    floor: SystemTime,
) -> io::Result<SystemTime> {
    let floor_micros = micros(floor);
    if micros(written) > floor_micros {
        return Ok(written);
    }
    staged.set_modified(UNIX_EPOCH + Duration::from_micros(floor_micros) + STAMP_STEP)?;
    let stored = staged.modified()?;
    if micros(stored) > floor_micros {
        return Ok(stored);
    }
    // No time just past the floor survives this filesystem's resolution. A
    // larger step would put the version ahead of the clock, and every write
    // faster than the resolution would push it further ahead, while heartbeat
    // and retention checks read the modification time as when it was written.
    // So wait for the clock to pass the floor. This thread is the dedicated
    // writer, not a Tokio worker.
    let deadline = Instant::now() + COARSE_TIMESTAMP_WAIT;
    loop {
        staged.set_modified(SystemTime::now())?;
        let stored = staged.modified()?;
        if micros(stored) > floor_micros {
            return Ok(stored);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "the filesystem kept its modification time at or before the directory's last publication for {COARSE_TIMESTAMP_WAIT:?}, so its ETag could repeat an earlier version's; keep this state on a filesystem that stores sub-second timestamps"
            )));
        }
        std::thread::sleep(COARSE_TIMESTAMP_POLL);
    }
}

fn current_metadata(path: &std::path::Path) -> Result<Option<std::fs::Metadata>, ObjectStoreError> {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(None),
        Ok(metadata) => Ok(Some(metadata)),
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(worker_error(source)),
    }
}

fn check_precondition(
    location: &Path,
    options: &PutOptions,
    current: Option<&std::fs::Metadata>,
) -> Result<(), PublishError> {
    match (&options.mode, current) {
        (PutMode::Create, Some(_)) => {
            return Err(ObjectStoreError::AlreadyExists {
                path: location.to_string(),
                source: "an object already exists at this path".into(),
            }
            .into());
        }
        (PutMode::Update(_), None) => {
            return Err(ObjectStoreError::NotFound {
                path: location.to_string(),
                source: "no object exists at this path".into(),
            }
            .into());
        }
        (PutMode::Update(expected), Some(current)) => {
            // LocalFileSystem supplies ETags but no object version IDs.
            let found = local_etag(current, mtime_or_epoch(current));
            if expected.e_tag.as_deref() != Some(found.as_str()) {
                return Err(ObjectStoreError::Precondition {
                    path: location.to_string(),
                    source: format!(
                        "ETag mismatch: expected {:?}, found {:?}",
                        expected.e_tag,
                        Some(found)
                    )
                    .into(),
                }
                .into());
            }
        }
        _ => {}
    }

    Ok(())
}

/// Lock order: legacy root shared -> legacy directory shared -> either
/// timestamp reservation exclusive OR object exclusive, never both. Old
/// writers take the directory exclusively and therefore exclude both phases.
fn compatibility_guards(
    root: &std::path::Path,
    base: &std::path::Path,
    location: &Path,
    deadline: Instant,
    directory_exclusive: bool,
) -> Result<(std::fs::File, std::fs::File), PublishError> {
    let legacy = try_lock_file(
        &base.join(".spice-object-store-occ.lock"),
        true,
        deadline,
        location,
    )?;
    let directory = try_lock_file(
        &publication_lock_path(root, location),
        !directory_exclusive,
        deadline,
        location,
    )?;
    Ok((legacy, directory))
}

/// Publishes a write, staging it first unless a retry already has. Every
/// outcome but a retry is final, and a final outcome removes the write's
/// staged file before this returns. The worker replies only after that, so a
/// caller that lists the directory as soon as its write is acknowledged finds
/// no staged file of that write in it. A retry keeps its staged file and
/// publishes it later.
fn publish(
    root: &std::path::Path,
    base: &std::path::Path,
    durable: bool,
    durability: &Durability,
    request: &mut Publication,
) -> Result<PutResult, PublishError> {
    let result = publish_once(root, base, durable, durability, request);
    if !matches!(result, Err(PublishError::Retry)) {
        // A rename has already moved the staged file into place. A create
        // linked it, immutable or not, and a refused write left it: the guard
        // removes it.
        request.prepared = None;
    }
    result
}

fn publish_once(
    root: &std::path::Path,
    base: &std::path::Path,
    durable: bool,
    durability: &Durability,
    request: &mut Publication,
) -> Result<PutResult, PublishError> {
    if request.prepared.is_none() {
        let (file, staging, _) = stage(&request.path, &request.payload)?;
        let metadata = file.metadata().map_err(worker_error)?;
        drop(file);
        request.prepared = Some(Prepared {
            staging,
            metadata,
            modified: None,
        });
    }
    let prepared = request
        .prepared
        .as_mut()
        .ok_or_else(|| worker_error(io::Error::other("publication was not staged")))?;
    if request
        .options
        .extensions
        .get::<ImmutableCreate>()
        .is_some()
    {
        let result = publish_immutable(
            base,
            durable,
            durability,
            &request.location,
            &request.path,
            prepared,
            &request.options,
        );
        return result.map_err(Into::into);
    }
    if prepared.modified.is_none() {
        // This read is advisory. Only the reservation guard makes the floor
        // authoritative. Coarse-clock waiting and all fsyncs are outside locks.
        let floor_file = open_lock_file(&publication_lock_path(root, &request.location))?;
        let current = current_metadata(&request.path)?;
        let floor = current
            .as_ref()
            .map_or(
                mtime_or_epoch(&floor_file.metadata().map_err(worker_error)?),
                mtime_or_epoch,
            )
            .max(mtime_or_epoch(
                &floor_file.metadata().map_err(worker_error)?,
            ));
        let staged = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&prepared.staging.path)
            .map_err(worker_error)?;
        let modified = stamp(&staged, staged.modified().map_err(worker_error)?, floor)
            .map_err(worker_error)?;
        #[cfg(test)]
        publication_hook(&request.options, PublicationPhase::Stamped)?;
        {
            let deadline = request
                .lock_deadline
                .unwrap_or_else(|| Instant::now() + LOCK_WAIT);
            let floor_path = publication_lock_path(root, &request.location);
            let reservation_path = object_lock_path(&floor_path);
            let (_legacy, mut directory) =
                compatibility_guards(root, base, &request.location, deadline, false)?;
            let _reservation =
                match try_lock_file(&reservation_path, false, deadline, &request.location) {
                    Ok(guard) => Some(guard),
                    Err(PublishError::Store { .. }) if reservation_path.is_dir() => {
                        // An existing public directory cannot become a lock file.
                        // Drop shared exclusion before taking it exclusively; never
                        // upgrade a held shared lock or wait while holding it.
                        drop(directory);
                        directory = try_lock_file(&floor_path, false, deadline, &request.location)?;
                        None
                    }
                    Err(error) => return Err(error),
                };
            let current = current_metadata(&request.path)?;
            check_precondition(&request.location, &request.options, current.as_ref())?;
            let floor = mtime_or_epoch(&directory.metadata().map_err(worker_error)?);
            let floor = current
                .as_ref()
                .map_or(floor, |m| floor.max(mtime_or_epoch(m)));
            if micros(modified) <= micros(floor) {
                return Err(PublishError::Retry);
            }
            // Reservation consumes a timestamp even if the write later loses.
            // Other reservations and old writers can only increase this floor.
            directory.set_modified(modified).map_err(worker_error)?;
        }
        request.lock_deadline = None;
        if durable {
            // Sync the floor inode itself, not just the name in its parent.
            // A concurrent increase can only persist a still safer floor.
            // The floor's directory entry must survive too, even if a reader
            // observes the object before its own directory sync completes.
            // These independent syncs must both finish before publication.
            // Overlap their I/O instead of serializing two storage latencies.
            // At most one helper exists per active filesystem worker; scoped
            // joining retains every borrowed file and option through completion.
            let floor_path = publication_lock_path(root, &request.location);
            std::thread::scope(|scope| {
                let floor_sync = std::thread::Builder::new()
                    .name("occ-floor-sync".into())
                    .spawn_scoped(scope, || {
                        sync_floor(durability, base, &floor_path, &floor_file, &request.options)
                    })
                    .map_err(worker_error)?;
                let staged_result = sync_file(&staged, Some((&request.options, SyncKind::Staged)));
                let floor_result = floor_sync.join().map_err(|_| {
                    worker_error(io::Error::other("timestamp floor sync worker panicked"))
                })?;
                floor_result?;
                staged_result
            })?;
        }
        drop(staged);
        prepared.modified = Some(modified);
    }
    let modified = prepared
        .modified
        .ok_or_else(|| worker_error(io::Error::other("publication timestamp was not reserved")))?;
    {
        let deadline = request
            .lock_deadline
            .unwrap_or_else(|| Instant::now() + LOCK_WAIT);
        let directory_exclusive = needs_directory_barrier(&request.path);
        let (_legacy, _directory) =
            compatibility_guards(root, base, &request.location, deadline, directory_exclusive)?;
        let _object = if directory_exclusive {
            None
        } else {
            Some(try_lock_file(
                &object_lock_path(&request.path),
                false,
                deadline,
                &request.location,
            )?)
        };
        let current = current_metadata(&request.path)?;
        check_precondition(&request.location, &request.options, current.as_ref())?;
        if current
            .as_ref()
            .is_some_and(|m| micros(mtime_or_epoch(m)) >= micros(modified))
        {
            prepared.modified = None;
            return Err(PublishError::Retry);
        }
        #[cfg(test)]
        publication_hook(&request.options, PublicationPhase::Checked)?;
        let linked = if matches!(request.options.mode, PutMode::Create) {
            std::fs::hard_link(&prepared.staging.path, &request.path)
        } else {
            std::fs::rename(&prepared.staging.path, &request.path)
                .inspect(|()| prepared.staging.renamed = true)
        };
        linked.map_err(|source| {
            if source.kind() == io::ErrorKind::AlreadyExists {
                ObjectStoreError::AlreadyExists {
                    path: request.location.to_string(),
                    source: Box::new(source),
                }
            } else {
                worker_error(source)
            }
        })?;
    }
    #[cfg(test)]
    publication_hook(&request.options, PublicationPhase::Linked)?;
    if durable {
        sync_ancestors(
            durability,
            base,
            &request.path,
            Some((&request.options, SyncKind::PublishedDirectory)),
        )?;
    }
    Ok(PutResult {
        e_tag: Some(local_etag(&prepared.metadata, modified)),
        version: None,
        extensions: object_store::Extensions::default(),
    })
}

fn publish_immutable(
    base: &std::path::Path,
    durable: bool,
    durability: &Durability,
    location: &Path,
    path: &std::path::Path,
    prepared: &Prepared,
    options: &PutOptions,
) -> Result<PutResult, ObjectStoreError> {
    if !matches!(options.mode, PutMode::Create) {
        return Err(worker_error(io::Error::other(
            "immutable publication requires create mode",
        )));
    }
    let mut staged = std::fs::File::open(&prepared.staging.path).map_err(worker_error)?;
    if durable {
        sync_file(&staged, Some((options, SyncKind::Staged)))?;
    }
    match std::fs::hard_link(&prepared.staging.path, path) {
        Ok(()) => {}
        Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
            let mut existing = std::fs::File::open(path).map_err(worker_error)?;
            let size = prepared.metadata.len();
            let mut equal = existing.metadata().map_err(worker_error)?.len() == size;
            let mut remaining = size;
            let mut left = [0_u8; 8192];
            let mut right = [0_u8; 8192];
            while equal && remaining > 0 {
                let count = usize::try_from(remaining.min(8192)).map_err(worker_error)?;
                existing
                    .read_exact(&mut left[..count])
                    .map_err(worker_error)?;
                staged
                    .read_exact(&mut right[..count])
                    .map_err(worker_error)?;
                equal = left[..count] == right[..count];
                remaining -= u64::try_from(count).map_err(worker_error)?;
            }
            if !equal {
                return Err(ObjectStoreError::AlreadyExists {
                    path: location.to_string(),
                    source: "immutable object already exists with different bytes".into(),
                });
            }
            // Help a creator that linked the object but stopped before syncing
            // it. Reading matching bytes alone cannot establish durability.
            if durable {
                sync_file(&existing, Some((options, SyncKind::ExistingImmutable)))?;
            }
        }
        Err(source) => return Err(worker_error(source)),
    }
    #[cfg(test)]
    publication_hook(options, PublicationPhase::Linked)?;
    if durable {
        sync_ancestors(
            durability,
            base,
            path,
            Some((options, SyncKind::PublishedDirectory)),
        )?;
    }
    // Immutable callers never receive a version to use for later mutation.
    Ok(PutResult {
        e_tag: None,
        version: None,
        extensions: object_store::Extensions::default(),
    })
}

fn delete_local(
    root: &std::path::Path,
    base: &std::path::Path,
    durable: bool,
    durability: &Durability,
    location: &Path,
    path: &std::path::Path,
) -> Result<(), ObjectStoreError> {
    let deadline = Instant::now() + LOCK_WAIT;
    loop {
        let attempt = (|| -> Result<(), PublishError> {
            let (_legacy, directory) = compatibility_guards(root, base, location, deadline, false)?;
            let object_path = object_lock_path(path);
            // Immutable keys never allocated a mutable-object lock. Do not
            // leave one behind for every reclaimed batch: briefly exclude
            // all mutable publication instead. Rechecking under that barrier
            // also covers a first mutable writer that raced this observation.
            let _guard = if !has_staging_delimiter(path) && object_path.is_file() {
                try_lock_file(&object_path, false, deadline, location)?
            } else {
                drop(directory);
                try_lock_file(
                    &publication_lock_path(root, location),
                    false,
                    deadline,
                    location,
                )?
            };
            std::fs::remove_file(path).map_err(|source| {
                if source.kind() == io::ErrorKind::NotFound {
                    ObjectStoreError::NotFound {
                        path: location.to_string(),
                        source: Box::new(source),
                    }
                } else {
                    worker_error(source)
                }
            })?;
            Ok(())
        })();
        match attempt {
            Ok(()) => {
                if durable {
                    sync_file(
                        &open_lock_file(&publication_lock_path(root, location))?,
                        None,
                    )?;
                    sync_ancestors(durability, base, path, None)?;
                }
                return Ok(());
            }
            Err(PublishError::Retry) => std::thread::sleep(LOCK_POLL),
            Err(PublishError::Store { source }) => return Err(source),
        }
    }
}

/// The nearest ancestor of `path` that exists now, or `base`: the directories
/// below it that a write creates are synced into their parents afterwards.
async fn existing_ancestor(
    path: PathBuf,
    base: PathBuf,
) -> Result<(PathBuf, Option<PathBuf>), ObjectStoreError> {
    tokio::task::spawn_blocking(move || {
        let existing = path
            .ancestors()
            .skip(1)
            .find(|ancestor| ancestor.is_dir() || *ancestor == base)
            .map(std::path::Path::to_path_buf);
        (path, existing)
    })
    .await
    .map_err(worker_error)
}

/// Makes the entry naming `path` durable: syncs `path`'s contents first when
/// `contents`, then its directory and each directory up to `existing` (the
/// nearest that existed before the write created any), so a directory the write
/// created is durable in its parent.
async fn sync_linked(
    path: PathBuf,
    existing: Option<PathBuf>,
    contents: bool,
) -> Result<(), ObjectStoreError> {
    tokio::task::spawn_blocking(move || -> Result<(), ObjectStoreError> {
        if contents {
            std::fs::File::open(&path)
                .and_then(|file| file.sync_all())
                .map_err(worker_error)?;
        }
        for directory in path.ancestors().skip(1) {
            std::fs::File::open(directory)
                .and_then(|handle| handle.sync_all())
                .map_err(worker_error)?;
            if existing.as_deref().is_none_or(|stop| directory == stop) {
                break;
            }
        }
        Ok(())
    })
    .await
    .map_err(worker_error)?
}

/// A multipart upload of a durable store: the upload is `LocalFileSystem`'s,
/// which writes a staged `{path}#{n}` file and renames it into place on
/// completion without syncing, so completion then syncs the file, its
/// directory, and each directory the upload created into its parent, up to the
/// nearest directory that existed when it started.
#[derive(Debug)]
struct DurableUpload {
    inner: Box<dyn MultipartUpload>,
    path: PathBuf,
    existing: Option<PathBuf>,
}

#[async_trait]
impl MultipartUpload for DurableUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult, ObjectStoreError> {
        let result = self.inner.complete().await?;
        sync_linked(self.path.clone(), self.existing.clone(), true).await?;
        Ok(result)
    }

    async fn abort(&mut self) -> Result<(), ObjectStoreError> {
        self.inner.abort().await
    }
}

impl std::fmt::Debug for LocalConditionalPut {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalConditionalPut")
            .field("root", &self.base)
            .finish_non_exhaustive()
    }
}

impl LocalConditionalPut {
    /// Creates a new `LocalConditionalPut` rooted at `root`.
    ///
    /// The directory at `root` must already exist; callers should create it
    /// beforehand (e.g. via `std::fs::create_dir_all`).
    ///
    /// # Errors
    ///
    /// Returns an error if the `LocalFileSystem` cannot be initialized
    /// (e.g. `root` does not exist or is not a directory).
    pub fn new(root: impl Into<PathBuf>) -> Result<Self, ObjectStoreError> {
        let root = root.into();
        let inner = LocalFileSystem::new_with_prefix(&root)?;
        Self::with_layout(inner, root.clone(), root, false)
    }

    /// Creates a `LocalConditionalPut` whose puts survive power loss: each
    /// staged file is synced before it is linked into place, and the directory
    /// entries that publish it are synced before the put returns.
    ///
    /// # Errors
    ///
    /// As [`LocalConditionalPut::new`].
    pub fn new_durable(root: impl Into<PathBuf>) -> Result<Self, ObjectStoreError> {
        let root = root.into();
        let inner = LocalFileSystem::new_with_prefix(&root)?;
        Self::with_layout(inner, root.clone(), root, true)
    }

    /// A durable store over directory `directory` whose object keys are
    /// absolute paths without the leading `/`, as the paths of `file://` URLs
    /// are: `var/spice/state/cayenne/v1/head` for `/var/spice/state/cayenne/v1/head`.
    /// A local location is then keyed as an S3 store is keyed from its bucket's
    /// root, so a `file://` URL under it names the same object an `s3://` URL
    /// under a bucket names. `directory` holds the store's root lock, and a put
    /// syncs the directories it created up to `directory`. Keep the keys under
    /// `directory`.
    ///
    /// # Errors
    ///
    /// Returns an error if the store's writers cannot be started.
    pub fn new_durable_keyed_by_absolute_path(
        directory: impl Into<PathBuf>,
    ) -> Result<Self, ObjectStoreError> {
        Self::with_layout(
            LocalFileSystem::new(),
            PathBuf::from("/"),
            directory.into(),
            true,
        )
    }

    /// The multipart uploads begun in this store and neither completed nor
    /// aborted: the staging files its listings hide.
    #[must_use]
    pub fn unfinished_uploads(&self) -> crate::unfinished_uploads::LocalUnfinishedUploads {
        crate::unfinished_uploads::LocalUnfinishedUploads::new(Arc::clone(&self.inner))
    }

    fn with_layout(
        inner: LocalFileSystem,
        root: PathBuf,
        base: PathBuf,
        durable: bool,
    ) -> Result<Self, ObjectStoreError> {
        let root = std::fs::canonicalize(root).map_err(worker_error)?;
        let base = std::fs::canonicalize(base).map_err(worker_error)?;
        let inner = Arc::new(inner);
        let writes = Arc::new(WriteQueue::default());
        for worker in 0..WRITE_WORKERS {
            let worker_root = root.clone();
            let worker_base = base.clone();
            let queue = Arc::clone(&writes);
            let spawned = std::thread::Builder::new()
                .name(format!("local-state-writer-{worker}"))
                .spawn(move || write_worker(&worker_root, &worker_base, durable, &queue));
            if let Err(source) = spawned {
                writes.close();
                return Err(worker_error(source));
            }
        }
        Ok(Self {
            inner,
            root,
            base,
            durable,
            writes,
        })
    }
}

impl Drop for LocalConditionalPut {
    fn drop(&mut self) {
        self.writes.close();
    }
}

impl Display for LocalConditionalPut {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mode = if self.durable { ", durable" } else { "" };
        write!(f, "LocalConditionalPut({}{mode})", self.base.display())
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl ObjectStore for LocalConditionalPut {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult, ObjectStoreError> {
        if is_publication_lock(location) {
            return Err(reserved_lock_error(location));
        }
        if !opts.attributes.is_empty() {
            return Err(ObjectStoreError::NotImplemented {
                operation: "`put_opts` with `opts.attributes` specified".into(),
                implementer: self.to_string(),
            });
        }
        if opts.extensions.get::<ImmutableCreate>().is_some()
            && !matches!(opts.mode, PutMode::Create)
        {
            return Err(worker_error(io::Error::other(
                "immutable publication requires create mode",
            )));
        }
        let path = self.inner.path_to_filesystem(location)?;
        let (reply, result) = tokio::sync::oneshot::channel();
        let key = object_lock_path(&path);
        let admission = self.writes.admission(&key);
        let pending = tokio::time::timeout(LOCK_WAIT, admission.acquire_owned()).await;
        let pending = match pending {
            Ok(Ok(pending)) => pending,
            Ok(Err(error)) => {
                self.writes.release_admission(&key);
                return Err(worker_error(error));
            }
            Err(_) => {
                self.writes.release_admission(&key);
                return Err(lock_timeout(location));
            }
        };
        self.writes.push(Queued {
            key,
            publication: Publication {
                location: location.clone(),
                path,
                payload,
                options: opts,
                prepared: None,
                lock_deadline: None,
                ready_at: Instant::now(),
                reply,
            },
            admitted: pending,
        });
        result
            .await
            .map_err(|_| worker_error(io::Error::other("local state writer stopped")))?
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, ObjectStoreError> {
        if is_publication_lock(location) {
            return Err(reserved_lock_error(location));
        }
        if !self.durable {
            return self.inner.put_multipart_opts(location, opts).await;
        }
        // The upload creates the directories it needs when it starts; the ones
        // below the nearest that exists now are synced into their parents when
        // it completes.
        let (path, existing) =
            existing_ancestor(self.inner.path_to_filesystem(location)?, self.base.clone()).await?;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(DurableUpload {
            inner,
            path,
            existing,
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult, ObjectStoreError> {
        if is_publication_lock(location) {
            return Err(ObjectStoreError::NotFound {
                path: location.to_string(),
                source: "reserved for the conditional-write lock".into(),
            });
        }
        let sync_options = options
            .extensions
            .get::<DurableRead>()
            .map(|read| read.options.clone());
        #[cfg(test)]
        let sync_options = sync_options.map(|mut sync_options| {
            if let Some(hook) = options.extensions.get::<PublicationHook>() {
                sync_options.extensions.insert(hook.clone());
            }
            sync_options
        });
        let result = self.inner.get_opts(location, options).await?;
        if self.durable
            && let Some(sync_options) = sync_options
        {
            let base = self.base.clone();
            let writes = Arc::clone(&self.writes);
            return tokio::task::spawn_blocking(move || {
                // Sync the very inode returned by the GET, never a reopened path
                // that a concurrent publication may already have replaced.
                let object_store::GetResultPayload::File(file, path) = &result.payload else {
                    return Err(worker_error(io::Error::other(
                        "local durable read did not return a file",
                    )));
                };
                sync_file(file, Some((&sync_options, SyncKind::ExistingImmutable)))?;
                sync_ancestors(
                    &writes.durability,
                    &base,
                    path,
                    Some((&sync_options, SyncKind::PublishedDirectory)),
                )?;
                Ok(result)
            })
            .await
            .map_err(worker_error)?;
        }
        Ok(result)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        self.inner
            .list(prefix)
            .try_filter(|meta| futures::future::ready(!is_publication_lock(&meta.location)))
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        let offset = offset.clone();
        self.list(prefix)
            .try_filter(move |meta| futures::future::ready(meta.location > offset))
            .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> Result<ListResult, ObjectStoreError> {
        let mut result = self.inner.list_with_delimiter(prefix).await?;
        result
            .objects
            .retain(|meta| !is_publication_lock(&meta.location));
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>, ObjectStoreError> {
        if is_publication_lock(location) {
            return Err(ObjectStoreError::NotFound {
                path: location.to_string(),
                source: "reserved for the conditional-write lock".into(),
            });
        }
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path, ObjectStoreError>>,
    ) -> BoxStream<'static, Result<Path, ObjectStoreError>> {
        let inner = Arc::clone(&self.inner);
        let root = self.root.clone();
        let base = self.base.clone();
        let durable = self.durable;
        let writes = Arc::clone(&self.writes);
        locations
            .then(move |item| {
                let inner = Arc::clone(&inner);
                let root = root.clone();
                let base = base.clone();
                let writes = Arc::clone(&writes);
                async move {
                    let location = item?;
                    if is_publication_lock(&location) {
                        return Err(reserved_lock_error(&location));
                    }
                    let path = inner.path_to_filesystem(&location)?;
                    tokio::task::spawn_blocking(move || {
                        delete_local(&root, &base, durable, &writes.durability, &location, &path)?;
                        Ok(location)
                    })
                    .await
                    .map_err(worker_error)?
                }
            })
            .boxed()
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<(), ObjectStoreError> {
        if is_publication_lock(from) || is_publication_lock(to) {
            return Err(reserved_lock_error(if is_publication_lock(to) {
                to
            } else {
                from
            }));
        }
        if !self.durable {
            return self.inner.copy_opts(from, to, options).await;
        }
        // A local copy is a hard link to the source's synced contents; the
        // entries that name it, and the directories it created, are synced.
        let (path, existing) =
            existing_ancestor(self.inner.path_to_filesystem(to)?, self.base.clone()).await?;
        self.inner.copy_opts(from, to, options).await?;
        sync_linked(path, existing, false).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> Result<(), ObjectStoreError> {
        if is_publication_lock(from) || is_publication_lock(to) {
            return Err(reserved_lock_error(if is_publication_lock(to) {
                to
            } else {
                from
            }));
        }
        if !self.durable {
            return self.inner.rename_opts(from, to, options).await;
        }
        // The contents were synced when written; the entry that names them at
        // `to`, and the directories the rename created, are synced.
        let (path, existing) =
            existing_ancestor(self.inner.path_to_filesystem(to)?, self.base.clone()).await?;
        self.inner.rename_opts(from, to, options).await?;
        sync_linked(path, existing, false).await
    }
}

#[cfg(test)]
#[path = "local_publication_tests.rs"]
mod publication_tests;

#[cfg(test)]
#[path = "local_commit_read_tests.rs"]
mod commit_read_tests;

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use object_store::{ObjectStoreExt, UpdateVersion};

    use super::*;

    #[tokio::test]
    async fn test_basic_put_and_get() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");

        let path = Path::from("test/basic.json");
        let data = b"hello world";
        let result = store
            .put_opts(
                &path,
                data.as_slice().into(),
                PutOptions::from(PutMode::Overwrite),
            )
            .await
            .expect("put should succeed");

        assert!(result.e_tag.is_some());

        let get_result = store.get(&path).await.expect("get should succeed");
        let bytes = get_result.bytes().await.expect("read bytes");
        assert_eq!(bytes.as_ref(), b"hello world");
    }

    #[tokio::test]
    async fn test_create_mode() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");

        let path = Path::from("test/create.json");

        // First create should succeed
        store
            .put_opts(
                &path,
                b"first".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("first create should succeed");

        // Second create should fail
        let result = store
            .put_opts(
                &path,
                b"second".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await;

        assert!(
            matches!(result, Err(ObjectStoreError::AlreadyExists { .. })),
            "second create should fail with AlreadyExists, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn test_conditional_update_success() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");

        let path = Path::from("test/update.json");

        // Create the initial object
        let create_result = store
            .put_opts(
                &path,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create should succeed");

        let version = UpdateVersion {
            e_tag: create_result.e_tag.clone(),
            version: None,
        };

        // Update with correct ETag should succeed
        let update_result = store
            .put_opts(
                &path,
                b"v2".as_slice().into(),
                PutOptions::from(PutMode::Update(version)),
            )
            .await
            .expect("conditional update should succeed");

        assert!(update_result.e_tag.is_some());

        // Verify the data was updated
        let get_result = store.get(&path).await.expect("get should succeed");
        let bytes = get_result.bytes().await.expect("read bytes");
        assert_eq!(bytes.as_ref(), b"v2");
    }

    #[tokio::test]
    async fn publication_lock_is_hidden_and_cannot_be_replaced() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");
        let path = Path::from("cluster/state.json");
        let created = store
            .put_opts(
                &path,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create");
        store
            .put_opts(
                &path,
                b"v2".as_slice().into(),
                PutOptions::from(PutMode::Update(UpdateVersion {
                    e_tag: created.e_tag,
                    version: None,
                })),
            )
            .await
            .expect("update");

        let locks = [
            (
                Path::from("cluster/.spice-occ-lock"),
                dir.path().join("cluster/.spice-occ-lock"),
            ),
            (
                Path::from(".spice-object-store-occ.lock"),
                dir.path().join(".spice-object-store-occ.lock"),
            ),
        ];
        for (_, lock_file) in &locks {
            assert!(
                lock_file.is_file(),
                "conditional update must create {}",
                lock_file.display()
            );
        }
        let listed = store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list");
        assert!(
            listed
                .iter()
                .all(|meta| !is_publication_lock(&meta.location)),
            "list must hide both locks: {listed:?}"
        );
        for (lock, lock_file) in locks {
            assert!(
                matches!(
                    store.get(&lock).await,
                    Err(ObjectStoreError::NotFound { .. })
                ),
                "get must not expose {lock}"
            );
            assert!(
                store.delete(&lock).await.is_err(),
                "delete must not unlink {lock}"
            );
            assert!(
                store
                    .put(&lock, b"replaced".as_slice().into())
                    .await
                    .is_err(),
                "put must not replace {lock}"
            );
            assert!(lock_file.is_file(), "{} must remain", lock_file.display());
            assert_eq!(std::fs::read(&lock_file).expect("read lock"), b"");
        }
    }

    #[tokio::test]
    async fn test_conditional_update_stale_etag() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");

        let path = Path::from("test/stale.json");

        // Create the initial object
        let create_result = store
            .put_opts(
                &path,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create should succeed");

        let stale_version = UpdateVersion {
            e_tag: create_result.e_tag.clone(),
            version: None,
        };

        // Overwrite the object to change its ETag
        store
            .put_opts(
                &path,
                b"v2".as_slice().into(),
                PutOptions::from(PutMode::Overwrite),
            )
            .await
            .expect("overwrite should succeed");

        // Update with stale ETag should fail with Precondition
        let result = store
            .put_opts(
                &path,
                b"v3".as_slice().into(),
                PutOptions::from(PutMode::Update(stale_version)),
            )
            .await;

        assert!(
            matches!(result, Err(ObjectStoreError::Precondition { .. })),
            "stale update should fail with Precondition, got: {result:?}"
        );

        // Verify the data was NOT updated
        let get_result = store.get(&path).await.expect("get should succeed");
        let bytes = get_result.bytes().await.expect("read bytes");
        assert_eq!(bytes.as_ref(), b"v2");
    }

    #[tokio::test]
    async fn test_conditional_update_not_found() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");

        let path = Path::from("test/nonexistent.json");
        let version = UpdateVersion {
            e_tag: Some("fake-etag".to_string()),
            version: None,
        };

        let result = store
            .put_opts(
                &path,
                b"data".as_slice().into(),
                PutOptions::from(PutMode::Update(version)),
            )
            .await;

        assert!(
            matches!(result, Err(ObjectStoreError::NotFound { .. })),
            "update of nonexistent should fail with NotFound, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn test_sequential_conditional_updates() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");

        let path = Path::from("test/sequential.json");

        // Create
        let r1 = store
            .put_opts(
                &path,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create");

        // Update 1
        let v1 = UpdateVersion {
            e_tag: r1.e_tag,
            version: None,
        };
        let r2 = store
            .put_opts(
                &path,
                b"v2".as_slice().into(),
                PutOptions::from(PutMode::Update(v1)),
            )
            .await
            .expect("update 1");

        // Update 2
        let v2 = UpdateVersion {
            e_tag: r2.e_tag,
            version: None,
        };
        let r3 = store
            .put_opts(
                &path,
                b"v3".as_slice().into(),
                PutOptions::from(PutMode::Update(v2)),
            )
            .await
            .expect("update 2");

        // Update 3
        let v3 = UpdateVersion {
            e_tag: r3.e_tag,
            version: None,
        };
        store
            .put_opts(
                &path,
                b"v4".as_slice().into(),
                PutOptions::from(PutMode::Update(v3)),
            )
            .await
            .expect("update 3");

        // Verify final value
        let bytes = store
            .get(&path)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("bytes");
        assert_eq!(bytes.as_ref(), b"v4");
    }

    #[tokio::test]
    async fn test_conditional_update_compares_etag_without_version() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");

        let path = Path::from("test/etag-only.json");
        let create_result = store
            .put_opts(
                &path,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create should succeed");

        let version = UpdateVersion {
            e_tag: create_result.e_tag,
            version: Some("local-store-has-no-version".to_string()),
        };

        store
            .put_opts(
                &path,
                b"v2".as_slice().into(),
                PutOptions::from(PutMode::Update(version)),
            )
            .await
            .expect("etag-matched update should ignore version");

        let bytes = store
            .get(&path)
            .await
            .expect("get should succeed")
            .bytes()
            .await
            .expect("read bytes");
        assert_eq!(bytes.as_ref(), b"v2");
    }

    #[tokio::test]
    async fn test_concurrent_conditional_updates_one_wins() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store =
            std::sync::Arc::new(LocalConditionalPut::new(dir.path()).expect("create store"));

        let path = Path::from("test/concurrent.json");

        // Create initial value
        let create_result = store
            .put_opts(
                &path,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create");

        // Two "concurrent" writers both see the same ETag
        let same_version = UpdateVersion {
            e_tag: create_result.e_tag,
            version: None,
        };

        let store1 = std::sync::Arc::clone(&store);
        let v1 = same_version.clone();
        let p1 = path.clone();
        let h1 = tokio::spawn(async move {
            store1
                .put_opts(
                    &p1,
                    b"writer-1".as_slice().into(),
                    PutOptions::from(PutMode::Update(v1)),
                )
                .await
        });

        let store2 = std::sync::Arc::clone(&store);
        let v2 = same_version;
        let p2 = path.clone();
        let h2 = tokio::spawn(async move {
            store2
                .put_opts(
                    &p2,
                    b"writer-2".as_slice().into(),
                    PutOptions::from(PutMode::Update(v2)),
                )
                .await
        });

        let (r1, r2) = tokio::join!(h1, h2);
        let r1 = r1.expect("join h1");
        let r2 = r2.expect("join h2");

        // Exactly one should succeed and one should fail
        let successes = [r1.is_ok(), r2.is_ok()];
        assert_eq!(
            successes.iter().filter(|&&s| s).count(),
            1,
            "exactly one writer should succeed; r1={r1:?}, r2={r2:?}"
        );
        assert!(
            matches!(r1, Err(ObjectStoreError::Precondition { .. }))
                || matches!(r2, Err(ObjectStoreError::Precondition { .. })),
            "exactly one writer should fail with Precondition; r1={r1:?}, r2={r2:?}"
        );

        let final_bytes = store
            .get(&path)
            .await
            .expect("get final value")
            .bytes()
            .await
            .expect("read final bytes");
        assert!(
            matches!(final_bytes.as_ref(), b"writer-1" | b"writer-2"),
            "final value should be from the winning writer, got {final_bytes:?}"
        );
    }

    #[tokio::test]
    async fn test_concurrent_conditional_updates_across_instances_one_wins() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let first_store =
            std::sync::Arc::new(LocalConditionalPut::new(dir.path()).expect("create first store"));
        let second_store =
            std::sync::Arc::new(LocalConditionalPut::new(dir.path()).expect("create second store"));

        let path = Path::from("test/concurrent-across-instances.json");
        let create_result = first_store
            .put_opts(
                &path,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create");
        let same_version = UpdateVersion {
            e_tag: create_result.e_tag,
            version: None,
        };

        let store1 = std::sync::Arc::clone(&first_store);
        let v1 = same_version.clone();
        let p1 = path.clone();
        let h1 = tokio::spawn(async move {
            store1
                .put_opts(
                    &p1,
                    b"writer-1".as_slice().into(),
                    PutOptions::from(PutMode::Update(v1)),
                )
                .await
        });

        let store2 = std::sync::Arc::clone(&second_store);
        let p2 = path.clone();
        let h2 = tokio::spawn(async move {
            store2
                .put_opts(
                    &p2,
                    b"writer-2".as_slice().into(),
                    PutOptions::from(PutMode::Update(same_version)),
                )
                .await
        });

        let (r1, r2) = tokio::join!(h1, h2);
        let r1 = r1.expect("join h1");
        let r2 = r2.expect("join h2");

        assert_eq!(
            [r1.is_ok(), r2.is_ok()]
                .into_iter()
                .filter(|success| *success)
                .count(),
            1,
            "exactly one writer should succeed; r1={r1:?}, r2={r2:?}"
        );
        assert!(
            matches!(r1, Err(ObjectStoreError::Precondition { .. }))
                || matches!(r2, Err(ObjectStoreError::Precondition { .. })),
            "exactly one writer should fail with Precondition; r1={r1:?}, r2={r2:?}"
        );
    }

    /// Same-size payloads, so only the inode and modification time can tell
    /// two versions' `ETag`s apart.
    fn versioned_payload(version: usize) -> PutPayload {
        PutPayload::from(format!("{version:08}").into_bytes())
    }

    /// Every version of a path carries an `ETag` no earlier version of it had,
    /// and an update built on any superseded version is refused. The check
    /// compares `ETag`s alone, so a repeat would let that update replace newer
    /// data. On ext4, a staged file reuses the inode the previous replacement
    /// freed, and versions written within one clock tick share a modification
    /// time, so without the floor version 2 repeats version 0's `ETag`.
    #[tokio::test]
    async fn a_superseded_etag_never_matches_a_later_version() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");
        let path = Path::from("test/versions.json");
        let versions = 1000;

        let mut etags = vec![
            store
                .put_opts(
                    &path,
                    versioned_payload(0),
                    PutOptions::from(PutMode::Create),
                )
                .await
                .expect("create version 0")
                .e_tag
                .expect("version 0 has an ETag"),
        ];
        for version in 1..versions {
            let mode = match version % 10 {
                // A key that is deleted and created again.
                0 => {
                    store.delete(&path).await.expect("delete");
                    PutMode::Create
                }
                5 => PutMode::Overwrite,
                _ => PutMode::Update(UpdateVersion {
                    e_tag: etags.last().cloned(),
                    version: None,
                }),
            };
            let etag = store
                .put_opts(&path, versioned_payload(version), PutOptions::from(mode))
                .await
                .unwrap_or_else(|error| panic!("write version {version}: {error}"))
                .e_tag
                .expect("every version has an ETag");
            if let Some(earlier) = etags.iter().position(|earlier| *earlier == etag) {
                panic!("version {version} repeats the ETag {etag} of version {earlier}");
            }
            etags.push(etag);
        }

        for (version, stale) in etags.iter().enumerate().take(versions - 1) {
            let result = store
                .put_opts(
                    &path,
                    b"stale".as_slice().into(),
                    PutOptions::from(PutMode::Update(UpdateVersion {
                        e_tag: Some(stale.clone()),
                        version: None,
                    })),
                )
                .await;
            assert!(
                matches!(result, Err(ObjectStoreError::Precondition { .. })),
                "an update built on version {version} must be refused, got {result:?}"
            );
        }
        let bytes = store
            .get(&path)
            .await
            .expect("get")
            .bytes()
            .await
            .expect("read bytes");
        assert_eq!(bytes.as_ref(), format!("{:08}", versions - 1).as_bytes());
    }

    /// `put_opts` computes the `ETag` itself; it must be the one `head()` and
    /// `get()` report, or every conditional update after it would be refused.
    #[tokio::test]
    async fn put_returns_the_etag_head_reports() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");
        let path = Path::from("test/etag.json");

        let created = store
            .put_opts(
                &path,
                versioned_payload(0),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create");
        let head = store.head(&path).await.expect("head after create");
        assert_eq!(created.e_tag, head.e_tag, "create");

        let overwritten = store
            .put_opts(
                &path,
                versioned_payload(1),
                PutOptions::from(PutMode::Overwrite),
            )
            .await
            .expect("overwrite");
        let head = store.head(&path).await.expect("head after overwrite");
        assert_eq!(overwritten.e_tag, head.e_tag, "overwrite");

        let updated = store
            .put_opts(
                &path,
                versioned_payload(2),
                PutOptions::from(PutMode::Update(UpdateVersion {
                    e_tag: overwritten.e_tag,
                    version: None,
                })),
            )
            .await
            .expect("update");
        let get = store.get(&path).await.expect("get after update");
        assert_eq!(updated.e_tag, get.meta.e_tag, "update");
        assert_eq!(get.bytes().await.expect("read bytes").as_ref(), b"00000002");
    }

    /// A staged file on a filesystem that stores whole seconds.
    struct WholeSecondFile(std::cell::Cell<SystemTime>);

    impl Timestamped for WholeSecondFile {
        fn modified(&self) -> io::Result<SystemTime> {
            Ok(self.0.get())
        }

        fn set_modified(&self, time: SystemTime) -> io::Result<()> {
            let seconds = time
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_secs();
            self.0.set(UNIX_EPOCH + Duration::from_secs(seconds));
            Ok(())
        }
    }

    /// On a filesystem whose timestamps cannot hold a time just past the
    /// floor, the version's time still moves past it without running ahead of
    /// the clock, which heartbeat and retention checks read as when the object
    /// was written.
    #[test]
    fn a_coarse_timestamp_waits_for_the_clock_instead_of_running_ahead() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after the epoch");
        let floor = UNIX_EPOCH + Duration::from_secs(now.as_secs());
        let staged = WholeSecondFile(std::cell::Cell::new(floor));

        let stored = stamp(&staged, floor, floor).expect("stamp past the floor");

        assert_eq!(stored, staged.0.get(), "stamp returns the stored time");
        assert!(stored > floor, "stored {stored:?} is not past {floor:?}");
        assert!(
            stored <= SystemTime::now(),
            "stored {stored:?} is ahead of the clock"
        );
    }

    /// A store keyed by absolute paths writes the file the key names, keeps its
    /// root lock in its directory rather than at `/`, and refuses a stale
    /// conditional update as a store keyed from its directory does.
    #[tokio::test]
    async fn a_store_keyed_by_absolute_path_writes_where_the_key_names() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new_durable_keyed_by_absolute_path(dir.path())
            .expect("create store");
        let file = dir.path().join("cayenne/v1/head");
        let key = Path::from_absolute_path(&file).expect("absolute key");
        assert_eq!(
            format!("/{key}"),
            file.to_string_lossy(),
            "the key is the absolute path without its leading slash"
        );
        let created = store
            .put_opts(
                &key,
                b"v1".as_slice().into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create");
        assert_eq!(std::fs::read(&file).expect("read the file"), b"v1");
        assert!(
            dir.path().join(".spice-object-store-occ.lock").is_file(),
            "the root lock is in the store's directory"
        );
        store
            .put_opts(
                &key,
                b"v2".as_slice().into(),
                PutOptions::from(PutMode::Update(UpdateVersion {
                    e_tag: created.e_tag.clone(),
                    version: None,
                })),
            )
            .await
            .expect("update on the current version");
        let stale = store
            .put_opts(
                &key,
                b"v3".as_slice().into(),
                PutOptions::from(PutMode::Update(UpdateVersion {
                    e_tag: created.e_tag,
                    version: None,
                })),
            )
            .await;
        assert!(
            matches!(stale, Err(ObjectStoreError::Precondition { .. })),
            "got {stale:?}"
        );
        let listed: Vec<_> = store
            .list(Some(&Path::from_absolute_path(dir.path()).expect("prefix")))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .expect("list");
        assert_eq!(listed, vec![key]);
    }

    /// A directory at an object's path is no object, as `LocalFileSystem`
    /// reports it: an update there finds nothing to replace.
    #[tokio::test]
    async fn an_update_at_a_directory_path_finds_no_object() {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = LocalConditionalPut::new(dir.path()).expect("create store");
        store
            .put_opts(
                &Path::from("test/parent/child.json"),
                versioned_payload(0),
                PutOptions::from(PutMode::Create),
            )
            .await
            .expect("create a child, making test/parent a directory");

        let result = store
            .put_opts(
                &Path::from("test/parent"),
                versioned_payload(1),
                PutOptions::from(PutMode::Update(UpdateVersion {
                    e_tag: Some("any".to_string()),
                    version: None,
                })),
            )
            .await;
        assert!(
            matches!(result, Err(ObjectStoreError::NotFound { .. })),
            "got {result:?}"
        );
    }
}
