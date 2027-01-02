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

//! The directory of an index that lives as long as the table instance it was opened for.
//!
//! ```text
//! <parent>/                       the dataset's configured or default index directory
//!   .spice-fts-instances.lock     held while a directory is created or an abandoned one claimed
//!   instance-<uuid>/
//!     .spice-fts-instance         locked by the process using the directory, for as long as it does
//!     meta.json, ...              the tantivy index
//! ```
//!
//! [`InstanceDirectory`] is the tantivy [`Directory`]. Every tantivy reader, searcher, writer
//! and merge thread of the index holds a clone of it, so the files are removed when the last of
//! them is dropped. A process that is killed leaves its directory behind, with the marker file
//! unlocked: the next index opened in the same parent removes it. Only a directory that holds
//! the marker file is ever removed.
//!
//! An index stored in the parent itself is removed too, unless a process is writing it: a Spice
//! version that reads it there would answer without the rows written since.

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tantivy::TantivyError;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, INDEX_WRITER_LOCK, Lock, MmapDirectory, WatchCallback,
    WatchHandle, WritePtr,
};

const PARENT_LOCK_FILE: &str = ".spice-fts-instances.lock";
const MARKER_FILE: &str = ".spice-fts-instance";
const DIRECTORY_PREFIX: &str = "instance-";
const TANTIVY_META_FILE: &str = "meta.json";
const TANTIVY_MANAGED_FILE: &str = ".managed.json";

/// A directory this process holds the marker lock of.
#[derive(Debug)]
struct OwnedDirectory {
    path: PathBuf,
    /// Locked until dropped.
    marker: File,
}

impl OwnedDirectory {
    /// Removes the directory. The marker goes last, so a removal that is cut short leaves a
    /// directory the next open still recognizes.
    fn remove(self) -> io::Result<()> {
        let Self { path, marker } = self;
        for entry in std::fs::read_dir(&path)? {
            let entry = entry?;
            if entry.file_name() == MARKER_FILE {
                continue;
            }
            if entry.file_type()?.is_dir() {
                std::fs::remove_dir_all(entry.path())?;
            } else {
                std::fs::remove_file(entry.path())?;
            }
        }
        std::fs::remove_file(path.join(MARKER_FILE))?;
        std::fs::remove_dir(&path)?;
        drop(marker);
        Ok(())
    }

    /// Removes the directory on a thread of its own: this runs wherever the last handle of an
    /// index is dropped, which can be an async worker.
    fn remove_in_background(self) {
        let path = self.path.clone();
        let removal = std::thread::Builder::new()
            .name("fts-index-cleanup".to_string())
            .spawn(move || {
                let path = self.path.clone();
                if let Err(e) = self.remove() {
                    warn_not_removed(&path, &e);
                }
            });
        if let Err(e) = removal {
            warn_not_removed(&path, &e);
        }
    }
}

fn warn_not_removed(path: &Path, error: &io::Error) {
    tracing::warn!(
        "Failed to remove the unused full text search index at '{}', so it keeps using disk space until the dataset is next loaded. Cause: {error}",
        path.display()
    );
}

/// Removes the directory when the last [`InstanceDirectory`] clone is dropped.
#[derive(Debug)]
struct RemoveOnDrop(Option<OwnedDirectory>);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        if let Some(owned) = self.0.take() {
            owned.remove_in_background();
        }
    }
}

/// A new, empty index directory that is removed with its last clone. See the module docs.
#[derive(Debug, Clone)]
pub(super) struct InstanceDirectory {
    // Dropped before `_remove`, so tantivy's own handles close first.
    inner: MmapDirectory,
    _remove: Arc<RemoveOnDrop>,
}

impl InstanceDirectory {
    /// Creates an empty directory under `parent`, which must exist, and removes the ones that
    /// processes no longer running left there.
    pub(super) fn create_in(parent: &Path) -> io::Result<Self> {
        let parent_lock = open_lock_file(&parent.join(PARENT_LOCK_FILE))?;
        // Held by any process for the few file operations below, never while files are removed.
        parent_lock.lock()?;

        // Claimed under the parent lock, so a directory another process is creating, which has
        // no locked marker yet, is never seen. Removed once the lock is released.
        let abandoned = claim_abandoned(parent);

        let created = remove_index_in(parent).and_then(|()| create_marked(parent));
        drop(parent_lock);

        // Even if the creation failed: they may hold the space it needs.

        for directory in abandoned {
            tracing::debug!(
                "Removing the full text search index an earlier process left at '{}'",
                directory.path.display()
            );
            directory.remove_in_background();
        }

        let created = created?;
        let path = created.path.clone();
        let owned = RemoveOnDrop(Some(created));
        let inner = MmapDirectory::open(&path).map_err(io::Error::other)?;
        Ok(Self {
            inner,
            _remove: Arc::new(owned),
        })
    }
}

/// Removes a tantivy index stored in `parent` itself: the files it names, and nothing else
/// there. Files that are no index, or one whose writer is open, are left alone.
fn remove_index_in(parent: &Path) -> io::Result<()> {
    if !parent.join(TANTIVY_META_FILE).try_exists()? {
        return Ok(());
    }
    let directory = MmapDirectory::open(parent).map_err(io::Error::other)?;
    let _writer_lock = match directory.acquire_lock(&INDEX_WRITER_LOCK) {
        Ok(lock) => lock,
        Err(LockError::LockBusy) => return Ok(()),
        Err(e) => return Err(io::Error::other(e)),
    };
    let index = match tantivy::Index::open(directory.clone()).and_then(|index| index.load_metas()) {
        Ok(index) => index,
        Err(e @ (TantivyError::DataCorruption(_) | TantivyError::IncompatibleIndex(_))) => {
            tracing::debug!(
                "No full text search index to remove in '{}': {e}",
                parent.display()
            );
            return Ok(());
        }
        Err(e) => return Err(io::Error::other(e)),
    };
    // First, and durably: without it the other files are no index.
    remove_if_present(&parent.join(TANTIVY_META_FILE))?;
    directory.sync_directory()?;
    for file in index
        .segments
        .iter()
        .flat_map(tantivy::SegmentMeta::list_files)
    {
        remove_if_present(&parent.join(file))?;
    }
    remove_if_present(&parent.join(TANTIVY_MANAGED_FILE))
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Creates a directory in `parent` and locks its marker. One that cannot be marked is removed,
/// because no later open would recognize it.
fn create_marked(parent: &Path) -> io::Result<OwnedDirectory> {
    let path = parent.join(format!("{DIRECTORY_PREFIX}{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&path)?;
    let marker = open_lock_file(&path.join(MARKER_FILE)).and_then(|marker| {
        marker.lock()?;
        Ok(marker)
    });
    match marker {
        Ok(marker) => Ok(OwnedDirectory { path, marker }),
        Err(e) => {
            if let Err(removal) = std::fs::remove_dir_all(&path) {
                warn_not_removed(&path, &removal);
            }
            Err(e)
        }
    }
}

fn open_lock_file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
}

/// The directories in `parent` that hold a marker file no process has locked. A directory that
/// cannot be examined is left alone: a failed cleanup must not fail the open.
fn claim_abandoned(parent: &Path) -> Vec<OwnedDirectory> {
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(e) => {
            warn_not_removed(parent, &e);
            return Vec::new();
        }
    };
    entries
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let is_candidate = entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(DIRECTORY_PREFIX))
                && entry.file_type().ok()?.is_dir();
            if !is_candidate {
                return None;
            }
            let path = entry.path();
            let marker = match OpenOptions::new().write(true).open(path.join(MARKER_FILE)) {
                Ok(marker) => marker,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return None,
                Err(e) => {
                    warn_not_removed(&path, &e);
                    return None;
                }
            };
            match marker.try_lock() {
                Ok(()) => Some(OwnedDirectory { path, marker }),
                Err(TryLockError::WouldBlock) => None,
                Err(TryLockError::Error(e)) => {
                    warn_not_removed(&path, &e);
                    None
                }
            }
        })
        .collect()
}

impl Directory for InstanceDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        self.inner.get_file_handle(path)
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.inner.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.inner.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.inner.open_write(path)
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.inner.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.inner.atomic_write(path, data)
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.inner.sync_directory()
    }

    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        self.inner.acquire_lock(lock)
    }

    fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(watch_callback)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instances(parent: &Path) -> Vec<PathBuf> {
        let mut found: Vec<PathBuf> = std::fs::read_dir(parent)
            .expect("read parent")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.is_dir())
            .collect();
        found.sort();
        found
    }

    /// Removal runs on its own thread, so wait for it with a bound.
    fn wait_for_instances(parent: &Path, expected: &[PathBuf]) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let found = instances(parent);
            if found == expected {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "expected {expected:?}, found {found:?}"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// What a killed process leaves: the marker is there and nothing holds its lock.
    fn abandon(parent: &Path, name: &str, marked: bool) -> PathBuf {
        let path = parent.join(name);
        std::fs::create_dir(&path).expect("create");
        std::fs::write(path.join("meta.json"), "{}").expect("write");
        if marked {
            std::fs::write(path.join(MARKER_FILE), "").expect("write marker");
        }
        path
    }

    #[test]
    fn the_directory_is_removed_with_its_last_clone() {
        let parent = tempfile::tempdir().expect("tempdir");
        let directory = InstanceDirectory::create_in(parent.path()).expect("create");
        let clone = directory.clone();
        let path = instances(parent.path());
        assert_eq!(path.len(), 1);

        drop(directory);
        clone
            .atomic_write(Path::new("meta.json"), b"{}")
            .expect("a clone still writes");
        assert_eq!(instances(parent.path()), path);

        drop(clone);
        wait_for_instances(parent.path(), &[]);
    }

    /// A full disk fails the open, and the abandoned directory may be what fills it.
    #[cfg(unix)]
    #[test]
    fn an_open_that_fails_still_removes_what_a_killed_process_left() {
        use std::os::unix::fs::PermissionsExt;
        let parent = tempfile::tempdir().expect("tempdir");
        drop(open_lock_file(&parent.path().join(PARENT_LOCK_FILE)).expect("lock file"));
        let documents = abandon(parent.path(), "instance-crashed", true).join("meta.json");
        let allow = |mode| {
            std::fs::set_permissions(parent.path(), std::fs::Permissions::from_mode(mode))
                .expect("permissions");
        };
        allow(0o555);
        let opened = InstanceDirectory::create_in(parent.path());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while documents.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let removed = !documents.exists();
        allow(0o755);
        assert!(opened.is_err(), "premise: the open fails");
        assert!(removed);
    }

    #[test]
    fn an_open_removes_only_marked_directories_no_process_uses() {
        let parent = tempfile::tempdir().expect("tempdir");
        let in_use = InstanceDirectory::create_in(parent.path()).expect("create");
        let in_use_path = instances(parent.path()).remove(0);

        abandon(parent.path(), "instance-crashed", true);
        let unmarked = abandon(parent.path(), "instance-unmarked", false);
        let other_name = abandon(parent.path(), "documents", true);

        let second = InstanceDirectory::create_in(parent.path()).expect("create");
        let second_path = instances(parent.path())
            .into_iter()
            .find(|path| {
                ![&in_use_path, &unmarked, &other_name].contains(&path)
                    && !path.ends_with("instance-crashed")
            })
            .expect("the second directory");

        let mut expected = vec![in_use_path, unmarked, other_name, second_path];
        expected.sort();
        wait_for_instances(parent.path(), &expected);
        drop((in_use, second));
    }

    #[test]
    fn an_open_removes_an_index_stored_in_the_parent_unless_it_is_being_written() {
        let parent = tempfile::tempdir().expect("tempdir");
        let mut schema = tantivy::schema::Schema::builder();
        let body = schema.add_text_field("body", tantivy::schema::TEXT);
        let index = tantivy::Index::create_in_dir(parent.path(), schema.build()).expect("create");
        let mut writer: tantivy::IndexWriter = index
            .writer_with_num_threads(1, 15_000_000)
            .expect("writer");
        writer
            .add_document(tantivy::doc!(body => "apple"))
            .expect("add");
        writer.commit().expect("commit");
        std::fs::write(parent.path().join("notes.txt"), "kept").expect("unrelated file");
        let files = || {
            let mut names: Vec<String> = std::fs::read_dir(parent.path())
                .expect("read parent")
                .map(|entry| entry.expect("entry"))
                .filter(|entry| entry.path().is_file())
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .filter(|name| {
                    Path::new(name)
                        .extension()
                        .is_none_or(|extension| extension != "lock")
                })
                .collect();
            names.sort();
            names
        };
        let before = files();
        assert!(before.len() > 3, "premise: a committed index, {before:?}");

        let first = InstanceDirectory::create_in(parent.path()).expect("create");
        assert_eq!(files(), before, "its writer is open");

        drop(writer);
        let second = InstanceDirectory::create_in(parent.path()).expect("create");
        assert_eq!(files(), ["notes.txt"]);
        drop((first, second));
    }

    #[test]
    fn an_open_keeps_a_file_that_is_no_index_but_is_named_like_one() {
        let parent = tempfile::tempdir().expect("tempdir");
        let meta = parent.path().join("meta.json");
        std::fs::write(&meta, r#"{"owner":"someone else"}"#).expect("write");
        std::fs::write(parent.path().join(".managed.json"), r#"["notes.txt"]"#).expect("write");
        std::fs::write(parent.path().join("notes.txt"), "kept").expect("write");

        drop(InstanceDirectory::create_in(parent.path()).expect("create"));
        for (name, content) in [
            ("meta.json", r#"{"owner":"someone else"}"#),
            (".managed.json", r#"["notes.txt"]"#),
            ("notes.txt", "kept"),
        ] {
            assert_eq!(
                std::fs::read_to_string(parent.path().join(name)).expect("read"),
                content
            );
        }
    }

    #[test]
    #[expect(
        clippy::needless_collect,
        reason = "joining lazily would run the threads one at a time"
    )]
    fn concurrent_opens_in_one_parent_keep_every_directory() {
        let parent = tempfile::tempdir().expect("tempdir");
        let opened: Vec<InstanceDirectory> = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..16)
                .map(|_| scope.spawn(|| InstanceDirectory::create_in(parent.path())))
                .collect();
            threads
                .into_iter()
                .map(|thread| thread.join().expect("join").expect("create"))
                .collect()
        });
        assert_eq!(instances(parent.path()).len(), 16);
        for directory in &opened {
            directory
                .atomic_write(Path::new("meta.json"), b"{}")
                .expect("every directory still exists");
        }
    }
}
