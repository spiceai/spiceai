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

//! Reports edits to the root spicepod manifests through `kqueue`, which delivers a file's events
//! from the kernel as they happen.
//!
//! `kqueue` watches open files, not paths, so the root directory is watched too: when a manifest
//! is created, replaced (an editor saving by rename) or removed, the file the path now names is
//! opened and watched instead.
//!
//! While the watch runs, every manifest that exists is watched. When that stops being possible —
//! a manifest cannot be opened, the root path no longer names the watched directory, or `kqueue`
//! fails — the watch stops and reports once, and the platform watcher reports the manifests again.

use std::{
    fs::{File, Metadata, OpenOptions},
    io::{self, ErrorKind, PipeReader, PipeWriter},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use kqueue::{EventData, EventFilter, FilterFlag, Ident, Watcher};
use snafu::{OptionExt, ResultExt, Snafu, ensure};

#[derive(Debug, Snafu)]
pub(crate) enum Error {
    #[snafu(display("Failed to use kqueue: {source}"))]
    Kqueue { source: io::Error },

    #[snafu(display("kqueue returned no event"))]
    NoEvent,

    #[snafu(display("Failed to watch the root directory {}: {source}", path.display()))]
    Root { path: PathBuf, source: io::Error },

    #[snafu(display("The root directory {} was moved or replaced", path.display()))]
    RootReplaced { path: PathBuf },

    #[snafu(display("Failed to watch the root spicepod {}: {source}", path.display()))]
    Manifest { path: PathBuf, source: io::Error },
}

pub(crate) type Result<T, E = Error> = std::result::Result<T, E>;

/// Watches the root manifests from a dedicated thread until dropped.
pub(crate) struct RootManifestWatch {
    running: Arc<AtomicBool>,
    // Dropping the write end wakes the thread, which then exits.
    _stop: PipeWriter,
}

impl RootManifestWatch {
    /// Watch the manifests at `paths` in `root`, calling `on_change` after a batch of events
    /// edits, creates, replaces or removes one, until `on_change` returns `false`.
    ///
    /// Every manifest that exists is watched before this returns.
    pub(crate) fn start(
        root: &Path,
        paths: [PathBuf; 2],
        mut on_change: impl FnMut() -> bool + Send + 'static,
    ) -> Result<Self> {
        let (stop, stop_writer) = io::pipe().context(KqueueSnafu)?;
        let mut queue = Watcher::new().context(KqueueSnafu)?;
        queue
            .add_fd(
                stop.as_raw_fd(),
                EventFilter::EVFILT_READ,
                FilterFlag::empty(),
            )
            .context(KqueueSnafu)?;
        let directory = open_for_events(root).context(RootSnafu { path: root })?;
        let root_identity =
            FileIdentity::of(&directory.metadata().context(RootSnafu { path: root })?);
        queue
            .add_file(
                &directory,
                EventFilter::EVFILT_VNODE,
                FilterFlag::NOTE_WRITE
                    | FilterFlag::NOTE_DELETE
                    | FilterFlag::NOTE_RENAME
                    | FilterFlag::NOTE_REVOKE,
            )
            .context(KqueueSnafu)?;

        let running = Arc::new(AtomicBool::new(true));
        let mut watch = ManifestQueue {
            queue,
            stop,
            root: root.to_path_buf(),
            root_identity,
            directory,
            manifests: paths.map(|path| Manifest {
                path,
                identity: None,
                file: None,
            }),
            running: ClearOnDrop(Arc::clone(&running)),
        };
        // `add_fd` and `add_file` only record a watch, and `watch` registers the recorded ones.
        // The directory is registered before the manifests are checked, so a manifest created,
        // replaced or removed meanwhile is still reported.
        watch.queue.watch().context(KqueueSnafu)?;
        if watch.rearm()? {
            watch.queue.watch().context(KqueueSnafu)?;
        }

        std::thread::Builder::new()
            .name("spicepod-watch".to_string())
            .spawn(move || watch.run(&mut on_change))
            .context(KqueueSnafu)?;

        Ok(Self {
            running,
            _stop: stop_writer,
        })
    }

    /// Whether the watch still reports. Once it stops, the platform watcher must report the
    /// manifests' edits itself.
    pub(crate) fn running(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.running)
    }
}

/// Opens `path` for event notifications only: the descriptor does not keep its volume from
/// being unmounted, and opening a FIFO does not wait for a writer.
fn open_for_events(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_EVTONLY | libc::O_NONBLOCK)
        .open(path)
}

struct ClearOnDrop(Arc<AtomicBool>);

impl Drop for ClearOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct ManifestQueue {
    queue: Watcher,
    stop: PipeReader,
    root: PathBuf,
    root_identity: FileIdentity,
    directory: File,
    manifests: [Manifest; 2],
    // A field, so the flag clears when `run` returns, before the caller drops `on_change`.
    running: ClearOnDrop,
}

struct Manifest {
    path: PathBuf,
    /// The file the path named when last checked; `None` while it names none.
    identity: Option<FileIdentity>,
    /// The open file the queue watches.
    file: Option<File>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    fn of(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

enum Batch {
    Changed,
    Unchanged,
    Stop,
}

impl ManifestQueue {
    fn run(mut self, on_change: &mut impl FnMut() -> bool) {
        loop {
            match self.next_batch() {
                Ok(Batch::Changed) => {
                    if !on_change() {
                        return;
                    }
                }
                Ok(Batch::Unchanged) => {}
                Ok(Batch::Stop) => return,
                Err(err) => {
                    tracing::debug!(
                        "Stopped watching the root spicepod with kqueue, so FSEvents reports its edits: {err}"
                    );
                    // Cleared before the report, so an edit the platform watcher skipped while
                    // the flag was set is read by the reload that the report starts.
                    self.running.0.store(false, Ordering::Release);
                    on_change();
                    return;
                }
            }
        }
    }

    /// Wait for a batch of events, then watch the files the manifest paths name.
    fn next_batch(&mut self) -> Result<Batch> {
        let stop = self.stop.as_raw_fd();
        let directory = self.directory.as_raw_fd();
        // Wait for one event, then take every event already queued, so one save is reported once.
        let mut next = Some(self.queue.poll_forever(None).context(NoEventSnafu)?);
        let mut edited = false;
        while let Some(event) = next {
            match (event.ident, event.data) {
                // A signal interrupted the wait, or the event was for a file no longer watched.
                (_, EventData::Error(err))
                    if matches!(err.kind(), ErrorKind::Interrupted | ErrorKind::NotFound) => {}
                (_, EventData::Error(source)) => return Err(Error::Kqueue { source }),
                (Ident::Fd(fd), _) if fd == stop => return Ok(Batch::Stop),
                (Ident::Fd(fd), EventData::Vnode(_)) if fd != directory => edited = true,
                _ => {}
            }
            next = self.queue.poll(None);
        }

        let replaced = self.rearm()?;
        if replaced {
            self.queue.watch().context(KqueueSnafu)?;
        }
        Ok(if edited || replaced {
            Batch::Changed
        } else {
            Batch::Unchanged
        })
    }

    /// Watch the file each manifest path names now, and return whether any path names a
    /// different file than when last checked. The caller registers new watches with
    /// [`Watcher::watch`]. Fails when the root path no longer names the watched directory, or a
    /// manifest that exists cannot be watched.
    fn rearm(&mut self) -> Result<bool> {
        let root = std::fs::metadata(&self.root)
            .ok()
            .map(|metadata| FileIdentity::of(&metadata));
        ensure!(
            root == Some(self.root_identity),
            RootReplacedSnafu { path: &self.root }
        );
        let mut replaced = false;
        for manifest in &mut self.manifests {
            let current = match std::fs::metadata(&manifest.path) {
                Ok(metadata) => Some(FileIdentity::of(&metadata)),
                Err(err) if err.kind() == ErrorKind::NotFound => None,
                Err(source) => {
                    return Err(Error::Manifest {
                        path: manifest.path.clone(),
                        source,
                    });
                }
            };
            if current == manifest.identity {
                continue;
            }
            replaced = true;
            manifest.identity = None;
            if let Some(previous) = manifest.file.take() {
                // Closing the file removes its event registration; this keeps the queue's own
                // records in step, and fails harmlessly if the kernel already dropped it.
                let _ = self.queue.remove_file(&previous, EventFilter::EVFILT_VNODE);
            }
            if current.is_none() {
                continue;
            }
            let file = match open_for_events(&manifest.path) {
                Ok(file) => file,
                // Removed since it was checked, which the directory reports.
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(source) => {
                    return Err(Error::Manifest {
                        path: manifest.path.clone(),
                        source,
                    });
                }
            };
            let metadata = file.metadata().context(ManifestSnafu {
                path: &manifest.path,
            })?;
            manifest.identity = Some(FileIdentity::of(&metadata));
            self.queue
                .add_file(
                    &file,
                    EventFilter::EVFILT_VNODE,
                    FilterFlag::NOTE_WRITE
                        | FilterFlag::NOTE_EXTEND
                        | FilterFlag::NOTE_ATTRIB
                        | FilterFlag::NOTE_DELETE
                        | FilterFlag::NOTE_RENAME
                        | FilterFlag::NOTE_REVOKE,
                )
                .context(KqueueSnafu)?;
            manifest.file = Some(file);
        }
        Ok(replaced)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        os::unix::fs::PermissionsExt,
        sync::{
            OnceLock,
            mpsc::{Receiver, RecvTimeoutError, channel},
        },
        time::Duration,
    };

    const REPORTED_WITHIN: Duration = Duration::from_secs(5);
    const QUIET: Duration = Duration::from_millis(200);

    /// Each report says whether the watch claimed to be running when it reported.
    fn start_watch(root: &Path) -> (RootManifestWatch, Receiver<bool>) {
        let (tx, rx) = channel();
        let running: Arc<OnceLock<Arc<AtomicBool>>> = Arc::new(OnceLock::new());
        let watch = RootManifestWatch::start(
            root,
            [root.join("spicepod.yaml"), root.join("spicepod.yml")],
            {
                let running = Arc::clone(&running);
                move || {
                    let claimed = running
                        .get()
                        .is_some_and(|running| running.load(Ordering::Acquire));
                    tx.send(claimed).is_ok()
                }
            },
        )
        .expect("failed to start the watch");
        running
            .set(watch.running())
            .expect("the flag is shared once");
        (watch, rx)
    }

    /// Returns whether the watch claimed to be running when it reported.
    fn expect_report(rx: &Receiver<bool>, what: &str) -> bool {
        let running = rx
            .recv_timeout(REPORTED_WITHIN)
            .unwrap_or_else(|err| panic!("{what} must be reported: {err:?}"));
        // One save can arrive as more than one batch of events (truncate, then write).
        while rx.recv_timeout(QUIET).is_ok() {}
        running
    }

    fn write_spicepod(path: &Path, name: &str) {
        std::fs::write(path, format!("version: v1\nkind: Spicepod\nname: {name}\n"))
            .expect("failed to write spicepod");
    }

    /// Writes the new manifest beside `path` and renames it over `path`, as editors save.
    fn replace(path: &Path, name: &str) {
        let staged = path.with_extension("staged");
        write_spicepod(&staged, name);
        std::fs::rename(&staged, path).expect("failed to replace spicepod");
    }

    /// `kqueue` watches open files, so every way a manifest changes must still be reported,
    /// including edits to a file that replaced the one first watched, and a manifest that did
    /// not exist when the watch started. Other files in the root must not be reported.
    #[test]
    fn every_kind_of_manifest_change_is_reported() {
        let root = tempfile::tempdir().expect("failed to create temp dir");
        let primary = root.path().join("spicepod.yaml");
        let alternate = root.path().join("spicepod.yml");
        write_spicepod(&primary, "test");
        let (watch, rx) = start_watch(root.path());

        // First, so no late report of an earlier change can be taken for one of this.
        std::fs::write(root.path().join("notes.txt"), "unrelated")
            .expect("failed to write an unrelated file");
        assert_eq!(
            rx.recv_timeout(QUIET),
            Err(RecvTimeoutError::Timeout),
            "an unrelated file in the root must not be reported"
        );

        write_spicepod(&primary, "edited");
        expect_report(&rx, "an edit in place");
        replace(&primary, "replaced");
        expect_report(&rx, "a replacement");
        write_spicepod(&primary, "replaced, then edited");
        expect_report(&rx, "an edit to the replacement");

        std::fs::remove_file(&primary).expect("failed to remove spicepod");
        expect_report(&rx, "a removal");
        write_spicepod(&alternate, "created");
        expect_report(&rx, "a creation");
        write_spicepod(&alternate, "created, then edited");
        expect_report(&rx, "an edit to the created manifest");

        let running = watch.running();
        drop(watch);
        // A late report of the last edit can still be queued.
        let ended = loop {
            if let Err(err) = rx.recv_timeout(REPORTED_WITHIN) {
                break err;
            }
        };
        assert_eq!(
            ended,
            RecvTimeoutError::Disconnected,
            "dropping the watch must end its thread"
        );
        assert!(
            !running.load(Ordering::Acquire),
            "an ended watch must not claim to report"
        );
    }

    /// The platform watcher skips root manifest events while the watch claims to run, so a
    /// watch that loses sight of a manifest must stop claiming it before it reports, or an edit
    /// made between the two would go unreported.
    #[test]
    fn a_watch_that_loses_sight_of_a_manifest_stops_before_it_reports() {
        let parent = tempfile::tempdir().expect("failed to create temp dir");
        let root = parent.path().join("app");
        std::fs::create_dir(&root).expect("failed to create the root");
        write_spicepod(&root.join("spicepod.yaml"), "test");
        let (_watch, rx) = start_watch(&root);
        std::fs::rename(&root, parent.path().join("app.old")).expect("failed to move the root");
        assert!(
            !expect_report(&rx, "moving the root"),
            "a watch whose root moved must stop before it reports"
        );

        let root = tempfile::tempdir().expect("failed to create temp dir");
        let primary = root.path().join("spicepod.yaml");
        write_spicepod(&primary, "test");
        let (_watch, rx) = start_watch(root.path());
        let staged = primary.with_extension("staged");
        write_spicepod(&staged, "unreadable");
        std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o000))
            .expect("failed to make the replacement unreadable");
        // Root ignores the mode bits, which would leave the replacement readable.
        if File::open(&staged).is_ok() {
            return;
        }
        std::fs::rename(&staged, &primary).expect("failed to replace spicepod");
        assert!(
            !expect_report(&rx, "an unreadable replacement"),
            "a watch that cannot open a manifest must stop before it reports"
        );
    }

    /// Opening a FIFO for reading waits for a writer, which would stall the watch.
    #[test]
    fn a_fifo_manifest_does_not_stall_the_watch() {
        let root = tempfile::tempdir().expect("failed to create temp dir");
        let primary = root.path().join("spicepod.yaml");
        let status = std::process::Command::new("mkfifo")
            .arg(&primary)
            .status()
            .expect("failed to run mkfifo");
        assert!(status.success(), "mkfifo failed: {status}");

        let (tx, rx) = channel();
        let path = root.path().to_path_buf();
        std::thread::spawn(move || {
            let started = RootManifestWatch::start(
                &path,
                [path.join("spicepod.yaml"), path.join("spicepod.yml")],
                || true,
            );
            let _ = tx.send(started.is_ok());
        });
        rx.recv_timeout(REPORTED_WITHIN)
            .expect("starting a watch of a FIFO manifest must not stall");
    }
}
