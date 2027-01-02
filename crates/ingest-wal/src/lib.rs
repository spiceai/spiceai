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

//! A write-ahead log on a local directory, with group commit.
//!
//! Records are checksummed, numbered in sequence, and kept in preallocated segment files that are
//! reused once their records are released. An append is acknowledged when its record, and every
//! record before it, is on the device; records appended while a write is in flight share the next.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use snafu::{ResultExt, Snafu, ensure};
use tokio::sync::oneshot;

mod engine;
mod format;
#[cfg(test)]
mod sim;
mod storage;
#[cfg(test)]
mod tests;

use engine::Engine;
use format::{BLOCK, FRAME_HEADER};
use storage::{Directory, Storage};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Clone, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display("failed to {action} '{}': {source}", path.display()))]
    Io {
        action: &'static str,
        path: PathBuf,
        #[snafu(source(from(std::io::Error, Arc::new)))]
        source: Arc<std::io::Error>,
    },

    /// Record `seq` was acknowledged, as a later record states, and cannot be read: the log
    /// takes no record ([`Log::unreadable`]).
    #[snafu(display("record {seq} of '{}' failed its checksum", path.display()))]
    Unreadable { path: PathBuf, seq: u64 },

    #[snafu(display("'{}' {reason}", path.display()))]
    Inconsistent { path: PathBuf, reason: &'static str },

    /// No file of the log holds the records from `from_seq` to the one before `oldest`, the
    /// first record of the file at `path`.
    #[snafu(display(
        "'{}' starts at record {oldest}, and no file of the log holds the records from {from_seq} to it",
        path.display()
    ))]
    MissingRecords {
        path: PathBuf,
        from_seq: u64,
        oldest: u64,
    },

    #[snafu(display("a record of {bytes} bytes is larger than the {max} bytes a segment holds"))]
    RecordTooLarge { bytes: usize, max: usize },

    #[snafu(display("{reason}"))]
    InvalidOptions { reason: &'static str },

    /// Another open log holds the directory, in this process or another.
    #[snafu(display("'{}' is open as a log already, here or in another process", path.display()))]
    InUse { path: PathBuf },

    #[snafu(display("the log is closed"))]
    Closed,

    #[snafu(display("the log writer stopped before reporting the append outcome"))]
    ReplyLost,

    #[snafu(display("the log refused an unwritten append after its writer failed: {cause}"))]
    RejectedAfterFailure { cause: Arc<Error> },
}

/// An acknowledged record that cannot be read, in a segment file as the log wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unreadable {
    /// The segment file.
    pub path: PathBuf,
    /// The first record of the file that cannot be read, among those the open was asked for.
    pub seq: u64,
    /// How many acknowledged records of the file cannot be read, among those the open was
    /// asked for.
    pub records: u64,
}

type RecoveredSize = fn(&[u8]) -> Option<usize>;

#[derive(Clone, Copy, Debug)]
pub struct Options {
    segment_bytes: usize,
    max_segments: usize,
    max_group_bytes: usize,
    recovered_size: Option<RecoveredSize>,
}

impl Default for Options {
    fn default() -> Self {
        Self::new(Self::SEGMENT_BYTES, Self::MAX_SEGMENTS)
    }
}

impl Options {
    /// Segment geometry shared by local ingest writers and replicas.
    pub const SEGMENT_BYTES: usize = 64 << 20;
    /// A writer may lower this limit to respect available space.
    pub const MAX_SEGMENTS: usize = 16;

    /// `segment_bytes` is a multiple of 4096; the log holds at most `max_segments` segments of
    /// records that are not released.
    #[must_use]
    pub fn new(segment_bytes: usize, max_segments: usize) -> Self {
        Self {
            segment_bytes,
            max_segments,
            max_group_bytes: 8 << 20,
            recovered_size: None,
        }
    }

    /// Reconstruct decoded lengths in the tail when reopening an encoded log.
    /// An unmeasured tail reserves the entire payload capacity for expansion.
    #[must_use]
    pub fn with_recovered_size(mut self, recovered_size: fn(&[u8]) -> Option<usize>) -> Self {
        self.recovered_size = Some(recovered_size);
        self
    }

    #[must_use]
    pub fn max_record_bytes(&self) -> usize {
        self.segment_bytes
            .saturating_sub(BLOCK + 2 * FRAME_HEADER)
            .min(usize::try_from(u32::MAX).unwrap_or(usize::MAX))
    }

    fn check(&self) -> Result<()> {
        ensure!(
            self.segment_bytes >= 2 * BLOCK && self.segment_bytes.is_multiple_of(BLOCK),
            InvalidOptionsSnafu {
                reason: "a segment is a multiple of 4096 bytes, and at least two"
            }
        );
        ensure!(
            self.max_segments >= 2,
            InvalidOptionsSnafu {
                reason: "a log needs at least two segments"
            }
        );
        Ok(())
    }
}

/// How long the log is idle before it writes a witness after its last group.
const WITNESS_AFTER: Duration = Duration::from_millis(100);

struct Record {
    payload: Vec<u8>,
    decoded_bytes: Option<usize>,
}

impl From<Vec<u8>> for Record {
    fn from(payload: Vec<u8>) -> Self {
        Self {
            payload,
            decoded_bytes: None,
        }
    }
}

enum Command {
    Append(Record, oneshot::Sender<Result<u64>>),
    Release(u64),
    Stop(oneshot::Sender<Result<()>>),
}

struct CommandGate {
    sender: Option<mpsc::Sender<Command>>,
    stopping: bool,
}

pub struct Log {
    commands: parking_lot::Mutex<CommandGate>,
    writer: Option<JoinHandle<()>>,
    max_record: usize,
    first_new: u64,
    unreadable: Option<Unreadable>,
    skipped: u64,
    /// Keeps the live synced-position cursor owned while a damaged log is
    /// open for inspection but cannot start a writer.
    _read_only_cursor: Option<Cursor>,
    /// Locked while the log is open: one log writes the directory at a time.
    _lock: std::fs::File,
}

/// The file in a log's directory that the open log holds a lock on.
const LOCK_FILE: &str = "LOCK";
const CURSOR: &str = "SNAPSHOT";

/// The writer publishes its acknowledged high-water mark before replying. A
/// process restart checks the old mark against the segments before replacing
/// it, so losing the newest segment cannot silently shorten the log. This
/// position is synced, but a power loss can tear its in-place rewrite. A
/// reader's ownership check does not block the appender. The epoch changes at
/// every open.
struct Cursor {
    initialized: bool,
    file: std::fs::File,
    path: PathBuf,
    epoch: format::LogId,
}

#[derive(Clone, Copy)]
struct Position {
    epoch: format::LogId,
    log_id: format::LogId,
    through: u64,
}

impl Cursor {
    fn is_format_one(bytes: &[u8]) -> bool {
        if bytes.len() != 32 {
            return false;
        }
        let mut epoch = [0; 16];
        epoch.copy_from_slice(&bytes[..16]);
        bytes[24..] == format::checksum(&epoch, &bytes[16..24], &[]).to_le_bytes()
    }

    fn decode(path: &Path, bytes: &[u8]) -> Result<Position> {
        ensure!(
            bytes.len() == 48,
            InconsistentSnafu {
                path,
                reason: "does not hold a complete synced position"
            }
        );
        let mut epoch = [0; 16];
        epoch.copy_from_slice(&bytes[..16]);
        let mut log_id = [0; 16];
        log_id.copy_from_slice(&bytes[16..32]);
        let mut position = [0; 8];
        position.copy_from_slice(&bytes[32..40]);
        ensure!(
            bytes[40..] == format::checksum(&epoch, &bytes[16..40], &[]).to_le_bytes(),
            InconsistentSnafu {
                path,
                reason: "does not hold a complete synced position"
            }
        );
        Ok(Position {
            epoch,
            log_id,
            through: u64::from_le_bytes(position),
        })
    }

    fn previous(dir: &Path) -> Result<Option<Position>> {
        let path = dir.join(CURSOR);
        match std::fs::read(&path) {
            Ok(bytes) => Self::decode(&path, &bytes).map(Some),
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(source).context(IoSnafu {
                action: "read",
                path,
            }),
        }
    }

    fn open(dir: &Path) -> Result<Self> {
        let path = dir.join(CURSOR);
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .context(IoSnafu {
                action: "open",
                path: &path,
            })?;
        // The owner claim distinguishes a live position from bytes left
        // by a crashed writer or an appender that predates this protocol.
        match file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return InUseSnafu { path: dir }.fail(),
            Err(std::fs::TryLockError::Error(source)) => {
                return Err(source).context(IoSnafu {
                    action: "claim",
                    path: &path,
                });
            }
        }
        // A failed initialization with no segments may have left trailing
        // bytes. Trim them once on open, before the first new publication.
        if file
            .metadata()
            .context(IoSnafu {
                action: "read the size of",
                path: &path,
            })?
            .len()
            > 48
        {
            file.set_len(48).context(IoSnafu {
                action: "size",
                path: &path,
            })?;
        }
        Ok(Self {
            initialized: false,
            file,
            path,
            epoch: *uuid::Uuid::new_v4().as_bytes(),
        })
    }

    fn publish(&mut self, log_id: &format::LogId, through: u64) -> Result<()> {
        use std::io::{Seek, Write};
        let mut bytes = [0_u8; 48];
        let position = through.to_le_bytes();
        bytes[..16].copy_from_slice(&self.epoch);
        bytes[16..32].copy_from_slice(log_id);
        bytes[32..40].copy_from_slice(&position);
        let sum = format::checksum(&self.epoch, &bytes[16..40], &[]);
        bytes[40..].copy_from_slice(&sum.to_le_bytes());
        let io = |action| IoSnafu {
            action,
            path: &self.path,
        };
        self.file.rewind().context(io("seek in"))?;
        self.file
            .write_all(&bytes)
            .context(io("publish a synced position in"))?;
        // Sync file metadata on the first publication of every writer epoch.
        // Subsequent writes replace the same 48 bytes. On Linux, fdatasync
        // persists them and the metadata needed to read them without forcing
        // an inode timestamp update through the journal for every group.
        if cfg!(target_os = "linux") && self.initialized {
            self.file.sync_data()
        } else {
            self.file.sync_all()
        }
        .context(io("sync the acknowledged position in"))?;
        self.initialized = true;
        Ok(())
    }

    fn read(dir: &Path) -> Result<Position> {
        use std::io::Read;
        let path = dir.join(CURSOR);
        let io = |action| IoSnafu {
            action,
            path: &path,
        };
        let mut file = std::fs::File::open(&path).context(io("open"))?;
        let mut bytes = [0_u8; 48];
        file.read_exact(&mut bytes).context(io("read"))?;
        match file.try_lock_shared() {
            Err(std::fs::TryLockError::WouldBlock) => {}
            Ok(()) => {
                return InconsistentSnafu {
                    path: &path,
                    reason: "has no active publisher",
                }
                .fail();
            }
            Err(std::fs::TryLockError::Error(error)) => {
                return Err(error).context(io("check ownership of"));
            }
        }
        Self::decode(&path, &bytes)
    }
}

fn previous_position(dir: &Path) -> Result<Option<Position>> {
    let slots = || {
        Directory::<true>(dir.to_path_buf())
            .slots()
            .context(IoSnafu {
                action: "list",
                path: dir,
            })
    };
    let prior = Cursor::previous(dir);
    if matches!(&prior, Err(Error::Inconsistent { .. })) {
        let path = dir.join(CURSOR);
        let bytes = std::fs::read(&path).context(IoSnafu {
            action: "read",
            path: &path,
        })?;
        ensure!(
            !Cursor::is_format_one(&bytes),
            InconsistentSnafu {
                path,
                reason: "uses a format-1 synced position; drain and archive that log before upgrading",
            }
        );
    }
    match prior {
        Ok(Some(prior)) => Ok(Some(prior)),
        Ok(None) => {
            ensure!(
                slots()?.is_empty(),
                InconsistentSnafu {
                    path: dir,
                    reason: "has segments but no acknowledged-position cursor"
                }
            );
            Ok(None)
        }
        Err(error @ Error::Inconsistent { .. }) => {
            if slots()?.is_empty() {
                Ok(None)
            } else {
                Err(error)
            }
        }
        Err(error) => Err(error),
    }
}

fn check_previous_position(
    dir: &Path,
    prior: Option<Position>,
    log_id: &format::LogId,
    from_seq: u64,
    next_seq: u64,
    unreadable: Option<&Unreadable>,
) -> Result<()> {
    ensure!(
        prior.is_none_or(|position| position.log_id == *log_id),
        InconsistentSnafu {
            path: dir,
            reason: "belongs to another log"
        }
    );
    if unreadable.is_none() {
        let recovered = next_seq.saturating_sub(1).max(from_seq.saturating_sub(1));
        ensure!(
            prior.is_none_or(|position| position.through <= recovered),
            InconsistentSnafu {
                path: dir,
                reason: "is missing an acknowledged ingest log position; restore the log from backup"
            }
        );
    }
    Ok(())
}

fn lock(dir: &Path) -> Result<std::fs::File> {
    let path = dir.join(LOCK_FILE);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .context(IoSnafu {
            action: "open",
            path: &path,
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => InUseSnafu { path: dir }.fail(),
        Err(std::fs::TryLockError::Error(source)) => Err(source).context(IoSnafu {
            action: "lock",
            path,
        }),
    }
}

/// The shared lock excludes an appender while inspecting its files.
fn inspection_lock(dir: &Path) -> Result<std::fs::File> {
    let path = dir.join(LOCK_FILE);
    let guard = std::fs::File::open(&path).context(IoSnafu {
        action: "open",
        path: &path,
    })?;
    match guard.try_lock_shared() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return InUseSnafu { path: dir }.fail(),
        Err(std::fs::TryLockError::Error(source)) => {
            return Err(source).context(IoSnafu {
                action: "lock",
                path,
            });
        }
    }
    Ok(guard)
}

/// The pending acknowledgement of one appended record.
pub struct Ack(Result<oneshot::Receiver<Result<u64>>>);

impl Ack {
    /// Resolves to the record's number once it is on the device.
    ///
    /// # Errors
    ///
    /// A lost reply or write failure may leave the record on the device without an acknowledgement.
    pub async fn wait(self) -> Result<u64> {
        self.0?.await.unwrap_or(Err(Error::ReplyLost))
    }

    /// [`Ack::wait`] for a thread outside an async runtime.
    ///
    /// # Errors
    ///
    /// As [`Ack::wait`].
    pub fn wait_blocking(self) -> Result<u64> {
        self.0?.blocking_recv().unwrap_or(Err(Error::ReplyLost))
    }
}

impl Log {
    /// Capture an acknowledged suffix without blocking an appender. The
    /// inactive writer's last position also bounds process-crash recovery.
    ///
    /// # Errors
    ///
    /// A concurrent restart, recycling a required segment, or an unreadable
    /// record fails the capture. Never return an incomplete prefix.
    pub fn snapshot(dir: &Path, options: Options, from_seq: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        Self::snapshot_inner(dir, options, from_seq, false)
    }

    /// Capture a suffix for a dataset whose published head requires an ingest log.
    /// Even an empty suffix needs a segment as evidence that the log still exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the required log has no segment or cannot be read.
    pub fn snapshot_required(
        dir: &Path,
        options: Options,
        from_seq: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        Self::snapshot_inner(dir, options, from_seq, true)
    }

    fn snapshot_inner(
        dir: &Path,
        options: Options,
        from_seq: u64,
        required: bool,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        ensure!(
            from_seq > 0,
            InvalidOptionsSnafu {
                reason: "record numbers start at 1"
            }
        );
        let mut records = Vec::new();
        let (guard, cursor) = match inspection_lock(dir) {
            Ok(guard) => (Some(guard), previous_position(dir)?),
            Err(Error::InUse { .. }) => (None, Some(Cursor::read(dir)?)),
            Err(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
                match Directory::<true>(dir.to_path_buf()).slots() {
                    Ok(slots) if slots.is_empty() && !required => return Ok(records),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound && !required => {
                        return Ok(records);
                    }
                    Ok(slots) if slots.is_empty() => {
                        return InconsistentSnafu {
                            path: dir,
                            reason: "required ingest log has no segment; restore it from backup",
                        }
                        .fail();
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        return InconsistentSnafu {
                            path: dir,
                            reason: "required ingest log has no segment; restore it from backup",
                        }
                        .fail();
                    }
                    Err(e) => {
                        return Err(e).context(IoSnafu {
                            action: "list",
                            path: dir,
                        });
                    }
                    Ok(_) => {
                        return InconsistentSnafu {
                            path: dir,
                            reason: "has segments without an ownership lock",
                        }
                        .fail();
                    }
                }
            }
            Err(error) => return Err(error),
        };
        if required
            && Directory::<true>(dir.to_path_buf())
                .slots()
                .context(IoSnafu {
                    action: "list",
                    path: dir,
                })?
                .is_empty()
        {
            return InconsistentSnafu {
                path: dir,
                reason: "required ingest log has no segment; restore it from backup",
            }
            .fail();
        }
        let live = guard.is_none();
        if live && cursor.is_some_and(|position| position.through < from_seq) {
            return Ok(records);
        }
        let engine = Engine::open(
            Directory::<true>(dir.to_path_buf()),
            options,
            cursor.map(|position| position.log_id),
            from_seq,
            &mut |id, bytes| {
                if !live || cursor.is_none_or(|position| id <= position.through) {
                    records.push((id, bytes.to_vec()));
                }
            },
        )?;
        drop(guard);
        if let Some(found) = engine.unreadable()
            && (!live || cursor.is_none_or(|position| found.seq <= position.through))
        {
            return Err(Error::Unreadable {
                path: found.path.clone(),
                seq: found.seq,
            });
        }
        if let Some(position) = cursor {
            ensure!(
                position.log_id == *engine.log_id(),
                InconsistentSnafu {
                    path: dir,
                    reason: "belongs to another log"
                }
            );
            if live {
                let now = Cursor::read(dir)?;
                ensure!(
                    position.epoch == now.epoch
                        && position.log_id == now.log_id
                        && position.through <= now.through,
                    InconsistentSnafu {
                        path: dir,
                        reason: "changed owners during a snapshot"
                    }
                );
            }
            ensure!(
                engine.covers_prefix(
                    from_seq,
                    position.through,
                    records.iter().map(|(id, _)| *id)
                ),
                InconsistentSnafu {
                    path: dir,
                    reason: "no longer holds the requested synced prefix"
                }
            );
        }
        Ok(records)
    }

    /// Read an inactive log without creating or repairing anything. Multiple
    /// followers may inspect the same directory. A live writer excludes them.
    /// The caller must discard the collected records if inspection fails.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InUse`] when a writer owns the log, or an error
    /// if the files cannot be read or do not belong to one log.
    pub fn inspect(
        dir: &Path,
        options: Options,
        from_seq: u64,
        on_record: &mut dyn FnMut(u64, &[u8]),
    ) -> Result<Option<Unreadable>> {
        let _guard = inspection_lock(dir)?;
        let prior = previous_position(dir)?;
        let engine = Engine::open(
            Directory::<true>(dir.to_path_buf()),
            options,
            prior.map(|position| position.log_id),
            from_seq,
            on_record,
        )?;
        check_previous_position(
            dir,
            prior,
            engine.log_id(),
            from_seq,
            engine.next_seq(),
            engine.unreadable(),
        )?;
        Ok(engine.unreadable().cloned())
    }

    /// Opens the log in `dir`, creating it when absent, and passes every record numbered
    /// `from_seq` or later that can be read to `on_record`, in order. Blocks on file I/O.
    ///
    /// When an acknowledged record cannot be read, the log opens to be read only
    /// ([`Log::unreadable`]): `on_record` receives records before and after it only when
    /// their boundaries and checksums can be established. An append fails with
    /// [`Error::Unreadable`], and no file of the log is changed, so that the
    /// file can be put right. A copy of the file's readable records is kept beside it. Once the
    /// file is taken out of `dir`, an open goes on from that copy, without the records it lacks
    /// ([`Log::skipped`]).
    ///
    /// # Errors
    ///
    /// A file cannot be read or written, another open log holds the directory, the files do
    /// not form one log, or the log no longer holds a record from `from_seq` on that it once
    /// held.
    pub fn open(
        dir: &Path,
        options: Options,
        from_seq: u64,
        on_record: &mut dyn FnMut(u64, &[u8]),
    ) -> Result<Self> {
        Self::open_inner(dir, options, from_seq, on_record, false)
    }

    /// Open a log named by a committed dataset head. A missing segment is an error even when
    /// the caller has already committed every export it has seen.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Inconsistent`] when no log segment remains, or any error from
    /// [`Self::open`].
    pub fn open_required(
        dir: &Path,
        options: Options,
        from_seq: u64,
        on_record: &mut dyn FnMut(u64, &[u8]),
    ) -> Result<Self> {
        Self::open_inner(dir, options, from_seq, on_record, true)
    }

    fn open_inner(
        dir: &Path,
        options: Options,
        from_seq: u64,
        on_record: &mut dyn FnMut(u64, &[u8]),
        required: bool,
    ) -> Result<Self> {
        let io = |action| IoSnafu { action, path: dir };
        std::fs::create_dir_all(dir).context(io("create"))?;
        let lock = lock(dir)?;
        let prior = previous_position(dir)?;
        if required
            && Directory::<true>(dir.to_path_buf())
                .slots()
                .context(io("list"))?
                .is_empty()
        {
            return InconsistentSnafu {
                path: dir,
                reason: "required ingest log has no segment; restore it from backup",
            }
            .fail();
        }
        // An unsuccessful owner claim must not deliver any replay callback.
        let mut cursor = Cursor::open(dir)?;
        if prior.is_some() {
            // A writer's open can repair or reclaim segment bytes. Check the
            // acknowledged floor against a read-only walk first, so a
            // refused open leaves every original file available for repair.
            let observed = Engine::open(
                Directory::<true>(dir.to_path_buf()),
                options,
                prior.map(|position| position.log_id),
                from_seq,
                &mut |_, _| {},
            )?;
            check_previous_position(
                dir,
                prior,
                observed.log_id(),
                from_seq,
                observed.next_seq(),
                observed.unreadable(),
            )?;
        }
        let mut engine = Engine::open(
            Directory::<false>(dir.to_path_buf()),
            options,
            prior.map(|position| position.log_id),
            from_seq,
            on_record,
        )?;
        let first_new = engine.next_seq();
        let skipped = engine.skipped();
        check_previous_position(
            dir,
            prior,
            engine.log_id(),
            from_seq,
            first_new,
            engine.unreadable(),
        )?;
        if let Some(unreadable) = engine.unreadable().cloned() {
            cursor.publish(
                engine.log_id(),
                prior.map_or(first_new - 1, |position| {
                    position.through.max(first_new - 1)
                }),
            )?;
            return Ok(Self {
                commands: parking_lot::Mutex::new(CommandGate {
                    sender: None,
                    stopping: false,
                }),
                writer: None,
                max_record: options.max_record_bytes(),
                first_new,
                unreadable: Some(unreadable),
                skipped,
                _read_only_cursor: Some(cursor),
                _lock: lock,
            });
        }
        // The dataset can name this log in its committed head before its first
        // export. A durable empty segment lets recovery tell that state from
        // an operator deleting every segment after acknowledged exports.
        cursor.publish(engine.log_id(), first_new - 1)?;
        engine.ensure_segment()?;
        let (commands, receiver) = mpsc::channel();
        let writer = std::thread::Builder::new()
            .name("ingest-wal".to_string())
            .spawn(move || write(engine, &receiver, cursor))
            .context(io("start the writer of"))?;
        Ok(Self {
            commands: parking_lot::Mutex::new(CommandGate {
                sender: Some(commands),
                stopping: false,
            }),
            writer: Some(writer),
            max_record: options.max_record_bytes(),
            first_new,
            unreadable: None,
            skipped,
            _read_only_cursor: None,
            _lock: lock,
        })
    }

    /// The acknowledged record that cannot be read, while the log takes no record for it.
    #[must_use]
    pub fn unreadable(&self) -> Option<&Unreadable> {
        self.unreadable.as_ref()
    }

    /// How many acknowledged records numbered `from_seq` or later the open went past: records of
    /// a file that was taken out of the directory after one of them could not be read.
    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.skipped
    }

    /// The number of the first record appended after the open: one past the last record it
    /// replayed, or `from_seq` when it replayed none.
    #[must_use]
    pub fn first_new_record(&self) -> u64 {
        self.first_new
    }

    /// The largest payload [`Log::append`] takes.
    #[must_use]
    pub fn max_record_bytes(&self) -> usize {
        self.max_record
    }

    /// Queues `payload` as the next record. Records are numbered in the order of these calls, and
    /// while the log is full of records that are not released the acknowledgement waits. The
    /// queue has no bound of its own: the caller bounds how many appends wait at once.
    #[must_use]
    pub fn append(&self, payload: Vec<u8>) -> Ack {
        self.enqueue(payload, None)
    }

    /// Queues a record whose stored representation may be smaller than its decoded size.
    /// Charge every such record against the segment until the file is recycled. A reader
    /// can still pin an older checkpoint after the writer has released the record.
    #[must_use]
    pub fn append_encoded(&self, payload: Vec<u8>, decoded_bytes: usize) -> Ack {
        self.enqueue(payload, Some(decoded_bytes))
    }

    fn enqueue(&self, payload: Vec<u8>, decoded_bytes: Option<usize>) -> Ack {
        let bytes = payload.len().max(decoded_bytes.unwrap_or_default());
        if bytes > self.max_record {
            return Ack(RecordTooLargeSnafu {
                bytes,
                max: self.max_record,
            }
            .fail());
        }
        if let Some(unreadable) = &self.unreadable {
            return Ack(UnreadableSnafu {
                path: unreadable.path.clone(),
                seq: unreadable.seq,
            }
            .fail());
        }
        let (reply, ack) = oneshot::channel();
        let commands = self.commands.lock();
        let sent = !commands.stopping
            && commands.sender.as_ref().is_some_and(|sender| {
                sender
                    .send(Command::Append(
                        Record {
                            payload,
                            decoded_bytes,
                        },
                        reply,
                    ))
                    .is_ok()
            });
        Ack(if sent { Ok(ack) } else { Err(Error::Closed) })
    }

    /// Stop the writer even if requests hold the log open waiting for space.
    /// A sync in progress completes normally. Requests still unwritten when
    /// the worker reaches the queued stop receive [`Error::Closed`]; the
    /// lock stays held until the last owner leaves.
    /// The receiver reports the final witness write, including an earlier
    /// writer failure. A log opened with an unreadable record has no writer.
    #[must_use]
    pub fn stop(&self) -> oneshot::Receiver<Result<()>> {
        let (reply, result) = oneshot::channel();
        let mut commands = self.commands.lock();
        if commands.stopping {
            let _ = reply.send(Err(Error::Closed));
        } else {
            commands.stopping = true;
            if let Some(sender) = &commands.sender {
                let _ = sender.send(Command::Stop(reply));
            } else {
                let _ = reply.send(Ok(()));
            }
        }
        result
    }

    /// Records through `seq` are stored elsewhere: the log may reuse the segments that hold them
    /// and will not replay them.
    pub fn release_through(&self, seq: u64) {
        let commands = self.commands.lock();
        if !commands.stopping
            && let Some(sender) = &commands.sender
        {
            let _ = sender.send(Command::Release(seq));
        }
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        self.commands.get_mut().sender = None;
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

fn write<S: Storage>(mut engine: Engine<S>, commands: &mpsc::Receiver<Command>, cursor: Cursor) {
    let mut publisher = Some(cursor);
    let mut waiting: VecDeque<(Record, oneshot::Sender<Result<u64>>)> = VecDeque::new();
    let mut failed: Option<Error> = None;
    let mut full = false;
    let mut gather = Duration::ZERO;
    let mut last_group = 0;
    let mut deferred = None;
    // Keep the remaining encoded size across segment boundaries. Even a
    // zero-length payload occupies a frame header.
    let mut waiting_bytes = 0usize;
    loop {
        // Poll for a pending stop even if a prior append left a full
        // group waiting, for example at a segment boundary.
        let mut next = if deferred.is_some() {
            deferred.take()
        } else if waiting.is_empty() || full {
            let command = commands.recv_timeout(WITNESS_AFTER).or_else(|idle| {
                gather = Duration::ZERO;
                if failed.is_none()
                    && let Err(error) = engine.witness()
                {
                    for (_, reply) in waiting.drain(..) {
                        let _ = reply.send(Err(Error::RejectedAfterFailure {
                            cause: Arc::new(error.clone()),
                        }));
                    }
                    failed = Some(error);
                }
                match idle {
                    mpsc::RecvTimeoutError::Timeout => commands.recv().map_err(|_| ()),
                    mpsc::RecvTimeoutError::Disconnected => Err(()),
                }
            });
            if let Ok(command) = command {
                Some(command)
            } else {
                for (_, reply) in waiting.drain(..) {
                    let _ = reply.send(Err(Error::Closed));
                }
                return;
            }
        } else {
            commands.try_recv().ok()
        };
        // After a concurrent commit, the exporters we just woke tend to
        // return together. Give them a fraction of one flush to share the
        // next group. Never extend the deadline or wait on a backlog.
        let deadline = (waiting.is_empty() && !gather.is_zero()).then(|| Instant::now() + gather);
        while let Some(command) = next {
            match (command, &failed) {
                (Command::Append(_, reply), Some(error)) => {
                    let _ = reply.send(Err(Error::RejectedAfterFailure {
                        cause: Arc::new(error.clone()),
                    }));
                }
                (Command::Append(record, reply), None) => {
                    waiting_bytes =
                        waiting_bytes.saturating_add(format::frame_len(record.payload.len()));
                    waiting.push_back((record, reply));
                    // Bound collection from a busy producer. A full log
                    // still has to receive the release that makes space.
                    if !full && waiting_bytes >= engine.max_group_bytes() {
                        break;
                    }
                }
                (Command::Stop(reply), failure) => {
                    let result = match failure {
                        Some(error) => Err(error.clone()),
                        None => engine.witness(),
                    };
                    for (_, pending) in waiting.drain(..) {
                        let _ = pending.send(Err(Error::Closed));
                    }
                    while let Ok(queued) = commands.try_recv() {
                        match queued {
                            Command::Append(_, pending) => {
                                let _ = pending.send(Err(Error::Closed));
                            }
                            Command::Stop(pending) => {
                                let _ = pending.send(Err(Error::Closed));
                            }
                            Command::Release(_) => {}
                        }
                    }
                    let _ = reply.send(result);
                    return;
                }
                (Command::Release(seq), _) => {
                    engine.release_through(seq);
                    // A release can land between two queued exports. Keep
                    // them in one group without waiting for another export
                    // or letting a stream of releases starve pending writes.
                    if !full && !waiting.is_empty() {
                        if waiting_bytes < engine.max_group_bytes() {
                            next = commands.try_recv().ok();
                            if matches!(next, Some(Command::Append(..))) {
                                continue;
                            }
                            deferred = next;
                        }
                        break;
                    }
                    full = false;
                }
            }
            // The first release of a full log exposes the next queued
            // command, which may be a stop.
            next = commands.try_recv().ok();
            if next.is_none()
                && !waiting.is_empty()
                && waiting_bytes < engine.max_group_bytes()
                && waiting.len() < last_group
                && !full
                && let Some(remaining) =
                    deadline.and_then(|end| end.checked_duration_since(Instant::now()))
            {
                next = commands.recv_timeout(remaining).ok();
            }
        }
        if waiting.is_empty() || full {
            continue;
        }
        let payloads = waiting
            .iter()
            .map(|(record, _)| (record.payload.as_slice(), record.decoded_bytes));
        let first = engine.next_seq();
        let started = Instant::now();
        match engine.append_records(payloads) {
            Ok(0) => full = true,
            Ok(taken) => {
                // Do not acknowledge a group whose high-water mark cannot
                // be published. A process restart would otherwise have no
                // evidence if this group's segment disappeared.
                if let Some(cursor) = &mut publisher
                    && let Err(error) = cursor.publish(engine.log_id(), engine.next_seq() - 1)
                {
                    publisher = None;
                    for (_, reply) in waiting.drain(..taken) {
                        let _ = reply.send(Err(error.clone()));
                    }
                    for (_, reply) in waiting.drain(..) {
                        let _ = reply.send(Err(Error::RejectedAfterFailure {
                            cause: Arc::new(error.clone()),
                        }));
                    }
                    failed = Some(error);
                    continue;
                }
                last_group = taken;
                gather = if taken > 1 {
                    (started.elapsed() / 8).min(Duration::from_micros(250))
                } else {
                    Duration::ZERO
                };
                for (seq, (record, reply)) in (first..).zip(waiting.drain(..taken)) {
                    waiting_bytes -= format::frame_len(record.payload.len());
                    let _ = reply.send(Ok(seq));
                }
            }
            Err(error @ Error::RecordTooLarge { .. }) => {
                if let Some((record, reply)) = waiting.pop_front() {
                    waiting_bytes -= format::frame_len(record.payload.len());
                    let _ = reply.send(Err(error));
                }
            }
            Err(error) => {
                let attempted = engine.attempted_in_last_append().min(waiting.len());
                for (_, reply) in waiting.drain(..attempted) {
                    let _ = reply.send(Err(error.clone()));
                }
                for (_, reply) in waiting.drain(..) {
                    let _ = reply.send(Err(Error::RejectedAfterFailure {
                        cause: Arc::new(error.clone()),
                    }));
                }
                failed = Some(error);
            }
        }
    }
}
