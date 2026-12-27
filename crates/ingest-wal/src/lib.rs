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
use std::time::Duration;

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

    /// Record `seq` was acknowledged, as a later record states, and cannot be read.
    #[snafu(display("record {seq} of '{}' failed its checksum", path.display()))]
    Unreadable {
        path: PathBuf,
        seq: u64,
        acknowledged_through: u64,
    },

    #[snafu(display("'{}' {reason}", path.display()))]
    Inconsistent { path: PathBuf, reason: &'static str },

    #[snafu(display(
        "the log starts at record {oldest} in '{}', after record {from_seq}",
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

    #[snafu(display("the log is closed"))]
    Closed,
}

#[derive(Clone, Copy, Debug)]
pub struct Options {
    segment_bytes: usize,
    max_segments: usize,
    max_group_bytes: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self::new(64 << 20, 16)
    }
}

impl Options {
    /// `segment_bytes` is a multiple of 4096; the log holds at most `max_segments` segments of
    /// records that are not released.
    #[must_use]
    pub fn new(segment_bytes: usize, max_segments: usize) -> Self {
        Self {
            segment_bytes,
            max_segments,
            max_group_bytes: 8 << 20,
        }
    }

    #[must_use]
    pub fn max_record_bytes(&self) -> usize {
        self.segment_bytes
            .saturating_sub(BLOCK + FRAME_HEADER)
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

enum Command {
    Append(Vec<u8>, oneshot::Sender<Result<u64>>),
    Release(u64),
}

pub struct Log {
    commands: Option<mpsc::Sender<Command>>,
    writer: Option<JoinHandle<()>>,
    max_record: usize,
}

/// The pending acknowledgement of one appended record.
pub struct Ack(Result<oneshot::Receiver<Result<u64>>>);

impl Ack {
    /// Resolves to the record's number once it is on the device.
    ///
    /// # Errors
    ///
    /// The record was not written: it is too large, a write or sync failed, or the log closed.
    pub async fn wait(self) -> Result<u64> {
        self.0?.await.unwrap_or(Err(Error::Closed))
    }

    /// [`Ack::wait`] for a thread outside an async runtime.
    ///
    /// # Errors
    ///
    /// As [`Ack::wait`].
    pub fn wait_blocking(self) -> Result<u64> {
        self.0?.blocking_recv().unwrap_or(Err(Error::Closed))
    }
}

impl Log {
    /// Opens the log in `dir`, creating it when absent, and passes every record numbered
    /// `from_seq` or later to `on_record`, in order. Blocks on file I/O.
    ///
    /// # Errors
    ///
    /// A file cannot be read or written, the files do not form one log, the log no longer holds
    /// record `from_seq`, or an acknowledged record cannot be read ([`Error::Unreadable`], after
    /// `on_record` has received the records before it).
    pub fn open(
        dir: &Path,
        options: Options,
        from_seq: u64,
        on_record: &mut dyn FnMut(u64, &[u8]),
    ) -> Result<Self> {
        let io = |action| IoSnafu { action, path: dir };
        std::fs::create_dir_all(dir).context(io("create"))?;
        let engine = Engine::open(Directory(dir.to_path_buf()), options, from_seq, on_record)?;
        let (commands, receiver) = mpsc::channel();
        let writer = std::thread::Builder::new()
            .name("ingest-wal".to_string())
            .spawn(move || write(engine, &receiver))
            .context(io("start the writer of"))?;
        Ok(Self {
            commands: Some(commands),
            writer: Some(writer),
            max_record: options.max_record_bytes(),
        })
    }

    /// Queues `payload` as the next record. Records are numbered in the order of these calls, and
    /// while the log is full of records that are not released the acknowledgement waits. The
    /// queue has no bound of its own: the caller bounds how many appends wait at once.
    #[must_use]
    pub fn append(&self, payload: Vec<u8>) -> Ack {
        if payload.len() > self.max_record {
            return Ack(RecordTooLargeSnafu {
                bytes: payload.len(),
                max: self.max_record,
            }
            .fail());
        }
        let (reply, ack) = oneshot::channel();
        let sent = self
            .commands
            .as_ref()
            .is_some_and(|commands| commands.send(Command::Append(payload, reply)).is_ok());
        Ack(if sent { Ok(ack) } else { Err(Error::Closed) })
    }

    /// Records through `seq` are stored elsewhere: the log may reuse the segments that hold them
    /// and will not replay them.
    pub fn release_through(&self, seq: u64) {
        if let Some(commands) = &self.commands {
            let _ = commands.send(Command::Release(seq));
        }
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        self.commands = None;
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

fn write<S: Storage>(mut engine: Engine<S>, commands: &mpsc::Receiver<Command>) {
    let mut waiting: VecDeque<(Vec<u8>, oneshot::Sender<Result<u64>>)> = VecDeque::new();
    let mut failed: Option<Error> = None;
    let mut full = false;
    loop {
        let mut next = if waiting.is_empty() || full {
            let command = commands.recv_timeout(WITNESS_AFTER).or_else(|idle| {
                if failed.is_none()
                    && let Err(error) = engine.witness()
                {
                    failed = Some(error);
                }
                match idle {
                    mpsc::RecvTimeoutError::Timeout => commands.recv().map_err(|_| ()),
                    mpsc::RecvTimeoutError::Disconnected => Err(()),
                }
            });
            match command {
                Ok(command) => Some(command),
                Err(()) => return,
            }
        } else {
            commands.try_recv().ok()
        };
        while let Some(command) = next {
            match (command, &failed) {
                (Command::Append(_, reply), Some(error)) => {
                    let _ = reply.send(Err(error.clone()));
                }
                (Command::Append(payload, reply), None) => waiting.push_back((payload, reply)),
                (Command::Release(seq), _) => {
                    engine.release_through(seq);
                    full = false;
                }
            }
            next = commands.try_recv().ok();
        }
        if waiting.is_empty() || full {
            continue;
        }
        let payloads: Vec<&[u8]> = waiting
            .iter()
            .map(|(payload, _)| payload.as_slice())
            .collect();
        let first = engine.next_seq();
        match engine.append(&payloads) {
            Ok(0) => full = true,
            Ok(taken) => {
                for (seq, (_, reply)) in (first..).zip(waiting.drain(..taken)) {
                    let _ = reply.send(Ok(seq));
                }
            }
            Err(error @ Error::RecordTooLarge { .. }) => {
                if let Some((_, reply)) = waiting.pop_front() {
                    let _ = reply.send(Err(error));
                }
            }
            Err(error) => {
                for (_, reply) in waiting.drain(..) {
                    let _ = reply.send(Err(error.clone()));
                }
                failed = Some(error);
            }
        }
    }
}
