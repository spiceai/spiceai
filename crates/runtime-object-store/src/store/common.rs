/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

//! Common utilities for file-based object stores (FTP, SFTP, SMB, NFS).
//!
//! This module provides shared functionality to reduce code duplication across
//! network filesystem connectors.

use std::ops::Range;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::{
    Attributes, GetRange, GetResult, GetResultPayload, ListResult, ObjectMeta, path::Path,
};
use tokio::sync::{mpsc, oneshot};

/// Create a generic object store error for a given store type.
#[inline]
pub fn generic_error<T: Into<Box<dyn std::error::Error + Sync + Send>>>(
    store: &'static str,
    error: T,
) -> object_store::Error {
    object_store::Error::Generic {
        store,
        source: error.into(),
    }
}

/// Represents a directory entry returned from a filesystem walk.
#[derive(Debug, Clone)]
pub struct DirEntry {
    /// The name of the file or directory (not the full path).
    pub name: String,
    /// Whether this entry is a directory.
    pub is_dir: bool,
    /// File size in bytes (0 for directories).
    pub size: u64,
    /// Last modification time.
    pub last_modified: DateTime<Utc>,
}

impl DirEntry {
    /// Create a new file entry.
    #[must_use]
    pub fn file(name: String, size: u64, last_modified: DateTime<Utc>) -> Self {
        Self {
            name,
            is_dir: false,
            size,
            last_modified,
        }
    }

    /// Create a new directory entry.
    #[must_use]
    pub fn directory(name: String) -> Self {
        Self {
            name,
            is_dir: true,
            size: 0,
            last_modified: Utc::now(),
        }
    }
}

/// Build the full path for a directory entry given its parent path.
#[inline]
#[must_use]
pub fn build_full_path(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

/// Convert a `DirEntry` to an `ObjectMeta` for files.
#[inline]
#[must_use]
pub fn entry_to_object_meta(full_path: String, entry: &DirEntry) -> ObjectMeta {
    ObjectMeta {
        location: Path::from(full_path),
        size: entry.size,
        last_modified: entry.last_modified,
        e_tag: None,
        version: None,
    }
}

/// Check if a directory entry name should be skipped (. or ..).
#[inline]
#[must_use]
pub fn should_skip_entry(name: &str) -> bool {
    name == "." || name == ".."
}

/// Process directory entries from a listing, returning files as `ObjectMeta`
/// and directories to add to the traversal queue.
///
/// Returns a tuple of (files, directories).
pub fn process_directory_entries(
    parent_path: &str,
    entries: impl IntoIterator<Item = DirEntry>,
) -> (Vec<ObjectMeta>, Vec<String>) {
    let mut files = Vec::new();
    let mut dirs = Vec::new();

    for entry in entries {
        if should_skip_entry(&entry.name) {
            continue;
        }

        let full_path = build_full_path(parent_path, &entry.name);

        if entry.is_dir {
            dirs.push(full_path);
        } else {
            files.push(entry_to_object_meta(full_path, &entry));
        }
    }

    (files, dirs)
}

/// Process directory entries for a shallow listing (`list_with_delimiter`).
/// Returns a `ListResult` with objects (files) and `common_prefixes` (directories).
pub fn process_directory_entries_shallow(
    prefix: &str,
    entries: impl IntoIterator<Item = DirEntry>,
) -> ListResult {
    let mut objects = Vec::new();
    let mut common_prefixes = Vec::new();

    for entry in entries {
        if should_skip_entry(&entry.name) {
            continue;
        }

        let full_path = build_full_path(prefix, &entry.name);

        if entry.is_dir {
            // Directory paths are stored without trailing slashes (Path normalizes them)
            common_prefixes.push(Path::from(full_path));
        } else {
            objects.push(entry_to_object_meta(full_path, &entry));
        }
    }

    ListResult {
        common_prefixes,
        objects,
        extensions: object_store::Extensions::default(),
    }
}

/// Resolve a `GetRange` option to a concrete byte range given the total file size.
///
/// Returns `(start, end, bytes_to_read)` where:
/// - `start` is the starting byte offset (0-indexed)
/// - `end` is the ending byte offset (exclusive)
/// - `bytes_to_read` is `end - start`
///
/// Handles all `GetRange` variants:
/// - `Bounded(range)`: Use the specified range directly
/// - `Offset(n)`: Read from byte `n` to end of file
/// - `Suffix(n)`: Read the last `n` bytes of the file
#[must_use]
pub fn resolve_range(range: Option<&GetRange>, file_size: u64) -> (u64, u64, u64) {
    match range {
        Some(GetRange::Bounded(r)) => {
            let end = r.end.min(file_size);
            let start = r.start.min(end);
            (start, end, end.saturating_sub(start))
        }
        Some(GetRange::Offset(offset)) => {
            let start = (*offset).min(file_size);
            (start, file_size, file_size.saturating_sub(start))
        }
        Some(GetRange::Suffix(n)) => {
            let start = file_size.saturating_sub(*n);
            (start, file_size, file_size.saturating_sub(start))
        }
        None => (0, file_size, file_size),
    }
}

/// Build a byte `Range` from resolved start and end offsets.
#[inline]
#[must_use]
pub fn build_byte_range(start: u64, end: u64) -> Range<u64> {
    Range { start, end }
}

/// Create an `ObjectMeta` from basic file information.
#[must_use]
pub fn build_object_meta(location: Path, size: u64, last_modified: DateTime<Utc>) -> ObjectMeta {
    ObjectMeta {
        location,
        size,
        last_modified,
        e_tag: None,
        version: None,
    }
}

/// The most bytes one chunk of a streamed read holds.
pub const STREAM_CHUNK_BYTES: usize = 256 * 1024;

/// How many chunks a streamed read holds ahead of its consumer.
///
/// The reader waits for the consumer once this many are queued, so one read holds at most
/// this many chunks plus the one it is filling, however large the object is.
const STREAM_CHUNKS_AHEAD: usize = 2;

/// The sending half of a streamed read: chunks in order, or the error that ends the read.
pub type ChunkSender = mpsc::Sender<object_store::Result<Bytes>>;

/// The receiving half of a streamed read, turned into a stream by [`chunk_stream`].
pub type ChunkReceiver = mpsc::Receiver<object_store::Result<Bytes>>;

/// A bounded channel that carries a read from the task that performs it to the consumer of a
/// [`GetResult`].
///
/// Dropping the stream made from the receiver closes the channel, which tells the reader to
/// stop: a consumer that needs only the start of an object, such as schema inference, does not
/// download the rest of it.
#[must_use]
pub fn chunk_channel() -> (ChunkSender, ChunkReceiver) {
    mpsc::channel(STREAM_CHUNKS_AHEAD)
}

/// The stream of `expected` bytes of `location` that a reader sends through `receiver`.
///
/// The channel closing before `expected` bytes arrived (the reader failed without reporting
/// why, or the object ended early) fails the stream instead of ending it, so a consumer never
/// takes a shortened object for a whole one.
pub fn chunk_stream(
    store: &'static str,
    location: &Path,
    receiver: ChunkReceiver,
    expected: u64,
) -> BoxStream<'static, object_store::Result<Bytes>> {
    struct State {
        receiver: ChunkReceiver,
        remaining: u64,
        done: bool,
    }

    let location = location.to_string();
    let state = State {
        receiver,
        remaining: expected,
        done: false,
    };
    futures::stream::unfold(state, move |mut state| {
        let location = location.clone();
        async move {
            if state.done {
                return None;
            }
            let item = match state.receiver.recv().await {
                Some(Ok(chunk)) => {
                    let length = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                    if length > state.remaining {
                        state.done = true;
                        Err(generic_error(
                            store,
                            format!(
                                "reading '{location}' returned more than the {expected} bytes requested"
                            ),
                        ))
                    } else {
                        state.remaining -= length;
                        Ok(chunk)
                    }
                }
                Some(Err(error)) => {
                    state.done = true;
                    Err(error)
                }
                None if state.remaining == 0 => return None,
                None => {
                    state.done = true;
                    Err(generic_error(
                        store,
                        format!(
                            "reading '{location}' ended after {read} of its {expected} bytes; the file may have changed while it was read",
                            read = expected - state.remaining,
                        ),
                    ))
                }
            };
            Some((item, state))
        }
    })
    .boxed()
}

/// What a blocking reader reports once it has opened an object.
#[derive(Debug)]
pub struct Opened {
    pub meta: ObjectMeta,
    /// The byte range the reader will send; ignored for a `head` request.
    pub range: Range<u64>,
}

/// The blocking reader's side of [`get_blocking`].
pub struct BlockingGet {
    opened: Option<oneshot::Sender<object_store::Result<Opened>>>,
    chunks: ChunkSender,
}

impl BlockingGet {
    /// Report the object's metadata and the range that follows. `get_blocking` returns its
    /// [`GetResult`] as soon as this is called; the reader then sends the range with
    /// [`Self::send`].
    pub fn opened(&mut self, opened: Opened) {
        if let Some(sender) = self.opened.take() {
            // The `get` was dropped if this fails; `send` then reports the consumer gone.
            let _ = sender.send(Ok(opened));
        }
    }

    /// Send the next chunk, waiting while the consumer is `STREAM_CHUNKS_AHEAD` chunks
    /// behind. Returns `false` once the consumer has dropped the stream, when the reader
    /// should stop.
    #[must_use]
    pub fn send(&self, chunk: Bytes) -> bool {
        self.chunks.blocking_send(Ok(chunk)).is_ok()
    }

    /// Whether the consumer has dropped the stream, so nothing more need be read.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.chunks.is_closed()
    }
}

/// Run a `get` whose reads block, such as one over an SFTP or NFS client, on the blocking
/// pool, and stream what it reads.
///
/// `read` opens the object, calls [`BlockingGet::opened`], and then sends the range chunk by
/// chunk (or returns, for a `head` request). An error before `opened` fails the `get`; one
/// after it fails the stream. The reader is never more than `STREAM_CHUNKS_AHEAD` chunks
/// ahead of the consumer, and stops when the consumer drops the stream.
///
/// # Errors
///
/// Returns the error `read` returned before it opened the object, or an error if it ended
/// without opening it.
pub async fn get_blocking<F>(
    store: &'static str,
    head: bool,
    read: F,
) -> object_store::Result<GetResult>
where
    F: FnOnce(&mut BlockingGet) -> object_store::Result<()> + Send + 'static,
{
    let (opened_sender, opened_receiver) = oneshot::channel();
    let (chunks, receiver) = chunk_channel();
    let reader = tokio::task::spawn_blocking(move || {
        let mut get = BlockingGet {
            opened: Some(opened_sender),
            chunks,
        };
        if let Err(error) = read(&mut get) {
            match get.opened.take() {
                Some(opened) => {
                    let _ = opened.send(Err(error));
                }
                None => {
                    let _ = get.chunks.blocking_send(Err(error));
                }
            }
        }
    });

    let Opened { meta, range } = match opened_receiver.await {
        Ok(opened) => opened?,
        // The reader ended without opening the object: it panicked, or returned early.
        Err(_) => {
            return Err(match reader.await {
                Err(error) => generic_error(store, error),
                Ok(()) => generic_error(
                    store,
                    format!("reading from the {store} server ended before the file was opened"),
                ),
            });
        }
    };

    if head {
        return Ok(GetResult {
            meta,
            payload: GetResultPayload::Stream(futures::stream::empty().boxed()),
            range: 0..0,
            attributes: Attributes::default(),
            extensions: object_store::Extensions::default(),
        });
    }

    let stream = chunk_stream(
        store,
        &meta.location,
        receiver,
        range.end.saturating_sub(range.start),
    );
    Ok(GetResult {
        meta,
        payload: GetResultPayload::Stream(stream),
        range,
        attributes: Attributes::default(),
        extensions: object_store::Extensions::default(),
    })
}

/// How many listed objects a walk on the blocking pool holds ahead of its consumer.
const LIST_ENTRIES_AHEAD: usize = 1024;

/// The stream of every file under `root`, found by listing one directory at a time with
/// `list_directory`.
///
/// Each directory's files are yielded as soon as that directory is listed, and the next
/// directory is listed only once they have been consumed. A consumer that stops early, such as
/// schema inference that has found enough files, or a query that is dropped, therefore stops
/// the walk instead of waiting for, and holding, the whole tree. The walk keeps only the
/// directories still to visit and the files of the directory being yielded.
///
/// An error listing a directory fails the stream; `list_directory` decides which errors to
/// report and which to skip.
pub fn list_recursive<L, F>(
    root: String,
    list_directory: L,
) -> BoxStream<'static, object_store::Result<ObjectMeta>>
where
    L: FnMut(String) -> F + Send + 'static,
    F: Future<Output = object_store::Result<Vec<DirEntry>>> + Send + 'static,
{
    struct Walk<L> {
        list_directory: L,
        pending: Vec<String>,
        files: std::vec::IntoIter<ObjectMeta>,
    }

    let walk = Walk {
        list_directory,
        pending: vec![root],
        files: Vec::new().into_iter(),
    };
    futures::stream::try_unfold(walk, |mut walk| async move {
        loop {
            if let Some(file) = walk.files.next() {
                return Ok::<_, object_store::Error>(Some((file, walk)));
            }
            let Some(directory) = walk.pending.pop() else {
                return Ok(None);
            };
            let entries = (walk.list_directory)(directory.clone()).await?;
            let (files, directories) = process_directory_entries(&directory, entries);
            walk.files = files.into_iter();
            walk.pending.extend(directories);
        }
    })
    .boxed()
}

/// [`list_recursive`] for a client whose calls block, such as an SFTP or NFS client: the walk
/// runs on the blocking pool, connecting with `connect` and listing each directory with
/// `list_directory`.
///
/// The walk sends files through a bounded channel, so it runs at most `LIST_ENTRIES_AHEAD`
/// files ahead of the consumer, and it stops at its next directory or file once the consumer
/// drops the stream. A walk that ends without finishing or reporting an error (it panicked)
/// fails the stream instead of ending it, so a consumer never takes a partial listing for a
/// whole one.
pub fn list_recursive_blocking<S, C, L>(
    store: &'static str,
    root: String,
    connect: C,
    list_directory: L,
) -> BoxStream<'static, object_store::Result<ObjectMeta>>
where
    C: FnOnce() -> object_store::Result<S> + Send + 'static,
    L: Fn(&S, &str) -> object_store::Result<Vec<DirEntry>> + Send + 'static,
{
    // Started from the stream's first poll, so `list` can be called outside a Tokio runtime and
    // a stream that is never polled lists nothing.
    let start = async move {
        let (sender, receiver) = mpsc::channel(LIST_ENTRIES_AHEAD);
        let walker = tokio::task::spawn_blocking(move || {
            if let Err(error) = walk_blocking(&sender, root, connect, &list_directory) {
                // This fails only once the consumer is gone, when no one is left to tell.
                let _ = sender.blocking_send(Err(error));
            }
        });
        listed_stream(store, receiver, walker)
    };
    futures::stream::once(start).flatten().boxed()
}

type ListSender = mpsc::Sender<object_store::Result<ObjectMeta>>;

fn walk_blocking<S, C, L>(
    sender: &ListSender,
    root: String,
    connect: C,
    list_directory: &L,
) -> object_store::Result<()>
where
    C: FnOnce() -> object_store::Result<S>,
    L: Fn(&S, &str) -> object_store::Result<Vec<DirEntry>>,
{
    if sender.is_closed() {
        return Ok(());
    }
    let session = connect()?;
    let mut pending = vec![root];
    while let Some(directory) = pending.pop() {
        if sender.is_closed() {
            return Ok(());
        }
        let entries = list_directory(&session, &directory)?;
        let (files, directories) = process_directory_entries(&directory, entries);
        for file in files {
            if sender.blocking_send(Ok(file)).is_err() {
                return Ok(());
            }
        }
        pending.extend(directories);
    }
    Ok(())
}

/// The files a blocking walk sends through `receiver`, failing if `walker` ended abnormally.
fn listed_stream(
    store: &'static str,
    receiver: mpsc::Receiver<object_store::Result<ObjectMeta>>,
    walker: tokio::task::JoinHandle<()>,
) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
    futures::stream::unfold(
        (receiver, Some(walker)),
        move |(mut receiver, mut walker)| async move {
            if let Some(item) = receiver.recv().await {
                return Some((item, (receiver, walker)));
            }
            // The channel closes when the walk ends, whether it finished or panicked, so how it
            // ended decides whether the listing is complete.
            let ended = walker.take()?.await;
            match ended {
                Ok(()) => None,
                Err(error) => Some((
                    Err(generic_error(
                        store,
                        format!("listing files on the {store} server stopped before it finished: {error}"),
                    )),
                    (receiver, None),
                )),
            }
        },
    )
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_debug_snapshot;

    #[test]
    fn test_build_full_path() {
        assert_eq!(build_full_path("", "file.txt"), "file.txt");
        assert_eq!(build_full_path("dir", "file.txt"), "dir/file.txt");
        assert_eq!(build_full_path("a/b/c", "file.txt"), "a/b/c/file.txt");
    }

    #[test]
    fn test_should_skip_entry() {
        assert!(should_skip_entry("."));
        assert!(should_skip_entry(".."));
        assert!(!should_skip_entry("file.txt"));
        assert!(!should_skip_entry(".hidden"));
    }

    #[test]
    fn test_resolve_range_none() {
        let (start, end, to_read) = resolve_range(None, 1000);
        assert_eq!((start, end, to_read), (0, 1000, 1000));
    }

    #[test]
    fn test_resolve_range_bounded() {
        let range = GetRange::Bounded(100..500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (100, 500, 400));
    }

    #[test]
    fn test_resolve_range_bounded_past_end() {
        let range = GetRange::Bounded(800..1500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (800, 1000, 200));
    }

    #[test]
    fn test_resolve_range_offset() {
        let range = GetRange::Offset(500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (500, 1000, 500));
    }

    #[test]
    fn test_resolve_range_offset_past_end() {
        let range = GetRange::Offset(1500);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (1000, 1000, 0));
    }

    #[test]
    fn test_resolve_range_suffix() {
        let range = GetRange::Suffix(100);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (900, 1000, 100));
    }

    #[test]
    fn test_resolve_range_suffix_larger_than_file() {
        let range = GetRange::Suffix(2000);
        let (start, end, to_read) = resolve_range(Some(&range), 1000);
        assert_eq!((start, end, to_read), (0, 1000, 1000));
    }

    #[test]
    fn test_process_directory_entries() {
        let entries = vec![
            DirEntry::file("file1.txt".to_string(), 100, Utc::now()),
            DirEntry::directory("subdir".to_string()),
            DirEntry::file("file2.txt".to_string(), 200, Utc::now()),
            DirEntry::directory(".".to_string()),
            DirEntry::directory("..".to_string()),
        ];

        let (files, dirs) = process_directory_entries("parent", entries);

        assert_eq!(files.len(), 2);
        assert_eq!(files[0].location.to_string(), "parent/file1.txt");
        assert_eq!(files[1].location.to_string(), "parent/file2.txt");

        assert_eq!(dirs.len(), 1);
        assert_eq!(dirs[0], "parent/subdir");
    }

    #[test]
    fn test_process_directory_entries_shallow() {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let entries = vec![
            DirEntry::file("file1.txt".to_string(), 100, timestamp),
            DirEntry::directory("subdir".to_string()),
            DirEntry::file("file2.csv".to_string(), 2048, timestamp),
            DirEntry::directory(".".to_string()),
            DirEntry::directory("..".to_string()),
        ];

        let result = process_directory_entries_shallow("data", entries);

        assert_debug_snapshot!(result);
    }

    #[test]
    fn test_build_object_meta() {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let meta = build_object_meta(Path::from("test/file.parquet"), 4096, timestamp);

        assert_debug_snapshot!(meta);
    }

    #[test]
    fn test_dir_entry_constructors() {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let file = DirEntry::file("data.csv".to_string(), 1024, timestamp);
        let dir = DirEntry::directory("subdir".to_string());

        assert_eq!(file.name, "data.csv");
        assert!(!file.is_dir);
        assert_eq!(file.size, 1024);

        assert_eq!(dir.name, "subdir");
        assert!(dir.is_dir);
        assert_eq!(dir.size, 0);
    }

    #[tokio::test]
    async fn a_read_that_ends_short_fails_the_stream() {
        let (sender, receiver) = chunk_channel();
        let mut stream = chunk_stream("TEST", &Path::from("dir/file.json"), receiver, 5);
        sender
            .send(Ok(Bytes::from_static(b"abc")))
            .await
            .expect("the stream is open");
        drop(sender);

        let chunk = stream
            .next()
            .await
            .expect("the stream yields the chunk")
            .expect("the chunk is read");
        assert_eq!(chunk, Bytes::from_static(b"abc"));
        let error = stream
            .next()
            .await
            .expect("the stream reports the shortfall")
            .expect_err("a read that ends short of its range must fail");
        assert_eq!(
            error.to_string(),
            "Generic TEST error: reading 'dir/file.json' ended after 3 of its 5 bytes; the file may have changed while it was read"
        );
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn a_blocking_reader_stops_when_its_stream_is_dropped() {
        let size = 1_u64 << 40;
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let (sent_sender, sent_receiver) = std::sync::mpsc::channel();
        let result = get_blocking("TEST", false, move |get| {
            get.opened(Opened {
                meta: build_object_meta(Path::from("big.json"), size, timestamp),
                range: 0..size,
            });
            let mut sent = 0_u32;
            while get.send(Bytes::from(vec![0_u8; STREAM_CHUNK_BYTES])) {
                sent += 1;
            }
            sent_sender
                .send(sent)
                .expect("the test waits for the count");
            Ok(())
        })
        .await
        .expect("the object opens");
        assert_eq!(result.range, 0..size);

        let GetResultPayload::Stream(mut stream) = result.payload else {
            panic!("a blocking get streams its bytes");
        };
        let chunk = stream
            .next()
            .await
            .expect("the stream yields a chunk")
            .expect("the chunk is read");
        assert_eq!(chunk.len(), STREAM_CHUNK_BYTES);
        drop(stream);

        // The reader stops once the consumer is gone, having sent no more than the chunk the
        // consumer took and the ones the channel holds.
        let sent = tokio::task::spawn_blocking(move || {
            sent_receiver.recv_timeout(std::time::Duration::from_secs(5))
        })
        .await
        .expect("the wait does not panic")
        .expect("the reader stops");
        assert!(
            sent <= 1 + u32::try_from(STREAM_CHUNKS_AHEAD).expect("a small count"),
            "the reader sent {sent} chunks"
        );
    }

    #[tokio::test]
    async fn a_blocking_reader_error_before_opening_fails_the_get() {
        let error = get_blocking("TEST", false, |_get| {
            Err(generic_error("TEST", "permission denied"))
        })
        .await
        .expect_err("a reader that cannot open the object fails the get");
        assert_eq!(error.to_string(), "Generic TEST error: permission denied");
    }

    /// A directory of the synthetic tree used by the listing tests: every directory at depth
    /// `depth` below the root holds `file.json` and, above `max_depth`, ten subdirectories, so
    /// a tree of depth 5 holds 111,111 directories.
    fn wide_tree_directory(directory: &str, max_depth: usize) -> Vec<DirEntry> {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        let depth = if directory.is_empty() {
            0
        } else {
            directory.split('/').count()
        };
        let mut entries = vec![DirEntry::file("file.json".to_string(), 1, timestamp)];
        if depth < max_depth {
            entries.extend((0..10).map(|i| DirEntry::directory(format!("d{i}"))));
        }
        entries
    }

    /// A small tree with known contents, for checking that a listing is complete.
    fn small_tree_directory(directory: &str) -> Vec<DirEntry> {
        let timestamp =
            chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp for test");
        match directory {
            "" => vec![
                DirEntry::file("a.json".to_string(), 1, timestamp),
                DirEntry::directory("x".to_string()),
                DirEntry::directory("empty".to_string()),
            ],
            "x" => vec![
                DirEntry::file("b.json".to_string(), 2, timestamp),
                DirEntry::directory("y".to_string()),
            ],
            "x/y" => vec![
                DirEntry::file("c.json".to_string(), 3, timestamp),
                DirEntry::file("d.json".to_string(), 4, timestamp),
            ],
            _ => Vec::new(),
        }
    }

    fn small_tree_files() -> Vec<String> {
        vec![
            "a.json".to_string(),
            "x/b.json".to_string(),
            "x/y/c.json".to_string(),
            "x/y/d.json".to_string(),
        ]
    }

    async fn listed_paths(
        stream: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> Vec<String> {
        let mut paths: Vec<String> = stream
            .map(|meta| meta.expect("the listing succeeds").location.to_string())
            .collect()
            .await;
        paths.sort();
        paths
    }

    #[tokio::test]
    async fn a_recursive_listing_yields_every_file() {
        let stream = list_recursive(String::new(), |directory| async move {
            Ok::<_, object_store::Error>(small_tree_directory(&directory))
        });
        assert_eq!(listed_paths(stream).await, small_tree_files());

        let stream = list_recursive_blocking(
            "TEST",
            String::new(),
            || Ok(()),
            |_session: &(), directory: &str| Ok(small_tree_directory(directory)),
        );
        assert_eq!(listed_paths(stream).await, small_tree_files());
    }

    #[tokio::test]
    async fn a_recursive_listing_lists_only_the_directories_its_consumer_reached() {
        let listed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = std::sync::Arc::clone(&listed);
        let mut stream = list_recursive(String::new(), move |directory| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move { Ok::<_, object_store::Error>(wide_tree_directory(&directory, 5)) }
        });

        for _ in 0..3 {
            stream
                .next()
                .await
                .expect("the tree holds more files")
                .expect("the listing succeeds");
        }
        drop(stream);

        // Every directory holds one file, so three files took three directory listings out of
        // the tree's 111,111.
        assert_eq!(listed.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_blocking_recursive_listing_stops_when_its_stream_is_dropped() {
        struct Session {
            _ended: std::sync::mpsc::Sender<()>,
        }

        let listed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = std::sync::Arc::clone(&listed);
        let (ended_sender, ended_receiver) = std::sync::mpsc::channel::<()>();
        let mut stream = list_recursive_blocking(
            "TEST",
            String::new(),
            move || {
                Ok(Session {
                    _ended: ended_sender,
                })
            },
            move |_session: &Session, directory: &str| {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(wide_tree_directory(directory, 5))
            },
        );

        stream
            .next()
            .await
            .expect("the tree holds files")
            .expect("the listing succeeds");
        drop(stream);

        // The walk drops its session when it returns, which disconnects the channel.
        let ended = tokio::task::spawn_blocking(move || {
            ended_receiver.recv_timeout(std::time::Duration::from_secs(5))
        })
        .await
        .expect("the wait does not panic");
        assert_eq!(
            ended,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
            "the walk stops once its stream is dropped"
        );

        // One file per directory: the walk listed at most the directories whose files fill the
        // channel, plus the one taken and the one it was sending, out of the tree's 111,111.
        let listed = listed.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            listed <= LIST_ENTRIES_AHEAD + 2,
            "the walk listed {listed} directories"
        );
    }

    #[tokio::test]
    async fn a_blocking_recursive_listing_that_panics_fails_the_stream() {
        let stream = list_recursive_blocking(
            "TEST",
            String::new(),
            || Ok(()),
            |_session: &(), directory: &str| {
                assert!(directory.is_empty(), "listing '{directory}' failed");
                Ok(small_tree_directory(directory))
            },
        );
        let items: Vec<_> = stream.collect().await;

        // The root's file, then the failure instead of an end that looks complete.
        assert_eq!(items.len(), 2, "{items:?}");
        assert_eq!(
            items[0]
                .as_ref()
                .expect("the root is listed")
                .location
                .to_string(),
            "a.json"
        );
        let error = items[1]
            .as_ref()
            .expect_err("a walk that panicked must fail the listing")
            .to_string();
        assert!(
            error.starts_with(
                "Generic TEST error: listing files on the TEST server stopped before it finished: "
            ),
            "{error}"
        );
    }
}
