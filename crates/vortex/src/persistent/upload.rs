// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2024-2026 The Spice.ai OSS Authors

//! How each Vortex file a write produces reaches the object store.

use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use hash_index::StreamingHash128;
use object_store::MultipartUpload;
use object_store::ObjectStore;
use object_store::PutMultipartOptions;
use object_store::PutOptions;
use object_store::PutPayload;
use object_store::path::Path;
use tokio::task::JoinSet;
use vortex::io::IoBuf;
use vortex::io::VortexWrite;

/// How each file of a write is uploaded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FileUpload {
    /// A multipart upload, begun when the file is opened.
    #[default]
    Multipart,
    /// One PUT when the whole file fits in one 16 MiB part, a multipart
    /// upload otherwise. For stores where every request is a network
    /// round trip: a small file then costs one request instead of three.
    SinglePutWhenSmall,
}

/// The part size of a multipart upload, and the largest file sent as one PUT.
/// Unit tests use a smaller part, so they cross part boundaries without large
/// buffers.
#[cfg(not(test))]
pub(super) const PART_SIZE: usize = 16 * 1024 * 1024;
#[cfg(test)]
pub(super) const PART_SIZE: usize = 64 * 1024;

/// The most bytes the staged small files of one write
/// ([`FileUpload::SinglePutWhenSmall`]) hold in memory until the write
/// publishes them: four parts. A file staged past it becomes a one-part
/// multipart upload instead, which holds only its upload handle, so it is
/// still not visible until it is published.
pub(super) const MAX_STAGED_BUFFER_BYTES: usize = 4 * PART_SIZE;

/// The bytes the staged small files of one write hold in memory, shared by
/// every file of that write, and bounded by [`MAX_STAGED_BUFFER_BYTES`].
#[derive(Clone, Debug, Default)]
pub(super) struct StagingBudget(Arc<AtomicUsize>);

impl StagingBudget {
    /// Takes `bytes` from the budget, or nothing and `false` when they would
    /// exceed it.
    fn try_reserve(&self, bytes: usize) -> bool {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes)
                    .filter(|total| *total <= MAX_STAGED_BUFFER_BYTES)
            })
            .is_ok()
    }

    fn release(&self, bytes: usize) {
        self.0.fetch_sub(bytes, Ordering::AcqRel);
    }

    /// The bytes held now.
    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
}

/// Parts uploading at once. Besides the caller's input, a writer holds at most
/// one more part-sized buffer: the tail it fills, or a part waiting for a slot.
const MAX_PARTS_IN_FLIGHT: usize = 8;

enum UploadState {
    /// Nothing sent yet ([`FileUpload::SinglePutWhenSmall`]): the file's bytes
    /// so far, at most one part.
    Buffering(Vec<u8>),
    /// A multipart upload is begun and not yet completed.
    Multipart(PartUploads),
    /// Published, or failed: the writer takes no more bytes.
    Finished,
}

/// A data file that could not be written. Its source is what failed, so a caller can
/// tell a store that did not answer from one that refused the file.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("{message}"))]
pub struct FileUploadError {
    message: String,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl FileUploadError {
    pub(super) fn new(
        action: &str,
        path: &Path,
        source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        let source = source.into();
        Self {
            message: format!("Failed to {action} '{path}': {source}"),
            source,
        }
    }
}

impl From<FileUploadError> for datafusion_common::DataFusionError {
    fn from(error: FileUploadError) -> Self {
        Self::External(Box::new(error))
    }
}

/// A [`VortexWrite`] that uploads a file but never publishes it on its own.
///
/// `shutdown` only stages the file: every byte is uploaded (a multipart
/// upload's parts have all landed), but nothing is visible at the destination
/// until [`Self::publish`] completes the upload or sends the one PUT. A write
/// that fails first calls [`Self::abort`] on every staged file, so it exposes
/// no partial output and an object already at the destination stays intact.
///
/// A file of at most one [`PART_SIZE`] part, with [`FileUpload::SinglePutWhenSmall`],
/// sends no request until it is published, so a staged small file holds its
/// bytes in memory until then, within the write's [`StagingBudget`]. A small
/// file that would exceed the budget is staged as a one-part multipart upload
/// instead. Any other file holds only its upload handle.
///
/// An upload that is never published is aborted: explicitly by
/// [`Self::abort`], or on drop (a cancelled writer task, an early return) by an
/// abort spawned on the current Tokio runtime.
pub(super) struct StagedObjectWrite {
    store: Arc<dyn ObjectStore>,
    location: Path,
    state: UploadState,
    staged: bool,
    /// Every byte handed to [`VortexWrite::write_all`], in order: the file's
    /// content, so its digest needs no read back ([`Self::digest`]).
    hash: StreamingHash128,
    /// Where a staged small file's bytes are counted, and how many it holds.
    budget: StagingBudget,
    reserved: usize,
    /// Compressed bytes accepted by [`VortexWrite::write_all`] so far.
    bytes_written: Option<Arc<AtomicU64>>,
}

impl StagedObjectWrite {
    pub(super) async fn new(
        store: Arc<dyn ObjectStore>,
        location: Path,
        upload: FileUpload,
    ) -> io::Result<Self> {
        let state = match upload {
            FileUpload::Multipart => {
                let upload = store
                    .put_multipart_opts(&location, PutMultipartOptions::default())
                    .await?;
                UploadState::Multipart(PartUploads::new(upload, location.clone()))
            }
            FileUpload::SinglePutWhenSmall => UploadState::Buffering(Vec::new()),
        };
        Ok(Self {
            store,
            location,
            state,
            staged: false,
            hash: StreamingHash128::new(),
            budget: StagingBudget::default(),
            reserved: 0,
            bytes_written: None,
        })
    }

    /// Counts the bytes this file holds once staged against `budget`, shared
    /// with the other files of the same write.
    pub(super) fn with_staging_budget(mut self, budget: StagingBudget) -> Self {
        self.budget = budget;
        self
    }

    /// Reports accepted output bytes into `bytes_written` as Vortex writes segments.
    pub(super) fn with_bytes_written(mut self, bytes_written: Arc<AtomicU64>) -> Self {
        self.bytes_written = Some(bytes_written);
        self
    }

    /// The XXH3-128 digest of the staged file's content
    /// ([`hash_index::hash_key_128`] of its bytes), when it is staged and holds
    /// exactly `size` bytes; `None` otherwise.
    pub(super) fn digest(&self, size: u64) -> Option<u128> {
        (self.staged && self.hash.len() == size).then(|| self.hash.finish())
    }

    /// Make the staged file visible at its location: complete its multipart
    /// upload, or send its one PUT.
    ///
    /// The multipart handle stays in the writer until the complete succeeds, so
    /// a failed complete is aborted here and a cancelled one by [`Drop`].
    pub(super) async fn publish(mut self) -> io::Result<Option<String>> {
        if !self.staged {
            return Err(io::Error::other(format!(
                "the upload of '{}' was published before it was staged",
                self.location
            )));
        }
        match std::mem::replace(&mut self.state, UploadState::Finished) {
            UploadState::Buffering(bytes) => {
                let result = self
                    .store
                    .put_opts(
                        &self.location,
                        PutPayload::from(bytes),
                        PutOptions::default(),
                    )
                    .await?;
                Ok(result.e_tag)
            }
            UploadState::Multipart(mut parts) => parts.complete().await,
            UploadState::Finished => Err(finished(&self.location)),
        }
    }

    /// Discard the staged file so none of it is ever published. The multipart
    /// handle stays in the writer while the abort runs, so a cancelled abort is
    /// retried by [`Drop`].
    pub(super) async fn abort(mut self) -> io::Result<()> {
        match std::mem::replace(&mut self.state, UploadState::Finished) {
            UploadState::Multipart(mut parts) => parts.abort_upload().await,
            UploadState::Buffering(_) | UploadState::Finished => Ok(()),
        }
    }
}

impl VortexWrite for StagedObjectWrite {
    async fn write_all<B: IoBuf>(&mut self, buffer: B) -> io::Result<B> {
        if self.staged {
            return Err(finished(&self.location));
        }
        if matches!(self.state, UploadState::Finished) {
            return Err(finished(&self.location));
        }
        // Hashed before it is sent: a failed send leaves the writer finished,
        // so no file is staged with bytes the digest has and the file lacks.
        self.hash.write(buffer.as_slice());
        match &mut self.state {
            UploadState::Buffering(pending) => {
                let bytes = buffer.as_slice();
                if pending.len() + bytes.len() > PART_SIZE {
                    let mut pending = std::mem::take(pending);
                    // A failed write leaves the writer finished, so no later
                    // call can stage or publish a partial file.
                    self.state = UploadState::Finished;
                    let upload = self
                        .store
                        .put_multipart_opts(&self.location, PutMultipartOptions::default())
                        .await?;
                    let mut parts = PartUploads::new(upload, self.location.clone());
                    // Buffer at most one part; the rest goes to the parts directly.
                    let (first, rest) = bytes.split_at(PART_SIZE - pending.len());
                    pending.extend_from_slice(first);
                    parts.send(pending).await?;
                    parts.write(rest).await?;
                    self.state = UploadState::Multipart(parts);
                } else {
                    pending.extend_from_slice(bytes);
                }
            }
            UploadState::Multipart(parts) => parts.write(buffer.as_slice()).await?,
            UploadState::Finished => return Err(finished(&self.location)),
        }
        if let Some(counter) = &self.bytes_written {
            counter.fetch_add(buffer.as_slice().len() as u64, Ordering::Relaxed);
        }
        Ok(buffer)
    }

    fn flush(&mut self) -> impl Future<Output = io::Result<()>> {
        // Bytes leave as whole parts, or as the one PUT at publish.
        std::future::ready(Ok(()))
    }

    /// Stages the file; see [`StagedObjectWrite::publish`].
    async fn shutdown(&mut self) -> io::Result<()> {
        if self.staged {
            return Err(finished(&self.location));
        }
        match &mut self.state {
            // Held until it is published, while the write's budget allows.
            UploadState::Buffering(pending) => {
                if self.budget.try_reserve(pending.len()) {
                    self.reserved = pending.len();
                } else {
                    // Over the budget: stage it as a one-part multipart upload,
                    // which holds no bytes and is still published only by
                    // `publish`. A failure leaves the writer finished.
                    let pending = std::mem::take(pending);
                    self.state = UploadState::Finished;
                    let upload = self
                        .store
                        .put_multipart_opts(&self.location, PutMultipartOptions::default())
                        .await?;
                    let mut parts = PartUploads::new(upload, self.location.clone());
                    parts.send(pending).await?;
                    parts.stage().await?;
                    self.state = UploadState::Multipart(parts);
                }
            }
            UploadState::Multipart(parts) => parts.stage().await?,
            UploadState::Finished => return Err(finished(&self.location)),
        }
        self.staged = true;
        Ok(())
    }
}

impl Drop for StagedObjectWrite {
    /// Returns a staged small file's bytes to the write's budget once it is
    /// published, aborted or dropped.
    fn drop(&mut self) {
        self.budget.release(std::mem::take(&mut self.reserved));
    }
}

/// A multipart upload that sends whole parts as its bytes arrive, at most
/// [`MAX_PARTS_IN_FLIGHT`] at once, and aborts on any failure so no parts are
/// left on the store. Dropped before it completes (a cancelled write), it
/// aborts the upload from a task on the current runtime.
struct PartUploads {
    /// Taken once the upload completed or aborted; none after that.
    upload: Option<Box<dyn MultipartUpload>>,
    location: Path,
    in_flight: JoinSet<object_store::Result<()>>,
    /// Bytes not yet sent, less than one part.
    tail: Vec<u8>,
}

impl PartUploads {
    fn new(upload: Box<dyn MultipartUpload>, location: Path) -> Self {
        Self {
            upload: Some(upload),
            location,
            in_flight: JoinSet::new(),
            tail: Vec::new(),
        }
    }

    async fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            if self.tail.capacity() == 0 {
                self.tail.reserve_exact(PART_SIZE);
            }
            let take = bytes.len().min(PART_SIZE - self.tail.len());
            self.tail.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.tail.len() == PART_SIZE {
                let part = std::mem::take(&mut self.tail);
                self.send(part).await?;
            }
        }
        Ok(())
    }

    /// Starts one part once fewer than [`MAX_PARTS_IN_FLIGHT`] are uploading.
    async fn send(&mut self, part: Vec<u8>) -> io::Result<()> {
        if let Err(e) = self.wait_until_fewer_than(MAX_PARTS_IN_FLIGHT).await {
            return Err(self.abort(e).await);
        }
        let Some(upload) = self.upload.as_mut() else {
            return Err(finished(&self.location));
        };
        self.in_flight
            .spawn(upload.put_part(PutPayload::from(part)));
        Ok(())
    }

    /// Sends the last, shorter part and waits until every part has landed.
    async fn stage(&mut self) -> io::Result<()> {
        if !self.tail.is_empty() {
            let part = std::mem::take(&mut self.tail);
            self.send(part).await?;
        }
        if let Err(e) = self.wait_until_fewer_than(1).await {
            return Err(self.abort(e).await);
        }
        Ok(())
    }

    /// Completes the upload. The handle is kept until the complete succeeds,
    /// so a failed or cancelled complete still aborts the upload.
    async fn complete(&mut self) -> io::Result<Option<String>> {
        let Some(upload) = self.upload.as_mut() else {
            return Err(finished(&self.location));
        };
        match upload.complete().await {
            Ok(result) => {
                self.upload = None;
                Ok(result.e_tag)
            }
            Err(e) => Err(self.abort(e.into()).await),
        }
    }

    async fn wait_until_fewer_than(&mut self, parts: usize) -> io::Result<()> {
        while self.in_flight.len() >= parts {
            match self.in_flight.join_next().await {
                Some(Ok(Ok(()))) => {}
                Some(Ok(Err(e))) => return Err(e.into()),
                Some(Err(e)) => return Err(io::Error::other(e)),
                None => break,
            }
        }
        Ok(())
    }

    /// Stops the parts still uploading and aborts the upload; returns `error`,
    /// the failure that caused it.
    async fn abort(&mut self, error: io::Error) -> io::Error {
        if let Err(abort) = self.abort_upload().await {
            tracing::debug!(
                "Failed to abort the multipart upload of '{}' after its upload failed ({error}): {abort}",
                self.location
            );
        }
        error
    }

    /// Stops the parts still uploading and aborts the upload. The handle is
    /// kept until the abort succeeds, so a cancelled or failed abort is
    /// retried by [`Drop`].
    async fn abort_upload(&mut self) -> io::Result<()> {
        self.in_flight.shutdown().await;
        let Some(upload) = self.upload.as_mut() else {
            return Ok(());
        };
        upload.abort().await?;
        self.upload = None;
        Ok(())
    }
}

impl Drop for PartUploads {
    fn drop(&mut self) {
        let Some(mut upload) = self.upload.take() else {
            return;
        };
        self.in_flight.abort_all();
        let location = self.location.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(e) = upload.abort().await {
                    tracing::warn!(error = %e, "Failed to abort the unpublished multipart upload of '{location}'");
                }
            });
        }
    }
}

fn finished(location: &Path) -> io::Error {
    io::Error::other(format!(
        "the upload of '{location}' already finished or failed, so it takes no more bytes"
    ))
}

/// An in-memory store that records each write request it receives, for tests
/// that assert how files are uploaded.
#[cfg(test)]
pub(super) mod recording_store {
    use std::fmt;
    use std::sync::Arc;

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use object_store::CopyOptions;
    use object_store::GetOptions;
    use object_store::GetResult;
    use object_store::ListResult;
    use object_store::MultipartUpload;
    use object_store::ObjectMeta;
    use object_store::ObjectStore;
    use object_store::PutMultipartOptions;
    use object_store::PutOptions;
    use object_store::PutPayload;
    use object_store::PutResult;
    use object_store::UploadPart;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parking_lot::Mutex;

    /// Each write request as `put <bytes>`, `begin`, `part <bytes>`,
    /// `complete` or `abort`, with the path it writes, in the order received.
    type Requests = Arc<Mutex<Vec<(String, String)>>>;

    #[derive(Debug, Default)]
    pub(crate) struct RecordingStore {
        pub(crate) inner: InMemory,
        requests: Requests,
        /// Refuse, before it is stored, every single PUT whose path contains this.
        refuse_puts: Option<String>,
        /// Refuse to begin any multipart upload.
        refuse_multipart: bool,
        /// Fail every part upload after the first this many.
        fail_parts_after: Option<usize>,
        /// Part uploads running now, and the most seen at once.
        parts_in_flight: Arc<Mutex<(usize, usize)>>,
    }

    impl RecordingStore {
        /// A store that refuses, before it is stored, every single PUT whose
        /// path contains `marker`; multipart uploads still succeed.
        pub(crate) fn refusing_puts_containing(marker: &str) -> Self {
            Self {
                refuse_puts: Some(marker.to_string()),
                ..Self::default()
            }
        }

        /// A store whose part uploads fail after the first `parts`.
        pub(crate) fn failing_parts_after(parts: usize) -> Self {
            Self {
                fail_parts_after: Some(parts),
                ..Self::default()
            }
        }

        /// The most part uploads that ran at once.
        pub(crate) fn most_parts_in_flight(&self) -> usize {
            self.parts_in_flight.lock().1
        }

        /// A store that refuses to begin any multipart upload.
        pub(crate) fn refusing_multipart() -> Self {
            Self {
                refuse_multipart: true,
                ..Self::default()
            }
        }

        /// Every write request, in order.
        pub(crate) fn requests(&self) -> Vec<String> {
            self.requests
                .lock()
                .iter()
                .map(|(_, request)| request.clone())
                .collect()
        }

        /// The write requests for `path`, in order.
        pub(crate) fn requests_for(&self, path: &str) -> Vec<String> {
            self.requests
                .lock()
                .iter()
                .filter(|(at, _)| at == path)
                .map(|(_, request)| request.clone())
                .collect()
        }

        fn note(&self, path: &Path, request: String) {
            self.requests.lock().push((path.to_string(), request));
        }
    }

    impl fmt::Display for RecordingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "RecordingStore")
        }
    }

    #[derive(Debug)]
    struct RecordingUpload {
        inner: Box<dyn MultipartUpload>,
        path: Path,
        requests: Requests,
        parts: usize,
        fail_parts_after: Option<usize>,
        parts_in_flight: Arc<Mutex<(usize, usize)>>,
    }

    impl RecordingUpload {
        fn note(&self, request: String) {
            self.requests.lock().push((self.path.to_string(), request));
        }
    }

    #[async_trait]
    impl MultipartUpload for RecordingUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            self.note(format!("part {}", data.content_length()));
            self.parts += 1;
            let fail = self
                .fail_parts_after
                .is_some_and(|after| self.parts > after);
            let upload = self.inner.put_part(data);
            let in_flight = Arc::clone(&self.parts_in_flight);
            Box::pin(async move {
                {
                    let mut counts = in_flight.lock();
                    counts.0 += 1;
                    counts.1 = counts.1.max(counts.0);
                }
                // Long enough for parts started together to overlap.
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                in_flight.lock().0 -= 1;
                if fail {
                    return Err(object_store::Error::Generic {
                        store: "RecordingStore",
                        source: "the part upload failed".into(),
                    });
                }
                upload.await
            })
        }

        async fn complete(&mut self) -> object_store::Result<PutResult> {
            self.note("complete".to_string());
            self.inner.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.note("abort".to_string());
            self.inner.abort().await
        }
    }

    #[async_trait]
    impl ObjectStore for RecordingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.note(location, format!("put {}", payload.content_length()));
            if self
                .refuse_puts
                .as_deref()
                .is_some_and(|marker| location.as_ref().contains(marker))
            {
                return Err(object_store::Error::Generic {
                    store: "RecordingStore",
                    source: "the put is refused".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.note(location, "begin".to_string());
            if self.refuse_multipart {
                return Err(object_store::Error::Generic {
                    store: "RecordingStore",
                    source: "the multipart upload is refused".into(),
                });
            }
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(RecordingUpload {
                inner,
                path: location.clone(),
                requests: Arc::clone(&self.requests),
                parts: 0,
                fail_parts_after: self.fail_parts_after,
                parts_in_flight: Arc::clone(&self.parts_in_flight),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;
    use object_store::ObjectStoreExt;

    use super::recording_store::RecordingStore;
    use super::*;

    /// `len` bytes that differ from one position to the next.
    fn file_bytes(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| u8::try_from(i % 251).expect("below 251"))
            .collect()
    }

    /// Write `bytes` as one file in `write_calls` calls of near-equal size.
    async fn write_file(
        store: &Arc<RecordingStore>,
        upload: FileUpload,
        bytes: &[u8],
        write_calls: usize,
    ) -> io::Result<()> {
        let location = Path::from("t/file.vortex");
        let as_dyn = Arc::clone(store) as Arc<dyn ObjectStore>;
        let mut writer = StagedObjectWrite::new(as_dyn, location, upload).await?;
        let step = bytes.len().div_ceil(write_calls.max(1)).max(1);
        for chunk in bytes.chunks(step) {
            VortexWrite::write_all(&mut writer, chunk.to_vec()).await?;
            VortexWrite::flush(&mut writer).await?;
        }
        VortexWrite::shutdown(&mut writer).await?;
        writer.publish().await.map(drop)
    }

    async fn stored(store: &RecordingStore) -> Option<Vec<u8>> {
        match store.inner.get(&Path::from("t/file.vortex")).await {
            Ok(result) => Some(result.bytes().await.expect("read the object").to_vec()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(error) => panic!("read the object: {error}"),
        }
    }

    /// A file of at most one part is one PUT of the whole file, with no
    /// multipart request; one byte more begins a multipart upload of full
    /// parts and sends no PUT.
    #[tokio::test]
    async fn a_file_within_one_part_is_one_put_and_a_larger_one_is_multipart() {
        for (len, expected) in [
            (0, vec!["put 0".to_string()]),
            (1, vec!["put 1".to_string()]),
            (4096, vec!["put 4096".to_string()]),
            (PART_SIZE, vec![format!("put {PART_SIZE}")]),
            (
                PART_SIZE + 1,
                vec![
                    "begin".to_string(),
                    format!("part {PART_SIZE}"),
                    "part 1".to_string(),
                    "complete".to_string(),
                ],
            ),
            (
                2 * PART_SIZE + 7,
                vec![
                    "begin".to_string(),
                    format!("part {PART_SIZE}"),
                    format!("part {PART_SIZE}"),
                    "part 7".to_string(),
                    "complete".to_string(),
                ],
            ),
        ] {
            let bytes = file_bytes(len);
            for writes in [1, 3, 64] {
                let store = Arc::new(RecordingStore::default());
                write_file(&store, FileUpload::SinglePutWhenSmall, &bytes, writes)
                    .await
                    .expect("the write succeeds");
                assert_eq!(store.requests(), expected, "{len} bytes in {writes} writes");
                assert_eq!(
                    stored(&store).await.as_deref(),
                    Some(bytes.as_slice()),
                    "{len} bytes in {writes} writes: the object holds the file"
                );
            }
        }
    }

    /// The multipart mode begins its upload when the file opens, whatever its size.
    #[tokio::test]
    async fn the_multipart_mode_uploads_a_small_file_in_three_requests() {
        let store = Arc::new(RecordingStore::default());
        let bytes = file_bytes(4096);
        write_file(&store, FileUpload::Multipart, &bytes, 1)
            .await
            .expect("the write succeeds");
        assert_eq!(store.requests(), ["begin", "part 4096", "complete"]);
        assert_eq!(stored(&store).await.as_deref(), Some(bytes.as_slice()));
    }

    /// A refused PUT fails the write and leaves no object.
    #[tokio::test]
    async fn a_refused_put_fails_the_write_and_leaves_no_object() {
        let store = Arc::new(RecordingStore::refusing_puts_containing(""));
        let error = write_file(&store, FileUpload::SinglePutWhenSmall, &file_bytes(4096), 2)
            .await
            .expect_err("the refused put fails the write");
        assert!(error.to_string().contains("the put is refused"), "{error}");
        assert_eq!(store.requests(), ["put 4096"]);
        assert_eq!(stored(&store).await, None, "no object is stored");
    }

    /// A write that fails to begin the multipart upload leaves the writer
    /// finished: shutdown is an error, not a PUT of the bytes buffered so far.
    #[tokio::test]
    async fn a_failed_switch_to_multipart_stores_nothing_at_shutdown() {
        let store = Arc::new(RecordingStore::refusing_multipart());
        let mut writer = StagedObjectWrite::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("t/file.vortex"),
            FileUpload::SinglePutWhenSmall,
        )
        .await
        .expect("the writer opens");
        writer
            .write_all(file_bytes(PART_SIZE))
            .await
            .expect("one part is buffered");
        let error = writer
            .write_all(vec![0_u8])
            .await
            .expect_err("the refused multipart upload fails the write");
        assert!(
            error
                .to_string()
                .contains("the multipart upload is refused"),
            "{error}"
        );
        writer
            .shutdown()
            .await
            .expect_err("a failed writer stores nothing at shutdown");
        assert_eq!(store.requests(), ["begin"]);
        assert_eq!(stored(&store).await, None, "no object is stored");
    }

    /// Staging sends nothing for a small file; publishing sends its one PUT,
    /// and a second stage is an error, not a second PUT that would replace the
    /// file with an empty one.
    #[tokio::test]
    async fn a_small_file_is_put_only_when_published() {
        let store = Arc::new(RecordingStore::default());
        let mut writer = StagedObjectWrite::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("t/file.vortex"),
            FileUpload::SinglePutWhenSmall,
        )
        .await
        .expect("the writer opens");
        writer.write_all(vec![1_u8, 2, 3]).await.expect("write");
        writer.shutdown().await.expect("the file is staged");
        writer
            .shutdown()
            .await
            .expect_err("a second shutdown is refused");
        assert_eq!(
            store.requests(),
            Vec::<String>::new(),
            "staging sends nothing"
        );
        assert_eq!(stored(&store).await, None, "nothing is visible when staged");
        writer.publish().await.expect("the file is published");
        assert_eq!(store.requests(), ["put 3"]);
        assert_eq!(stored(&store).await, Some(vec![1, 2, 3]));
    }

    /// A file that is not staged cannot be published.
    #[tokio::test]
    async fn an_unstaged_file_is_not_published() {
        let store = Arc::new(RecordingStore::default());
        let mut writer = StagedObjectWrite::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("t/file.vortex"),
            FileUpload::SinglePutWhenSmall,
        )
        .await
        .expect("the writer opens");
        writer.write_all(vec![1_u8]).await.expect("write");
        writer
            .publish()
            .await
            .expect_err("an unstaged file is not published");
        assert_eq!(store.requests(), Vec::<String>::new());
    }

    /// A staged file that is aborted leaves nothing at its location: a small
    /// one sends no request, and a multipart one aborts its upload.
    #[tokio::test]
    async fn an_aborted_staged_file_publishes_nothing() {
        for (upload, len, expected) in [
            (FileUpload::SinglePutWhenSmall, 4096, vec![]),
            (
                FileUpload::SinglePutWhenSmall,
                PART_SIZE + 1,
                vec![
                    "begin".to_string(),
                    format!("part {PART_SIZE}"),
                    "part 1".to_string(),
                    "abort".to_string(),
                ],
            ),
            (
                FileUpload::Multipart,
                4096,
                vec![
                    "begin".to_string(),
                    "part 4096".to_string(),
                    "abort".to_string(),
                ],
            ),
        ] {
            let store = Arc::new(RecordingStore::default());
            let mut writer = StagedObjectWrite::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                Path::from("t/file.vortex"),
                upload,
            )
            .await
            .expect("the writer opens");
            writer
                .write_all(file_bytes(len))
                .await
                .expect("the bytes are written");
            writer.shutdown().await.expect("the file is staged");
            writer.abort().await.expect("the staged file is aborted");
            assert_eq!(store.requests(), expected, "{upload:?} {len} bytes");
            assert_eq!(stored(&store).await, None, "{upload:?} {len} bytes");
        }
    }

    /// A staged multipart upload that is dropped without publishing is aborted.
    #[tokio::test]
    async fn a_dropped_staged_upload_is_aborted() {
        let store = Arc::new(RecordingStore::default());
        let mut writer = StagedObjectWrite::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("t/file.vortex"),
            FileUpload::Multipart,
        )
        .await
        .expect("the writer opens");
        writer
            .write_all(file_bytes(4096))
            .await
            .expect("the bytes are written");
        writer.shutdown().await.expect("the file is staged");
        drop(writer);
        for _ in 0..50 {
            if store.requests().last().map(String::as_str) == Some("abort") {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            store.requests().last().map(String::as_str),
            Some("abort"),
            "{:?}",
            store.requests()
        );
        assert_eq!(stored(&store).await, None);
    }

    /// One write of many parts uploads at most `MAX_PARTS_IN_FLIGHT` at once.
    #[tokio::test]
    async fn one_large_write_keeps_the_parts_in_flight_bounded() {
        let parts = MAX_PARTS_IN_FLIGHT + 3;
        let store = Arc::new(RecordingStore::default());
        let bytes = file_bytes(parts * PART_SIZE);
        write_file(&store, FileUpload::SinglePutWhenSmall, &bytes, 1)
            .await
            .expect("the write succeeds");
        assert_eq!(
            store
                .requests()
                .iter()
                .filter(|r| r.starts_with("part"))
                .count(),
            parts
        );
        let most = store.most_parts_in_flight();
        assert_eq!(most, MAX_PARTS_IN_FLIGHT, "parts in flight at once");
        assert_eq!(stored(&store).await.as_deref(), Some(bytes.as_slice()));
    }

    /// A failed part aborts the multipart upload, so its parts are not left on
    /// the store, and stores no object.
    #[tokio::test]
    async fn a_failed_part_aborts_the_upload() {
        for (len, parts_that_succeed) in [
            // A part fails while the file is still being written.
            (MAX_PARTS_IN_FLIGHT * 2 * PART_SIZE, 1),
            // A middle part fails while shutdown waits for the last parts.
            (2 * PART_SIZE + 1, 1),
            // The last, partial part fails.
            (2 * PART_SIZE + 1, 2),
        ] {
            let case = format!("{len} bytes, part {} fails", parts_that_succeed + 1);
            let store = Arc::new(RecordingStore::failing_parts_after(parts_that_succeed));
            let error = write_file(&store, FileUpload::SinglePutWhenSmall, &file_bytes(len), 1)
                .await
                .expect_err("the failed part fails the write");
            assert!(
                error.to_string().contains("the part upload failed"),
                "{case}: {error}"
            );
            let requests = store.requests();
            assert_eq!(
                requests.last().map(String::as_str),
                Some("abort"),
                "{case}: {requests:?}"
            );
            assert!(
                !requests.iter().any(|r| r == "complete"),
                "{case}: {requests:?}"
            );
            assert_eq!(stored(&store).await, None, "{case}: no object is stored");
        }
    }

    /// The staged small files of one write hold at most
    /// [`MAX_STAGED_BUFFER_BYTES`] in memory until they are published. Each
    /// file past the budget is staged as a one-part multipart upload instead,
    /// so nothing is visible before publish, every file lands whole after it,
    /// and the budget is empty once every file is published.
    #[tokio::test]
    async fn staged_small_files_past_the_write_budget_hold_no_bytes() -> io::Result<()> {
        const FILES: usize = 12;
        let file_len = PART_SIZE / 2;
        let within_budget = MAX_STAGED_BUFFER_BYTES / file_len;
        assert!(within_budget < FILES, "the test must cross the budget");

        let store = Arc::new(RecordingStore::default());
        let budget = StagingBudget::default();
        let mut staged = Vec::new();
        for i in 0..FILES {
            let location = Path::from(format!("t/file_{i:05}.vortex"));
            let as_dyn = Arc::clone(&store) as Arc<dyn ObjectStore>;
            let mut writer =
                StagedObjectWrite::new(as_dyn, location, FileUpload::SinglePutWhenSmall)
                    .await?
                    .with_staging_budget(budget.clone());
            VortexWrite::write_all(&mut writer, file_bytes(file_len)).await?;
            VortexWrite::shutdown(&mut writer).await?;
            assert!(
                budget.held() <= MAX_STAGED_BUFFER_BYTES,
                "after staging file {i}, the write holds {} bytes, over the {MAX_STAGED_BUFFER_BYTES}-byte budget",
                budget.held()
            );
            staged.push(writer);
        }
        assert_eq!(budget.held(), within_budget * file_len);
        for i in 0..FILES {
            let path = format!("t/file_{i:05}.vortex");
            let expected: Vec<String> = if i < within_budget {
                Vec::new()
            } else {
                vec!["begin".to_string(), format!("part {file_len}")]
            };
            assert_eq!(store.requests_for(&path), expected, "{path} before publish");
        }
        assert!(
            store.inner.list(None).next().await.is_none(),
            "a staged file is not visible before it is published"
        );

        for writer in staged {
            writer.publish().await?;
        }
        assert_eq!(budget.held(), 0, "published files return their bytes");
        for i in 0..FILES {
            let path = Path::from(format!("t/file_{i:05}.vortex"));
            let bytes = store
                .inner
                .get(&path)
                .await
                .expect("published")
                .bytes()
                .await;
            assert_eq!(
                bytes.expect("read").to_vec(),
                file_bytes(file_len),
                "{path}"
            );
        }
        Ok(())
    }
}
