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

#![allow(clippy::missing_errors_doc)]

//! Responsible for fetching Spicepods from an object store and packaging them into a zip file.

use std::path::PathBuf;
use std::{
    collections::HashSet,
    io::{Read, Seek, SeekFrom, Write},
};

use bytes::{Bytes, BytesMut};
use futures::stream::BoxStream;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use snafu::prelude::*;
use spicepod::component::ComponentOrReference;
use spicepod::component::catalog::Catalog;
use spicepod::component::dataset::Dataset;
use spicepod::component::embeddings::Embeddings;
use spicepod::component::model::Model;
use spicepod::component::tool::Tool;
use spicepod::component::view::View;
use spicepod::spec::SpicepodDefinition;
use tempfile::{SpooledData, SpooledTempFile};

use futures::StreamExt;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to read object from object store. {}", source))]
    FailedToReadObject { source: object_store::Error },

    #[snafu(display("Unable to parse the provided Spicepod. {}", Shortened(source)))]
    FailedToParseSpicepod { source: yaml::Error },

    #[snafu(display("Failed to create zip archive. {}", source))]
    FailedToCreateZip { source: zip::result::ZipError },

    #[snafu(display("Failed to write to zip archive. {}", source))]
    FailedToWriteZipFile { source: std::io::Error },

    #[snafu(display(
        "A file referenced by the Spicepod ({}) could not be retrieved. {}",
        linked_file_path.display(),
        source
    ))]
    FailedToGetLinkedFile {
        linked_file_path: PathBuf,
        source: object_store::Error,
    },

    #[snafu(display("A file referenced by the Spicepod is not a valid path. {}", source))]
    LinkedFileNotAValidPath { source: object_store::path::Error },

    #[snafu(display(
        "Failed to parse the provided Spicepod component. {}",
        Shortened(source)
    ))]
    UnableToParseSpicepodComponent { source: yaml::Error },

    #[snafu(display("Failed to create zip archive. {}", source))]
    ZipTaskFailed { source: tokio::task::JoinError },

    #[snafu(display(
        "it references more than {} files, the most a package may hold, and {origin} alone lists {}. {} See https://spiceai.org/docs/api/http/packages",
        thousands(max_files),
        thousands(files),
        origin.fewer_files_fix()
    ))]
    TooManyFiles {
        origin: Origin,
        files: usize,
        max_files: usize,
    },

    #[snafu(display(
        "its files total more than {}, the most a package may hold, and {origin} alone adds {}. {} See https://spiceai.org/docs/api/http/packages",
        human_bytes(*max_bytes),
        human_bytes(*bytes),
        origin.smaller_files_fix()
    ))]
    TooManyBytes {
        origin: Origin,
        bytes: u64,
        max_bytes: u64,
    },

    #[snafu(display(
        "{origin} is larger than {}, the most a Spicepod or component file may be. Make that file smaller. See https://spiceai.org/docs/api/http/packages",
        human_bytes(*max_bytes)
    ))]
    SpicepodFileTooLarge { origin: Origin, max_bytes: u64 },
}

impl Error {
    /// Whether the package was refused for its size: more files or bytes than a package may
    /// hold, or a Spicepod or component file larger than one may be.
    #[must_use]
    pub fn is_over_budget(&self) -> bool {
        matches!(
            self,
            Self::TooManyFiles { .. }
                | Self::TooManyBytes { .. }
                | Self::SpicepodFileTooLarge { .. }
        )
    }
}

/// The most characters of a YAML parse error shown. The error can quote the whole value it failed
/// to parse, which for a file that is not a Spicepod is the whole file.
const PARSE_ERROR_CHARS: usize = 512;

/// An error shown to at most [`PARSE_ERROR_CHARS`] characters, ending in `…` when cut. The rest
/// is never formatted.
struct Shortened<'a, E>(&'a E);

impl<E: std::fmt::Display> std::fmt::Display for Shortened<'_, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shown = LimitedText {
            text: String::new(),
            left: PARSE_ERROR_CHARS,
            cut: false,
        };
        // A cut ends the formatting with an error, so that the rest of the error is not formatted.
        let formatted = std::fmt::Write::write_fmt(&mut shown, format_args!("{}", self.0));
        if formatted.is_err() && !shown.cut {
            return Err(std::fmt::Error);
        }
        f.write_str(&shown.text)?;
        if shown.cut {
            f.write_str("…")?;
        }
        Ok(())
    }
}

/// Text that takes at most `left` more characters, and refuses any beyond them.
struct LimitedText {
    text: String,
    left: usize,
    cut: bool,
}

impl std::fmt::Write for LimitedText {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        for c in s.chars() {
            if self.left == 0 {
                self.cut = true;
                return Err(std::fmt::Error);
            }
            self.text.push(c);
            self.left -= 1;
        }
        Ok(())
    }
}

/// What made a file part of a package, named in an over-budget error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    /// A dataset's `from: file:…` path, a file or a folder.
    Dataset { name: String, from: String },
    /// A view's `sql_ref`.
    View { name: String, sql_ref: String },
    /// A Spicepod or component file.
    File { path: String },
}

impl Origin {
    fn fewer_files_fix(&self) -> &'static str {
        match self {
            Self::Dataset { .. } => "Reference fewer files in that dataset.",
            Self::View { .. } | Self::File { .. } => "Reference fewer files.",
        }
    }

    fn smaller_files_fix(&self) -> &'static str {
        match self {
            Self::Dataset { .. } => "Reference fewer or smaller files in that dataset.",
            Self::View { .. } | Self::File { .. } => "Make that file smaller.",
        }
    }
}

impl std::fmt::Display for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dataset { name, from } => write!(f, "dataset '{name}' ('{from}')"),
            Self::View { name, sql_ref } => write!(f, "view '{name}' ('{sql_ref}')"),
            Self::File { path } => write!(f, "'{path}'"),
        }
    }
}

/// `n` with thousands separators: `12,400`.
fn thousands(n: impl std::fmt::Display) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `bytes` in the largest binary unit it reaches, to one decimal place, dropping a trailing
/// `.0`: `1 GiB`, `1.4 GiB`, `512 MiB`, `300 bytes`.
fn human_bytes(bytes: u64) -> String {
    const UNITS: [(&str, u64); 3] = [("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)];
    for (unit, size) in UNITS {
        if bytes >= size {
            let tenths = u128::from(bytes) * 10 / u128::from(size);
            let (whole, tenth) = (tenths / 10, tenths % 10);
            return if tenth == 0 {
                format!("{whole} {unit}")
            } else {
                format!("{whole}.{tenth} {unit}")
            };
        }
    }
    format!("{bytes} bytes")
}

/// The most files and bytes one package may hold, and what it holds so far. A file counts when
/// it is downloaded, and its bytes count as they arrive, so a listed size that is missing or
/// wrong cannot get a package past the budget.
#[derive(Debug, Clone)]
pub struct PackageBudget {
    max_files: usize,
    max_bytes: u64,
    files: usize,
    bytes: u64,
}

impl Default for PackageBudget {
    fn default() -> Self {
        Self::new(MAX_PACKAGE_FILES, MAX_PACKAGE_BYTES)
    }
}

/// The most files a package may hold.
pub const MAX_PACKAGE_FILES: usize = 10_000;
/// The most bytes a package may download in total (1 GiB).
pub const MAX_PACKAGE_BYTES: u64 = 1 << 30;
/// The most bytes of one Spicepod or component file (16 MiB), the largest Spicepod a
/// cloud-managed deployment delivers. Unlike data files, which are written to the archive as they
/// download, these are read whole to parse them, so their size is bounded on its own.
pub const MAX_SPICEPOD_FILE_BYTES: u64 = 16 << 20;

impl PackageBudget {
    /// A budget of `max_files` files and `max_bytes` bytes.
    #[must_use]
    pub fn new(max_files: usize, max_bytes: u64) -> Self {
        Self {
            max_files,
            max_bytes,
            files: 0,
            bytes: 0,
        }
    }

    /// Refuses `files` more files from `origin`, before any is downloaded, when they would pass
    /// the file limit.
    fn check_files(&self, origin: &Origin, files: usize) -> Result<()> {
        ensure!(
            self.files.saturating_add(files) <= self.max_files,
            TooManyFilesSnafu {
                origin: origin.clone(),
                files,
                max_files: self.max_files,
            }
        );
        Ok(())
    }

    /// Refuses `bytes` more listed bytes from `origin`, before they are downloaded, when they
    /// would pass the byte limit.
    fn check_bytes(&self, origin: &Origin, bytes: u64) -> Result<()> {
        ensure!(
            self.bytes.saturating_add(bytes) <= self.max_bytes,
            TooManyBytesSnafu {
                origin: origin.clone(),
                bytes,
                max_bytes: self.max_bytes,
            }
        );
        Ok(())
    }

    /// Counts one downloaded file from `origin`, which has listed `origin_files` files.
    fn count_file(&mut self, origin: &Origin, origin_files: usize) -> Result<()> {
        ensure!(
            self.files < self.max_files,
            TooManyFilesSnafu {
                origin: origin.clone(),
                files: origin_files,
                max_files: self.max_files,
            }
        );
        self.files += 1;
        Ok(())
    }

    /// Counts `bytes` received from `origin`, which has now added `origin_bytes` in all.
    fn count_bytes(&mut self, origin: &Origin, bytes: u64, origin_bytes: u64) -> Result<()> {
        let total = self.bytes.saturating_add(bytes);
        ensure!(
            total <= self.max_bytes,
            TooManyBytesSnafu {
                origin: origin.clone(),
                bytes: origin_bytes,
                max_bytes: self.max_bytes,
            }
        );
        self.bytes = total;
        Ok(())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

enum PathReference {
    Direct {
        path: Path,
        origin: Origin,
    },
    YmlOrYaml {
        base_path: PathBuf,
        base_name: &'static str,
    },
    Retrieved {
        file_path: PathBuf,
        file_bytes: Bytes,
    },
}

impl std::fmt::Debug for PathReference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PathReference::Direct { path, .. } => write!(f, "Direct({path})"),
            PathReference::YmlOrYaml {
                base_path,
                base_name,
            } => {
                write!(f, "YmlOrYaml({base_path:?}, {base_name})")
            }
            PathReference::Retrieved {
                file_path,
                file_bytes,
            } => {
                write!(f, "Retrieved({file_path:?}, {} bytes)", file_bytes.len())
            }
        }
    }
}

impl PathReference {
    /// What made this file part of the package.
    fn origin(&self) -> Origin {
        match self {
            PathReference::Direct { origin, .. } => origin.clone(),
            PathReference::YmlOrYaml {
                base_path,
                base_name,
            } => Origin::File {
                path: base_path
                    .join(format!("{base_name}.yaml"))
                    .to_string_lossy()
                    .to_string(),
            },
            PathReference::Retrieved { file_path, .. } => Origin::File {
                path: file_path.to_string_lossy().to_string(),
            },
        }
    }

    fn try_get_path(&self) -> Result<Path> {
        match self {
            PathReference::Direct { path, .. } => Ok(path.clone()),
            PathReference::YmlOrYaml {
                base_path,
                base_name,
            } => Path::parse(
                base_path
                    .join(format!("{base_name}.yaml"))
                    .to_string_lossy(),
            )
            .context(LinkedFileNotAValidPathSnafu),
            PathReference::Retrieved { file_path, .. } => {
                Path::parse(file_path.to_string_lossy()).context(LinkedFileNotAValidPathSnafu)
            }
        }
    }
}

/// Checks if the given path is a folder reference.
fn is_folder_reference(path: &PathReference) -> bool {
    match path {
        // A simplified approach to check if the path is a folder, but works well for our use case
        PathReference::Direct { path, .. } => path.extension().is_none(),
        PathReference::YmlOrYaml { .. } | PathReference::Retrieved { .. } => false,
    }
}

/// The most of an archive kept in memory. A larger archive is moved to an unnamed temporary file,
/// which is deleted when the [`Package`] is dropped, so a package's size is bounded by the disk
/// rather than by the runtime's memory.
const ARCHIVE_IN_MEMORY_BYTES: usize = 8 << 20;

/// The most downloaded bytes gathered before they are written to the archive. A download is
/// written as it arrives, so the package holds at most this much of a data file at once (or one
/// chunk of the download, when the store sends a larger one).
const WRITE_BATCH_BYTES: usize = 1 << 20;

/// The size of each read of an archive kept in a temporary file, as [`Package::into_stream`]
/// sends it.
const READ_CHUNK_BYTES: usize = 64 << 10;

/// A built package: a zip archive, kept in memory while it is at most
/// [`ARCHIVE_IN_MEMORY_BYTES`], and in an unnamed temporary file (deleted when this is dropped)
/// once larger.
#[derive(Debug)]
pub struct Package {
    /// `None` only once [`Package::into_stream`] has taken it.
    data: Option<SpooledData>,
    size: u64,
}

impl Drop for Package {
    fn drop(&mut self) {
        // Closing the temporary file frees its blocks on disk, which is I/O.
        if let Some(data @ SpooledData::OnDisk(_)) = self.data.take() {
            drop_blocking(data);
        }
    }
}

/// Drops `value` on the blocking thread pool when a Tokio runtime is running, and here otherwise:
/// dropping it writes to or closes a file, which must not run on the async runtime.
fn drop_blocking<T: Send + 'static>(value: T) {
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        drop(runtime.spawn_blocking(move || drop(value)));
    } else {
        drop(value);
    }
}

/// An archive's temporary file as [`Package::into_stream`] reads it, closed on the blocking
/// thread pool when the stream ends or is dropped.
struct ArchiveFile(Option<std::fs::File>);

impl Drop for ArchiveFile {
    fn drop(&mut self) {
        if let Some(file) = self.0.take() {
            drop_blocking(file);
        }
    }
}

impl Package {
    /// The size of the archive in bytes.
    #[must_use]
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The archive as a stream of chunks, read from its temporary file as the stream is polled.
    pub fn into_stream(mut self) -> BoxStream<'static, std::io::Result<Bytes>> {
        match self.data.take() {
            Some(SpooledData::InMemory(cursor)) => {
                futures::stream::once(std::future::ready(Ok(Bytes::from(cursor.into_inner()))))
                    .boxed()
            }
            Some(SpooledData::OnDisk(file)) => {
                futures::stream::try_unfold(ArchiveFile(Some(file)), |file| async move {
                    let (file, chunk) = tokio::task::spawn_blocking(move || read_chunk(file))
                        .await
                        .map_err(std::io::Error::other)??;
                    Ok::<_, std::io::Error>((!chunk.is_empty()).then(|| (Bytes::from(chunk), file)))
                })
                .boxed()
            }
            None => futures::stream::empty().boxed(),
        }
    }
}

/// Reads the next chunk of `file`, at most [`READ_CHUNK_BYTES`]; an empty chunk is its end.
fn read_chunk(mut file: ArchiveFile) -> std::io::Result<(ArchiveFile, Vec<u8>)> {
    let Some(open) = file.0.as_mut() else {
        return Ok((file, Vec::new()));
    };
    let mut chunk = vec![0; READ_CHUNK_BYTES];
    let read = loop {
        match open.read(&mut chunk) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            read => break read?,
        }
    };
    chunk.truncate(read);
    Ok((file, chunk))
}

/// Creates a zip package from the given object store and path to a spicepod.yaml, within the
/// product [`PackageBudget`]: [`MAX_PACKAGE_FILES`] files and [`MAX_PACKAGE_BYTES`] bytes.
///
/// It will parse the spicepod and find all of the linked files, and add them to the returned zip archive.
///
/// The Spicepod and component files, downloaded first to find the files they reference, are added
/// to the archive before anything else. They are read whole to parse them, so each may be at most
/// [`MAX_SPICEPOD_FILE_BYTES`], and each is parsed on the blocking thread pool. A data file (a
/// view's SQL, a dataset's file, or each file of a dataset's folder) is written to the archive as
/// it downloads, [`WRITE_BATCH_BYTES`] at a time, so besides the archive the package holds at most
/// that much of it. The archive itself
/// moves from memory to a temporary file once it passes [`ARCHIVE_IN_MEMORY_BYTES`]. A path
/// referenced more than once (by two datasets, by a folder and a file in it, or by a folder and a
/// Spicepod or component file in it) is downloaded, counted against the budget, and added once.
pub async fn make_zip(store: &dyn ObjectStore, spicepod_path: &Path) -> Result<Package> {
    zip_package(store, spicepod_path, PackageBudget::default(), ()).await
}

/// [`make_zip`] that holds `held` (a build permit, say) for as long as any work on the package
/// runs. The archive is written on the blocking thread pool, and dropping this future (its
/// deadline passed, or its caller went away) does not stop the write in progress, so `held` is
/// released when that write ends rather than when the future is dropped. Each write is at most
/// [`WRITE_BATCH_BYTES`] of a download (or one chunk of it), and no further one starts once the
/// future is dropped.
pub async fn make_zip_holding<H: Send + 'static>(
    store: &dyn ObjectStore,
    spicepod_path: &Path,
    held: H,
) -> Result<Package> {
    zip_package(store, spicepod_path, PackageBudget::default(), held).await
}

/// [`make_zip`] within `budget`. A package that would pass it is refused as soon as that is
/// known: a folder's listed file count and sizes are checked before its files are downloaded, and
/// every file's bytes are counted as they arrive.
pub async fn make_zip_within(
    store: &dyn ObjectStore,
    spicepod_path: &Path,
    budget: PackageBudget,
) -> Result<Package> {
    zip_package(store, spicepod_path, budget, ()).await
}

/// Builds the package within `budget`, holding `held` as [`make_zip_holding`] describes.
async fn zip_package<H: Send + 'static>(
    store: &dyn ObjectStore,
    spicepod_path: &Path,
    mut budget: PackageBudget,
    held: H,
) -> Result<Package> {
    let (spicepod_references, spicepods) =
        load_spicepods(store, spicepod_path, &mut budget).await?;
    let mut linked_paths = find_linked_files(store, &spicepods, &mut budget).await?;
    linked_paths.extend(spicepod_references);

    tracing::debug!(
        "[zip package] Num linked references: {}",
        linked_paths.len()
    );

    // The Spicepod and component files were downloaded, and counted against the budget, to find
    // the files they reference. They are added first, so a folder that holds one finds it in the
    // archive and neither downloads nor counts it again.
    let (retrieved, referenced): (Vec<_>, Vec<_>) = linked_paths
        .into_iter()
        .partition(|path| matches!(path, PathReference::Retrieved { .. }));

    let mut zip = ZipArchive::new(held);
    for linked_path in retrieved.into_iter().chain(referenced) {
        tracing::debug!("[zip package] Extracting content for linked path: {linked_path:?}");
        let origin = linked_path.origin();
        if is_folder_reference(&linked_path) {
            let folder = linked_path.try_get_path()?;
            let mut files = Vec::new();
            let mut files_stream = store.list(Some(&folder));
            while let Some(item) = files_stream.next().await {
                let meta = item.context(FailedToReadObjectSnafu)?;
                if !zip.contains(&meta.location) {
                    files.push(meta);
                }
            }
            drop(files_stream);
            budget.check_files(&origin, files.len())?;
            budget.check_bytes(&origin, files.iter().map(|meta| meta.size).sum())?;
            let listed = files.len();
            let mut origin_bytes = 0;
            for meta in files {
                let body = open(store, &meta.location, &mut budget, &origin, listed).await?;
                zip = zip
                    .add_download(meta.location, body, &mut budget, &origin, &mut origin_bytes)
                    .await?;
            }
            tracing::debug!(
                "[zip package] Folder reference {:?} resolved in {listed} files",
                &linked_path,
            );
        } else {
            let file_path = linked_path.try_get_path()?;
            if zip.contains(&file_path) {
                continue;
            }
            zip = match &linked_path {
                PathReference::Retrieved { file_bytes, .. } => {
                    zip.add(file_path, file_bytes.clone()).await?
                }
                PathReference::Direct { .. } | PathReference::YmlOrYaml { .. } => {
                    let body = open_reference(store, &linked_path, &mut budget).await?;
                    zip.add_download(file_path, body, &mut budget, &origin, &mut 0)
                        .await?
                }
            };
        }
    }

    tracing::info!(
        "[zip package] Packaged {} files, {} bytes total",
        zip.files.len(),
        zip.input_bytes
    );

    zip.finish().await
}

/// A zip archive, written to memory and then, past [`ARCHIVE_IN_MEMORY_BYTES`], to an unnamed
/// temporary file. Compressing is CPU work, and the temporary file is disk I/O, so every write is
/// made on the blocking thread pool rather than on the async runtime.
///
/// The archive owns `held` and takes it into each blocking task that writes to it, so `held` is
/// released only when the last write ends, even when the future building the archive is dropped
/// while a write runs (a blocking task runs to its end regardless).
///
/// An archive dropped unfinished (its build failed, or its future was dropped) is dropped on the
/// blocking thread pool, and releases `held` after: dropping a `ZipWriter` writes the end of the
/// archive to it, which is I/O once the archive is in a temporary file.
struct ZipArchive<H: Send + 'static> {
    /// `None` only once [`ZipArchive::finish`] or the drop has taken it.
    writer: Option<zip::ZipWriter<SpooledTempFile>>,
    /// The directories already added to the archive.
    directories: HashSet<String>,
    /// The paths of the files already added to the archive.
    files: HashSet<Path>,
    /// The bytes of the files added, before compression.
    input_bytes: usize,
    /// Held as long as the archive is: see [`make_zip_holding`]. `None` only once
    /// [`ZipArchive::finish`] or the drop has taken it.
    held: Option<H>,
}

impl<H: Send + 'static> Drop for ZipArchive<H> {
    fn drop(&mut self) {
        if self.writer.is_some() || self.held.is_some() {
            // A tuple drops its fields in order: the writer, then what it holds.
            drop_blocking((self.writer.take(), self.held.take()));
        }
    }
}

impl<H: Send + 'static> ZipArchive<H> {
    fn new(held: H) -> Self {
        Self {
            writer: Some(zip::ZipWriter::new(SpooledTempFile::new(
                ARCHIVE_IN_MEMORY_BYTES,
            ))),
            directories: HashSet::new(),
            files: HashSet::new(),
            input_bytes: 0,
            held: Some(held),
        }
    }

    /// The archive's writer, until the archive is finished.
    fn writer(
        writer: &mut Option<zip::ZipWriter<SpooledTempFile>>,
    ) -> Result<&mut zip::ZipWriter<SpooledTempFile>> {
        writer.as_mut().ok_or_else(already_finished)
    }

    fn contains(&self, file_path: &Path) -> bool {
        self.files.contains(file_path)
    }

    /// Runs `write` on the archive on the blocking thread pool.
    async fn write_blocking(
        self,
        write: impl FnOnce(&mut Self) -> Result<()> + Send + 'static,
    ) -> Result<Self> {
        tokio::task::spawn_blocking(move || {
            let mut zip = self;
            write(&mut zip).map(|()| zip)
        })
        .await
        .context(ZipTaskFailedSnafu)?
    }

    /// Writes `data` to the archive, and drops it: to a new entry for `file_path` when it is
    /// given, and otherwise to the entry last started.
    async fn write_data(self, file_path: Option<Path>, data: Bytes) -> Result<Self> {
        let input_bytes = data.len();
        let mut zip = self
            .write_blocking(move |zip| {
                let writer = Self::writer(&mut zip.writer)?;
                if let Some(file_path) = file_path {
                    start_zip_file(
                        writer,
                        &mut zip.directories,
                        std::path::Path::new(file_path.as_ref()),
                    )?;
                    zip.files.insert(file_path);
                }
                writer.write_all(&data).context(FailedToWriteZipFileSnafu)
            })
            .await?;
        zip.input_bytes = zip.input_bytes.saturating_add(input_bytes);
        Ok(zip)
    }

    /// Adds `file_bytes`, already downloaded, to the archive as `file_path`, and drops them.
    async fn add(self, file_path: Path, file_bytes: Bytes) -> Result<Self> {
        self.write_data(Some(file_path), file_bytes).await
    }

    /// Adds the download `body` to the archive as `file_path` as it arrives, counting its bytes
    /// against `budget` as bytes of `origin`, which has now added `origin_bytes` in all. At most
    /// [`WRITE_BATCH_BYTES`] of it (or one chunk, when the store sends a larger one) is held at
    /// once. A download that passes the budget, or fails, fails the whole package, so the part
    /// of it already written is never served.
    async fn add_download(
        self,
        file_path: Path,
        mut body: BoxStream<'static, object_store::Result<Bytes>>,
        budget: &mut PackageBudget,
        origin: &Origin,
        origin_bytes: &mut u64,
    ) -> Result<Self> {
        tracing::trace!("[zip package] Downloading file content: {file_path:?}");
        let mut zip = self;
        // The entry is started with its first write, on the same blocking task.
        let mut start = Some(file_path);
        let mut batch = BytesMut::new();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.context(FailedToReadObjectSnafu)?;
            let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
            *origin_bytes = origin_bytes.saturating_add(len);
            budget.count_bytes(origin, len, *origin_bytes)?;
            if batch.is_empty() && chunk.len() >= WRITE_BATCH_BYTES {
                // A chunk that fills a batch on its own is written as it is, without a copy.
                zip = zip.write_data(start.take(), chunk).await?;
                continue;
            }
            batch.extend_from_slice(&chunk);
            drop(chunk);
            if batch.len() >= WRITE_BATCH_BYTES {
                zip = zip
                    .write_data(start.take(), std::mem::take(&mut batch).freeze())
                    .await?;
            }
        }
        if !batch.is_empty() || start.is_some() {
            zip = zip.write_data(start.take(), batch.freeze()).await?;
        }
        Ok(zip)
    }

    async fn finish(mut self) -> Result<Package> {
        let (writer, held) = (self.writer.take(), self.held.take());
        let package = tokio::task::spawn_blocking(move || {
            let package = writer.map_or_else(|| Err(already_finished()), finish_archive);
            drop(held);
            package
        })
        .await
        .context(ZipTaskFailedSnafu)??;
        Ok(package)
    }
}

/// The error for a write to an archive already finished, which the package never makes.
fn already_finished() -> Error {
    Error::FailedToWriteZipFile {
        source: std::io::Error::other("the archive is already finished"),
    }
}

/// Writes the end of the archive in `writer`, and returns it ready to be read from its start.
fn finish_archive(writer: zip::ZipWriter<SpooledTempFile>) -> Result<Package> {
    let mut archive = writer.finish().context(FailedToCreateZipSnafu)?;
    let size = archive
        .seek(SeekFrom::End(0))
        .context(FailedToWriteZipFileSnafu)?;
    archive.rewind().context(FailedToWriteZipFileSnafu)?;
    Ok(Package {
        data: Some(archive.into_inner()),
        size,
    })
}

async fn load_spicepods(
    store: &dyn ObjectStore,
    spicepod_path: &Path,
    budget: &mut PackageBudget,
) -> Result<(Vec<PathReference>, Vec<SpicepodDefinition>)> {
    let mut spicepod_references = Vec::new();
    let mut spicepods = Vec::new();

    let (root_spicepod_bytes, root_spicepod) = get_spicepod(store, spicepod_path, budget).await?;

    for dependency in &root_spicepod.dependencies {
        let dependency_pathbuf = PathBuf::from("spicepods")
            .join(dependency.from())
            .join("spicepod.yaml");
        let dependency_path = Path::parse(dependency_pathbuf.to_string_lossy())
            .context(LinkedFileNotAValidPathSnafu)?;
        let (dependency_spicepod_bytes, dependency_spicepod) =
            get_spicepod(store, &dependency_path, budget).await?;
        spicepod_references.push(PathReference::Retrieved {
            file_path: dependency_pathbuf,
            file_bytes: dependency_spicepod_bytes,
        });
        spicepods.push(dependency_spicepod);
    }
    spicepod_references.insert(
        0,
        PathReference::Retrieved {
            file_path: PathBuf::from("spicepod.yaml"),
            file_bytes: root_spicepod_bytes,
        },
    );
    spicepods.insert(0, root_spicepod);

    Ok((spicepod_references, spicepods))
}

async fn get_spicepod(
    store: &dyn ObjectStore,
    spicepod_path: &Path,
    budget: &mut PackageBudget,
) -> Result<(Bytes, SpicepodDefinition)> {
    let origin = Origin::File {
        path: spicepod_path.to_string(),
    };
    let spicepod_bytes = download(store, spicepod_path, budget, &origin, 1, &mut 0).await?;
    // A clone of `Bytes` is just incrementing a reference count, so it's cheap.
    let spicepod = parse_yaml(spicepod_bytes.clone())
        .await?
        .context(FailedToParseSpicepodSnafu)?;
    Ok((spicepod_bytes, spicepod))
}

/// Parses the YAML file `bytes` on the blocking thread pool: parsing a file of up to
/// [`MAX_SPICEPOD_FILE_BYTES`] is CPU work that would stall the async runtime.
async fn parse_yaml<T>(bytes: Bytes) -> Result<std::result::Result<T, yaml::Error>>
where
    T: serde::de::DeserializeOwned + Send + 'static,
{
    tokio::task::spawn_blocking(move || yaml::from_reader(std::io::Cursor::new(bytes)))
        .await
        .context(ZipTaskFailedSnafu)
}

/// Finds all of the files that are referenced by the given Spicepod.
///
/// References currently include:
/// - `dependencies` to other Spicepods
/// - `ref` for component references
/// - `views.sql_ref` for references to SQL files
/// - `datasets.from: file://<path>` for references to local data files
async fn find_linked_files(
    store: &dyn ObjectStore,
    spicepods: &[SpicepodDefinition],
    budget: &mut PackageBudget,
) -> Result<Vec<PathReference>> {
    let mut linked_files = Vec::new();

    for spicepod in spicepods {
        add_linked_components(
            store,
            budget,
            &mut linked_files,
            &spicepod.catalogs,
            "catalog",
            None::<fn(&Catalog) -> Result<Vec<PathReference>>>,
        )
        .await?;
        add_linked_components(
            store,
            budget,
            &mut linked_files,
            &spicepod.datasets,
            "dataset",
            Some(extract_linked_files_from_dataset),
        )
        .await?;
        add_linked_components(
            store,
            budget,
            &mut linked_files,
            &spicepod.views,
            "view",
            Some(extract_linked_files_from_view),
        )
        .await?;
        add_linked_components(
            store,
            budget,
            &mut linked_files,
            &spicepod.models,
            "model",
            None::<fn(&Model) -> Result<Vec<PathReference>>>,
        )
        .await?;
        add_linked_components(
            store,
            budget,
            &mut linked_files,
            &spicepod.embeddings,
            "embeddings",
            None::<fn(&Embeddings) -> Result<Vec<PathReference>>>,
        )
        .await?;
        add_linked_components(
            store,
            budget,
            &mut linked_files,
            &spicepod.tools,
            "tool",
            None::<fn(&Tool) -> Result<Vec<PathReference>>>,
        )
        .await?;
    }

    Ok(linked_files)
}

async fn add_linked_components<ComponentType>(
    store: &dyn ObjectStore,
    budget: &mut PackageBudget,
    linked_files: &mut Vec<PathReference>,
    components: &Vec<ComponentOrReference<ComponentType>>,
    component_name: &'static str,
    extract_linked_files: Option<impl Fn(&ComponentType) -> Result<Vec<PathReference>>>,
) -> Result<()>
where
    ComponentType: serde::de::DeserializeOwned + Send + 'static,
{
    for component in components {
        if let ComponentOrReference::Component(component) = component
            && let Some(ref extract_linked_files) = extract_linked_files
        {
            linked_files.extend(extract_linked_files(component)?);
        }

        let ComponentOrReference::Reference(component_ref) = component else {
            continue;
        };

        // If we have a method to extract linked files, we need to materialize the component and call it.
        // Otherwise, we just add the reference to the linked_files list.
        if let Some(ref extract_linked_files) = extract_linked_files {
            let component_bytes = get_file_bytes_from_reference(
                store,
                &PathReference::YmlOrYaml {
                    base_path: PathBuf::from(component_ref.r#ref.clone()),
                    base_name: component_name,
                },
                budget,
            )
            .await?;
            let file_path =
                PathBuf::from(component_ref.r#ref.clone()).join(format!("{component_name}.yaml"));
            linked_files.push(PathReference::Retrieved {
                file_path,
                file_bytes: component_bytes.clone(),
            });

            let component: ComponentType = parse_yaml(component_bytes)
                .await?
                .context(UnableToParseSpicepodComponentSnafu)?;
            linked_files.extend(extract_linked_files(&component)?);
        } else {
            linked_files.push(PathReference::YmlOrYaml {
                base_path: PathBuf::from(component_ref.r#ref.clone()),
                base_name: component_name,
            });
        }
    }

    Ok(())
}

fn extract_linked_files_from_view(view: &View) -> Result<Vec<PathReference>> {
    let mut linked_files = Vec::new();
    if let Some(sql_ref) = &view.sql_ref {
        linked_files.push(PathReference::Direct {
            path: Path::parse(sql_ref).context(LinkedFileNotAValidPathSnafu)?,
            origin: Origin::View {
                name: view.name.clone(),
                sql_ref: sql_ref.clone(),
            },
        });
    }
    Ok(linked_files)
}

fn extract_linked_files_from_dataset(dataset: &Dataset) -> Result<Vec<PathReference>> {
    let mut linked_files = Vec::new();
    if let Some(from) = dataset.from.strip_prefix("file:") {
        let mut file_path = from.strip_prefix("//").unwrap_or(from);
        file_path = file_path.strip_prefix("./").unwrap_or(file_path);
        linked_files.push(PathReference::Direct {
            path: Path::parse(file_path).context(LinkedFileNotAValidPathSnafu)?,
            origin: Origin::Dataset {
                name: dataset.name.clone(),
                from: dataset.from.clone(),
            },
        });
    }
    Ok(linked_files)
}

/// Downloads a component file referenced by `reference` whole, to parse it.
async fn get_file_bytes_from_reference(
    store: &dyn ObjectStore,
    reference: &PathReference,
    budget: &mut PackageBudget,
) -> Result<Bytes> {
    if let PathReference::Retrieved { file_bytes, .. } = reference {
        return Ok(file_bytes.clone());
    }
    let body = open_reference(store, reference, budget).await?;
    collect(body, budget, &reference.origin(), &mut 0).await
}

/// Starts the download of the file `reference` names, counting it as a file of its origin. A
/// component reference is the `.yaml` file, or the `.yml` file when there is no `.yaml` one.
async fn open_reference(
    store: &dyn ObjectStore,
    reference: &PathReference,
    budget: &mut PackageBudget,
) -> Result<BoxStream<'static, object_store::Result<Bytes>>> {
    let origin = reference.origin();
    match reference {
        PathReference::Direct { path, .. } => open(store, path, budget, &origin, 1).await,
        PathReference::YmlOrYaml {
            base_path,
            base_name,
        } => {
            let yaml_files = vec![format!("{base_name}.yaml"), format!("{base_name}.yml")];

            let mut error: Option<Error> = None;
            for yaml_file in yaml_files {
                let file_path = Path::parse(base_path.join(yaml_file).to_string_lossy())
                    .context(LinkedFileNotAValidPathSnafu)?;
                match open(store, &file_path, budget, &origin, 1).await {
                    Ok(body) => return Ok(body),
                    // The package is over its budget; the other extension cannot change that,
                    // and its absence must not replace the explanation.
                    Err(e) if e.is_over_budget() => return Err(e),
                    Err(e) => error = Some(e),
                }
            }

            let Some(error) = error else {
                unreachable!(
                    "unexpected error while trying to find a yaml file for a component reference"
                )
            };
            Err(error)
        }
        PathReference::Retrieved { file_bytes, .. } => {
            let file_bytes = file_bytes.clone();
            Ok(futures::stream::once(std::future::ready(Ok(file_bytes))).boxed())
        }
    }
}

/// Starts the download of `file_path`, counting it as a file of `origin` (which lists
/// `origin_files`). Its bytes are counted as they are read from the returned body.
async fn open(
    store: &dyn ObjectStore,
    file_path: &Path,
    budget: &mut PackageBudget,
    origin: &Origin,
    origin_files: usize,
) -> Result<BoxStream<'static, object_store::Result<Bytes>>> {
    tracing::trace!("[zip package] Opening file content: {file_path:?}");
    let body = store
        .get(file_path)
        .await
        .context(FailedToReadObjectSnafu)?
        .into_stream();
    budget.count_file(origin, origin_files)?;
    Ok(body)
}

/// Downloads `file_path` whole, counting it as a file of `origin` (which lists `origin_files`)
/// and its bytes as they arrive, so the download stops as soon as the package would pass its
/// budget. `origin_bytes` is what `origin` has added so far, for the error.
async fn download(
    store: &dyn ObjectStore,
    file_path: &Path,
    budget: &mut PackageBudget,
    origin: &Origin,
    origin_files: usize,
    origin_bytes: &mut u64,
) -> Result<Bytes> {
    let body = open(store, file_path, budget, origin, origin_files).await?;
    collect(body, budget, origin, origin_bytes).await
}

/// Reads all of the Spicepod or component file `body`, counting its bytes as bytes of `origin`
/// as they arrive. The read stops as soon as the file passes [`MAX_SPICEPOD_FILE_BYTES`], so at
/// most that much of it (and one chunk) is held.
async fn collect(
    mut body: BoxStream<'static, object_store::Result<Bytes>>,
    budget: &mut PackageBudget,
    origin: &Origin,
    origin_bytes: &mut u64,
) -> Result<Bytes> {
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut total = 0usize;
    while let Some(chunk) = body.next().await {
        let chunk = chunk.context(FailedToReadObjectSnafu)?;
        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        *origin_bytes = origin_bytes.saturating_add(len);
        budget.count_bytes(origin, len, *origin_bytes)?;
        total = total.saturating_add(chunk.len());
        ensure!(
            u64::try_from(total).unwrap_or(u64::MAX) <= MAX_SPICEPOD_FILE_BYTES,
            SpicepodFileTooLargeSnafu {
                origin: origin.clone(),
                max_bytes: MAX_SPICEPOD_FILE_BYTES,
            }
        );
        chunks.push(chunk);
    }
    // A body that arrived in one chunk is returned as it is, without a copy.
    if chunks.len() <= 1 {
        return Ok(chunks.pop().unwrap_or_default());
    }
    let mut body = BytesMut::with_capacity(total);
    for chunk in chunks {
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}

/// Starts the entry of `file_path` in `zip`, adding the directories above it that are not yet
/// in the archive.
fn start_zip_file(
    zip: &mut zip::ZipWriter<SpooledTempFile>,
    directories: &mut HashSet<String>,
    file_path: &std::path::Path,
) -> Result<()> {
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    let zip_path = file_path
        .components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");

    // Create parent directories if they don't exist.
    if let Some(parent) = std::path::Path::new(&zip_path).parent() {
        let mut current = PathBuf::new();
        for component in parent.components() {
            current.push(component);
            let dir_path = current.to_string_lossy().to_string() + "/";
            if directories.insert(dir_path.clone()) {
                // Only try to create directory if we haven't yet
                zip.add_directory(&dir_path, options)
                    .context(FailedToCreateZipSnafu)?;
            }
        }
    }

    zip.start_file(zip_path, options)
        .context(FailedToCreateZipSnafu)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The over-budget messages at the product limits, as the API returns them after
    /// "Failed to generate the package from '…': ".
    #[test]
    fn over_budget_messages_name_the_limit_the_dataset_and_the_fix() {
        let files = Error::TooManyFiles {
            origin: Origin::Dataset {
                name: "images".to_string(),
                from: "file:assets/".to_string(),
            },
            files: 12_400,
            max_files: MAX_PACKAGE_FILES,
        };
        assert_eq!(
            files.to_string(),
            "it references more than 10,000 files, the most a package may hold, and dataset 'images' ('file:assets/') alone lists 12,400. Reference fewer files in that dataset. See https://spiceai.org/docs/api/http/packages"
        );
        let bytes = Error::TooManyBytes {
            origin: Origin::Dataset {
                name: "trips".to_string(),
                from: "file:data/trips/".to_string(),
            },
            bytes: 1_503_238_554,
            max_bytes: MAX_PACKAGE_BYTES,
        };
        assert_eq!(
            bytes.to_string(),
            "its files total more than 1 GiB, the most a package may hold, and dataset 'trips' ('file:data/trips/') alone adds 1.4 GiB. Reference fewer or smaller files in that dataset. See https://spiceai.org/docs/api/http/packages"
        );
        assert!(files.is_over_budget() && bytes.is_over_budget());
    }

    #[test]
    fn sizes_and_counts_read_as_people_write_them() {
        assert_eq!(human_bytes(300), "300 bytes");
        assert_eq!(human_bytes(1 << 10), "1 KiB");
        assert_eq!(human_bytes(512 << 20), "512 MiB");
        assert_eq!(human_bytes((1 << 30) + (1 << 29)), "1.5 GiB");
        assert_eq!(thousands(7), "7");
        assert_eq!(thousands(10_000), "10,000");
        assert_eq!(thousands(1_234_567), "1,234,567");
    }
}
