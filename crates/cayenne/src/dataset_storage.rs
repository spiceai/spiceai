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

//! Each dataset's storage: its own object store, the object path its data lives
//! under, and, for a local directory, the directory itself.
//!
//! A table whose data path is an object-store URL (`s3://bucket/…`, or a local
//! directory addressed as `file:///…`) reads and writes every data file through
//! its [`DatasetStorage`]. `DataFusion` finds the store for a scan or a write by the
//! URL's `scheme://host`, so the dataset's store is registered in each `RuntimeEnv`
//! the table uses under a URL of its own, `cayenne://<table id>/`, and the table
//! addresses its files as `cayenne://<table id>/<object path>`. The object path is
//! the same as in the recorded table path, so the metastore keeps recording the
//! table path as before and only the scheme and host differ at run time.
//!
//! Nothing here is process-wide: two datasets in one bucket, a source that
//! registered a store for that bucket, and the session's shared `file://` store
//! each keep their own entry.

use std::collections::HashMap;
use std::fmt::{self, Display, Formatter};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt as _;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error as ObjectStoreError, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    RenameOptions,
};

use crate::CAYENNE_DOCS_URL as CAYENNE_DOCS;

/// The URL scheme each dataset's store is registered under in a `RuntimeEnv`.
pub const DATASET_STORE_SCHEME: &str = "cayenne";

const STORE_NAME: &str = "cayenne";
const FILE_CHANGED: &str = "it changed after Spice wrote it";

/// Keys per `DeleteObjects` request: small enough that a slow S3-compatible store answers within the client timeout.
pub const DELETE_BATCH: usize = 250;

/// Which of a dataset's files a [`DataFileError`] is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataFileKind {
    /// A Vortex data file a snapshot's committed file set names.
    Data,
    /// A deletion vector (`.arrow`) the dataset's committed deletes name.
    Deletion,
}

impl DataFileKind {
    /// The kind of the file at `location`, an object path of a dataset, when it is
    /// one its committed state names: a `.vortex` data file outside a staging
    /// directory, or a deletion vector under a `deletions` directory.
    #[must_use]
    pub fn of(location: &str) -> Option<Self> {
        let staged = location
            .split('/')
            .any(|segment| segment.starts_with("_staging"));
        if staged {
            return None;
        }
        // Cayenne names its files in lower case, so the extensions compare exactly.
        let extension = std::path::Path::new(location).extension();
        if extension.is_some_and(|extension| extension == "vortex") {
            Some(Self::Data)
        } else if extension.is_some_and(|extension| extension == "arrow")
            && location.split('/').any(|segment| segment == "deletions")
        {
            Some(Self::Deletion)
        } else {
            None
        }
    }

    fn noun(self) -> &'static str {
        match self {
            Self::Data => "data file",
            Self::Deletion => "deletion file",
        }
    }

    /// What fails, and what the user is spared, when a file of this kind cannot be read.
    fn consequence(self) -> &'static str {
        match self {
            Self::Data => "the query fails rather than return partial results",
            Self::Deletion => "the query fails rather than return rows the dataset deleted",
        }
    }
}

/// The message for a file `dataset`'s committed state names that is missing from
/// its storage: `object` is its path under `location`, the dataset's data path.
#[must_use]
pub fn missing_file_message(
    dataset: &str,
    kind: DataFileKind,
    object: &str,
    location: &str,
) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): {} '{object}' is missing from '{location}', so {}. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: {CAYENNE_DOCS}",
        kind.noun(),
        kind.consequence(),
    )
}

/// The message for a file `dataset`'s committed state names that exists but cannot
/// be read, for `cause`.
#[must_use]
pub fn unreadable_file_message(
    dataset: &str,
    kind: DataFileKind,
    object: &str,
    location: &str,
    cause: &str,
) -> String {
    let recovery = if cause == FILE_CHANGED {
        "Reload with `acceleration.mode: file_create`. A reload loses rows held only in the acceleration. If you restored in place and verified the files, use `cayenne_integrity_checksums: false` to skip this check."
    } else {
        "To reload the dataset from its source, start it once with `acceleration.mode: file_create`."
    };
    format!(
        "Failed to query dataset '{dataset}' (cayenne): {} '{object}' in '{location}' is unreadable ({cause}), so {}. {recovery} See: {CAYENNE_DOCS}",
        kind.noun(),
        kind.consequence(),
    )
}

/// A file a dataset's committed state names that its storage cannot serve. Never
/// answered with fewer rows: the read that needs it fails with this error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataFileError {
    /// The object is not in the store.
    Missing {
        /// The dataset whose committed state names the file.
        dataset: String,
        /// What the file holds.
        kind: DataFileKind,
        /// The file's path under `location`.
        object: String,
        /// The dataset's data path.
        location: String,
    },
    /// The object is in the store but cannot be read as committed.
    Unreadable {
        /// The dataset whose committed state names the file.
        dataset: String,
        /// What the file holds.
        kind: DataFileKind,
        /// The file's path under `location`.
        object: String,
        /// The dataset's data path.
        location: String,
        /// Why it cannot be read.
        cause: String,
    },
}

impl Display for DataFileError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing {
                dataset,
                kind,
                object,
                location,
            } => f.write_str(&missing_file_message(dataset, *kind, object, location)),
            Self::Unreadable {
                dataset,
                kind,
                object,
                location,
                cause,
            } => f.write_str(&unreadable_file_message(
                dataset, *kind, object, location, cause,
            )),
        }
    }
}

impl std::error::Error for DataFileError {}

/// *Location unreachable* (#16245): a query that serves another instance's
/// writes could not confirm the dataset head at `location`, the shared state
/// location, because of `cause`.
#[must_use]
pub fn location_unreachable_message(dataset: &str, location: &str, cause: &str) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): the shared state location '{location}' did not respond, so the query fails rather than return results that may miss acknowledged writes. Retry once the location responds. Cause: {cause}"
    )
}

/// The message of [`QueryReadError::StateKeptChanging`].
#[must_use]
pub fn state_kept_changing_message(dataset: &str, limit: std::time::Duration) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): writes or maintenance kept changing the table while the query read its latest state, for {}, so the query fails rather than return results that may miss acknowledged writes. Rerun the query.",
        crate::metastore_layout::describe_duration(limit)
    )
}

/// *Query outlived its files* (#16245): a scan read past `retention` after the
/// state it reads was confirmed, when the files it names may be reclaimed.
#[must_use]
pub fn query_outlived_files_message(dataset: &str, retention: std::time::Duration) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): the query ran longer than {}, the time files are kept after compaction, so it stopped rather than return partial results. Rerun the query.",
        crate::metastore_layout::describe_duration(retention)
    )
}

/// The message of [`QueryReadError::SnapshotNotKept`].
#[must_use]
pub fn snapshot_not_kept_message(dataset: &str) -> String {
    format!(
        "Failed to query dataset '{dataset}' (cayenne): this instance's view of the dataset names data its storage no longer keeps, so the query stopped rather than return incomplete results. Rerun the query; if it fails again, restart this instance to reload the dataset."
    )
}

/// Why a query of a dataset in the object-native location stopped before it
/// read the dataset's state or files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryReadError {
    /// The dataset head could not be confirmed (see
    /// [`location_unreachable_message`]).
    LocationUnreachable {
        /// The dataset queried.
        dataset: String,
        /// The shared state location, without credentials.
        location: String,
        /// What the location answered, or that it did not answer in time.
        cause: String,
    },
    /// Each read of the dataset's latest state started over, because a write or
    /// maintenance of the table committed beside it.
    StateKeptChanging {
        /// The dataset queried.
        dataset: String,
        /// How long the read was retried.
        limit: std::time::Duration,
    },
    /// The scan ran past the data-file retention (see
    /// [`query_outlived_files_message`]).
    OutlivedFiles {
        /// The dataset queried.
        dataset: String,
        /// How long files stay in storage after a commit removes them.
        retention: std::time::Duration,
    },
    /// The scan was to read a snapshot the dataset's state no longer keeps
    /// (see [`snapshot_not_kept_message`]).
    SnapshotNotKept {
        /// The dataset queried.
        dataset: String,
        /// The snapshot the scan was to read.
        snapshot_id: String,
    },
}

impl Display for QueryReadError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::LocationUnreachable {
                dataset,
                location,
                cause,
            } => f.write_str(&location_unreachable_message(dataset, location, cause)),
            Self::StateKeptChanging { dataset, limit } => {
                f.write_str(&state_kept_changing_message(dataset, *limit))
            }
            Self::OutlivedFiles { dataset, retention } => {
                f.write_str(&query_outlived_files_message(dataset, *retention))
            }
            Self::SnapshotNotKept { dataset, .. } => {
                f.write_str(&snapshot_not_kept_message(dataset))
            }
        }
    }
}

impl std::error::Error for QueryReadError {}

/// A store for a dataset whose data is in a local directory addressed as
/// `file:///…`: object paths are absolute paths without the leading `/`. A
/// write survives a process crash (written to a temporary file, then renamed)
/// but is not flushed for power loss: a local directory is for development and
/// testing. Each dataset gets its own.
#[must_use]
pub fn local_directory_store() -> Arc<dyn ObjectStore> {
    Arc::new(object_store::local::LocalFileSystem::new())
}

/// A dataset's storage, resolved once when its table opens.
#[derive(Debug)]
pub struct DatasetStorage {
    /// The dataset's store, which refuses any path outside `prefix`.
    store: Arc<dyn ObjectStore>,
    /// The object path the dataset's data lives under.
    prefix: Path,
    /// The local directory the data lives in, when it is local and not in the
    /// object-native location (whose store serves it alone). Only host features
    /// that need a filesystem path use it (free-space probe, storage class,
    /// snapshot export, `file_create` safety checks, page-cache hints); no data
    /// file is read, written, copied, renamed, deleted or listed through it.
    local_root: Option<PathBuf>,
    /// The key the store is registered under in a `RuntimeEnv`: `cayenne://<id>/`.
    url: url::Url,
    /// `cayenne://<id>/<prefix>`: the table path the data path builds its URLs on.
    data_root: String,
    /// `scheme://host` of the recorded table path (`s3://bucket`, `file://`).
    recorded_authority: String,
    /// The dataset's name and its data path as recorded, for the errors that name
    /// a file it cannot read.
    dataset: Arc<str>,
    table_path: Arc<str>,
    /// Whether the dataset's data is in the object-native location
    /// ([`crate::metastore_layout::is_object_native_data_path`]).
    in_location: bool,
    /// The table's record of the files its writes have not committed yet, for a
    /// dataset in the location: its deletion-vector writes hold their files there
    /// until a commit names them (see [`crate::provider::uncommitted_files`]).
    writer_record: Option<Arc<crate::provider::uncommitted_files::UncommittedFiles>>,
    /// Whether a small deletion vector may be carried in the metastore record
    /// instead of an object; see [`Self::inline_deletion_vectors`].
    inline_deletion_vectors: bool,
    /// The multipart uploads begun through [`Self::store`] and not finished.
    open_uploads: Arc<OpenUploads>,
    /// The dataset's removal count in this process ([`DATA_REMOVALS`]).
    removals: Arc<std::sync::atomic::AtomicU64>,
}

impl DatasetStorage {
    /// The storage of dataset `dataset`'s table whose recorded data path is
    /// `table_path`, an object-store URL, reached through `store` (rooted where
    /// `table_path`'s object paths are), and registered under
    /// `cayenne://<dataset_id>/`.
    ///
    /// # Errors
    ///
    /// Returns an error if `table_path` is not a URL with an object path, or
    /// `dataset_id` cannot be a URL host.
    pub fn new(
        dataset: &str,
        table_path: &str,
        dataset_id: &str,
        store: Arc<dyn ObjectStore>,
        writes: crate::catalog::DataWriteGate,
    ) -> Result<Self, String> {
        let recorded = url::Url::parse(table_path)
            .map_err(|error| format!("data path '{table_path}' is not a URL: {error}"))?;
        let prefix = object_key_of_url(&recorded)
            .map_err(|error| format!("data path '{table_path}' has no object path: {error}"))?;
        let in_location = crate::metastore_layout::is_object_native_data_path(table_path);
        // A dataset in the object-native location is served by its location's
        // store alone, in a local directory as in a bucket, so it takes no host
        // feature of a local data directory.
        let local_root = (recorded.scheme() == "file" && !in_location)
            .then(|| recorded.to_file_path().ok())
            .flatten();
        let url = url::Url::parse(&format!("{DATASET_STORE_SCHEME}://{dataset_id}/"))
            .map_err(|error| format!("dataset id '{dataset_id}' cannot name a store: {error}"))?;
        let recorded_authority = format!(
            "{}://{}",
            recorded.scheme(),
            recorded.host_str().unwrap_or_default()
        );
        let data_root = url_of_object_key(&url, &prefix)
            .ok_or_else(|| format!("dataset id '{dataset_id}' cannot name a store"))?
            .as_str()
            .trim_end_matches('/')
            .to_string();
        let dataset: Arc<str> = Arc::from(dataset);
        let table_path: Arc<str> = Arc::from(table_path.trim_end_matches('/'));
        let open_uploads = Arc::new(OpenUploads::default());
        let removals = removals_at(format!("{recorded_authority}/{prefix}"));
        let scoped: Arc<dyn ObjectStore> = Arc::new(DatasetScopedStore {
            inner: store,
            prefix: Arc::from(prefix.as_ref()),
            authority: recorded_authority.clone(),
            dataset: Arc::clone(&dataset),
            table_path: Arc::clone(&table_path),
            writes,
            open_uploads: Arc::clone(&open_uploads),
            removals: Arc::clone(&removals),
        });
        Ok(Self {
            removals,
            store: scoped,
            in_location,
            prefix,
            local_root,
            url,
            data_root,
            recorded_authority,
            dataset,
            table_path,
            writer_record: None,
            inline_deletion_vectors: true,
            open_uploads,
        })
    }

    /// Whether small deletion vectors may be carried inline (the default); tests
    /// that exercise deletion-vector objects turn it off.
    #[must_use]
    pub(crate) fn with_inline_deletion_vectors(mut self, inline: bool) -> Self {
        self.inline_deletion_vectors = inline;
        self
    }

    /// Whether a small deletion vector of this dataset is carried in its
    /// metastore commit record instead of an object: for a dataset in the
    /// object-native location, whose metastore records inline vectors.
    #[must_use]
    pub(crate) fn inline_deletion_vectors(&self) -> bool {
        self.in_location && self.inline_deletion_vectors
    }

    /// Gives the dataset's deletion-vector writes the table's record of
    /// uncommitted files, for a dataset in the object-native location; other
    /// datasets keep none.
    #[must_use]
    pub(crate) fn with_writer_record(
        mut self,
        record: Arc<crate::provider::uncommitted_files::UncommittedFiles>,
    ) -> Self {
        if self.in_location {
            record.add_open_uploads(&self.open_uploads);
            self.writer_record = Some(record);
        }
        self
    }

    /// The table's record of uncommitted files, for a dataset in the location.
    pub(crate) fn writer_record(
        &self,
    ) -> Option<&crate::provider::uncommitted_files::UncommittedFiles> {
        self.writer_record.as_deref()
    }

    /// Whether the dataset's data is in the object-native location: its committed
    /// file sets are the only record of its files, so nothing it names may be
    /// tolerated as missing.
    #[must_use]
    pub fn in_location(&self) -> bool {
        self.in_location
    }

    /// The error for a file of this dataset at object path `location` that is
    /// missing from the store.
    #[must_use]
    pub fn missing(&self, kind: DataFileKind, location: &Path) -> DataFileError {
        DataFileError::Missing {
            dataset: self.dataset.to_string(),
            kind,
            object: relative_object(self.prefix.as_ref(), location.as_ref()),
            location: self.table_path.to_string(),
        }
    }

    /// How many requests of this process that can remove or replace an
    /// object of the dataset have begun or ended, with those through a store
    /// that is no dataset's own: a size read started while this reads `g`
    /// still holds, as far as this process's requests go, while it reads `g`
    /// ([`DATA_REMOVALS`]).
    #[must_use]
    pub(crate) fn removal_generation(&self) -> u64 {
        self.removals
            .load(std::sync::atomic::Ordering::SeqCst)
            .wrapping_add(UNSCOPED_REMOVALS.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// The dataset's store. It refuses any path outside [`Self::prefix`].
    #[must_use]
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// The object path the dataset's data lives under.
    #[must_use]
    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    /// The local directory the data lives in, when it is local; for host features only.
    #[must_use]
    pub fn local_root(&self) -> Option<&std::path::Path> {
        self.local_root.as_deref()
    }

    /// Whether the dataset's data lives in a local directory.
    #[must_use]
    pub fn is_local(&self) -> bool {
        self.local_root.is_some()
    }

    /// The dataset's folder on this host, for a dataset in an object-native
    /// location that is a local directory: the directory its data path and
    /// its log are in. `None` for a location in a bucket or in memory, and
    /// for a data path outside the location.
    #[must_use]
    pub fn local_dataset_folder(&self) -> Option<std::path::PathBuf> {
        if !self.in_location {
            return None;
        }
        let recorded = url::Url::parse(&self.table_path).ok()?;
        if recorded.scheme() != "file" {
            return None;
        }
        Some(recorded.to_file_path().ok()?.parent()?.to_path_buf())
    }

    /// The URL the store is registered under: `cayenne://<id>/`.
    #[must_use]
    pub fn url(&self) -> &url::Url {
        &self.url
    }

    /// Whether a small data file of this dataset goes up in one PUT. In a remote
    /// object-native location every request is a round trip on the write's path to
    /// its commit; a `file://` data path pays none and keeps multipart, and so do
    /// datasets outside the location (S3 Express).
    #[must_use]
    pub(crate) fn uploads_small_files_in_one_put(&self) -> bool {
        self.in_location && self.is_remote()
    }

    /// Whether the dataset's files are read over a network.
    #[must_use]
    pub(crate) fn is_remote(&self) -> bool {
        !self.recorded_authority.starts_with("file:")
    }

    /// `scheme://host` of the recorded table path (`s3://bucket`, `file://`): which
    /// storage service the dataset's data lives in.
    #[must_use]
    pub fn recorded_authority(&self) -> &str {
        &self.recorded_authority
    }

    /// `cayenne://<id>/<prefix>`, the table path every data URL is built on.
    #[must_use]
    pub fn data_root(&self) -> &str {
        &self.data_root
    }

    /// Registers the dataset's store in `runtime_env` under [`Self::url`], unless it
    /// is already there. Nothing else's registration is touched.
    pub fn register(&self, runtime_env: &RuntimeEnv) {
        let registered = runtime_env
            .object_store_registry
            .get_store(&self.url)
            .is_ok_and(|existing| Arc::ptr_eq(&existing, &self.store));
        if !registered {
            runtime_env.register_object_store(&self.url, Arc::clone(&self.store));
        }
    }

    /// The object path of `location`, a file of this dataset addressed by its
    /// recorded URL (`s3://bucket/…`, `file:///…`) or by its run-time URL
    /// (`cayenne://<id>/…`); `Ok(None)` for a plain local path.
    ///
    /// # Errors
    ///
    /// Returns an error for a URL under another scheme or host: no file of this
    /// dataset lives there.
    pub fn resolve(&self, location: &str) -> Result<Option<Path>, ObjectStoreError> {
        let Ok(url) = url::Url::parse(location) else {
            return Ok(None);
        };
        let authority = format!("{}://{}", url.scheme(), url.host_str().unwrap_or_default());
        let own = format!(
            "{}://{}",
            self.url.scheme(),
            self.url.host_str().unwrap_or_default()
        );
        if authority != self.recorded_authority && authority != own {
            return Err(outside(&self.recorded_authority, location));
        }
        object_key_of_url(&url)
            .map(Some)
            .map_err(|error| ObjectStoreError::Generic {
                store: STORE_NAME,
                source: Box::new(error),
            })
    }
}

/// The object key a data-path URL (`s3://bucket/…`, `file:///…`,
/// `cayenne://<id>/…`) names: its path, percent-decoded once. Every data-path URL
/// encodes each key part once, so a key with a space or a `%` round-trips.
///
/// # Errors
///
/// Returns an error if the decoded path is not a valid object key.
pub fn object_key_of_url(url: &url::Url) -> Result<Path, object_store::path::Error> {
    Path::from_url_path(url.path())
}

/// The URL of object key `key` under `root`'s scheme and authority, with each key
/// part percent-encoded once, so [`object_key_of_url`] gives `key` back: a space,
/// a `%` and a literal `%20` in a key each survive the round trip. `None` when
/// `root` cannot have a path.
#[must_use]
pub fn url_of_object_key(root: &url::Url, key: &Path) -> Option<url::Url> {
    let mut url = root.clone();
    url.set_query(None);
    url.set_fragment(None);
    url.path_segments_mut().ok()?.clear().extend(key.parts());
    Some(url)
}

/// `location` relative to the dataset's `prefix`, as a user finds it under the
/// dataset's data path.
fn relative_object(prefix: &str, location: &str) -> String {
    if prefix.is_empty() {
        return location.to_string();
    }
    location
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(location)
        .to_string()
}

/// What one batched delete did to each path it was given.
#[derive(Debug, Default)]
pub(crate) struct BatchedDelete {
    /// Paths the store reports deleted by this call.
    pub deleted: std::collections::HashSet<Path>,
    /// Paths the store reports absent: deleted by an earlier pass, so this call
    /// reclaimed nothing for them.
    pub missing: std::collections::HashSet<Path>,
    /// Paths given but neither deleted nor absent, so they may still be stored.
    pub failed: usize,
    /// The first error for a failed path.
    pub first_error: Option<ObjectStoreError>,
}

/// Delete `paths` through `store`'s `delete_stream`. The dataset store sends at
/// most [`DELETE_BATCH`] keys per request. Other stores set their own limits.
/// Every path is attempted even if one fails.
pub(crate) async fn delete_in_batches(
    store: &Arc<dyn ObjectStore>,
    paths: Vec<Path>,
) -> BatchedDelete {
    let mut outcome = BatchedDelete::default();
    if paths.is_empty() {
        return outcome;
    }
    let given: std::collections::HashSet<Path> = paths.iter().cloned().collect();
    let mut results = store.delete_stream(stream::iter(paths.into_iter().map(Ok)).boxed());
    while let Some(result) = results.next().await {
        match result {
            Ok(path) => {
                outcome.deleted.insert(path);
            }
            Err(ObjectStoreError::NotFound { path, .. }) => {
                outcome.missing.insert(Path::from(path));
            }
            Err(error) => {
                if outcome.first_error.is_none() {
                    outcome.first_error = Some(error);
                }
            }
        }
    }
    outcome.failed = given
        .iter()
        .filter(|path| !outcome.deleted.contains(*path) && !outcome.missing.contains(*path))
        .count();
    outcome
}

/// The writes of an object this process has begun through a dataset's store
/// and not yet finished, by key: its multipart uploads and its single PUTs. A
/// local directory stages both the same way, as a numbered hidden file beside
/// the key, which lists as an unfinished upload until the write finishes.
///
/// A multipart upload stays open from before its first request until its
/// handle is dropped, after it completes or aborts, or, dropped before either,
/// until the abort it starts then ends ([`GatedUpload`]); a PUT, while its
/// caller awaits it. A caller that drops a PUT before it returns gives up the
/// write: a local directory may still finish it, and the sweep may abort its
/// stage once it is older than the floor. A write completes its uploads only
/// when it publishes them, after the sink has closed every file, so a long
/// write keeps uploads open, and unnamed by any record of its files, for its
/// whole duration. The orphan sweep never aborts an upload of a key open here.
#[derive(Debug, Default)]
pub struct OpenUploads {
    keys: parking_lot::Mutex<HashMap<String, usize>>,
}

impl OpenUploads {
    /// Records an upload of `location` as open until the returned guard drops.
    /// Called before the upload's first request, so an upload the store lists
    /// is open here from before the store dates it.
    fn begin(self: &Arc<Self>, location: &Path) -> OpenUpload {
        let key = location.to_string();
        *self.keys.lock().entry(key.clone()).or_default() += 1;
        OpenUpload {
            uploads: Arc::clone(self),
            key,
        }
    }

    /// Whether an upload of `location` is open.
    #[must_use]
    pub fn contains(&self, location: &Path) -> bool {
        self.keys.lock().contains_key(location.as_ref())
    }
}

/// One open upload in [`OpenUploads`], closed when dropped.
#[derive(Debug)]
struct OpenUpload {
    uploads: Arc<OpenUploads>,
    key: String,
}

impl Drop for OpenUpload {
    fn drop(&mut self) {
        let mut keys = self.uploads.keys.lock();
        if let Some(open) = keys.get_mut(&self.key) {
            *open = open.saturating_sub(1);
            if *open == 0 {
                keys.remove(&self.key);
            }
        }
    }
}

/// The multipart uploads begun through any dataset's store in this process
/// that have not ended: neither completed nor aborted, or dropped and their
/// abort not yet finished ([`GatedUpload`]).
static UPLOADS_IN_PROCESS: std::sync::LazyLock<tokio::sync::watch::Sender<usize>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::channel(0).0);

/// How long a graceful shutdown waits for the multipart uploads of the writes
/// it stopped to be aborted ([`wait_for_open_uploads`]). An abort is one
/// request; the wait is longer only for a write that has not yet noticed it
/// stopped.
pub const OPEN_UPLOADS_AT_SHUTDOWN: std::time::Duration = std::time::Duration::from_secs(10);

/// One multipart upload counted in [`UPLOADS_IN_PROCESS`] until dropped.
#[derive(Debug)]
struct UploadInProcess(());

impl UploadInProcess {
    fn begin() -> Self {
        UPLOADS_IN_PROCESS.send_modify(|open| *open += 1);
        Self(())
    }
}

impl Drop for UploadInProcess {
    fn drop(&mut self) {
        UPLOADS_IN_PROCESS.send_modify(|open| *open = open.saturating_sub(1));
    }
}

/// Waits, for at most `within`, until every multipart upload begun through a
/// dataset's store in this process has ended, and returns how many have not.
///
/// An upload ends when it completes or is aborted. One whose write stopped
/// (its handle dropped before either, as when a refresh is cancelled) is
/// aborted by a task on the runtime it was dropped on ([`GatedUpload`]), and
/// ends when that abort does. A graceful shutdown calls this once the writes
/// have stopped, so the aborts finish before the process exits instead of
/// leaving the uploads for the orphan sweep. An upload still open at the bound,
/// or once the process is gone, stays unfinished until the sweep of the
/// dataset's writer aborts it once it is older than the age floor
/// ([`crate::provider::orphan_sweep`]).
///
/// It aborts nothing itself, so it never fails an upload a write may still
/// complete: a write that is still running when this is called keeps its
/// uploads, and the wait ends when they complete, at the bound, or when the
/// write stops.
///
/// The count is the process's, not one runtime's: a process that runs several
/// runtimes waits for the uploads of all of them. It counts handles and the
/// aborts they start, so `0` does not prove every abort reached the store: an
/// abort spawned on a runtime that is itself shutting down never runs, and a
/// part still in flight when an abort lands can still be stored (S3 documents
/// both outcomes for an abort that races a part). The sweep aborts what those
/// leave once it is older than the floor.
pub async fn wait_for_open_uploads(within: std::time::Duration) -> usize {
    let mut open = UPLOADS_IN_PROCESS.subscribe();
    let _ = tokio::time::timeout(within, open.wait_for(|open| *open == 0)).await;
    *UPLOADS_IN_PROCESS.borrow()
}

/// A multipart upload of a dataset's store that sends no further part, and
/// does not complete, once the instance stops writing the dataset: the upload
/// then never becomes visible, and its parts are an unfinished upload the
/// writer's orphan sweep aborts once it is older than the floor. A part already
/// sent is not recalled. The upload is open in the store's [`OpenUploads`]
/// while this handle lives, and counted for [`wait_for_open_uploads`] until it
/// completes or is aborted.
///
/// Dropped before it completed or was aborted, it aborts the upload from a task
/// on the current runtime, which keeps the upload open and counted until the
/// abort ends. Its caller gave the upload up without seeing it complete, so no
/// commit names its object: a write commits a file only once its upload has
/// completed.
#[derive(Debug)]
struct GatedUpload {
    /// The store's upload; taken only by [`Drop`].
    inner: Option<Box<dyn MultipartUpload>>,
    writes: crate::catalog::DataWriteGate,
    dataset: Arc<str>,
    /// Whether the upload completed or was aborted.
    ended: bool,
    /// Keeps the orphan sweep off the upload's key while this handle lives;
    /// taken only by [`Drop`].
    open: Option<OpenUpload>,
    /// Counts the upload for [`wait_for_open_uploads`] until it ends: released
    /// when it completes or is aborted, or by the abort [`Drop`] starts.
    counted: Option<UploadInProcess>,
}

impl GatedUpload {
    fn new(
        inner: Box<dyn MultipartUpload>,
        writes: crate::catalog::DataWriteGate,
        dataset: Arc<str>,
        open: OpenUpload,
        counted: UploadInProcess,
    ) -> Self {
        Self {
            inner: Some(inner),
            writes,
            dataset,
            ended: false,
            open: Some(open),
            counted: Some(counted),
        }
    }

    fn inner(&mut self) -> Result<&mut Box<dyn MultipartUpload>, ObjectStoreError> {
        let dataset = &self.dataset;
        self.inner
            .as_mut()
            .ok_or_else(|| ObjectStoreError::Generic {
                store: "cayenne",
                source: format!("the upload of a file of dataset '{dataset}' has ended").into(),
            })
    }
}

#[async_trait]
impl MultipartUpload for GatedUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        if !self.writes.allows() {
            let refused = replica_write(&self.writes, &self.dataset);
            return Box::pin(async move { Err(refused) });
        }
        match self.inner() {
            Ok(inner) => inner.put_part(data),
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }

    async fn complete(&mut self) -> Result<PutResult, ObjectStoreError> {
        if !self.writes.allows() {
            return Err(replica_write(&self.writes, &self.dataset));
        }
        let completed = self.inner()?.complete().await?;
        self.ended = true;
        self.counted = None;
        Ok(completed)
    }

    async fn abort(&mut self) -> Result<(), ObjectStoreError> {
        self.inner()?.abort().await?;
        self.ended = true;
        self.counted = None;
        Ok(())
    }
}

impl Drop for GatedUpload {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        let (Some(mut inner), open, counted) =
            (self.inner.take(), self.open.take(), self.counted.take())
        else {
            return;
        };
        // With no runtime, the upload is left for the orphan sweep.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let dataset = Arc::clone(&self.dataset);
        runtime.spawn(async move {
            if let Err(error) = inner.abort().await {
                tracing::debug!(
                    "Failed to abort the multipart upload of a stopped write of dataset '{dataset}'; the orphan sweep aborts it once it is older than the age floor: {error}"
                );
            }
            drop((open, counted));
        });
    }
}

/// A multipart upload of a new data file by an instance that does not write
/// the dataset. No store this crate reaches can complete a multipart upload
/// only if the object does not exist (`object_store` takes no mode for one,
/// and the in-memory and local stores replace the object at completion), so
/// the parts are held in memory and sent at completion as one PUT that
/// creates the object or fails with [`ObjectStoreError::AlreadyExists`]:
/// such an instance never replaces an object. The whole file is in memory
/// until then.
#[derive(Debug)]
struct CreateOnlyUpload {
    inner: Arc<dyn ObjectStore>,
    location: Path,
    parts: Vec<Bytes>,
    opts: PutOptions,
    open_uploads: Arc<OpenUploads>,
}

#[async_trait]
impl MultipartUpload for CreateOnlyUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.parts.extend(data);
        Box::pin(async { Ok(()) })
    }

    async fn complete(&mut self) -> Result<PutResult, ObjectStoreError> {
        let payload: PutPayload = std::mem::take(&mut self.parts).into_iter().collect();
        let _open = self.open_uploads.begin(&self.location);
        self.inner
            .put_opts(&self.location, payload, self.opts.clone())
            .await
    }

    async fn abort(&mut self) -> Result<(), ObjectStoreError> {
        self.parts.clear();
        Ok(())
    }
}

/// Whether an instance that does not write the dataset may create the object
/// at `location`: a data file outside a staging directory, or a full-text run
/// over such files (`_fts_index/<index key>/<hash>.fts`), which a writer's
/// commit can name. Nothing else, a deletion vector included, is written
/// except by the writer.
fn creatable_without_writing(location: &Path) -> bool {
    DataFileKind::of(location.as_ref()) == Some(DataFileKind::Data)
        || is_full_text_run(location.as_ref())
}

fn is_full_text_run(location: &str) -> bool {
    let mut segments = location.rsplit('/');
    match (segments.next(), segments.next(), segments.next()) {
        (Some(name), Some(index_key), Some(dir)) => {
            dir == "_fts_index"
                && crate::full_text_index::owns_index_key(index_key)
                && std::path::Path::new(name)
                    .extension()
                    .is_some_and(|extension| extension == "fts")
        }
        _ => false,
    }
}

/// A write refused by the storage of a dataset in a replicated copy.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("Dataset '{dataset}' cannot write files to this read replica."))]
pub struct ReadReplicaWriteError {
    dataset: Arc<str>,
}

/// The refusal of a data write on an instance that does not write `dataset`.
fn replica_write(writes: &crate::catalog::DataWriteGate, dataset: &str) -> ObjectStoreError {
    ObjectStoreError::Generic {
        store: STORE_NAME,
        source: if writes.is_read_only() {
            Box::new(ReadReplicaWriteError {
                dataset: Arc::from(dataset),
            })
        } else {
            writes.refusal_during_write(dataset).into()
        },
    }
}

fn outside(authority: &str, location: &str) -> ObjectStoreError {
    let shown = if location.contains("://") {
        location.to_string()
    } else {
        format!("{authority}/{location}")
    };
    ObjectStoreError::Generic {
        store: STORE_NAME,
        source: format!(
            "No Cayenne dataset's storage contains '{shown}', so it was not accessed. A dataset reads and writes only under its own data path."
        )
        .into(),
    }
}

/// The removal count of each dataset's objects in this process, by the
/// dataset's location (`<authority>/<prefix>`), shared by every store this
/// process opens for it: every request that can remove or replace an existing
/// object of the dataset through its store ([`DatasetStorage::store`]: a
/// delete, a copy or a rename) bumps it twice: once before it can be sent, and
/// once after it ends (completed, failed or dropped).
///
/// An observation of an object's size started while the count reads `g`
/// therefore still describes the object, as far as this process's own
/// requests go, for as long as it still reads `g`: a removal sent after the
/// observation started moved it, and one in flight while it ran moves it again
/// when it ends. A removal that ended before `g` was read is visible to the
/// observation (the stores are read-after-write consistent). The staged commit
/// uses this to read a batch's file sizes when the batch arrives, outside the
/// table's write lock, and trust them under it
/// ([`DatasetStorage::removal_generation`]).
static DATA_REMOVALS: std::sync::LazyLock<
    parking_lot::Mutex<std::collections::HashMap<String, Arc<std::sync::atomic::AtomicU64>>>,
> = std::sync::LazyLock::new(Default::default);

/// Removals of objects through a store that is no dataset's own (a dropped
/// dataset's folder, [`note_unscoped_removal`]): part of every dataset's
/// [`DatasetStorage::removal_generation`].
static UNSCOPED_REMOVALS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The removal count of the dataset at `location` ([`DATA_REMOVALS`]).
fn removals_at(location: String) -> Arc<std::sync::atomic::AtomicU64> {
    Arc::clone(DATA_REMOVALS.lock().entry(location).or_default())
}

/// A request that can remove or replace an object, in flight: bumps its
/// dataset's removal count ([`DATA_REMOVALS`]), or every dataset's
/// ([`UNSCOPED_REMOVALS`]), when it begins and again when it is dropped,
/// whether the request completed, failed or was abandoned.
#[derive(Debug)]
pub(crate) struct DataRemoval(Option<Arc<std::sync::atomic::AtomicU64>>);

impl DataRemoval {
    fn begin(removals: &Arc<std::sync::atomic::AtomicU64>) -> Self {
        removals.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(Some(Arc::clone(removals)))
    }
}

impl Drop for DataRemoval {
    fn drop(&mut self) {
        match &self.0 {
            Some(removals) => removals.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
            None => UNSCOPED_REMOVALS.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
        };
    }
}

/// Count a removal of objects through a store that is no dataset's own, which
/// may hold any dataset's objects: every dataset's
/// [`DatasetStorage::removal_generation`] moves now and when the returned
/// guard drops.
pub(crate) fn note_unscoped_removal() -> DataRemoval {
    UNSCOPED_REMOVALS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    DataRemoval(None)
}

/// A dataset's store: every request outside the dataset's prefix is refused.
#[derive(Debug)]
struct DatasetScopedStore {
    inner: Arc<dyn ObjectStore>,
    prefix: Arc<str>,
    /// `scheme://host` of the recorded table path, for error messages.
    authority: String,
    /// The dataset's name and recorded data path, for the error that names a
    /// committed file the store cannot serve.
    dataset: Arc<str>,
    table_path: Arc<str>,
    /// A same-location standby can create new data files only, with PUTs
    /// that fail if the object exists. A replicated copy refuses all writes.
    /// A request already sent when a writer's gate closes is not recalled.
    writes: crate::catalog::DataWriteGate,
    /// The multipart uploads begun through this store and not finished.
    open_uploads: Arc<OpenUploads>,
    /// The dataset's removal count in this process ([`DATA_REMOVALS`]).
    removals: Arc<std::sync::atomic::AtomicU64>,
}

impl DatasetScopedStore {
    /// The writer uses `opts`. A same-location standby can use create-only
    /// options for a new data file ([`creatable_without_writing`]). A copy
    /// refuses every PUT.
    fn put_options(
        &self,
        location: &Path,
        opts: PutOptions,
    ) -> Result<PutOptions, ObjectStoreError> {
        if self.writes.is_read_only() {
            return Err(replica_write(&self.writes, &self.dataset));
        }
        if self.writes.allows() {
            return Ok(opts);
        }
        match opts.mode {
            PutMode::Overwrite | PutMode::Create if creatable_without_writing(location) => {
                Ok(PutOptions {
                    mode: PutMode::Create,
                    ..opts
                })
            }
            _ => Err(replica_write(&self.writes, &self.dataset)),
        }
    }

    /// `Err` when another instance writes the dataset.
    fn check_writes(&self) -> Result<(), ObjectStoreError> {
        if self.writes.allows() {
            Ok(())
        } else {
            Err(replica_write(&self.writes, &self.dataset))
        }
    }

    fn changed(object: String, dataset: &str, location: &str) -> ObjectStoreError {
        ObjectStoreError::Generic {
            store: STORE_NAME,
            source: Box::new(DataFileError::Unreadable {
                dataset: dataset.to_owned(),
                kind: DataFileKind::Data,
                object,
                location: location.to_owned(),
                cause: FILE_CHANGED.to_owned(),
            }),
        }
    }

    /// A failed read of `location` as the dataset sees it: a committed file that is
    /// not in the store keeps its `NotFound` kind, so callers that probe for a file
    /// still recognize it, and carries [`DataFileError::Missing`] as its source; a
    /// changed or truncated data file is [`DataFileError::Unreadable`].
    /// Anything else, including every other file, is returned as it was.
    async fn read_failed(
        &self,
        location: &Path,
        needed_until: Option<u64>,
        error: ObjectStoreError,
    ) -> ObjectStoreError {
        let Some(kind) = DataFileKind::of(location.as_ref()) else {
            return error;
        };
        let object = relative_object(self.prefix.as_ref(), location.as_ref());
        match error {
            ObjectStoreError::NotFound { path, .. } => ObjectStoreError::NotFound {
                path,
                source: Box::new(DataFileError::Missing {
                    dataset: self.dataset.to_string(),
                    kind,
                    object,
                    location: self.table_path.to_string(),
                }),
            },
            ObjectStoreError::Precondition { .. } if kind == DataFileKind::Data => {
                Self::changed(object, &self.dataset, &self.table_path)
            }
            error => {
                // A read past the end of the object: it is shorter than the file
                // its commit recorded, so no retry can read it.
                let Some(needed) = needed_until else {
                    return error;
                };
                match self.inner.head(location).await {
                    Ok(meta) if meta.size < needed => self.truncated(location, meta.size, needed),
                    _ => error,
                }
            }
        }
    }

    /// The error for committed file `location`, of `size` bytes, read up to
    /// byte `needed`.
    fn truncated(&self, location: &Path, size: u64, needed: u64) -> ObjectStoreError {
        let kind = DataFileKind::of(location.as_ref()).unwrap_or(DataFileKind::Data);
        ObjectStoreError::Generic {
            store: STORE_NAME,
            source: Box::new(DataFileError::Unreadable {
                dataset: self.dataset.to_string(),
                kind,
                object: relative_object(self.prefix.as_ref(), location.as_ref()),
                location: self.table_path.to_string(),
                cause: format!(
                    "it has {size} bytes, fewer than the {needed} the read needs, so it was truncated"
                ),
            }),
        }
    }

    fn under(prefix: &str, location: &str) -> bool {
        prefix.is_empty()
            || location == prefix
            || location
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'))
    }

    fn check(&self, location: &Path) -> Result<(), ObjectStoreError> {
        if Self::under(self.prefix.as_ref(), location.as_ref()) {
            Ok(())
        } else {
            Err(outside(&self.authority, location.as_ref()))
        }
    }

    fn check_prefix(&self, prefix: Option<&Path>) -> Result<(), ObjectStoreError> {
        let prefix = prefix.map_or("", Path::as_ref);
        if Self::under(self.prefix.as_ref(), prefix) {
            Ok(())
        } else {
            Err(outside(&self.authority, prefix))
        }
    }
}

impl Display for DatasetScopedStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "DatasetStore({}/{})", self.authority, self.prefix)
    }
}

#[async_trait]
impl ObjectStore for DatasetScopedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult, ObjectStoreError> {
        self.check(location)?;
        let opts = self.put_options(location, opts)?;
        let _open = self.open_uploads.begin(location);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, ObjectStoreError> {
        self.check(location)?;
        if self.writes.is_read_only() || !self.writes.allows() {
            let PutMultipartOptions {
                tags,
                attributes,
                extensions,
            } = opts;
            let opts = self.put_options(
                location,
                PutOptions {
                    mode: PutMode::Create,
                    tags,
                    attributes,
                    extensions,
                },
            )?;
            return Ok(Box::new(CreateOnlyUpload {
                inner: Arc::clone(&self.inner),
                location: location.clone(),
                parts: Vec::new(),
                opts,
                open_uploads: Arc::clone(&self.open_uploads),
            }));
        }
        let open = self.open_uploads.begin(location);
        let counted = UploadInProcess::begin();
        let upload = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(GatedUpload::new(
            upload,
            self.writes.clone(),
            Arc::clone(&self.dataset),
            open,
            counted,
        )))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> Result<GetResult, ObjectStoreError> {
        self.check(location)?;
        let needed_until = match &options.range {
            Some(object_store::GetRange::Bounded(range)) => Some(range.end),
            Some(object_store::GetRange::Offset(start)) => Some(start.saturating_add(1)),
            _ => None,
        };
        let pinned = options.if_match.is_some()
            && DataFileKind::of(location.as_ref()) == Some(DataFileKind::Data);
        let mut result = match self.inner.get_opts(location, options).await {
            Ok(result) => result,
            Err(error) => return Err(self.read_failed(location, needed_until, error).await),
        };
        // A committed file shorter than the range read from it: some stores
        // answer such a read with what the object has.
        if let Some(needed) = needed_until.filter(|needed| result.range.end < *needed)
            && DataFileKind::of(location.as_ref()).is_some()
        {
            return Err(self.truncated(location, result.meta.size, needed));
        }
        // The warm tier can issue another conditional GET after yielding the first chunk.
        if pinned && let object_store::GetResultPayload::Stream(stream) = result.payload {
            let dataset = Arc::clone(&self.dataset);
            let table = Arc::clone(&self.table_path);
            let prefix = Arc::clone(&self.prefix);
            result.payload = object_store::GetResultPayload::Stream(
                stream
                    .map_err(move |error| match error {
                        ObjectStoreError::Precondition { path, .. } => {
                            let object = relative_object(&prefix, &path);
                            Self::changed(object, &dataset, &table)
                        }
                        other => other,
                    })
                    .boxed(),
            );
        }
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>, ObjectStoreError> {
        self.check(location)?;
        match self.inner.get_ranges(location, ranges).await {
            Ok(bytes)
                if DataFileKind::of(location.as_ref()).is_some()
                    && bytes
                        .iter()
                        .zip(ranges)
                        .any(|(got, range)| (got.len() as u64) < range.end - range.start) =>
            {
                let needed = ranges
                    .iter()
                    .map(|range| range.end)
                    .max()
                    .unwrap_or_default();
                let size = match self.inner.head(location).await {
                    Ok(meta) => meta.size,
                    Err(error) => {
                        return Err(self.read_failed(location, Some(needed), error).await);
                    }
                };
                Err(self.truncated(location, size, needed))
            }
            Ok(bytes) => Ok(bytes),
            Err(error) => {
                let needed_until = ranges.iter().map(|range| range.end).max();
                Err(self.read_failed(location, needed_until, error).await)
            }
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path, ObjectStoreError>>,
    ) -> BoxStream<'static, Result<Path, ObjectStoreError>> {
        let prefix = Arc::clone(&self.prefix);
        let authority = self.authority.clone();
        let inner = Arc::clone(&self.inner);
        let writes = self.writes.clone();
        let dataset = Arc::clone(&self.dataset);
        // Counted from before the stream can send anything until it is
        // dropped, so a size read meanwhile is not trusted.
        let removal = DataRemoval::begin(&self.removals);
        // Paths outside the dataset fail in place; each batch of the rest goes to
        // the inner store's own batched delete, unless another instance writes
        // the dataset by the time the batch is sent.
        locations
            .ready_chunks(DELETE_BATCH)
            .flat_map(move |batch| {
                let mut inside = Vec::with_capacity(batch.len());
                let mut failures = Vec::new();
                for item in batch {
                    match item {
                        Ok(path) if Self::under(prefix.as_ref(), path.as_ref()) => {
                            inside.push(path);
                        }
                        Ok(path) => failures.push(Err(outside(&authority, path.as_ref()))),
                        Err(error) => failures.push(Err(error)),
                    }
                }
                let deleted = if inside.is_empty() {
                    stream::empty().boxed()
                } else if !writes.allows() {
                    let refusals: Vec<Result<Path, ObjectStoreError>> = inside
                        .iter()
                        .map(|_| Err(replica_write(&writes, &dataset)))
                        .collect();
                    stream::iter(refusals).boxed()
                } else {
                    inner.delete_stream(stream::iter(inside.into_iter().map(Ok)).boxed())
                };
                stream::iter(failures).chain(deleted)
            })
            .map(Some)
            // Dropped at the end of the stream, or with it when its consumer
            // stops early.
            .chain(stream::once(async move {
                drop(removal);
                None
            }))
            .filter_map(futures::future::ready)
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        match self.check_prefix(prefix) {
            Ok(()) => self.inner.list(prefix),
            Err(error) => stream::once(async { Err(error) }).boxed(),
        }
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta, ObjectStoreError>> {
        match self.check_prefix(prefix) {
            Ok(()) => self.inner.list_with_offset(prefix, offset),
            Err(error) => stream::once(async { Err(error) }).boxed(),
        }
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> Result<ListResult, ObjectStoreError> {
        self.check_prefix(prefix)?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<(), ObjectStoreError> {
        self.check(from)?;
        self.check(to)?;
        self.check_writes()?;
        let _removal = DataRemoval::begin(&self.removals);
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> Result<(), ObjectStoreError> {
        self.check(from)?;
        self.check(to)?;
        self.check_writes()?;
        let _removal = DataRemoval::begin(&self.removals);
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    #[test]
    fn a_standby_creates_data_files_and_full_text_runs_only() {
        let hash = "ab".repeat(32);
        for (location, creatable) in [
            ("d/data/t/a.vortex".to_string(), true),
            (format!("d/data/t/_fts_index/fts-v1-k/{hash}.fts"), true),
            (format!("d/data/t/_fts_index/other/{hash}.fts"), false),
            (format!("d/data/t/{hash}.fts"), false),
            ("d/data/t/_fts_index/fts-v1-k/a.arrow".to_string(), false),
            ("d/data/t/deletions/a.arrow".to_string(), false),
        ] {
            assert_eq!(
                creatable_without_writing(&Path::from(location.as_str())),
                creatable,
                "{location}"
            );
        }
    }

    fn storage(table_path: &str, store: &Arc<dyn ObjectStore>) -> DatasetStorage {
        DatasetStorage::new(
            "orders",
            table_path,
            "0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000",
            Arc::clone(store),
            crate::catalog::DataWriteGate::open(),
        )
        .expect("storage")
    }

    #[test]
    fn only_a_remote_dataset_in_the_location_uploads_small_files_in_one_put() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let placed = "cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data";
        let cases = [
            (format!("s3://bucket/state/{placed}"), true),
            (format!("file:///var/spice/{placed}"), false),
            (
                "s3://bucket--use1-az4--x-s3/express/data".to_string(),
                false,
            ),
            ("s3://bucket/elsewhere/data".to_string(), false),
        ];
        for (path, one_put) in cases {
            assert_eq!(
                storage(&path, &store).uploads_small_files_in_one_put(),
                one_put,
                "{path}"
            );
        }
    }

    #[test]
    fn the_missing_and_unreadable_texts_name_the_file_the_location_and_the_fix() {
        let location = "s3://bucket/state/cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data";
        assert_eq!(
            missing_file_message("orders", DataFileKind::Data, "t/s/a.vortex", location),
            "Failed to query dataset 'orders' (cayenne): data file 't/s/a.vortex' is missing from 's3://bucket/state/cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data', so the query fails rather than return partial results. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            unreadable_file_message(
                "orders",
                DataFileKind::Data,
                "t/s/a.vortex",
                location,
                "it has 10 bytes, fewer than the 20 the read needs, so it was truncated"
            ),
            "Failed to query dataset 'orders' (cayenne): data file 't/s/a.vortex' in 's3://bucket/state/cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data' is unreadable (it has 10 bytes, fewer than the 20 the read needs, so it was truncated), so the query fails rather than return partial results. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            unreadable_file_message(
                "orders",
                DataFileKind::Data,
                "t/s/a.vortex",
                location,
                FILE_CHANGED
            ),
            "Failed to query dataset 'orders' (cayenne): data file 't/s/a.vortex' in 's3://bucket/state/cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data' is unreadable (it changed after Spice wrote it), so the query fails rather than return partial results. Reload with `acceleration.mode: file_create`. A reload loses rows held only in the acceleration. If you restored in place and verified the files, use `cayenne_integrity_checksums: false` to skip this check. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            missing_file_message(
                "orders",
                DataFileKind::Deletion,
                "t/s/deletions/delete_1.arrow",
                location
            ),
            "Failed to query dataset 'orders' (cayenne): deletion file 't/s/deletions/delete_1.arrow' is missing from 's3://bucket/state/cayenne/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data', so the query fails rather than return rows the dataset deleted. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn the_replica_read_texts_name_the_dataset_the_location_and_what_to_do() {
        assert_eq!(
            QueryReadError::LocationUnreachable {
                dataset: "orders".to_string(),
                location: "s3://bucket/state".to_string(),
                cause: "no answer within 10 seconds".to_string(),
            }
            .to_string(),
            "Failed to query dataset 'orders' (cayenne): the shared state location 's3://bucket/state' did not respond, so the query fails rather than return results that may miss acknowledged writes. Retry once the location responds. Cause: no answer within 10 seconds"
        );
        assert_eq!(
            QueryReadError::StateKeptChanging {
                dataset: "orders".to_string(),
                limit: std::time::Duration::from_secs(10),
            }
            .to_string(),
            "Failed to query dataset 'orders' (cayenne): writes or maintenance kept changing the table while the query read its latest state, for 10 seconds, so the query fails rather than return results that may miss acknowledged writes. Rerun the query."
        );
        assert_eq!(
            QueryReadError::OutlivedFiles {
                dataset: "orders".to_string(),
                retention: std::time::Duration::from_hours(1),
            }
            .to_string(),
            "Failed to query dataset 'orders' (cayenne): the query ran longer than 1 hour, the time files are kept after compaction, so it stopped rather than return partial results. Rerun the query."
        );
    }

    #[test]
    fn only_committed_files_are_named_in_a_read_error() {
        assert_eq!(DataFileKind::of("p/t/s/a.vortex"), Some(DataFileKind::Data));
        assert_eq!(
            DataFileKind::of("p/t/s/deletions/delete_1.arrow"),
            Some(DataFileKind::Deletion)
        );
        assert_eq!(DataFileKind::of("p/t/_staging_s/a.vortex"), None);
        assert_eq!(DataFileKind::of("p/t/_staging_s/_wal.json"), None);
        assert_eq!(DataFileKind::of("p/t/s/other.arrow"), None);
    }

    #[tokio::test]
    async fn a_file_changed_between_warm_tier_chunks_keeps_the_recovery_message() {
        let dir = tempfile::tempdir().expect("cache directory");
        let cache = object_store_cache::NodeCache::open(object_store_cache::NodeCacheConfig {
            volume: Arc::new(object_store_cache::Space {
                total: 1 << 40,
                available: 1 << 40,
            }),
            ..object_store_cache::NodeCacheConfig::new(dir.path(), 64 << 20)
        })
        .await
        .expect("open the cache");
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let cached = cache.wrap("s3://bucket/", Arc::clone(&inner), Arc::new(|_| true));
        let storage = storage("s3://bucket/p/a", &cached);
        let file = Path::from("p/a/t/s/x.vortex");
        let size = 9 << 20;
        let tag = inner
            .put(&file, vec![1; size].into())
            .await
            .expect("write")
            .e_tag
            .expect("ETag");
        // The first chunk has landed. The stream requests the rest when polled.
        let result = storage
            .store()
            .get_opts(&file, GetOptions::new().with_if_match(Some(tag)))
            .await
            .expect("first chunk");
        inner
            .put(&file, vec![2; size].into())
            .await
            .expect("replace");
        let error = result.bytes().await.expect_err("second chunk must fail");
        let ObjectStoreError::Generic { source, .. } = error else {
            panic!("expected an unreadable data file, got {error}");
        };
        assert_eq!(
            source.to_string(),
            unreadable_file_message(
                "orders",
                DataFileKind::Data,
                "t/s/x.vortex",
                "s3://bucket/p/a",
                FILE_CHANGED,
            )
        );
    }

    #[tokio::test]
    async fn a_missing_committed_file_keeps_not_found_and_names_itself() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let storage = storage("s3://bucket/p/a", &inner);
        let error = storage
            .store()
            .get(&Path::from("p/a/t/s/x.vortex"))
            .await
            .expect_err("missing");
        let ObjectStoreError::NotFound { source, .. } = &error else {
            panic!("a missing data file is still NotFound: {error}");
        };
        assert_eq!(
            source.to_string(),
            missing_file_message(
                "orders",
                DataFileKind::Data,
                "t/s/x.vortex",
                "s3://bucket/p/a"
            )
        );
        let staged = storage
            .store()
            .get(&Path::from("p/a/t/_staging_s/_wal.json"))
            .await
            .expect_err("missing");
        assert!(
            !staged.to_string().contains("Failed to query dataset"),
            "a staging file keeps the store's own error: {staged}"
        );
    }

    #[rstest::rstest]
    #[case::ordinary(false)]
    #[case::read_replica(true)]
    #[tokio::test]
    async fn a_vortex_scan_reports_the_missing_file_message(#[case] read_replica: bool) {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_plan::collect;
        use datafusion_datasource::file_groups::FileGroup;
        use vortex::VortexSessionDefault;

        let writes = if read_replica {
            crate::catalog::DataWriteGate::closed().with_read_only(true)
        } else {
            crate::catalog::DataWriteGate::open()
        };
        let storage = DatasetStorage::new(
            "append_rows",
            "s3://shared/copy",
            "0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000",
            Arc::new(InMemory::new()),
            writes,
        )
        .expect("dataset storage");
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.runtime_env()
            .register_object_store(storage.url(), Arc::clone(storage.store()));
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("OrderId", arrow::datatypes::DataType::Int64, false),
        ]));
        let source = Arc::new(vortex_datafusion::VortexSource::new(
            schema.into(),
            vortex::session::VortexSession::default(),
        ));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse(storage.url().as_str()).expect("store URL"),
            source,
        )
        .with_file_group(FileGroup::new(vec![PartitionedFile::new(
            "copy/t/s/missing.vortex".to_string(),
            100,
        )]))
        .build();
        let error = collect(DataSourceExec::from_data_source(config), ctx.task_ctx())
            .await
            .expect_err("the file named by the scan is missing");

        assert_eq!(
            error.strip_backtrace(),
            "Execution error: Failed to open Vortex file Object at location copy/t/s/missing.vortex not found: Failed to query dataset 'append_rows' (cayenne): data file 't/s/missing.vortex' is missing from 's3://shared/copy', so the query fails rather than return partial results. To reload the dataset from its source, start it once with `acceleration.mode: file_create`. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        );
    }

    #[tokio::test]
    async fn a_path_inside_the_dataset_reaches_the_store() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let storage = storage("s3://bucket/base/orders", &inner);
        storage
            .store()
            .put(
                &Path::from("base/orders/t/1.vortex"),
                PutPayload::from_static(b"a"),
            )
            .await
            .expect("put under the dataset");
        let keys: Vec<String> = inner
            .list(None)
            .map(|meta| meta.expect("list").location.to_string())
            .collect()
            .await;
        assert_eq!(keys, vec!["base/orders/t/1.vortex".to_string()]);
        assert_eq!(
            storage.data_root(),
            "cayenne://0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000/base/orders"
        );
        assert_eq!(
            storage.url().as_str(),
            "cayenne://0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000/"
        );
        assert!(!storage.is_local());
    }

    /// A data path whose keys need escaping in a URL (a space, a literal `%20`,
    /// a `%`) gets a run-time root that encodes each key part once, so a data URL
    /// built on it names the dataset's own keys and its store accepts them.
    #[tokio::test]
    async fn the_data_root_names_the_keys_of_the_data_path() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (table_path, key, data_root) in [
            (
                "s3://bucket/state%20dir/orders",
                "state dir/orders",
                "cayenne://0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000/state%20dir/orders",
            ),
            (
                "s3://bucket/state%2520dir/orders",
                "state%20dir/orders",
                "cayenne://0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000/state%2520dir/orders",
            ),
            (
                "s3://bucket/100%25/orders",
                "100%/orders",
                "cayenne://0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000/100%25/orders",
            ),
        ] {
            let storage = storage(table_path, &inner);
            assert_eq!(storage.data_root(), data_root, "{table_path}");
            let file = storage
                .resolve(&format!("{}/t/1.vortex", storage.data_root()))
                .expect("a file of the dataset")
                .expect("a URL");
            assert_eq!(file.as_ref(), format!("{key}/t/1.vortex"), "{table_path}");
            storage
                .store()
                .put(&file, PutPayload::from_static(b"a"))
                .await
                .expect("put under the dataset");
        }
        let mut keys: Vec<String> = inner
            .list(None)
            .map(|meta| meta.expect("list").location.as_ref().to_string())
            .collect()
            .await;
        keys.sort();
        assert_eq!(
            keys,
            [
                "100%/orders/t/1.vortex",
                "state dir/orders/t/1.vortex",
                "state%20dir/orders/t/1.vortex",
            ]
        );
    }

    #[tokio::test]
    async fn a_path_sharing_only_a_string_prefix_is_outside() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let storage = storage("s3://bucket/base/orders", &inner);
        let error = storage
            .store()
            .get(&Path::from("base/orders_2/t/1.vortex"))
            .await
            .expect_err("a sibling dataset's path is refused");
        assert_eq!(
            error.to_string(),
            "Generic cayenne error: No Cayenne dataset's storage contains 's3://bucket/base/orders_2/t/1.vortex', so it was not accessed. A dataset reads and writes only under its own data path."
        );
        let listed: Vec<_> = storage.store().list(None).collect().await;
        assert!(
            matches!(listed.as_slice(), [Err(_)]),
            "listing the whole store is refused: {listed:?}"
        );
    }

    /// An upload that started while this instance wrote the dataset sends no
    /// further part and never completes once another instance writes it, so
    /// the object never becomes visible.
    #[tokio::test]
    async fn an_upload_stops_when_the_instance_stops_writing() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let gate = crate::catalog::DataWriteGate::open();
        let storage = DatasetStorage::new(
            "orders",
            "s3://bucket/p/a",
            "0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000",
            Arc::clone(&inner),
            gate.for_table(),
        )
        .expect("storage");
        let path = Path::from("p/a/file.vortex");
        let mut upload = storage
            .store()
            .put_multipart(&path)
            .await
            .expect("an upload starts while this instance writes");
        upload
            .put_part(PutPayload::from_static(b"first"))
            .await
            .expect("a part goes while this instance writes");

        let (writer, follows) = tokio::sync::watch::channel(Some(Arc::<str>::from("spice-a")));
        gate.name_writers(follows, Arc::from("spice-a"));
        gate.set(false);
        writer.send_replace(Some(Arc::from("spice-b")));
        let refusal = runtime_status::write_stopped_off_writer_message("orders", Some("spice-b"));
        let part = upload
            .put_part(PutPayload::from_static(b"second"))
            .await
            .expect_err("no part goes once another instance writes");
        assert!(part.to_string().contains(&refusal), "{part}");
        let complete = upload
            .complete()
            .await
            .expect_err("the upload does not complete");
        assert!(complete.to_string().contains(&refusal), "{complete}");
        assert!(
            matches!(
                inner.head(&path).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "the object never becomes visible"
        );
    }

    /// Once another instance writes the dataset, this instance creates new
    /// data files only, by a single PUT (how a small file goes to a remote
    /// store) or a multipart upload, and never replaces, deletes or writes
    /// anything else: an existing data file keeps its bytes, and a deletion
    /// vector, a staging file or a conditional update is never stored. Run on
    /// the in-memory store and on a local directory.
    async fn assert_only_new_data_files_are_created(inner: Arc<dyn ObjectStore>, table_path: &str) {
        let gate = crate::catalog::DataWriteGate::open();
        let storage = DatasetStorage::new(
            "orders",
            table_path,
            "0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000",
            Arc::clone(&inner),
            gate.for_table(),
        )
        .expect("storage");
        let key = |name: &str| crate::object_child(storage.prefix(), name);
        let store = storage.store();
        let written = key("written.vortex");
        store
            .put(&written, PutPayload::from_static(b"first"))
            .await
            .expect("a put goes while this instance writes");
        let bytes_of = |path: Path| {
            let inner = Arc::clone(&inner);
            async move {
                inner
                    .get(&path)
                    .await
                    .expect("the object")
                    .bytes()
                    .await
                    .expect("its bytes")
            }
        };

        gate.set(false);
        // No lease names the writer: each refusal names none.
        let refusal = runtime_status::write_stopped_off_writer_message("orders", None);
        let created = key("created.vortex");
        store
            .put(&created, PutPayload::from_static(b"second"))
            .await
            .expect("a new data file is created by a put");
        assert_eq!(bytes_of(created).await.as_ref(), b"second");

        let uploaded = key("uploaded.vortex");
        let mut upload = store
            .put_multipart(&uploaded)
            .await
            .expect("a new data file's upload starts");
        upload
            .put_part(PutPayload::from_static(b"part one,"))
            .await
            .expect("a part goes");
        upload
            .put_part(PutPayload::from_static(b" part two"))
            .await
            .expect("a second part goes");
        upload
            .complete()
            .await
            .expect("the new data file is created");
        assert_eq!(bytes_of(uploaded).await.as_ref(), b"part one, part two");

        let overwrite = store
            .put(&written, PutPayload::from_static(b"replaced"))
            .await
            .expect_err("an existing data file is not replaced by a put");
        assert!(
            matches!(overwrite, ObjectStoreError::AlreadyExists { .. }),
            "{overwrite}"
        );
        let mut upload = store
            .put_multipart(&written)
            .await
            .expect("an upload starts");
        upload
            .put_part(PutPayload::from_static(b"replaced"))
            .await
            .expect("a part goes");
        let overwrite = upload
            .complete()
            .await
            .expect_err("an existing data file is not replaced by an upload");
        assert!(
            matches!(overwrite, ObjectStoreError::AlreadyExists { .. }),
            "{overwrite}"
        );
        let update = store
            .put_opts(
                &written,
                PutPayload::from_static(b"replaced"),
                PutOptions {
                    mode: PutMode::Update(object_store::UpdateVersion {
                        e_tag: None,
                        version: None,
                    }),
                    ..PutOptions::default()
                },
            )
            .await
            .expect_err("no conditional update goes");
        assert!(update.to_string().contains(&refusal), "{update}");
        let delete = store.delete(&written).await.expect_err("no delete goes");
        assert!(delete.to_string().contains(&refusal), "{delete}");
        assert_eq!(
            bytes_of(written).await.as_ref(),
            b"first",
            "the file keeps its bytes"
        );

        for name in [
            "deletions/1.arrow",
            "_staging/0193/file.vortex",
            "other.json",
        ] {
            let path = key(name);
            let refused = store
                .put(&path, PutPayload::from_static(b"x"))
                .await
                .expect_err("only a data file is created");
            assert!(refused.to_string().contains(&refusal), "{name}: {refused}");
            let refused = store
                .put_multipart(&path)
                .await
                .expect_err("only a data file's upload starts");
            assert!(refused.to_string().contains(&refusal), "{name}: {refused}");
            assert!(
                matches!(
                    inner.head(&path).await,
                    Err(object_store::Error::NotFound { .. })
                ),
                "{name} never exists"
            );
        }
    }

    #[tokio::test]
    async fn a_replica_creates_only_new_data_files_in_memory() {
        assert_only_new_data_files_are_created(Arc::new(InMemory::new()), "s3://bucket/p/a").await;
    }

    #[tokio::test]
    async fn a_replica_creates_only_new_data_files_in_a_local_directory() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let url = url::Url::from_directory_path(directory.path()).expect("a directory URL");
        assert_only_new_data_files_are_created(
            Arc::new(object_store::local::LocalFileSystem::new()),
            url.as_str(),
        )
        .await;
    }

    #[tokio::test]
    async fn deletes_outside_the_dataset_fail_in_place() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for key in ["p/a/1", "p/b/1"] {
            inner
                .put(&Path::from(key), PutPayload::from_static(b"x"))
                .await
                .expect("seed");
        }
        let storage = storage("s3://bucket/p/a", &inner);
        let results: Vec<_> = storage
            .store()
            .delete_stream(stream::iter(["p/a/1", "p/b/1"].map(|k| Ok(Path::from(k)))).boxed())
            .collect()
            .await;
        let deleted: Vec<String> = results
            .iter()
            .filter_map(|r| r.as_ref().ok().map(ToString::to_string))
            .collect();
        assert_eq!(deleted, vec!["p/a/1".to_string()], "{results:?}");
        assert_eq!(
            results.iter().filter(|r| r.is_err()).count(),
            1,
            "{results:?}"
        );
        assert!(
            inner.head(&Path::from("p/a/1")).await.is_err(),
            "deleted inside"
        );
        assert!(
            inner.head(&Path::from("p/b/1")).await.is_ok(),
            "kept outside"
        );
    }

    #[tokio::test]
    async fn copy_out_of_the_dataset_is_refused() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        inner
            .put(&Path::from("p/a/1"), PutPayload::from_static(b"x"))
            .await
            .expect("seed");
        let storage = storage("s3://bucket/p/a", &inner);
        storage
            .store()
            .copy(&Path::from("p/a/1"), &Path::from("p/b/1"))
            .await
            .expect_err("a copy out of the dataset is refused");
        assert!(
            inner.head(&Path::from("p/b/1")).await.is_err(),
            "nothing copied"
        );
    }

    #[test]
    fn resolve_accepts_the_recorded_and_the_run_time_url_and_nothing_else() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let storage = storage("s3://bucket/p/a", &inner);
        assert_eq!(
            storage
                .resolve("s3://bucket/p/a/s/deletions/d.arrow")
                .expect("recorded"),
            Some(Path::from("p/a/s/deletions/d.arrow"))
        );
        assert_eq!(
            storage
                .resolve("cayenne://0193aaaa-bbbb-7ccc-8ddd-eeeeffff0000/p/a/s/x.vortex")
                .expect("run time"),
            Some(Path::from("p/a/s/x.vortex"))
        );
        assert_eq!(storage.resolve("/tmp/local/x").expect("plain path"), None);
        assert!(
            storage.resolve("s3://other/p/a/x").is_err(),
            "another bucket"
        );
    }

    #[test]
    fn a_file_url_is_local_and_keeps_its_directory() {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let storage = storage("file:///var/data/orders/", &inner);
        assert_eq!(
            storage.local_root(),
            Some(std::path::Path::new("/var/data/orders/"))
        );
        assert_eq!(storage.prefix().as_ref(), "var/data/orders");
    }
}
