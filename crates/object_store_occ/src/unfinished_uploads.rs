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

//! Multipart uploads that were begun and never completed or aborted.
//!
//! A process that stops while an upload is open (a crash, `SIGKILL`, or a
//! shutdown that exits before the abort of a dropped upload ends) leaves the
//! parts it sent. They never become an object, so no listing shows them and
//! nothing that reclaims objects by listing can find them, but they take
//! storage until the upload is aborted. [`UnfinishedUploads`] lists and aborts
//! them through the same store and credentials as the uploads themselves:
//!
//! - [`S3UnfinishedUploads`]: `ListMultipartUploads` and
//!   `AbortMultipartUpload`, signed with an [`AmazonS3`] store's own credential
//!   provider and sent to the bucket URL that store addresses.
//! - [`LocalUnfinishedUploads`]: the staging files a local directory's
//!   multipart uploads write (`<name>#<n>`, `n` from 1), which its listings
//!   hide. `<name>#0` is the conditional-write lock of `<name>` and is never
//!   reported.
//!
//! Aborting an upload only ever makes it fail to complete. It never removes an
//! object: on S3 an upload that completed first is gone from the listing and
//! its abort answers `NoSuchUpload`, and a local upload that completed has
//! renamed its staging file into place. Callers decide which uploads are
//! abandoned; an upload a live writer will still complete must not be aborted,
//! since its completion would then fail.

use std::fmt::Debug;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::aws::{AmazonS3, AwsAuthorizer};
use object_store::client::{HttpClient, HttpRequest, HttpRequestBody};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::signer::Signer;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use snafu::{ResultExt, Snafu};

/// One multipart upload that was begun and is neither completed nor aborted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnfinishedUpload {
    /// The key the upload would create.
    pub location: Path,
    /// The store's identifier of the upload: the S3 upload ID, or the number
    /// of a local staging file.
    pub upload_id: String,
    /// When the store dates the upload: S3's `Initiated`, or the local staging
    /// file's last modification, which is at least as late as its start.
    pub initiated: DateTime<Utc>,
}

/// Lists and aborts a store's unfinished multipart uploads.
#[async_trait]
pub trait UnfinishedUploads: Send + Sync + Debug {
    /// Every unfinished upload whose key is under the directory `prefix`
    /// (`a/b` holds `a/b/c`, not `a/bc`), as the store lists them: S3 one
    /// page of a listing at a time, and a local directory one directory at a
    /// time. The stream holds at most one page or one directory's uploads (and,
    /// locally, the paths of the directories still to read), and asks the
    /// store for the next only when those are taken, so a caller that acts on
    /// each upload as it comes needs memory for a page, not for every upload
    /// under `prefix`.
    ///
    /// A listing that cannot continue ends the stream with an error, after the
    /// uploads it listed before it; it never ends early without one.
    fn list(&self, prefix: &Path) -> BoxStream<'static, object_store::Result<UnfinishedUpload>>;

    /// Aborts `upload`, so its parts are released and it can never complete.
    /// An upload that completed or was aborted since it was listed is not an
    /// error.
    ///
    /// An abort can only make an upload fail; it never removes an object. It
    /// names the upload by key and the store's identifier, and a local
    /// directory's identifier, the staging file's number, is reused once that
    /// file is gone. So an abort of a key that a new upload began at after the
    /// listing can fail that new upload. A caller whose keys are never reused,
    /// as Cayenne's data files are not, has no such upload.
    ///
    /// # Errors
    ///
    /// Returns an error when the store refuses the abort.
    async fn abort(&self, upload: &UnfinishedUpload) -> object_store::Result<()>;
}

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(display("could not derive the bucket URL from the store's signed URL '{url}'"))]
    BucketUrl { url: String },
    #[snafu(display("invalid request URL '{url}': {source}"))]
    RequestUrl { url: String, source: http::Error },
    #[snafu(display("{operation} failed: {source}"))]
    Request {
        operation: &'static str,
        source: object_store::client::HttpError,
    },
    #[snafu(display("{operation} answered HTTP {status}: {body}"))]
    Status {
        operation: &'static str,
        status: u16,
        body: String,
    },
    #[snafu(display("could not parse the {operation} response: {source}"))]
    Parse {
        operation: &'static str,
        source: quick_xml::DeError,
    },
    #[snafu(display("upload '{key}' has an invalid initiated time '{initiated}': {source}"))]
    Initiated {
        key: String,
        initiated: String,
        source: chrono::ParseError,
    },
    #[snafu(display(
        "the listing of unfinished uploads was truncated without a new marker to continue it"
    ))]
    Truncated,
    #[snafu(display("the local store has no directory for the listed prefix"))]
    LocalRoot,
    #[snafu(display("'{upload_id}' is not a local staging file number"))]
    LocalUploadId { upload_id: String },
    #[snafu(display("could not {action} '{}': {source}", path.display()))]
    Io {
        action: &'static str,
        path: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("the local listing task stopped: {source}"))]
    Join { source: tokio::task::JoinError },
}

fn generic(store: &'static str, error: Error) -> object_store::Error {
    object_store::Error::Generic {
        store,
        source: Box::new(error),
    }
}

const S3: &str = "S3";
const LOCAL: &str = "LocalFileSystem";

/// The characters `AwsAuthorizer` leaves unencoded in a query (RFC 3986's
/// unreserved set): the canonical request it signs re-encodes every value with
/// this set, so a value sent the same way is signed as sent.
const QUERY: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
/// As [`QUERY`], keeping `/`: how `object_store` encodes a key in a URL path.
const KEY: &AsciiSet = &QUERY.remove(b'/');

/// The placeholder key whose signed URL gives the bucket URL.
const PROBE_KEY: &str = "unfinished-upload-probe";

/// An S3-compatible bucket's unfinished uploads, through an [`AmazonS3`]
/// store's credentials and bucket URL.
#[derive(Clone)]
pub struct S3UnfinishedUploads {
    store: Arc<AmazonS3>,
    client: HttpClient,
    region: Arc<str>,
    bucket_url: Arc<tokio::sync::OnceCell<String>>,
    /// The most uploads one listing request asks for (`max-uploads`); `None`
    /// leaves S3's own, and largest, page of 1,000.
    page_size: Option<std::num::NonZeroU16>,
}

impl Debug for S3UnfinishedUploads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3UnfinishedUploads")
            .field("store", &self.store.to_string())
            .field("region", &self.region)
            .finish_non_exhaustive()
    }
}

/// `ListMultipartUploadsResult`, the fields read.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListResult {
    #[serde(default)]
    is_truncated: bool,
    #[serde(default)]
    next_key_marker: Option<String>,
    #[serde(default)]
    next_upload_id_marker: Option<String>,
    #[serde(default, rename = "Upload")]
    uploads: Vec<ListedUpload>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListedUpload {
    key: String,
    upload_id: String,
    initiated: String,
}

/// An S3 error response, the field read.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ErrorResponse {
    #[serde(default)]
    code: String,
}

impl S3UnfinishedUploads {
    /// The unfinished uploads of `store`'s bucket. `client` sends the requests
    /// (built from the store's own client options) and `region` is the region
    /// the store signs for.
    #[must_use]
    pub fn new(store: Arc<AmazonS3>, client: HttpClient, region: impl Into<Arc<str>>) -> Self {
        Self {
            store,
            client,
            region: region.into(),
            bucket_url: Arc::new(tokio::sync::OnceCell::new()),
            page_size: None,
        }
    }

    /// Lists at most `uploads` uploads per request (`max-uploads`), instead of
    /// S3's 1,000: a listing of more uploads continues over several pages.
    #[must_use]
    pub fn with_page_size(mut self, uploads: std::num::NonZeroU16) -> Self {
        self.page_size = Some(uploads);
        self
    }

    /// The bucket URL the store addresses its objects under, without a trailing
    /// `/`: its signed URL for a placeholder key, without the query and the
    /// key. That keeps every rule the store applies (a custom endpoint,
    /// path-style or virtual-hosted addressing) without restating them.
    async fn bucket_url(&self) -> object_store::Result<&str> {
        self.bucket_url
            .get_or_try_init(|| async {
                let mut url = self
                    .store
                    .signed_url(
                        http::Method::GET,
                        &Path::from(PROBE_KEY),
                        std::time::Duration::from_secs(60),
                    )
                    .await?;
                url.set_query(None);
                url.set_fragment(None);
                let full = url.to_string();
                full.strip_suffix(PROBE_KEY)
                    .and_then(|base| base.strip_suffix('/'))
                    .map(str::to_string)
                    .ok_or_else(|| generic(S3, Error::BucketUrl { url: full.clone() }))
            })
            .await
            .map(String::as_str)
    }

    /// Sends a signed, bodiless request and returns its status and body.
    async fn send(
        &self,
        operation: &'static str,
        method: http::Method,
        url: &str,
    ) -> object_store::Result<(http::StatusCode, bytes::Bytes)> {
        let credential = self.store.credentials().get_credential().await?;
        let mut request: HttpRequest = http::Request::builder()
            .method(method)
            .uri(url)
            .body(HttpRequestBody::empty())
            .context(RequestUrlSnafu { url })
            .map_err(|error| generic(S3, error))?;
        AwsAuthorizer::new(&credential, "s3", &self.region).authorize(&mut request, None);
        let response = self
            .client
            .execute(request)
            .await
            .context(RequestSnafu { operation })
            .map_err(|error| generic(S3, error))?;
        let status = response.status();
        let body = response
            .into_body()
            .bytes()
            .await
            .context(RequestSnafu { operation })
            .map_err(|error| generic(S3, error))?;
        Ok((status, body))
    }
}

fn status_error(
    operation: &'static str,
    status: http::StatusCode,
    body: &[u8],
) -> object_store::Error {
    generic(
        S3,
        Error::Status {
            operation,
            status: status.as_u16(),
            body: String::from_utf8_lossy(body).chars().take(512).collect(),
        },
    )
}

/// Where an S3 listing of unfinished uploads stands.
enum S3Listing {
    /// No page is listed yet.
    Start,
    /// The last page was truncated at these markers: its last key, and its
    /// last upload ID, which a directory bucket leaves empty.
    After(String, String),
    /// The last page was the last.
    Done,
}

impl S3UnfinishedUploads {
    /// The page of `prefix`'s unfinished uploads after `listing`, and where the
    /// listing stands after it.
    async fn list_page(
        &self,
        prefix: &str,
        listing: &S3Listing,
    ) -> object_store::Result<(Vec<UnfinishedUpload>, S3Listing)> {
        const OPERATION: &str = "ListMultipartUploads";
        let bucket_url = self.bucket_url().await?;
        let page_size = self
            .page_size
            .map(|uploads| format!("&max-uploads={uploads}"))
            .unwrap_or_default();
        let (markers, last) = match listing {
            S3Listing::Start => (String::new(), None),
            // A directory bucket continues by key alone.
            S3Listing::After(key, upload_id) if upload_id.is_empty() => (
                format!("&key-marker={}", utf8_percent_encode(key, QUERY)),
                Some((key, upload_id)),
            ),
            S3Listing::After(key, upload_id) => (
                format!(
                    "&key-marker={}&upload-id-marker={}",
                    utf8_percent_encode(key, QUERY),
                    utf8_percent_encode(upload_id, QUERY)
                ),
                Some((key, upload_id)),
            ),
            S3Listing::Done => return Ok((Vec::new(), S3Listing::Done)),
        };
        let url = format!(
            "{bucket_url}/?uploads&prefix={}{page_size}{markers}",
            utf8_percent_encode(prefix, QUERY)
        );
        let (status, body) = self.send(OPERATION, http::Method::GET, &url).await?;
        if !status.is_success() {
            return Err(status_error(OPERATION, status, &body));
        }
        let page: ListResult = quick_xml::de::from_reader(body.as_ref())
            .context(ParseSnafu {
                operation: OPERATION,
            })
            .map_err(|error| generic(S3, error))?;
        let mut uploads = Vec::with_capacity(page.uploads.len());
        for upload in page.uploads {
            // A key `object_store` could not have written is not one of ours.
            let Ok(location) = Path::parse(&upload.key) else {
                continue;
            };
            let initiated = parse_initiated(&upload.initiated)
                .context(InitiatedSnafu {
                    key: upload.key.clone(),
                    initiated: upload.initiated.clone(),
                })
                .map_err(|error| generic(S3, error))?;
            uploads.push(UnfinishedUpload {
                location,
                upload_id: upload.upload_id,
                initiated,
            });
        }
        if !page.is_truncated {
            return Ok((uploads, S3Listing::Done));
        }
        // A directory bucket continues by key alone, with no upload ID
        // marker. A truncated page with no key marker, or one that repeats
        // the last markers, would leave the rest unlisted, or loop forever.
        let (key, upload_id) = match page.next_key_marker {
            Some(key) if !key.is_empty() => (key, page.next_upload_id_marker.unwrap_or_default()),
            _ => return Err(generic(S3, Error::Truncated)),
        };
        if last == Some((&key, &upload_id)) {
            return Err(generic(S3, Error::Truncated));
        }
        Ok((uploads, S3Listing::After(key, upload_id)))
    }
}

#[async_trait]
impl UnfinishedUploads for S3UnfinishedUploads {
    fn list(&self, prefix: &Path) -> BoxStream<'static, object_store::Result<UnfinishedUpload>> {
        let this = self.clone();
        let prefix = if prefix.as_ref().is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        };
        stream::try_unfold(S3Listing::Start, move |listing| {
            let this = this.clone();
            let prefix = prefix.clone();
            async move {
                if matches!(listing, S3Listing::Done) {
                    return Ok::<_, object_store::Error>(None);
                }
                let (page, next) = this.list_page(&prefix, &listing).await?;
                Ok(Some((stream::iter(page.into_iter().map(Ok)), next)))
            }
        })
        .try_flatten()
        .boxed()
    }

    async fn abort(&self, upload: &UnfinishedUpload) -> object_store::Result<()> {
        const OPERATION: &str = "AbortMultipartUpload";
        let bucket_url = self.bucket_url().await?;
        let url = format!(
            "{bucket_url}/{}?uploadId={}",
            utf8_percent_encode(upload.location.as_ref(), KEY),
            utf8_percent_encode(&upload.upload_id, QUERY)
        );
        let (status, body) = self.send(OPERATION, http::Method::DELETE, &url).await?;
        if status.is_success() {
            return Ok(());
        }
        // Completed or aborted since it was listed: nothing is left to abort.
        if status == http::StatusCode::NOT_FOUND
            && quick_xml::de::from_reader::<_, ErrorResponse>(body.as_ref())
                .is_ok_and(|error| error.code == "NoSuchUpload")
        {
            return Ok(());
        }
        Err(status_error(OPERATION, status, &body))
    }
}

/// A local directory's unfinished uploads: the staging files its multipart
/// uploads write beside their destinations.
#[derive(Clone, Debug)]
pub struct LocalUnfinishedUploads {
    store: Arc<LocalFileSystem>,
}

impl LocalUnfinishedUploads {
    pub(crate) fn new(store: Arc<LocalFileSystem>) -> Self {
        Self { store }
    }
}

/// The destination name and staging number of a local staging file name:
/// `<name>#<n>` with `n` all digits and not `0`, which is `<name>`'s lock. A
/// name whose first `#` is followed by anything else is an object, listed like
/// any other. Internal names (starting with `.`) are not uploads.
fn staging_name(file: &str) -> Option<(&str, &str)> {
    let (name, number) = file.split_once('#')?;
    (!name.is_empty()
        && !name.starts_with('.')
        && !number.is_empty()
        && number != "0"
        && number.bytes().all(|byte| byte.is_ascii_digit()))
    .then_some((name, number))
}

fn io_error(
    action: &'static str,
    path: &std::path::Path,
) -> impl FnOnce(std::io::Error) -> object_store::Error {
    let path = path.to_path_buf();
    move |source| {
        generic(
            LOCAL,
            Error::Io {
                action,
                path,
                source,
            },
        )
    }
}

/// An upload's `Initiated` time: RFC 3339, as S3 sends it, or without an
/// offset, as some S3-compatible stores send it, read as UTC.
fn parse_initiated(initiated: &str) -> Result<DateTime<Utc>, chrono::ParseError> {
    DateTime::parse_from_rfc3339(initiated)
        .map(|at| at.with_timezone(&Utc))
        .or_else(|error| {
            chrono::NaiveDateTime::parse_from_str(initiated, "%Y-%m-%dT%H:%M:%S%.f")
                .map(|at| at.and_utc())
                .map_err(|_| error)
        })
}

/// A directory still to read in a local listing, with its key as raw text.
/// A name on disk is the key's part as is: the store maps a key to a file
/// through a URL that decodes back to the same text, and its own listing
/// parses the names joined (`Path::parse`), so this does too rather than encode
/// them again.
type LocalDirectory = (PathBuf, String);

/// The unfinished uploads in `directory` itself, whose key is `key`, and its
/// subdirectories, to read next. A directory that is gone has none.
fn read_local_directory(
    directory: &std::path::Path,
    key: &str,
) -> object_store::Result<(Vec<UnfinishedUpload>, Vec<LocalDirectory>)> {
    let mut uploads = Vec::new();
    let mut directories = Vec::new();
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((uploads, directories));
        }
        Err(error) => return Err(io_error("read directory", directory)(error)),
    };
    for entry in entries {
        let entry = entry.map_err(io_error("read directory", directory))?;
        let Some(file) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let file_type = entry.file_type().map_err(io_error("stat", &entry.path()))?;
        let child = |name: &str| {
            if key.is_empty() {
                name.to_string()
            } else {
                format!("{key}/{name}")
            }
        };
        if file_type.is_dir() {
            directories.push((entry.path(), child(&file)));
            continue;
        }
        let Some((name, number)) = staging_name(&file) else {
            continue;
        };
        // A name the store could not have written is not one of ours.
        let Ok(location) = Path::parse(child(name)) else {
            continue;
        };
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            // Completed (renamed into place) or aborted since read.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_error("stat", &entry.path())(error)),
        };
        let modified = metadata
            .modified()
            .map_err(io_error("stat", &entry.path()))?;
        uploads.push(UnfinishedUpload {
            location,
            upload_id: number.to_string(),
            initiated: DateTime::<Utc>::from(modified),
        });
    }
    Ok((uploads, directories))
}

#[async_trait]
impl UnfinishedUploads for LocalUnfinishedUploads {
    fn list(&self, prefix: &Path) -> BoxStream<'static, object_store::Result<UnfinishedUpload>> {
        // The directory of `prefix`, which may be empty or a name the store
        // would refuse as a file's (`t#1`): the parent of a file under it.
        let root = match self.store.path_to_filesystem(&prefix.clone().join("_")) {
            Ok(file) => file
                .parent()
                .map(std::path::Path::to_path_buf)
                .ok_or_else(|| generic(LOCAL, Error::LocalRoot)),
            Err(error) => Err(error),
        };
        let root = match root {
            Ok(root) => root,
            Err(error) => return stream::once(async { Err(error) }).boxed(),
        };
        // Directories still to read: the walk holds their paths, and the
        // uploads of one directory at a time.
        let pending: Vec<LocalDirectory> = vec![(root, prefix.as_ref().to_string())];
        stream::try_unfold(pending, |mut pending| async move {
            let Some((directory, key)) = pending.pop() else {
                return Ok::<_, object_store::Error>(None);
            };
            let (uploads, directories) =
                tokio::task::spawn_blocking(move || read_local_directory(&directory, &key))
                    .await
                    .context(JoinSnafu)
                    .map_err(|error| generic(LOCAL, error))??;
            pending.extend(directories);
            Ok(Some((stream::iter(uploads.into_iter().map(Ok)), pending)))
        })
        .try_flatten()
        .boxed()
    }

    async fn abort(&self, upload: &UnfinishedUpload) -> object_store::Result<()> {
        if upload.upload_id == "0"
            || upload.upload_id.is_empty()
            || !upload.upload_id.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(generic(
                LOCAL,
                Error::LocalUploadId {
                    upload_id: upload.upload_id.clone(),
                },
            ));
        }
        let mut staging = self
            .store
            .path_to_filesystem(&upload.location)?
            .into_os_string();
        staging.push("#");
        staging.push(&upload.upload_id);
        let staging = PathBuf::from(staging);
        let listed = upload.initiated;
        tokio::task::spawn_blocking(move || {
            // A staging number is reused once its file is gone, so the file
            // there now may be a later upload's. Remove it only while it is
            // dated as listed: a part written since, or a later upload, usually
            // dates it later. This narrows the reuse the trait documents and
            // does not close it: two files can share a time, and a file can be
            // replaced between this check and the removal.
            match std::fs::metadata(&staging).and_then(|metadata| metadata.modified()) {
                Ok(modified) if DateTime::<Utc>::from(modified) != listed => return Ok(()),
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(io_error("stat", &staging)(error)),
            }
            match std::fs::remove_file(&staging) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(io_error("remove", &staging)(error)),
            }
        })
        .await
        .context(JoinSnafu)
        .map_err(|error| generic(LOCAL, error))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_numbered_staging_names_other_than_the_lock_are_uploads() {
        assert_eq!(staging_name("a.vortex#1"), Some(("a.vortex", "1")));
        assert_eq!(staging_name("a.vortex#12"), Some(("a.vortex", "12")));
        // `#0` is the lock of `a.vortex`.
        assert_eq!(staging_name("a.vortex#0"), None);
        // Visible objects: no `#`, or something other than digits after it.
        assert_eq!(staging_name("a.vortex"), None);
        assert_eq!(staging_name("a#b"), None);
        assert_eq!(staging_name("a#1#2"), None);
        assert_eq!(staging_name("a#"), None);
        // Internal names.
        assert_eq!(staging_name(".spice-occ-lock#3"), None);
        assert_eq!(staging_name("#3"), None);
    }

    /// S3 dates uploads in RFC 3339 with `Z`; some compatible stores send no
    /// offset, which is UTC. Anything else is an error, never a guess.
    #[test]
    fn initiated_times_parse_with_or_without_an_offset() {
        let utc = |text: &str| {
            DateTime::parse_from_rfc3339(text)
                .expect("an RFC 3339 time")
                .with_timezone(&Utc)
        };
        assert_eq!(
            parse_initiated("2026-12-15T10:00:00.000Z").expect("S3's form"),
            utc("2026-12-15T10:00:00Z")
        );
        assert_eq!(
            parse_initiated("2026-12-15T10:00:00.250+02:00").expect("an offset"),
            utc("2026-12-15T08:00:00.250Z")
        );
        assert_eq!(
            parse_initiated("2026-12-15T10:00:00.000").expect("no offset"),
            utc("2026-12-15T10:00:00Z")
        );
        assert_eq!(
            parse_initiated("2026-12-15T10:00:00").expect("no fraction"),
            utc("2026-12-15T10:00:00Z")
        );
        parse_initiated("2026-12-15").expect_err("not a time of day");
        parse_initiated("yesterday").expect_err("not a time of day");
    }
}
