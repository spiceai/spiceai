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

//! A client for the parts of the Hugging Face Hub Spice reads, for model, dataset and space
//! repositories alike (`{type}s` below is `models`, `datasets` or `spaces`).
//!
//! - `GET /api/{type}s/{repo}/revision/{revision}` resolves a branch or tag to a commit, and
//!   with `blobs=true` and `expand[]=siblings` describes every file at it, too;
//! - `GET /api/{type}s/{repo}/tree/{commit}/{path}` lists files, 1,000 per page;
//! - `POST /api/{type}s/{repo}/paths-info/{commit}` describes one path;
//! - `GET /[{type}s/]{repo}/resolve/{commit}/{path}` reads a file (a model repository has no
//!   prefix). For a large file it redirects to a signed CDN URL that serves byte ranges; the
//!   redirect target is cached, so a file costs one `resolve` request however many ranges a
//!   scan reads from it.
//!
//! Every read names a commit, never a branch, so everything one scan reads comes from the same
//! snapshot of the repository, and anything keyed by a commit can be cached without
//! invalidation.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use http_egress::DestinationRefused;
use moka::future::Cache;
use object_store::GetRange;
use reqwest::header::{
    AUTHORIZATION, CONTENT_RANGE, HeaderMap, HeaderValue, LINK, LOCATION, RANGE, RETRY_AFTER,
};
use reqwest::{Method, StatusCode};
use runtime_object_store::ssrf::{self, RedirectHostResolver};
use secrecy::ExposeSecret;
use serde::Deserialize;
use snafu::prelude::*;
use tokio::runtime::Handle;
use url::Url;

use crate::location::{RepoId, RepoType};
use crate::settings::{Token, TokenScope, TokenSource};

/// The public Hugging Face Hub.
pub const DEFAULT_ENDPOINT: &str = "https://huggingface.co";
const DATASET_DOCS_URL: &str =
    "https://github.com/spiceai/spiceai/blob/trunk/docs/features/huggingface-connector.md";
const MODEL_DOCS_URL: &str = "https://spiceai.org/docs/components/models/huggingface";

/// Attempts for one request, the first included.
const MAX_ATTEMPTS: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const MAX_BACKOFF: Duration = Duration::from_secs(8);
/// The longest a rate-limited request waits for the Hub's window to reset before failing.
const MAX_RATE_LIMIT_WAIT: Duration = Duration::from_secs(30);
/// Redirects followed for one file read (resolve → resolve-cache or CDN).
const MAX_REDIRECTS: usize = 5;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Longest wait for the next bytes of a response; a slow but progressing download never trips it.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a branch or tag resolves to the same commit without asking the Hub again. Bounds
/// how stale a scan can be after the repository changes, and coalesces the lookups of a burst of
/// scans into one.
const REVISION_TTL: Duration = Duration::from_secs(10);
/// How long a resolved CDN URL is reused. The Hub signs them for an hour; an expired one is
/// detected by its error status and resolved again.
const FILE_URL_TTL: Duration = Duration::from_mins(30);
const MAX_CACHED_COMMITS: u64 = 10_000;
const MAX_CACHED_FILE_URLS: u64 = 100_000;
/// Entries across all cached listings. Listings are immutable at a commit, so this bounds
/// memory, not freshness.
const MAX_CACHED_LISTING_ENTRIES: u64 = 500_000;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display(
        "Hugging Face {kind} '{repo}' was not found{private_hint}. Check the owner and {kind} name in `from`. See: {docs}",
        kind = repo.kind(),
        private_hint = private_hint(repo.kind(), token.as_ref(), *token_scope),
        docs = docs_url(repo.kind())
    ))]
    RepoNotFound {
        repo: RepoId,
        /// Where the token sent came from; `None` when none was.
        token: Option<TokenSource>,
        token_scope: TokenScope,
    },

    #[snafu(display(
        "Revision '{revision}' does not exist in Hugging Face {kind} '{repo}'. Use an existing branch, tag or commit after '{separator}' in `from`, or remove '{separator}{revision}' to read 'main'.",
        kind = repo.kind(),
        separator = revision_separator(repo.kind())
    ))]
    RevisionNotFound { repo: RepoId, revision: String },

    #[snafu(display("'{path}' does not exist in Hugging Face {kind} '{repo}'.", kind = repo.kind()))]
    EntryNotFound { repo: RepoId, path: String },

    #[snafu(display(
        "Hugging Face {kind} '{repo}' is gated{access}. See: {docs}",
        kind = repo.kind(),
        access = gated_access(repo_url, *request, token.as_ref(), *token_scope),
        docs = docs_url(repo.kind())
    ))]
    Gated {
        repo: RepoId,
        repo_url: String,
        request: AccessRequest,
        token: Option<TokenSource>,
        token_scope: TokenScope,
    },

    #[snafu(display(
        "{}",
        token_rejected(repo, *status, token.as_ref(), *token_scope)
    ))]
    TokenRejected {
        repo: RepoId,
        status: u16,
        token: Option<TokenSource>,
        token_scope: TokenScope,
    },

    #[snafu(display(
        "The Hugging Face Hub kept rate-limiting requests for {kind} '{repo}'{reset_hint}.{fix} See: {docs}",
        kind = repo.kind(),
        fix = rate_limit_fix(repo.kind(), token.as_ref(), *token_scope),
        docs = docs_url(repo.kind())
    ))]
    RateLimited {
        repo: RepoId,
        reset_hint: String,
        token: Option<TokenSource>,
        token_scope: TokenScope,
    },

    #[snafu(display(
        "The Hugging Face Hub returned HTTP {status} for {kind} '{repo}' after {attempts} attempt(s){message}",
        kind = repo.kind()
    ))]
    Status {
        repo: RepoId,
        status: u16,
        attempts: u32,
        message: String,
    },

    #[snafu(display(
        "Failed to reach the Hugging Face Hub at {endpoint} for {kind} '{repo}' after {attempts} attempt(s): {source}",
        kind = repo.kind()
    ))]
    Request {
        repo: RepoId,
        endpoint: String,
        attempts: u32,
        // Shared so a failure that concurrent callers of one cached lookup receive keeps its
        // kind: whether the connection failed or timed out is what a caller reports.
        source: Arc<reqwest::Error>,
    },

    /// `message` can quote what the response held, which the endpoint decides, so it prints
    /// as [`crate::printable`] prints it.
    #[snafu(display(
        "The Hugging Face Hub returned an unexpected response for {kind} '{repo}': {}",
        crate::printable(message),
        kind = repo.kind()
    ))]
    UnexpectedResponse { repo: RepoId, message: String },

    #[snafu(display(
        "A request for Hugging Face {kind} '{repo}' stopped before it completed: {source}",
        kind = repo.kind()
    ))]
    TaskStopped {
        repo: RepoId,
        source: tokio::task::JoinError,
    },

    #[snafu(display("The Hugging Face Hub endpoint '{endpoint}' is not an http(s) URL."))]
    InvalidEndpoint { endpoint: String },

    /// An error several concurrent callers received from one shared request.
    #[snafu(display("{message}"))]
    Shared { message: String },

    #[snafu(display("Failed to build the HTTP client for the Hugging Face Hub: {source}"))]
    HttpClient { source: reqwest::Error },

    #[snafu(display(
        "{} is not a valid Hugging Face access token: it contains characters an HTTP header cannot carry. See: {DATASET_DOCS_URL}",
        token_subject(token)
    ))]
    InvalidToken { token: TokenSource },
}

/// The page a message about a repository of `kind` links to.
fn docs_url(kind: RepoType) -> &'static str {
    match kind {
        RepoType::Dataset => DATASET_DOCS_URL,
        RepoType::Model | RepoType::Space => MODEL_DOCS_URL,
    }
}

/// What separates a repository from its revision in a `from` reading a repository of `kind`:
/// `hf://datasets/<owner>/<name>@<revision>`, `huggingface:huggingface.co/<owner>/<name>:<revision>`.
fn revision_separator(kind: RepoType) -> char {
    match kind {
        RepoType::Model => ':',
        RepoType::Dataset | RepoType::Space => '@',
    }
}

/// The token a message names as its subject: `hf_token`, or where the token came from.
fn token_subject(token: &TokenSource) -> String {
    match token {
        TokenSource::Param => token.to_string(),
        TokenSource::Secret | TokenSource::Env(_) | TokenSource::File(_) => {
            format!("The token from {token}")
        }
    }
}

/// The token a message names within a sentence.
fn token_object(token: &TokenSource) -> String {
    match token {
        TokenSource::Param => token.to_string(),
        TokenSource::Secret | TokenSource::Env(_) | TokenSource::File(_) => {
            format!("the token from {token}")
        }
    }
}

/// What follows "was not found" for a repository of `kind` the Hub may be hiding.
fn private_hint(kind: RepoType, token: Option<&TokenSource>, token_scope: TokenScope) -> String {
    match token {
        Some(token) => format!(
            ", or the account {} belongs to cannot read it",
            token_object(token)
        ),
        None => format!(
            " or it is private: to read a private {kind}, {}",
            token_scope.how_to_set()
        ),
    }
}

/// How far the account a token belongs to has come in getting access to a gated repository.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessRequest {
    /// The account asked for access, and the repository's authors have not answered.
    Pending,
    /// The repository's authors turned the account's request down.
    Rejected,
    /// Neither: the account has not asked, no token was sent, or the Hub did not say.
    NotReported,
}

impl AccessRequest {
    /// Reads the Hub's `x-error-message`, the only place it tells these apart: the
    /// `GatedRepo` error code is the same for all of them. The texts are "Your request to
    /// access model o/m is awaiting a review from the repo authors." and "Your request to
    /// access model o/m has been rejected by the repo's authors.".
    fn from_hub_message(message: Option<&str>) -> Self {
        let message = message.unwrap_or_default().to_ascii_lowercase();
        if !message.contains("your request to access") {
            Self::NotReported
        } else if message.contains("awaiting a review") {
            Self::Pending
        } else if message.contains("has been rejected") {
            Self::Rejected
        } else {
            Self::NotReported
        }
    }
}

/// What follows "is gated": where access is granted, and with which account.
fn gated_access(
    repo_url: &str,
    request: AccessRequest,
    token: Option<&TokenSource>,
    token_scope: TokenScope,
) -> String {
    match token {
        Some(token) if request == AccessRequest::Pending => format!(
            ", and its authors have not yet reviewed the access request of the account {} belongs to: check the request at {repo_url}",
            token_object(token)
        ),
        Some(token) if request == AccessRequest::Rejected => format!(
            ", and its authors rejected the access request of the account {} belongs to: use a token of an account with access to {repo_url}",
            token_object(token)
        ),
        Some(token) => format!(
            ": accept its access conditions at {repo_url} with the account {} belongs to",
            token_object(token)
        ),
        None => format!(
            " and no token is set: accept its access conditions at {repo_url}, then {}",
            token_scope.how_to_set()
        ),
    }
}

/// The message for a token the Hub rejected, with the fix for where the token came from.
fn token_rejected(
    repo: &RepoId,
    status: u16,
    token: Option<&TokenSource>,
    token_scope: TokenScope,
) -> String {
    let kind = repo.kind();
    let docs = docs_url(kind);
    match token {
        Some(token @ TokenSource::Param) => format!(
            "The Hugging Face Hub rejected {token} for {kind} '{repo}' (HTTP {status}). Check that the token is valid and grants read access to the {kind}. See: {docs}"
        ),
        Some(token @ TokenSource::Secret) => format!(
            "The Hugging Face Hub rejected the token from {token} for {kind} '{repo}' (HTTP {status}). Update the secret to a token that is valid and grants read access to the {kind}. See: {docs}"
        ),
        Some(token @ TokenSource::Env(_)) => format!(
            "The Hugging Face Hub rejected the token from {token} for {kind} '{repo}' (HTTP {status}). Check that the token is valid and grants read access to the {kind}, or set `hf_token`. See: {docs}"
        ),
        Some(token @ TokenSource::File(_)) => format!(
            "The Hugging Face Hub rejected the token from {token} for {kind} '{repo}' (HTTP {status}), which may have expired. Run `hf auth login`, or set `hf_token`. See: {docs}"
        ),
        None => format!(
            "The Hugging Face Hub refused access to {kind} '{repo}' (HTTP {status}) and no token is set: {}. See: {docs}",
            token_scope.how_to_set()
        ),
    }
}

/// What a user can do about rate limiting of a repository of `kind`: send a token, and read a
/// dataset less often.
fn rate_limit_fix(kind: RepoType, token: Option<&TokenSource>, token_scope: TokenScope) -> String {
    let raise = token
        .is_none()
        .then(|| format!("To raise the limit, {}", token_scope.how_to_set()));
    let read_less = matches!(kind, RepoType::Dataset)
        .then_some("accelerate the dataset so it is read once per refresh");
    match (raise, read_less) {
        (Some(raise), Some(read_less)) => format!(" {raise}; to read the Hub less, {read_less}."),
        (Some(raise), None) => format!(" {raise}."),
        (None, Some(read_less)) => format!(" To read the Hub less, {read_less}."),
        (None, None) => String::new(),
    }
}

impl Error {
    /// Whether the error means the path does not exist, as opposed to the repository or
    /// revision.
    #[must_use]
    pub fn is_entry_not_found(&self) -> bool {
        matches!(self, Error::EntryNotFound { .. })
    }

    #[must_use]
    pub fn is_unauthorized(&self) -> bool {
        matches!(self, Error::Gated { .. } | Error::TokenRejected { .. })
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A commit of a repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    pub sha: String,
    pub date: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntryKind {
    File,
    Directory,
}

#[derive(Debug, Clone, Deserialize)]
struct LfsInfo {
    oid: String,
}

/// A file or folder in a repository, as the tree and paths-info endpoints describe it.
#[derive(Debug, Clone, Deserialize)]
pub struct TreeEntry {
    #[serde(rename = "type")]
    pub kind: EntryKind,
    /// The path from the repository root.
    pub path: String,
    #[serde(default)]
    pub size: u64,
    /// The git object id.
    #[serde(default)]
    oid: String,
    #[serde(default)]
    lfs: Option<LfsInfo>,
}

impl TreeEntry {
    /// An identifier of the file's content: the SHA-256 of an LFS file, else its git object id.
    #[must_use]
    pub fn content_id(&self) -> &str {
        self.lfs
            .as_ref()
            .map_or(self.oid.as_str(), |lfs| lfs.oid.as_str())
    }

    /// The git object id: the SHA-1 of `blob <size>\0` and the content of a file stored in
    /// git, or of the LFS pointer of one stored in LFS.
    #[must_use]
    pub fn git_oid(&self) -> &str {
        &self.oid
    }

    /// The SHA-256 of the content of a file stored in LFS (or Xet); `None` for a file stored in
    /// git.
    #[must_use]
    pub fn lfs_oid(&self) -> Option<&str> {
        self.lfs.as_ref().map(|lfs| lfs.oid.as_str())
    }
}

/// The revision endpoint's answer: the commit a revision names and, when asked for, every file
/// at it.
#[derive(Debug, Deserialize)]
struct RevisionInfo {
    sha: String,
    #[serde(rename = "lastModified")]
    last_modified: DateTime<Utc>,
    /// `None` when the files were not asked for, or the endpoint does not list them, as a mirror
    /// may not.
    siblings: Option<Vec<Sibling>>,
}

/// A file of a [`RevisionInfo`]. Its blob id and size are `None` when the endpoint does not
/// describe blobs.
#[derive(Debug, Deserialize)]
struct Sibling {
    rfilename: String,
    #[serde(rename = "blobId")]
    blob_id: Option<String>,
    size: Option<u64>,
    lfs: Option<SiblingLfs>,
}

#[derive(Debug, Deserialize)]
struct SiblingLfs {
    sha256: String,
}

impl Sibling {
    /// The file as the tree endpoint would describe it, `None` when its blob is not described.
    fn into_entry(self) -> Option<TreeEntry> {
        Some(TreeEntry {
            kind: EntryKind::File,
            path: self.rfilename,
            size: self.size?,
            oid: self.blob_id?,
            lfs: self.lfs.map(|lfs| LfsInfo { oid: lfs.sha256 }),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ListingKey {
    repo: RepoId,
    commit: String,
    path: String,
    recursive: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileKey {
    repo: RepoId,
    commit: String,
    path: String,
}

/// The response to a file read: the bytes of `range`, as a stream.
pub struct FileRead {
    /// The byte range the stream yields, resolved against the file size.
    pub range: Range<u64>,
    /// The content id the Hub reported for the file, when it reported one.
    pub e_tag: Option<String>,
    /// The size of the whole file.
    pub size: u64,
    pub stream: BoxStream<'static, Result<Bytes>>,
}

/// The configuration that identifies a Hub client: two components with the same identity share
/// one client and its caches.
#[derive(Clone)]
pub struct HubConfig {
    pub endpoint: Url,
    pub token: Option<Token>,
    /// Which tokens `endpoint` receives, which decides how a message says to set one.
    pub token_scope: TokenScope,
}

impl fmt::Debug for HubConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HubConfig")
            .field("endpoint", &self.endpoint.as_str())
            .field("token", &self.token)
            .field("token_scope", &self.token_scope)
            .finish()
    }
}

/// A Hugging Face Hub client for one endpoint and token.
pub struct Hub {
    config: HubConfig,
    /// `Authorization: Bearer {token}`, marked sensitive so it is never logged.
    authorization: Option<HeaderValue>,
    http: reqwest::Client,
    /// Checks the addresses of the hosts download redirects name; `None` when
    /// `SPICE_URL_TABLE_ALLOW_PRIVATE_HOSTS` lets a download reach internal addresses.
    redirect_hosts: Option<RedirectHostResolver>,
    io_runtime: Handle,
    revisions: Cache<(RepoId, String), Commit>,
    commit_dates: Cache<(RepoId, String), DateTime<Utc>>,
    listings: Cache<ListingKey, Arc<[TreeEntry]>>,
    /// The CDN URL of a file and the content id the Hub reported for it.
    file_urls: Cache<FileKey, (Url, Option<String>)>,
    /// The description of a path at a commit, which cannot change.
    entries: Cache<FileKey, Option<TreeEntry>>,
}

impl fmt::Debug for Hub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hub")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Hub {
    /// Builds a client that sends every request on `io_runtime`.
    ///
    /// # Errors
    ///
    /// Returns an error if the endpoint is not an http(s) URL, the token cannot be sent in an
    /// HTTP header, or the HTTP client cannot be built.
    pub fn new(config: HubConfig, io_runtime: Handle) -> Result<Self> {
        ensure!(
            matches!(config.endpoint.scheme(), "http" | "https") && config.endpoint.has_host(),
            InvalidEndpointSnafu {
                endpoint: config.endpoint.to_string(),
            }
        );
        let authorization = config
            .token
            .as_ref()
            .map(|token| {
                let mut value =
                    HeaderValue::from_str(&format!("Bearer {}", token.secret().expose_secret()))
                        .map_err(|_| Error::InvalidToken {
                            token: token.source().clone(),
                        })?;
                value.set_sensitive(true);
                Ok::<_, Error>(value)
            })
            .transpose()?;
        // Redirects are followed by hand: the CDN target of a file is cached, the token is sent
        // only to the Hub's own origin, and a redirect off the endpoint's host is checked for
        // internal addresses (see `Hub::check_redirect`). Transparent decompression is off: a
        // byte range must address the file as stored, and its length must be the file's.
        let redirect_hosts = (!ssrf::allow_private_hosts())
            .then(|| RedirectHostResolver::new(ssrf::connector_redirect_guard("Hugging Face")));
        let mut http = reqwest::Client::builder()
            .user_agent(util::spiceai_user_agent())
            .redirect(reqwest::redirect::Policy::none())
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT);
        if let Some(hosts) = &redirect_hosts {
            http = http.dns_resolver(Arc::new(hosts.clone()));
        }
        let http = http.build().context(HttpClientSnafu)?;
        let listing_weigher = |_: &ListingKey, entries: &Arc<[TreeEntry]>| {
            u32::try_from(entries.len()).unwrap_or(u32::MAX).max(1)
        };
        Ok(Self {
            config,
            authorization,
            http,
            redirect_hosts,
            io_runtime,
            revisions: Cache::builder()
                .max_capacity(MAX_CACHED_COMMITS)
                .time_to_live(REVISION_TTL)
                .build(),
            commit_dates: Cache::builder().max_capacity(MAX_CACHED_COMMITS).build(),
            listings: Cache::builder()
                .max_capacity(MAX_CACHED_LISTING_ENTRIES)
                .weigher(listing_weigher)
                .build(),
            file_urls: Cache::builder()
                .max_capacity(MAX_CACHED_FILE_URLS)
                .time_to_live(FILE_URL_TTL)
                .build(),
            entries: Cache::builder().max_capacity(MAX_CACHED_FILE_URLS).build(),
        })
    }

    #[must_use]
    pub fn config(&self) -> &HubConfig {
        &self.config
    }

    /// Forgets every branch and tag resolution, as if [`REVISION_TTL`] had passed, so the next
    /// lookup of each asks the Hub.
    pub fn forget_revisions(&self) {
        self.revisions.invalidate_all();
    }

    /// The repository's page on the Hub.
    #[must_use]
    pub fn repo_url(&self, repo: &RepoId) -> String {
        let endpoint = self.config.endpoint.as_str().trim_end_matches('/');
        match repo.kind().url_prefix() {
            Some(prefix) => format!("{endpoint}/{prefix}/{repo}"),
            None => format!("{endpoint}/{repo}"),
        }
    }

    /// Resolves `revision` (a branch, tag or commit) to a commit.
    ///
    /// A branch or tag is resolved again once [`REVISION_TTL`] has passed, so a repository change
    /// is seen within that time; concurrent lookups of the same revision share one request.
    ///
    /// # Errors
    ///
    /// Returns an error if the repository or revision does not exist, access is denied, or the
    /// Hub cannot be reached.
    pub async fn commit(&self, repo: &RepoId, revision: &str) -> Result<Commit> {
        // A commit names an immutable snapshot: only its date is looked up, once.
        if is_commit_sha(revision) {
            let date = self.commit_date(repo, revision).await?;
            return Ok(Commit {
                sha: revision.to_string(),
                date,
            });
        }
        let key = (repo.clone(), revision.to_string());
        let commit = self
            .revisions
            .try_get_with(key, self.fetch_commit(repo, revision))
            .await
            .map_err(|error| Arc::try_unwrap(error).unwrap_or_else(|shared| shared.duplicate()))?;
        self.commit_dates
            .insert((repo.clone(), commit.sha.clone()), commit.date)
            .await;
        Ok(commit)
    }

    /// The date of `commit`, a full commit SHA.
    ///
    /// # Errors
    ///
    /// Returns an error if the commit cannot be looked up.
    pub async fn commit_date(&self, repo: &RepoId, commit: &str) -> Result<DateTime<Utc>> {
        // Every object read of a scan asks for the date; concurrent first asks share one
        // request.
        self.commit_dates
            .try_get_with((repo.clone(), commit.to_string()), async {
                self.fetch_commit(repo, commit)
                    .await
                    .map(|resolved| resolved.date)
            })
            .await
            .map_err(|error| Arc::try_unwrap(error).unwrap_or_else(|shared| shared.duplicate()))
    }

    /// Resolves `revision` (a branch, tag or commit) to a commit and describes every file at it,
    /// in one request: [`Hub::commit`] and a recursive [`Hub::list`] in one. The files are
    /// `None` when the endpoint does not describe them, as a mirror may not; [`Hub::list`]
    /// lists them then.
    ///
    /// The request asks for the files' blobs and only the fields Spice reads, a combination
    /// `huggingface_hub` never sends. An endpoint that refuses it with HTTP 400 is asked for the
    /// revision alone.
    ///
    /// # Errors
    ///
    /// Returns an error if the repository or revision does not exist, access is denied, or the
    /// Hub cannot be reached.
    pub(crate) async fn describe(
        &self,
        repo: &RepoId,
        revision: &str,
    ) -> Result<(Commit, Option<Arc<[TreeEntry]>>)> {
        let info = match self.fetch_revision(repo, revision, true).await {
            Ok(info) => info,
            Err(Error::Status { status: 400, .. }) => {
                self.fetch_revision(repo, revision, false).await?
            }
            Err(error) => return Err(error),
        };
        let entries = info.siblings.and_then(|siblings| {
            siblings
                .into_iter()
                .map(Sibling::into_entry)
                .collect::<Option<Vec<_>>>()
                .map(Into::into)
        });
        let commit = Commit {
            sha: info.sha,
            date: info.last_modified,
        };
        Ok((commit, entries))
    }

    async fn fetch_commit(&self, repo: &RepoId, revision: &str) -> Result<Commit> {
        let info = self.fetch_revision(repo, revision, false).await?;
        Ok(Commit {
            sha: info.sha,
            date: info.last_modified,
        })
    }

    /// The revision endpoint's answer for `revision`, which lists every file at its commit when
    /// `files` is set.
    async fn fetch_revision(
        &self,
        repo: &RepoId,
        revision: &str,
        files: bool,
    ) -> Result<RevisionInfo> {
        let mut url = self.api_url(repo, &["revision"], revision, "");
        {
            let mut query = url.query_pairs_mut();
            if files {
                query.append_pair("blobs", "true");
            }
            query
                .append_pair("expand[]", "sha")
                .append_pair("expand[]", "lastModified");
            if files {
                query.append_pair("expand[]", "siblings");
            }
        }
        let (_, body) = self
            .request_body(repo, Some(revision), Method::GET, url, None)
            .await?;
        let info: RevisionInfo =
            serde_json::from_slice(&body).map_err(|e| Error::UnexpectedResponse {
                repo: repo.clone(),
                message: format!("the revision '{revision}' could not be read ({e})"),
            })?;
        ensure!(
            is_commit_sha(&info.sha),
            UnexpectedResponseSnafu {
                repo: repo.clone(),
                message: format!("revision '{revision}' resolved to an invalid commit id"),
            }
        );
        Ok(info)
    }

    /// Lists the entries under `path` at `commit`: every file and folder below it when
    /// `recursive`, else its direct children. A path that does not exist, or names a file, has
    /// no entries.
    ///
    /// # Errors
    ///
    /// Returns an error if the repository or commit does not exist, access is denied, or the
    /// Hub cannot be reached.
    pub async fn list(
        &self,
        repo: &RepoId,
        commit: &str,
        path: &str,
        recursive: bool,
    ) -> Result<Arc<[TreeEntry]>> {
        let key = ListingKey {
            repo: repo.clone(),
            commit: commit.to_string(),
            path: path.to_string(),
            recursive,
        };
        self.listings
            .try_get_with(key, self.fetch_listing(repo, commit, path, recursive))
            .await
            .map_err(|error| Arc::try_unwrap(error).unwrap_or_else(|shared| shared.duplicate()))
    }

    async fn fetch_listing(
        &self,
        repo: &RepoId,
        commit: &str,
        path: &str,
        recursive: bool,
    ) -> Result<Arc<[TreeEntry]>> {
        let mut url = self.api_url(repo, &["tree"], commit, path);
        url.query_pairs_mut()
            .append_pair("recursive", if recursive { "true" } else { "false" })
            .append_pair("expand", "false");
        let mut entries = Vec::new();
        let mut next = Some(url);
        while let Some(page_url) = next.take() {
            let first_page = entries.is_empty();
            let (headers, body) = match self
                .request_body(repo, Some(commit), Method::GET, page_url, None)
                .await
            {
                Ok(page) => page,
                // The tree of a path that does not exist (or names a file) is empty. A later
                // page that is missing is an error: ending the listing there would drop files.
                Err(error) if first_page && error.is_entry_not_found() => break,
                Err(error) => return Err(error),
            };
            let page: Vec<TreeEntry> =
                serde_json::from_slice(&body).map_err(|e| Error::UnexpectedResponse {
                    repo: repo.clone(),
                    message: format!("a page of the file listing could not be read ({e})"),
                })?;
            entries.extend(page);
            next = next_page(&headers, &self.config.endpoint).map_err(|message| {
                Error::UnexpectedResponse {
                    repo: repo.clone(),
                    message,
                }
            })?;
        }
        Ok(entries.into())
    }

    /// Describes the file or folder at `path` at `commit`, `None` when it does not exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the repository or commit does not exist, access is denied, or the
    /// Hub cannot be reached.
    pub async fn entry(
        &self,
        repo: &RepoId,
        commit: &str,
        path: &str,
    ) -> Result<Option<TreeEntry>> {
        let key = FileKey {
            repo: repo.clone(),
            commit: commit.to_string(),
            path: path.to_string(),
        };
        self.entries
            .try_get_with(key, self.fetch_entry(repo, commit, path))
            .await
            .map_err(|error| Arc::try_unwrap(error).unwrap_or_else(|shared| shared.duplicate()))
    }

    async fn fetch_entry(
        &self,
        repo: &RepoId,
        commit: &str,
        path: &str,
    ) -> Result<Option<TreeEntry>> {
        let url = self.api_url(repo, &["paths-info"], commit, "");
        let form = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("paths", path)
            .append_pair("expand", "false")
            .finish();
        let (_, body) = self
            .request_body(repo, Some(commit), Method::POST, url, Some(form))
            .await?;
        let entries: Vec<TreeEntry> =
            serde_json::from_slice(&body).map_err(|e| Error::UnexpectedResponse {
                repo: repo.clone(),
                message: format!("the description of '{path}' could not be read ({e})"),
            })?;
        Ok(entries.into_iter().find(|entry| entry.path == path))
    }

    /// Reads `range` of the file at `path` and `commit` (the whole file when `None`).
    ///
    /// A download that fails part way resumes from the first byte not yet delivered: the file
    /// at a commit cannot change, so the resumed bytes continue the same content.
    ///
    /// # Errors
    ///
    /// Returns an error if the file does not exist, access is denied, the Hub cannot be
    /// reached, or the Hub does not return exactly the requested range.
    pub async fn read(
        self: &Arc<Self>,
        repo: &RepoId,
        commit: &str,
        path: &str,
        range: Option<GetRange>,
    ) -> Result<FileRead> {
        let file = FileKey {
            repo: repo.clone(),
            commit: commit.to_string(),
            path: path.to_string(),
        };
        let (response, e_tag) = self.open(&file, range.as_ref()).await?;
        // A whole-file response without `Content-Length` (a chunked proxy) is sized from the
        // file's description instead.
        let known_size = if range.is_none() && response.content_length().is_none() {
            self.entry(repo, commit, path)
                .await?
                .map(|entry| entry.size)
        } else {
            None
        };
        let (returned, size) = checked_range(&file, range.as_ref(), &response, known_size)?;
        let download = Download {
            hub: Arc::clone(self),
            next: returned.start,
            end: returned.end,
            file,
            body: Some(response.bytes_stream().boxed()),
            resumes_left: MAX_ATTEMPTS - 1,
        };
        Ok(FileRead {
            range: returned,
            e_tag,
            size,
            stream: download.into_stream(),
        })
    }

    /// Sends the read of `range` of `file`, following the Hub's redirects. A CDN URL resolved
    /// earlier is tried first; if it fails (an expired signature), the file is resolved again.
    ///
    /// Returns the response and the content id the Hub reported for the file.
    async fn open(
        &self,
        file: &FileKey,
        range: Option<&GetRange>,
    ) -> Result<(reqwest::Response, Option<String>)> {
        let FileKey { repo, commit, path } = file;
        let range_header = range.map(range_header);

        if let Some((cached, e_tag)) = self.file_urls.get(file).await {
            match self
                .request(
                    repo,
                    Some(commit),
                    Method::GET,
                    cached,
                    range_header.clone(),
                )
                .await
            {
                Ok(response) if response.status().is_success() => return Ok((response, e_tag)),
                Ok(response) => {
                    tracing::debug!(
                        "Re-resolving '{path}' of Hugging Face {} '{repo}': its cached download URL returned HTTP {}",
                        repo.kind(),
                        response.status()
                    );
                }
                Err(error) => {
                    tracing::debug!(
                        "Re-resolving '{path}' of Hugging Face {} '{repo}' after its cached download URL failed: {error}",
                        repo.kind()
                    );
                }
            }
            self.file_urls.invalidate(file).await;
        }

        let mut url = self.resolve_url(repo, commit, path);
        let mut e_tag = None;
        for _ in 0..=MAX_REDIRECTS {
            let response = self
                .request(
                    repo,
                    Some(commit),
                    Method::GET,
                    url.clone(),
                    range_header.clone(),
                )
                .await
                .map_err(|error| refused_download(error, repo, path, &url))?;
            if let Some(linked) = header_str(response.headers(), "x-linked-etag")
                .or_else(|| header_str(response.headers(), "etag"))
            {
                e_tag.get_or_insert_with(|| linked.trim_matches('"').to_string());
            }
            if !response.status().is_redirection() {
                return Ok((response, e_tag));
            }
            let location = response
                .headers()
                .get(LOCATION)
                .and_then(|value| value.to_str().ok())
                .and_then(|location| url.join(location).ok())
                .context(UnexpectedResponseSnafu {
                    repo: repo.clone(),
                    message: format!("the download of '{path}' redirected without a location"),
                })?;
            ensure!(
                redirect_allowed(&self.config.endpoint, &location),
                UnexpectedResponseSnafu {
                    repo: repo.clone(),
                    message: format!(
                        "the download of '{path}' redirected to a non-https URL, which was not followed"
                    ),
                }
            );
            self.check_redirect(repo, path, &location)?;
            // Only a redirect off the Hub's origin is a CDN URL worth reusing: the Hub's own
            // `resolve-cache` redirects are cheap and not signed.
            if !self.is_endpoint_origin(&location) {
                self.file_urls
                    .insert(file.clone(), (location.clone(), e_tag.clone()))
                    .await;
            }
            url = location;
        }
        UnexpectedResponseSnafu {
            repo: repo.clone(),
            message: format!("the download of '{path}' redirected more than {MAX_REDIRECTS} times"),
        }
        .fail()
    }

    /// `{endpoint}/api/{type}s/{repo}/{kind...}/{revision}/{path}`.
    fn api_url(&self, repo: &RepoId, kind: &[&str], revision: &str, path: &str) -> Url {
        let mut url = self.config.endpoint.clone();
        {
            let mut segments = url
                .path_segments_mut()
                // The endpoint was validated to be an http(s) URL, which can be a base.
                .unwrap_or_else(|()| unreachable!("an http(s) endpoint has path segments"));
            segments
                .pop_if_empty()
                .extend(["api", repo.kind().plural(), repo.owner(), repo.name()])
                .extend(kind)
                .push(revision);
            if !path.is_empty() {
                segments.extend(path.split('/'));
            }
        }
        url
    }

    /// `{endpoint}/[{type}s/]{repo}/resolve/{commit}/{path}`.
    /// The commit `revision` names now, read from the Hub's answer to a `HEAD` of `path` at
    /// that revision, which leaves the file unread. `None` when the answer does not say, as a
    /// renamed repository's redirect does not.
    ///
    /// # Errors
    ///
    /// Returns an error if the repository, revision or file does not exist, access is denied,
    /// or the Hub cannot be reached.
    pub(crate) async fn commit_of_file(
        &self,
        repo: &RepoId,
        revision: &str,
        path: &str,
    ) -> Result<Option<String>> {
        let url = self.resolve_url(repo, revision, path);
        let response = self
            .request(repo, Some(revision), Method::HEAD, url, None)
            .await?;
        Ok(header_str(response.headers(), "x-repo-commit")
            .filter(|commit| is_commit_sha(commit))
            .map(ToString::to_string))
    }

    fn resolve_url(&self, repo: &RepoId, commit: &str, path: &str) -> Url {
        let mut url = self.config.endpoint.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .unwrap_or_else(|()| unreachable!("an http(s) endpoint has path segments"));
            segments.pop_if_empty().extend(repo.kind().url_prefix());
            segments
                .extend([repo.owner(), repo.name(), "resolve", commit])
                .extend(path.split('/'));
        }
        url
    }

    fn is_endpoint_origin(&self, url: &Url) -> bool {
        url.origin() == self.config.endpoint.origin()
    }

    /// Refuses a download redirect off the endpoint's host to an internal IP literal or a
    /// well-known internal name, and has the addresses of any other host it names checked when
    /// the download connects to it. Through a proxy, which resolves the host itself, only the
    /// literal and name checks apply. The endpoint's own host is trusted, whatever it resolves to.
    fn check_redirect(&self, repo: &RepoId, path: &str, location: &Url) -> Result<()> {
        let Some(hosts) = &self.redirect_hosts else {
            return Ok(());
        };
        let host = location.host_str().map(host_key);
        if host.is_some() && host == self.config.endpoint.host_str().map(host_key) {
            return Ok(());
        }
        if ssrf::redirect_target_is_internal(location) {
            return Err(redirect_refused(repo, path, location));
        }
        if let Some(url::Host::Domain(domain)) = location.host() {
            hosts.check_host(domain);
        }
        Ok(())
    }

    /// Where the token every request carries came from, which an error about access names.
    fn token_source(&self) -> Option<TokenSource> {
        self.config
            .token
            .as_ref()
            .map(|token| token.source().clone())
    }

    /// Sends an API request and reads its whole body, returning the body and the response
    /// headers. A redirect within the Hub's origin is followed: the Hub moves the API of a
    /// renamed repository to its new name that way.
    ///
    /// A body that breaks off part way, by a reset connection or a read timeout, is requested
    /// again like a request that failed to connect, from the same budget of attempts: an API
    /// response is small, and reading it again is safe. Decompression is off, so reading a
    /// body fails only when the connection does.
    async fn request_body(
        &self,
        repo: &RepoId,
        revision: Option<&str>,
        method: Method,
        url: Url,
        form: Option<String>,
    ) -> Result<(HeaderMap, Bytes)> {
        let mut request = HubRequest {
            repo,
            revision,
            method,
            url,
            range: None,
            form,
        };
        let mut attempts = Attempts::new();
        let mut redirects = 0;
        loop {
            let mut response = self.send_with_retry(&request, &mut attempts).await?;
            if response.status().is_redirection() {
                ensure!(
                    redirects < MAX_REDIRECTS,
                    UnexpectedResponseSnafu {
                        repo: repo.clone(),
                        message: format!("a request redirected more than {MAX_REDIRECTS} times"),
                    }
                );
                redirects += 1;
                self.follow_redirect(&mut request, &response)?;
                attempts = Attempts::new();
                continue;
            }
            let headers = std::mem::take(response.headers_mut());
            let source = match response.bytes().await {
                Ok(body) => return Ok((headers, body)),
                Err(source) => source.without_url(),
            };
            if !attempts.can_retry() {
                return Err(Error::Request {
                    repo: repo.clone(),
                    endpoint: self.config.endpoint.to_string(),
                    attempts: attempts.made,
                    source: Arc::new(source),
                });
            }
            tracing::debug!(
                "Retrying a request for Hugging Face {} '{repo}' after its response broke off: {source} (attempt {} of {MAX_ATTEMPTS})",
                repo.kind(),
                attempts.made
            );
            attempts.wait(None).await;
        }
    }

    /// Points `request` at the location the redirect `response` names. Only a location on the
    /// Hub's origin is followed: an API response anywhere else is not the Hub's.
    fn follow_redirect(
        &self,
        request: &mut HubRequest<'_>,
        response: &reqwest::Response,
    ) -> Result<()> {
        let repo = request.repo;
        let location = response
            .headers()
            .get(LOCATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|location| request.url.join(location).ok())
            .context(UnexpectedResponseSnafu {
                repo: repo.clone(),
                message: "a request redirected without a location".to_string(),
            })?;
        ensure!(
            self.is_endpoint_origin(&location),
            UnexpectedResponseSnafu {
                repo: repo.clone(),
                message: format!(
                    "a request redirected off the Hub, to {}, which was not followed",
                    location.origin().ascii_serialization()
                ),
            }
        );
        tracing::debug!(
            "Following the Hub's redirect of a request for Hugging Face {} '{repo}' to {}",
            repo.kind(),
            location.path()
        );
        // A 303, and a 301 or 302 after a POST, continue as a GET (RFC 9110, section 15.4); a
        // 307 or 308 repeats the request as it was.
        let status = response.status();
        if status == StatusCode::SEE_OTHER
            || (matches!(status, StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND)
                && request.method == Method::POST)
        {
            request.method = Method::GET;
            request.form = None;
        }
        request.url = location;
        Ok(())
    }

    async fn request(
        &self,
        repo: &RepoId,
        revision: Option<&str>,
        method: Method,
        url: Url,
        range: Option<String>,
    ) -> Result<reqwest::Response> {
        let request = HubRequest {
            repo,
            revision,
            method,
            url,
            range,
            form: None,
        };
        self.send_with_retry(&request, &mut Attempts::new()).await
    }

    /// Sends a request, retrying connection failures, server errors and rate limiting with
    /// backoff, and maps a final error status to an [`Error`]. A redirect is returned as is.
    ///
    /// Each send counts against `attempts`, which the caller keeps when it goes on to read the
    /// body and sends the request again if that body breaks off.
    async fn send_with_retry(
        &self,
        request: &HubRequest<'_>,
        attempts: &mut Attempts,
    ) -> Result<reqwest::Response> {
        let HubRequest {
            repo,
            revision,
            method,
            url,
            range,
            form,
        } = request;
        loop {
            let attempt = attempts.start();
            let mut request = self.http.request(method.clone(), url.clone());
            if let Some(range) = range {
                request = request.header(RANGE, range);
            }
            if let Some(form) = form {
                request = request
                    .header(
                        reqwest::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(form.clone());
            }
            // The token goes only to the Hub's own origin, never to a CDN.
            if let Some(authorization) = &self.authorization
                && self.is_endpoint_origin(url)
            {
                request = request.header(AUTHORIZATION, authorization.clone());
            }
            let request = request.build().map_err(|source| Error::Request {
                repo: (*repo).clone(),
                endpoint: self.config.endpoint.to_string(),
                attempts: attempt,
                source: Arc::new(source.without_url()),
            })?;

            let client = self.http.clone();
            let outcome = self
                .io_runtime
                .spawn(async move { client.execute(request).await })
                .await
                .context(TaskStoppedSnafu {
                    repo: (*repo).clone(),
                })?;

            let response = match outcome {
                Ok(response) => response,
                Err(source) => {
                    if attempts.can_retry() && is_transient(&source) && !is_refused(&source) {
                        tracing::debug!(
                            "Retrying a request for Hugging Face {} '{repo}' after {source} (attempt {attempt} of {MAX_ATTEMPTS})",
                            repo.kind()
                        );
                        attempts.wait(None).await;
                        continue;
                    }
                    return Err(Error::Request {
                        repo: (*repo).clone(),
                        endpoint: self.config.endpoint.to_string(),
                        attempts: attempt,
                        source: Arc::new(source.without_url()),
                    });
                }
            };

            let status = response.status();
            if status.is_success() || status.is_redirection() {
                return Ok(response);
            }
            if status == StatusCode::TOO_MANY_REQUESTS {
                let reset = rate_limit_reset(response.headers());
                if attempts.can_retry() && reset.is_none_or(|reset| reset <= MAX_RATE_LIMIT_WAIT) {
                    tracing::debug!(
                        "The Hugging Face Hub rate-limited a request for {} '{repo}'; retrying in {:?} (attempt {attempt} of {MAX_ATTEMPTS})",
                        repo.kind(),
                        attempts.next_wait(reset)
                    );
                    attempts.wait(reset).await;
                    continue;
                }
                return RateLimitedSnafu {
                    repo: (*repo).clone(),
                    reset_hint: reset.map_or_else(String::new, |reset| {
                        format!(" (the limit resets in {}s)", reset.as_secs())
                    }),
                    token: self.token_source(),
                    token_scope: self.config.token_scope,
                }
                .fail();
            }
            if attempts.can_retry() && is_transient_status(status) {
                tracing::debug!(
                    "Retrying a request for Hugging Face {} '{repo}' after HTTP {status} (attempt {attempt} of {MAX_ATTEMPTS})",
                    repo.kind()
                );
                attempts.wait(None).await;
                continue;
            }
            return Err(self.status_error(repo, *revision, url, &response, attempt));
        }
    }

    fn status_error(
        &self,
        repo: &RepoId,
        revision: Option<&str>,
        url: &Url,
        response: &reqwest::Response,
        attempts: u32,
    ) -> Error {
        let status = response.status();
        let code = header_str(response.headers(), "x-error-code").map(str::to_string);
        let message = header_str(response.headers(), "x-error-message")
            .map(str::to_string)
            .filter(|message| !message.is_empty());
        let token = self.token_source();
        let token_scope = self.config.token_scope;
        let from_hub = self.is_endpoint_origin(url);

        match (status, code.as_deref()) {
            (_, Some("GatedRepo")) => Error::Gated {
                repo: repo.clone(),
                repo_url: self.repo_url(repo),
                request: AccessRequest::from_hub_message(message.as_deref()),
                token,
                token_scope,
            },
            (_, Some("RepoNotFound")) => Error::RepoNotFound {
                repo: repo.clone(),
                token,
                token_scope,
            },
            (_, Some("RevisionNotFound")) => Error::RevisionNotFound {
                repo: repo.clone(),
                revision: revision.unwrap_or_default().to_string(),
            },
            (StatusCode::NOT_FOUND, Some("EntryNotFound")) => Error::EntryNotFound {
                repo: repo.clone(),
                path: url_file_path(url),
            },
            // Without a token the Hub answers 401 for a repository that does not exist and for
            // one that is private, so the two cannot be told apart.
            (StatusCode::UNAUTHORIZED, _) if token.is_none() && from_hub => Error::RepoNotFound {
                repo: repo.clone(),
                token: None,
                token_scope,
            },
            (StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, _) if from_hub => {
                Error::TokenRejected {
                    repo: repo.clone(),
                    status: status.as_u16(),
                    token,
                    token_scope,
                }
            }
            _ => Error::Status {
                repo: repo.clone(),
                status: status.as_u16(),
                attempts,
                message: message.map_or_else(String::new, |message| {
                    format!(": {}", single_line(&message))
                }),
            },
        }
    }
}

impl Error {
    /// A copy of an error that a cache shared between concurrent callers.
    fn duplicate(&self) -> Self {
        match self {
            Error::RepoNotFound {
                repo,
                token,
                token_scope,
            } => Error::RepoNotFound {
                repo: repo.clone(),
                token: token.clone(),
                token_scope: *token_scope,
            },
            Error::RevisionNotFound { repo, revision } => Error::RevisionNotFound {
                repo: repo.clone(),
                revision: revision.clone(),
            },
            Error::EntryNotFound { repo, path } => Error::EntryNotFound {
                repo: repo.clone(),
                path: path.clone(),
            },
            Error::Gated {
                repo,
                repo_url,
                request,
                token,
                token_scope,
            } => Error::Gated {
                repo: repo.clone(),
                repo_url: repo_url.clone(),
                request: *request,
                token: token.clone(),
                token_scope: *token_scope,
            },
            Error::TokenRejected {
                repo,
                status,
                token,
                token_scope,
            } => Error::TokenRejected {
                repo: repo.clone(),
                status: *status,
                token: token.clone(),
                token_scope: *token_scope,
            },
            Error::RateLimited {
                repo,
                reset_hint,
                token,
                token_scope,
            } => Error::RateLimited {
                repo: repo.clone(),
                reset_hint: reset_hint.clone(),
                token: token.clone(),
                token_scope: *token_scope,
            },
            Error::InvalidToken { token } => Error::InvalidToken {
                token: token.clone(),
            },
            Error::Status {
                repo,
                status,
                attempts,
                message,
            } => Error::Status {
                repo: repo.clone(),
                status: *status,
                attempts: *attempts,
                message: message.clone(),
            },
            Error::Request {
                repo,
                endpoint,
                attempts,
                source,
            } => Error::Request {
                repo: repo.clone(),
                endpoint: endpoint.clone(),
                attempts: *attempts,
                source: Arc::clone(source),
            },
            // `reqwest::Error` and `JoinError` are not `Clone`: keep their message.
            Error::TaskStopped { .. }
            | Error::HttpClient { .. }
            | Error::InvalidEndpoint { .. }
            | Error::Shared { .. } => Error::Shared {
                message: self.to_string(),
            },
            Error::UnexpectedResponse { repo, message } => Error::UnexpectedResponse {
                repo: repo.clone(),
                message: message.clone(),
            },
        }
    }
}

/// The `Range` header for `range`.
fn range_header(range: &GetRange) -> String {
    match range {
        // The store never sends an empty range: HTTP cannot express one.
        GetRange::Bounded(range) => {
            format!("bytes={}-{}", range.start, range.end.saturating_sub(1))
        }
        GetRange::Offset(offset) => format!("bytes={offset}-"),
        GetRange::Suffix(length) => format!("bytes=-{length}"),
    }
}

/// The absolute byte range a successful response carries and the size of the file, checked
/// against what was requested. A server that ignored `Range` and returned the whole file, or
/// returned a different range, must not be read as if it had returned the requested bytes.
fn checked_range(
    file: &FileKey,
    requested: Option<&GetRange>,
    response: &reqwest::Response,
    known_size: Option<u64>,
) -> Result<(Range<u64>, u64)> {
    let FileKey { repo, path, .. } = file;
    let status = response.status();
    let Some(requested) = requested else {
        ensure!(
            status == StatusCode::OK,
            UnexpectedResponseSnafu {
                repo: repo.clone(),
                message: format!("a read of '{path}' returned HTTP {status}"),
            }
        );
        let size = response
            .content_length()
            .or(known_size)
            .context(UnexpectedResponseSnafu {
                repo: repo.clone(),
                message: format!("a read of '{path}' returned no Content-Length"),
            })?;
        return Ok((0..size, size));
    };

    ensure!(
        status == StatusCode::PARTIAL_CONTENT,
        UnexpectedResponseSnafu {
            repo: repo.clone(),
            message: format!(
                "a read of {} of '{path}' returned HTTP {status} instead of the requested range",
                range_header(requested)
            ),
        }
    );
    let (start, end_inclusive, size) = response
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_content_range)
        .context(UnexpectedResponseSnafu {
            repo: repo.clone(),
            message: format!("a ranged read of '{path}' returned no valid Content-Range"),
        })?;
    let expected = match requested {
        GetRange::Bounded(range) => range.start..range.end.min(size),
        GetRange::Offset(offset) => *offset..size,
        GetRange::Suffix(length) => size.saturating_sub(*length)..size,
    };
    let returned = start..end_inclusive + 1;
    ensure!(
        returned == expected,
        UnexpectedResponseSnafu {
            repo: repo.clone(),
            message: format!(
                "a read of {} of '{path}' returned bytes {}..{} of {size}",
                range_header(requested),
                returned.start,
                returned.end
            ),
        }
    );
    Ok((returned, size))
}

/// What every attempt of one request sends.
struct HubRequest<'a> {
    repo: &'a RepoId,
    /// The revision the request reads, named by the error when it does not exist.
    revision: Option<&'a str>,
    method: Method,
    url: Url,
    /// The `Range` header of a file read.
    range: Option<String>,
    /// The form body of a `paths-info` lookup.
    form: Option<String>,
}

/// The attempts one request has made, and the backoff before its next.
///
/// A connection failure, a retriable status and a body that breaks off all count against the
/// same [`MAX_ATTEMPTS`].
struct Attempts {
    made: u32,
    backoff: Duration,
}

impl Attempts {
    fn new() -> Self {
        Self {
            made: 0,
            backoff: INITIAL_BACKOFF,
        }
    }

    /// Counts a new attempt, returning its number from 1.
    fn start(&mut self) -> u32 {
        self.made += 1;
        self.made
    }

    fn can_retry(&self) -> bool {
        self.made < MAX_ATTEMPTS
    }

    /// The wait before the next attempt: the backoff, or `at_least` when that is longer.
    fn next_wait(&self, at_least: Option<Duration>) -> Duration {
        at_least.map_or(self.backoff, |wait| wait.max(self.backoff))
    }

    /// Waits before the next attempt, and doubles the backoff for the one after.
    async fn wait(&mut self, at_least: Option<Duration>) {
        tokio::time::sleep(self.next_wait(at_least)).await;
        self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
    }
}

/// A download of `next..end` of a file that resumes after a failed connection.
struct Download {
    hub: Arc<Hub>,
    file: FileKey,
    /// The next byte to deliver.
    next: u64,
    /// The end of the range, exclusive.
    end: u64,
    body: Option<BoxStream<'static, reqwest::Result<Bytes>>>,
    resumes_left: u32,
}

impl Download {
    fn into_stream(self) -> BoxStream<'static, Result<Bytes>> {
        futures::stream::try_unfold(self, |mut download| async move {
            loop {
                if download.next >= download.end {
                    return Ok(None);
                }
                if download.body.is_none() {
                    let range = GetRange::Bounded(download.next..download.end);
                    let (response, _) = download.hub.open(&download.file, Some(&range)).await?;
                    checked_range(&download.file, Some(&range), &response, None)?;
                    download.body = Some(response.bytes_stream().boxed());
                }
                let Some(body) = download.body.as_mut() else {
                    continue;
                };
                let failure = match body.next().await {
                    Some(Ok(chunk)) => {
                        let remaining = download.end - download.next;
                        let take = usize::try_from(remaining).map_or(chunk.len(), |remaining| {
                            remaining.min(chunk.len())
                        });
                        download.next += take as u64;
                        if take == 0 {
                            continue;
                        }
                        return Ok(Some((chunk.slice(..take), download)));
                    }
                    Some(Err(source)) => source.without_url().to_string(),
                    None => format!(
                        "the connection closed {} bytes before the end of the range",
                        download.end - download.next
                    ),
                };
                let FileKey { repo, path, .. } = &download.file;
                ensure!(
                    download.resumes_left > 0,
                    UnexpectedResponseSnafu {
                        repo: repo.clone(),
                        message: format!("the download of '{path}' failed: {failure}"),
                    }
                );
                tracing::debug!(
                    "Resuming the download of '{path}' of Hugging Face {} '{repo}' at byte {} after: {failure}",
                    repo.kind(),
                    download.next
                );
                download.resumes_left -= 1;
                download.body = None;
            }
        })
        .boxed()
    }
}

/// The `rel="next"` page of a paginated listing, `None` on the last page.
///
/// A next page on another origin — a mirror or proxy passing the Hub's own `Link` through —
/// is requested from the configured endpoint, which serves the same paths. A `Link` whose next
/// page cannot be read is an error: treating it as the last page would drop files.
fn next_page(headers: &HeaderMap, endpoint: &Url) -> Result<Option<Url>, String> {
    let Some(link) = headers.get(LINK) else {
        return Ok(None);
    };
    let link = link
        .to_str()
        .map_err(|_| "the listing's Link header is not valid text".to_string())?;
    let Some(target) = link.split(',').find_map(|part| {
        let (target, params) = part.trim().split_once(';')?;
        params
            .split(';')
            .any(|param| matches!(param.trim(), "rel=\"next\"" | "rel=next"))
            .then_some(target.trim())
    }) else {
        return Ok(None);
    };
    let mut url = target
        .strip_prefix('<')
        .and_then(|target| target.strip_suffix('>'))
        .and_then(|target| endpoint.join(target).ok())
        .ok_or_else(|| format!("the listing's next page {target:?} is not a valid URL"))?;
    if url.origin() != endpoint.origin() {
        // A mirror served under a path (`https://host/proxy`) serves the Hub's paths below it.
        let path = format!("{}{}", endpoint.path().trim_end_matches('/'), url.path());
        url.set_path(&path);
        let rebased = url.set_scheme(endpoint.scheme()).is_ok()
            && url.set_host(endpoint.host_str()).is_ok()
            && url.set_port(endpoint.port()).is_ok();
        if !rebased {
            return Err(format!(
                "the listing's next page {target:?} could not be requested from {endpoint}"
            ));
        }
    }
    Ok(Some(url))
}

/// The time until the Hub's rate-limit window resets, from its `RateLimit` header
/// (`"api";r=0;t=55`) or `Retry-After`.
fn rate_limit_reset(headers: &HeaderMap) -> Option<Duration> {
    let from_ratelimit = header_str(headers, "ratelimit").and_then(|value| {
        value
            .split(';')
            .find_map(|part| part.trim().strip_prefix("t="))
            .and_then(|seconds| seconds.trim().parse::<u64>().ok())
    });
    let from_retry_after = headers
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|seconds| seconds.trim().parse::<u64>().ok());
    from_ratelimit.or(from_retry_after).map(Duration::from_secs)
}

/// Parses `bytes {start}-{end}/{size}`.
fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let (range, size) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let (start, end, size) = (
        start.trim().parse().ok()?,
        end.trim().parse().ok()?,
        size.trim().parse().ok()?,
    );
    (start <= end && end < size).then_some((start, end, size))
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

/// The file path of a `resolve` or `tree` URL, for an error message.
fn url_file_path(url: &Url) -> String {
    let segments: Vec<_> = url.path_segments().map_or_default(Iterator::collect);
    let skip = segments
        .iter()
        .position(|segment| matches!(*segment, "resolve" | "tree" | "paths-info"))
        .map_or(segments.len(), |index| index + 2);
    segments
        .iter()
        .skip(skip)
        .map(|segment| {
            percent_encoding::percent_decode_str(segment)
                .decode_utf8_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn single_line(message: &str) -> String {
    message.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn is_transient(error: &reqwest::Error) -> bool {
    error.is_connect() || error.is_timeout() || error.is_request() || error.is_body()
}

fn is_transient_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

/// Whether `error` comes from the redirect guard refusing an address a host resolved to.
fn is_refused(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source())
        .any(<dyn std::error::Error>::is::<DestinationRefused>)
}

/// `host` as a redirect is compared with the endpoint's: `example.com.` and `example.com` name
/// the same host.
fn host_key(host: &str) -> String {
    host.trim_end_matches('.').to_ascii_lowercase()
}

/// `error`, or the refusal of the download of `path` when the redirect guard refused to connect
/// to the host of `url`.
fn refused_download(error: Error, repo: &RepoId, path: &str, url: &Url) -> Error {
    match &error {
        Error::Request { source, .. } if is_refused(source.as_ref()) => {
            redirect_refused(repo, path, url)
        }
        _ => error,
    }
}

/// The refusal of the download of `path` from `url`, a private, loopback, or link-local address.
/// It names only the origin: the rest of a CDN URL carries its signature.
fn redirect_refused(repo: &RepoId, path: &str, url: &Url) -> Error {
    Error::UnexpectedResponse {
        repo: repo.clone(),
        message: format!(
            "the download of '{path}' redirected to {}, a private, loopback, or link-local address, which was not followed. If the Hub serves files from an internal host on purpose, set {}=true",
            url.origin().ascii_serialization(),
            ssrf::ALLOW_PRIVATE_HOSTS_ENV
        ),
    }
}

/// Whether a file read may follow a redirect to `location`: bytes from an https Hub are never
/// fetched in cleartext.
fn redirect_allowed(endpoint: &Url, location: &Url) -> bool {
    location.scheme() == "https" || (endpoint.scheme() == "http" && location.scheme() == "http")
}

/// Whether `revision` is a full commit SHA, which names an immutable snapshot.
#[must_use]
pub fn is_commit_sha(revision: &str) -> bool {
    revision.len() == 40 && revision.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(value: &str) -> Url {
        Url::parse(value).expect("a valid URL")
    }

    #[test]
    fn content_range_is_parsed_and_validated() {
        assert_eq!(
            parse_content_range("bytes 0-15/20470363"),
            Some((0, 15, 20_470_363))
        );
        assert_eq!(parse_content_range("bytes 7-7/8"), Some((7, 7, 8)));
        for invalid in [
            "bytes 9-3/20",
            "bytes 0-20/20",
            "bytes */20",
            "bytes 0-1",
            "items 0-1/2",
            "",
        ] {
            assert_eq!(parse_content_range(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn the_next_page_is_requested_from_the_endpoint() {
        let endpoint = url("https://hf-mirror.example");
        let next = |link: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert(LINK, HeaderValue::from_static(link));
            next_page(&headers, &endpoint).map(|page| page.map(|u| u.to_string()))
        };
        assert_eq!(
            next("<https://hf-mirror.example/api/datasets/o/d/tree/main?cursor=abc>; rel=\"next\""),
            Ok(Some(
                "https://hf-mirror.example/api/datasets/o/d/tree/main?cursor=abc".to_string()
            ))
        );
        // A mirror passing the Hub's own link through: the same page, from the mirror.
        assert_eq!(
            next("<https://huggingface.co/api/datasets/o/d/tree/main?cursor=abc>; rel=\"next\""),
            Ok(Some(
                "https://hf-mirror.example/api/datasets/o/d/tree/main?cursor=abc".to_string()
            ))
        );
        assert_eq!(
            next("<https://hf-mirror.example/x>; rel=\"prev\""),
            Ok(None)
        );
        assert_eq!(next_page(&HeaderMap::new(), &endpoint), Ok(None));
        // A mirror under a path keeps it.
        let proxy = url("https://artifacts.example/api/huggingfaceml/hf-remote");
        let mut headers = HeaderMap::new();
        headers.insert(
            LINK,
            HeaderValue::from_static(
                "<https://huggingface.co/api/datasets/o/d/tree/main?cursor=abc>; rel=\"next\"",
            ),
        );
        assert_eq!(
            next_page(&headers, &proxy).map(|page| page.map(|u| u.to_string())),
            Ok(Some(
                "https://artifacts.example/api/huggingfaceml/hf-remote/api/datasets/o/d/tree/main?cursor=abc"
                    .to_string()
            ))
        );
        assert_eq!(
            next("https://hf-mirror.example/x; rel=\"next\""),
            Err(
                "the listing's next page \"https://hf-mirror.example/x\" is not a valid URL"
                    .to_string()
            )
        );
    }

    #[test]
    fn the_rate_limit_reset_comes_from_the_hub_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("ratelimit", HeaderValue::from_static("\"api\";r=0;t=55"));
        assert_eq!(rate_limit_reset(&headers), Some(Duration::from_secs(55)));
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static("7"));
        assert_eq!(rate_limit_reset(&headers), Some(Duration::from_secs(7)));
        assert_eq!(rate_limit_reset(&HeaderMap::new()), None);
    }

    #[test]
    fn a_read_never_follows_an_https_hub_to_cleartext() {
        let hub = url("https://huggingface.co");
        assert!(redirect_allowed(
            &hub,
            &url("https://cas-bridge.xethub.hf.co/x")
        ));
        assert!(!redirect_allowed(
            &hub,
            &url("http://cas-bridge.xethub.hf.co/x")
        ));
        let loopback = url("http://127.0.0.1:8080");
        assert!(redirect_allowed(
            &loopback,
            &url("http://localhost:9000/blob")
        ));
        assert!(!redirect_allowed(&loopback, &url("ftp://localhost/blob")));
    }

    #[test]
    fn hub_urls_keep_every_component_in_its_own_segment() {
        let hub = Hub::new(
            HubConfig {
                endpoint: url("https://huggingface.co"),
                token: None,
                token_scope: TokenScope::Any,
            },
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("a runtime")
                .handle()
                .clone(),
        )
        .expect("a Hub client");
        let repo = RepoId::dataset("o", "d").expect("a valid repository");
        assert_eq!(
            hub.api_url(
                &repo,
                &["tree"],
                "refs/convert/parquet",
                "a b/c%d#e?.parquet"
            )
            .as_str(),
            "https://huggingface.co/api/datasets/o/d/tree/refs%2Fconvert%2Fparquet/a%20b/c%25d%23e%3F.parquet"
        );
        assert_eq!(
            hub.resolve_url(
                &repo,
                "e6281661ce1c48d982bc483cf8a173c1bbeb5d31",
                "plain_text/x.parquet"
            )
            .as_str(),
            "https://huggingface.co/datasets/o/d/resolve/e6281661ce1c48d982bc483cf8a173c1bbeb5d31/plain_text/x.parquet"
        );

        // A model repository sits at the root of the Hub; a space under `spaces/`.
        let model = RepoId::new(RepoType::Model, "o", "m").expect("a valid repository");
        assert_eq!(
            hub.api_url(&model, &["revision"], "main", "").as_str(),
            "https://huggingface.co/api/models/o/m/revision/main"
        );
        assert_eq!(
            hub.resolve_url(
                &model,
                "e6281661ce1c48d982bc483cf8a173c1bbeb5d31",
                "config.json"
            )
            .as_str(),
            "https://huggingface.co/o/m/resolve/e6281661ce1c48d982bc483cf8a173c1bbeb5d31/config.json"
        );
        assert_eq!(hub.repo_url(&model), "https://huggingface.co/o/m");
        let space = RepoId::new(RepoType::Space, "o", "s").expect("a valid repository");
        assert_eq!(
            hub.resolve_url(
                &space,
                "e6281661ce1c48d982bc483cf8a173c1bbeb5d31",
                "a/b.txt"
            )
            .as_str(),
            "https://huggingface.co/spaces/o/s/resolve/e6281661ce1c48d982bc483cf8a173c1bbeb5d31/a/b.txt"
        );
        assert_eq!(hub.repo_url(&space), "https://huggingface.co/spaces/o/s");
        assert_eq!(hub.repo_url(&repo), "https://huggingface.co/datasets/o/d");
    }
}
