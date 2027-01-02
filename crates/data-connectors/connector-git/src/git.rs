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

use async_trait::async_trait;
use globset::GlobSet;
use sha2::{Digest, Sha256};
use snafu::{ResultExt, Snafu, ensure};
use std::collections::HashSet;
use std::ffi::CStr;
use std::fmt::Write as _;
use std::hash::{BuildHasher, RandomState};
use std::process::Command;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use std::{path::Path, sync::Arc};
use url::Url;

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BooleanBufferBuilder, Int64Builder, RecordBatch, StringBuilder,
        TimestampMillisecondBuilder,
    },
    buffer::BooleanBuffer,
    datatypes::{DataType, Field, Schema, SchemaRef},
    error::ArrowError,
};
use data_components::{arrow::write::MemTable, rate_limit::RateLimiter};
use datafusion::{
    catalog::Session,
    common::{DFSchema, Statistics, stats::Precision, tree_node::TreeNodeRecursion},
    datasource::{TableProvider, TableType},
    error::DataFusionError,
    execution::TaskContext,
    logical_expr::{
        Between, BinaryExpr, Expr, Like, Operator, TableProviderFilterPushDown, expr::InList,
        utils::conjunction,
    },
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PhysicalExpr, PlanProperties,
        SendableRecordBatchStream,
        execution_plan::{Boundedness, EmissionType},
        metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput},
        statistics::StatisticsArgs,
        stream::RecordBatchReceiverStream,
    },
};
use git2::{
    ConfigLevel, Cred, CredentialType, FetchOptions, Oid, RemoteCallbacks, Repository,
    TreeWalkResult,
};
use std::path::PathBuf;
use tokio::{sync::Semaphore, task};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to process Git repository data: {source}"))]
    UnableToConstructRecordBatchError { source: arrow::error::ArrowError },

    #[snafu(display("Failed to access Git repository: {source}"))]
    GitError { source: git2::Error },

    #[snafu(display(
        "Authentication failed for Git repository {repo_url}: {source}. Verify the credentials and ensure the host is reachable."
    ))]
    AuthenticationFailed {
        repo_url: String,
        source: git2::Error,
    },

    #[snafu(display("Failed to read file from Git repository: {source}"))]
    IoError { source: std::io::Error },

    #[snafu(display("Invalid Git connector configuration: {message}"))]
    InvalidConfiguration { message: String },

    #[snafu(display(
        "The `cache_path` directory '{cache_path}' holds a clone of {cached_url}, not of {repo_url}. Set `cache_path` to a directory of its own for this repository, or delete '{cache_path}' to clone again. See https://spiceai.org/docs/components/data-connectors/git"
    ))]
    CacheHoldsAnotherRepository {
        cache_path: String,
        cached_url: String,
        repo_url: String,
    },

    #[snafu(display(
        "The `cache_path` directory '{cache_path}' holds a Git repository with no `origin` remote, so it cannot be used as the clone of {repo_url}. Set `cache_path` to a directory of its own for this repository, or delete '{cache_path}' to clone again. See https://spiceai.org/docs/components/data-connectors/git"
    ))]
    CacheHoldsUnknownRepository {
        cache_path: String,
        repo_url: String,
    },

    #[snafu(display("Failed to spawn blocking task: {source}"))]
    SpawnBlockingError { source: tokio::task::JoinError },

    #[snafu(display(
        "Git connector has been disabled after a permanent error. Check the logs for the initial failure and update the configuration before retrying."
    ))]
    ConnectorDisabled,

    #[snafu(display(
        "git-lfs CLI is not available on PATH. Install git-lfs (https://git-lfs.com) or disable `enable_lfs`."
    ))]
    GitLfsMissing,

    #[snafu(display("git-lfs {operation} failed: {message}"))]
    GitLfsFailed { operation: String, message: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Represents a file entry in a Git repository with version information
#[derive(Debug, Clone)]
pub struct GitFileEntry {
    pub name: String,
    pub path: String,
    pub size: i64,
    pub sha: String,
    pub mode: String,
    pub tree_sha: String,
    pub commit_sha: Option<String>,
    pub version: Option<String>,
    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub content: Option<String>,
}

pub const DEFAULT_MAX_FILES: usize = 5_000;
const MAX_FILES_HARD_CAP: usize = 50_000;
pub const DEFAULT_MAX_FILE_BYTES: usize = 512 * 1024; // 512 KiB
const MAX_FILE_BYTES_HARD_CAP: usize = 5 * 1024 * 1024; // 5 MiB
/// A batch ends once it holds this much file content, whatever its number of rows, so the memory of
/// a scan does not grow with the size of the files.
const MAX_BATCH_CONTENT_BYTES: usize = 8 * 1024 * 1024; // 8 MiB
/// Rows per batch where no session sets a batch size.
const DEFAULT_BATCH_ROWS: usize = 8192;
pub const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 4;
pub const DEFAULT_MAX_RETRIES: u32 = 3;
/// The hexadecimal digits of a full commit SHA.
const FULL_SHA_LEN: usize = 40;
const RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(500);
const RETRY_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Matches `Authorization: <scheme>[ <value>]` header strings that a
/// subprocess may emit, so we can redact the credential before surfacing
/// stderr to users. The pattern is a compile-time constant, so the
/// `unreachable!()` arm is unreachable in practice — it only exists to
/// satisfy the project-wide ban on `unwrap`/`expect` in non-test code.
static AUTH_HEADER_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r"(?i)(Authorization\s*:\s*)(\S+\s+)?\S+")
        .unwrap_or_else(|e| unreachable!("AUTH_HEADER_RE pattern must compile: {e}"))
});

/// Global map of per-cache-path mutexes. Every mutator of a given on-disk
/// Git cache holds the corresponding mutex for the duration of the operation
/// so that concurrent clone/fetch/checkout calls targeting the same cache do
/// not corrupt the working tree.
///
/// Backed by a `DashMap` with sharded internal locking so `cache_mutex_for`
/// can be called from async code without risking a Tokio worker stall on
/// the outer map — only the (very brief) shard-local lock is ever held.
static GIT_CACHE_MUTEXES: std::sync::LazyLock<
    dashmap::DashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// Strip any `userinfo` (`user[:password]@`) component from a Git URL so it
/// is safe to log or use as a map key. Returns the original string when the
/// input is not a parseable standard URL (e.g. `git@host:org/repo` SSH
/// shorthand, which does not contain a password component).
#[must_use]
pub fn sanitize_repo_url(url: &str) -> String {
    if let Ok(mut parsed) = Url::parse(url) {
        let had_userinfo = !parsed.username().is_empty() || parsed.password().is_some();
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
        if had_userinfo {
            return parsed.to_string();
        }
    }
    url.to_string()
}

/// RAII guard that holds the `inflight_operations` counter at +1 for its
/// lifetime and atomically decrements it on drop. Using a guard rather than
/// manual increment/decrement makes the metric cancellation-safe — if the
/// surrounding future is dropped before completing, the counter still
/// returns to its prior value.
struct InflightGuard {
    counter: Arc<AtomicU64>,
}

impl InflightGuard {
    fn enter(counter: Arc<AtomicU64>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self { counter }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Per-clone locks held while one file's content is loaded, and never while waiting for the reader
/// of a stream. A small file can be stored as a delta of a far larger one, which loading it reads
/// into memory, so concurrent scans of a clone load one file at a time.
static BLOB_LOAD_LOCKS: std::sync::LazyLock<
    dashmap::DashMap<PathBuf, Arc<parking_lot::Mutex<()>>>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);

fn blob_load_lock_for(path: &Path) -> Arc<parking_lot::Mutex<()>> {
    Arc::clone(
        BLOB_LOAD_LOCKS
            .entry(path.to_path_buf())
            .or_default()
            .value(),
    )
}

fn cache_mutex_for(path: &Path) -> Arc<tokio::sync::Mutex<()>> {
    Arc::<tokio::sync::Mutex<()>>::clone(
        GIT_CACHE_MUTEXES
            .entry(path.to_path_buf())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value(),
    )
}

/// Backoff strategy for retries on transient Git operation failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackoffMethod {
    Exponential,
    Fibonacci,
}

impl BackoffMethod {
    pub fn parse(value: &str) -> std::result::Result<Self, String> {
        match value.to_ascii_lowercase().as_str() {
            "exponential" => Ok(Self::Exponential),
            "fibonacci" => Ok(Self::Fibonacci),
            other => Err(format!(
                "invalid backoff_method '{other}'. Expected 'exponential' or 'fibonacci'."
            )),
        }
    }
}

/// Authentication material used to connect to a remote Git repository.
///
/// All fields are optional. The struct's own `Default` leaves `ssh_use_agent`
/// at `false`; the runtime connector flips that to `true` by default so an
/// operator who configures neither an ssh key nor explicit credentials falls
/// through to the running user's `ssh-agent`. If you construct this struct
/// directly (for tests, or when embedding the connector programmatically),
/// set `ssh_use_agent = true` when you want the agent-fallback behavior.
///
/// The struct stores secret material (passwords, tokens, passphrases), so the
/// `Debug` implementation is manually redacted and must never be changed to a
/// `derive(Debug)` that would print the underlying strings.
#[derive(Default, Clone)]
pub struct GitCredentials {
    /// Username for HTTP(S) basic authentication.
    pub username: Option<String>,
    /// Password or personal access token for HTTP(S) basic authentication.
    pub password: Option<String>,
    /// Personal access token (equivalent to `username = "x-access-token"`).
    pub token: Option<String>,
    /// Path to an SSH private key file.
    pub ssh_key_path: Option<PathBuf>,
    /// Optional passphrase for the SSH private key.
    pub ssh_passphrase: Option<String>,
    /// When `true`, attempt authentication against the running `ssh-agent`.
    pub ssh_use_agent: bool,
}

impl std::fmt::Debug for GitCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitCredentials")
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("ssh_key_path", &self.ssh_key_path)
            .field(
                "ssh_passphrase",
                &self.ssh_passphrase.as_ref().map(|_| "<redacted>"),
            )
            .field("ssh_use_agent", &self.ssh_use_agent)
            .finish()
    }
}

impl GitCredentials {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.username.is_none()
            && self.password.is_none()
            && self.token.is_none()
            && self.ssh_key_path.is_none()
            && !self.ssh_use_agent
    }
}

/// Configuration used when tuning retry and concurrency behavior for the
/// connector. Produced by the runtime factory from user-facing parameters.
#[derive(Debug, Clone)]
pub struct GitResilienceConfig {
    pub max_retries: u32,
    pub backoff: BackoffMethod,
    /// Optional semaphore that bounds concurrent network operations.
    pub semaphore: Option<Arc<Semaphore>>,
    /// When `true`, the connector will permanently disable itself after a
    /// non-retryable error (e.g. authentication failure).
    pub disable_on_permanent_error: bool,
    /// Counter updated whenever a network operation is in flight. Exposed via
    /// the runtime metrics endpoint as `inflight_operations`.
    pub inflight: Arc<AtomicU64>,
    /// Latched flag tracking whether the connector is disabled. Shared with
    /// the runtime factory so the state can be observed.
    pub disabled: Arc<AtomicBool>,
}

impl Default for GitResilienceConfig {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_MAX_RETRIES,
            backoff: BackoffMethod::Exponential,
            semaphore: None,
            disable_on_permanent_error: true,
            inflight: Arc::new(AtomicU64::new(0)),
            disabled: Arc::new(AtomicBool::new(false)),
        }
    }
}

pub struct GitTableConfig {
    pub fetch_content: bool,
    pub rate_limiter: Arc<dyn RateLimiter>,
    pub cache_path: Option<PathBuf>,
    pub max_files: usize,
    pub max_file_bytes: usize,
    pub credentials: GitCredentials,
    pub enable_lfs: bool,
    pub resilience: GitResilienceConfig,
}

impl std::fmt::Debug for GitTableConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitTableConfig")
            .field("fetch_content", &self.fetch_content)
            .field("cache_path", &self.cache_path)
            .field("max_files", &self.max_files)
            .field("max_file_bytes", &self.max_file_bytes)
            .field("credentials", &self.credentials)
            .field("enable_lfs", &self.enable_lfs)
            .field("resilience", &self.resilience)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct GitTableProvider {
    client: GitClient,
    schema: SchemaRef,
    include: Option<Arc<GlobSet>>,
    fetch_content: bool,
    max_files: usize,
}

impl GitTableProvider {
    pub async fn new(
        repo_url: &str,
        reference: Option<&str>,
        include: Option<Arc<GlobSet>>,
        config: GitTableConfig,
    ) -> Result<Self> {
        let GitTableConfig {
            fetch_content,
            rate_limiter,
            cache_path,
            max_files,
            max_file_bytes,
            credentials,
            enable_lfs,
            resilience,
        } = config;

        let requested_max_files = max_files;
        let max_files = max_files.clamp(1, MAX_FILES_HARD_CAP);
        if max_files != requested_max_files {
            tracing::warn!(
                "Requested max_files {} exceeds hard cap {}, clamping to {}",
                requested_max_files,
                MAX_FILES_HARD_CAP,
                max_files
            );
        }
        let requested_max_file_bytes = max_file_bytes;
        let max_file_bytes = max_file_bytes.clamp(1, MAX_FILE_BYTES_HARD_CAP);
        if max_file_bytes != requested_max_file_bytes {
            tracing::warn!(
                "Requested max_file_bytes {} exceeds hard cap {}, clamping to {}",
                requested_max_file_bytes,
                MAX_FILE_BYTES_HARD_CAP,
                max_file_bytes
            );
        }

        let client = GitClient::new(
            repo_url,
            reference,
            rate_limiter,
            cache_path,
            max_file_bytes,
            credentials,
            enable_lfs,
            resilience,
        )?;

        let mut fields = vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("path", DataType::Utf8, true),
            Field::new("size", DataType::Int64, true),
            Field::new("sha", DataType::Utf8, true),
            Field::new("mode", DataType::Utf8, true),
            Field::new("tree_sha", DataType::Utf8, true),
            Field::new("commit_sha", DataType::Utf8, true),
            Field::new("version", DataType::Utf8, true),
            Field::new(
                "created_at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                true,
            ),
            Field::new(
                "updated_at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                true,
            ),
        ];

        if fetch_content {
            fields.push(Field::new("content", DataType::Utf8, true));
        }

        let schema = Arc::new(Schema::new(fields));

        // Validate configuration by fetching a small sample
        client
            .fetch_files(Some(1), None, false, Arc::clone(&schema))
            .await?;

        Ok(Self {
            client,
            schema,
            include,
            fetch_content,
            max_files,
        })
    }
}

#[async_trait]
impl TableProvider for GitTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> std::result::Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        // `Inexact`, because a scan with Git LFS enabled returns every file.
        Ok(filters
            .iter()
            .map(|filter| {
                if selects_files(filter, &self.schema) {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let effective_limit = limit.unwrap_or(self.max_files).min(self.max_files);

        // LFS content comes from the working tree, which a scan of another reference on the same
        // clone checks out anew. Those rows are read here, under the lock on the clone.
        if self.client.enable_lfs {
            let batches = self
                .client
                .fetch_files(
                    Some(effective_limit),
                    self.include.clone(),
                    self.fetch_content,
                    Arc::clone(&self.schema),
                )
                .await
                .boxed()
                .map_err(DataFusionError::External)?;
            let table = MemTable::try_new(Arc::clone(&self.schema), vec![batches])?;
            return table.scan(state, projection, filters, limit).await;
        }

        let reads = |column: &str| {
            projection.is_none_or(|indices| {
                indices
                    .iter()
                    .any(|&index| self.schema.field(index).name() == column)
            })
        };
        let mut options = ReadOptions {
            limit: Some(effective_limit),
            include: self.include.clone(),
            fetch_content: self.fetch_content && reads("content"),
            fetch_timestamps: reads("created_at") || reads("updated_at"),
            max_file_bytes: self.client.max_file_bytes,
            lfs_content_root: None,
            batch_rows: state.config().batch_size(),
            blob_load_lock: blob_load_lock_for(&self.client.cache_path),
            selected: None,
        };
        let filter = conjunction(
            filters
                .iter()
                .filter(|filter| selects_files(filter, &self.schema))
                .cloned(),
        )
        .map(|filter| {
            state.create_physical_expr(filter, &DFSchema::try_from(Arc::clone(&self.schema))?)
        })
        .transpose()?;
        if filter.is_some() {
            // `max_files` bounds the files the walk visits, whether or not the filter selects them.
            // The query's limit counts selected files, so it does not bound the walk.
            options.limit = Some(self.max_files);
        }
        let (commit, mut rows, selected) = self
            .client
            .resolve_commit(&options, &self.schema, filter.clone())
            .await
            .boxed()
            .map_err(DataFusionError::External)?;
        if let Some(selected) = selected {
            // The walk ends at the last selected file.
            options.limit = Some(selected.set_indices().last().map_or(0, |last| last + 1));
            rows = selected.count_set_bits();
            options.selected = Some(selected);
        }
        Ok(Arc::new(GitExec::try_new(
            &self.client,
            commit,
            rows,
            filter.map(|filter| filter.to_string()),
            options,
            Arc::clone(&self.schema),
            projection.map(<[usize]>::to_vec),
        )?))
    }
}

/// What a scan reads from each file of a commit, and how it groups the rows.
#[derive(Debug, Clone)]
struct ReadOptions {
    limit: Option<usize>,
    include: Option<Arc<GlobSet>>,
    /// Read each file's text. The `content` column is NULL otherwise.
    fetch_content: bool,
    /// Walk the history for each file's `created_at` and `updated_at`, which are NULL otherwise.
    fetch_timestamps: bool,
    max_file_bytes: usize,
    /// The working tree to read sizes and content from when Git LFS is enabled, instead of the
    /// blobs, which hold LFS pointers.
    lfs_content_root: Option<PathBuf>,
    batch_rows: usize,
    /// See [`BLOB_LOAD_LOCKS`].
    blob_load_lock: Arc<parking_lot::Mutex<()>>,
    /// Which of the files the walk would otherwise return to read, in the order it visits them.
    selected: Option<BooleanBuffer>,
}

/// Whether `filter` compares only what a commit's tree says about a file with constants, so that it
/// can be evaluated before the scan reads the file's text or history.
///
/// It accepts only expressions that cannot fail, because the scan evaluates them for files that
/// another part of the query's filter might leave out.
fn selects_files(filter: &Expr, schema: &Schema) -> bool {
    let column_type = |expr: &Expr| match expr {
        Expr::Column(column)
            if !matches!(
                column.name.as_str(),
                "content" | "created_at" | "updated_at"
            ) =>
        {
            schema
                .field_with_name(&column.name)
                .ok()
                .map(|field| field.data_type().clone())
        }
        _ => None,
    };
    let compares = |column: &Expr, constant: &Expr| {
        column_type(column).is_some_and(
            |data_type| matches!(constant, Expr::Literal(value, _) if value.data_type() == data_type),
        )
    };
    match filter {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And | Operator::Or => {
                selects_files(left, schema) && selects_files(right, schema)
            }
            Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq => compares(left, right) || compares(right, left),
            _ => false,
        },
        Expr::Not(inner) => selects_files(inner, schema),
        Expr::Like(Like {
            expr,
            pattern,
            escape_char: None,
            ..
        }) => compares(expr, pattern),
        Expr::InList(InList { expr, list, .. }) => {
            !list.is_empty() && list.iter().all(|value| compares(expr, value))
        }
        Expr::Between(Between {
            expr, low, high, ..
        }) => compares(expr, low) && compares(expr, high),
        _ => false,
    }
}

/// Streams the files of one commit from the local clone.
///
/// It reads only Git objects, which never change and which a fetch only adds to, so it does not hold
/// the lock on the clone. Holding it while waiting for the reader of the stream would deadlock a
/// query that reads two datasets of one clone in turn.
#[derive(Debug)]
struct GitExec {
    repo_url: String,
    cache_path: PathBuf,
    commit: Oid,
    /// The rows the scan returns. A commit never changes, so the count is exact.
    ///
    /// Without it, `DataFusion` spreads the stream over partitions with a `RepartitionExec`, which
    /// gathers rows until it has a full batch of them however large they are, so it would hold the
    /// content of every file.
    rows: usize,
    /// The filter that chose `options.selected`, as `EXPLAIN` shows it.
    filter: Option<String>,
    options: ReadOptions,
    schema: SchemaRef,
    projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl GitExec {
    fn try_new(
        client: &GitClient,
        commit: Oid,
        rows: usize,
        filter: Option<String>,
        options: ReadOptions,
        schema: SchemaRef,
        projection: Option<Vec<usize>>,
    ) -> datafusion::error::Result<Self> {
        let projected_schema = match &projection {
            Some(indices) => Arc::new(schema.project(indices)?),
            None => Arc::clone(&schema),
        };
        Ok(Self {
            repo_url: sanitize_repo_url(&client.repo_url),
            cache_path: client.cache_path.clone(),
            commit,
            rows,
            filter,
            options,
            schema,
            projection,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for GitExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GitExec: repository={}, commit={}",
            self.repo_url, self.commit
        )?;
        if let Some(limit) = self.options.limit {
            write!(f, ", limit={limit}")?;
        }
        if let Some(filter) = &self.filter {
            write!(f, ", filter={filter}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for GitExec {
    fn name(&self) -> &'static str {
        "GitExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>,
    ) -> datafusion::error::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> datafusion::error::Result<Arc<Statistics>> {
        let mut statistics = Statistics::new_unknown(&self.schema());
        statistics.num_rows = Precision::Exact(self.rows);
        Ok(Arc::new(statistics))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        let mut builder = RecordBatchReceiverStream::builder(self.schema(), 1);
        let tx = builder.tx();
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let cache_path = self.cache_path.clone();
        let commit = self.commit;
        let options = self.options.clone();
        let schema = Arc::clone(&self.schema);
        let projection = self.projection.clone();

        builder.spawn_blocking(move || {
            let repo = Repository::open(&cache_path)
                .context(GitSnafu)
                .boxed()
                .map_err(DataFusionError::External)?;
            // A blocking task cannot be aborted, so the walk asks whether its reader is gone.
            let stopped = || tx.is_closed();
            GitClient::read_commit(&repo, commit, &options, &schema, &stopped, |batch| {
                let batch = match &projection {
                    Some(indices) => batch
                        .project(indices)
                        .context(UnableToConstructRecordBatchSnafu)?,
                    None => batch,
                };
                // The send fails once the query stops reading, which ends the walk.
                Ok(tx.blocking_send(Ok(batch.record_output(&metrics))).is_ok())
            })
            .boxed()
            .map_err(DataFusionError::External)
        });

        Ok(builder.build())
    }
}

#[derive(Clone)]
pub struct GitClient {
    repo_url: String,
    reference: Option<String>,
    cache_path: PathBuf,
    rate_limiter: Arc<dyn RateLimiter>,
    max_file_bytes: usize,
    credentials: GitCredentials,
    enable_lfs: bool,
    resilience: GitResilienceConfig,
}

impl std::fmt::Debug for GitClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitClient")
            .field("repo_url", &sanitize_repo_url(&self.repo_url))
            .field("reference", &self.reference)
            .field("cache_path", &self.cache_path)
            .field("max_file_bytes", &self.max_file_bytes)
            .field("credentials", &self.credentials)
            .field("enable_lfs", &self.enable_lfs)
            .field("resilience", &self.resilience)
            .finish_non_exhaustive()
    }
}

impl GitClient {
    #[expect(
        clippy::too_many_arguments,
        reason = "credentials and resilience config would otherwise clutter every call site; keeping one builder for clarity"
    )]
    pub fn new(
        repo_url: &str,
        reference: Option<&str>,
        rate_limiter: Arc<dyn RateLimiter>,
        cache_path: Option<PathBuf>,
        max_file_bytes: usize,
        credentials: GitCredentials,
        enable_lfs: bool,
        resilience: GitResilienceConfig,
    ) -> Result<Self> {
        Self::validate_repo_url(repo_url)?;
        if let Some(reference) = reference
            && !is_valid_reference(reference)
        {
            return Err(unresolved_reference(reference));
        }

        let cache_path = cache_path.unwrap_or_else(|| {
            std::env::temp_dir()
                .join("spice_git_cache")
                .join(default_cache_dir_name(repo_url))
        });

        Ok(Self {
            repo_url: repo_url.to_string(),
            reference: reference.map(ToString::to_string),
            cache_path,
            rate_limiter,
            max_file_bytes,
            credentials,
            enable_lfs,
            resilience,
        })
    }

    fn validate_repo_url(repo_url: &str) -> Result<()> {
        if repo_url.trim().is_empty() {
            return Err(Error::InvalidConfiguration {
                message: "Repository URL cannot be empty".to_string(),
            });
        }

        if repo_url.starts_with("git@") {
            let parts: Vec<&str> = repo_url.split(':').collect();
            if parts.len() != 2 {
                return Err(Error::InvalidConfiguration {
                    message: "Invalid SSH repository URL. Expected format git@host:org/repo"
                        .to_string(),
                });
            }
            let host = parts[0].trim_start_matches("git@");
            let path = parts[1];
            if host.is_empty() || path.is_empty() {
                return Err(Error::InvalidConfiguration {
                    message: "Invalid SSH repository URL. Expected format git@host:org/repo"
                        .to_string(),
                });
            }
            return Ok(());
        }

        let parsed = Url::parse(repo_url).map_err(|e| Error::InvalidConfiguration {
            message: format!("Invalid repository URL {repo_url}: {e}"),
        })?;

        match parsed.scheme() {
            "https" | "http" | "ssh" | "git+ssh" | "git" => Ok(()),
            "file" => {
                if let Some(host) = parsed.host_str()
                    && !host.is_empty()
                    && host != "localhost"
                {
                    return Err(Error::InvalidConfiguration {
                        message: format!(
                            "File Git URLs must reference local paths. Host '{host}' is not supported"
                        ),
                    });
                }

                let path = parsed.path();
                if path.is_empty() {
                    return Err(Error::InvalidConfiguration {
                        message: "File Git URLs must include an absolute path".to_string(),
                    });
                }

                if !Path::new(path).is_absolute() {
                    return Err(Error::InvalidConfiguration {
                        message: format!("File Git URL {repo_url} must contain an absolute path"),
                    });
                }

                Ok(())
            }
            other => Err(Error::InvalidConfiguration {
                message: format!(
                    "Unsupported Git URL scheme '{other}'. Only https, http, ssh, git+ssh, git://, git@host:repo, or file:// are allowed"
                ),
            }),
        }
    }

    /// Fetch options for the configured remote. While the connector has an HTTP(S) user name
    /// and password or token, libgit2 follows no redirect to another host: it would answer that
    /// host's authentication challenge with the remote's credentials. A redirect within the
    /// remote's host, such as a renamed repository, is still followed.
    fn fetch_options<'cb>(
        callbacks: RemoteCallbacks<'cb>,
        credentials: &GitCredentials,
    ) -> FetchOptions<'cb> {
        let mut options = FetchOptions::new();
        options.remote_callbacks(callbacks);
        if basic_auth_parts(credentials).is_some() {
            options.follow_redirects(git2::RemoteRedirect::None);
        }
        options
    }

    /// The options of a fetch of one reference. Tags are not followed: they
    /// would add refs and objects outside the requested history.
    fn fetch_options_without_tags(credentials: &GitCredentials) -> FetchOptions<'static> {
        let mut options = Self::fetch_options(Self::remote_callbacks(credentials), credentials);
        options.download_tags(git2::AutotagOption::None);
        options
    }

    fn resolve_credentials(
        credentials: &GitCredentials,
        username_from_url: Option<&str>,
        allowed_types: CredentialType,
    ) -> std::result::Result<Cred, git2::Error> {
        // SSH public-key authentication is always attempted first when the
        // remote requests it — libgit2 calls the credentials callback once per
        // accepted credential type, and userpass-plaintext can be a fallback.
        if allowed_types.contains(CredentialType::SSH_KEY) {
            let user = credentials
                .username
                .as_deref()
                .or(username_from_url)
                .unwrap_or("git");
            if let Some(ref key_path) = credentials.ssh_key_path {
                let passphrase = credentials.ssh_passphrase.as_deref();
                return Cred::ssh_key(user, None, key_path.as_path(), passphrase);
            }
            // Agent fallback is controlled solely by the `ssh_use_agent`
            // configuration. We do *not* fall back to the agent based on the
            // URL shape alone, because that would let the host agent's
            // identities leak in even when the operator explicitly set
            // `ssh_use_agent = false` to require a specific key.
            if credentials.ssh_use_agent {
                return Cred::ssh_key_from_agent(user);
            }
        }

        if allowed_types.contains(CredentialType::USERNAME) {
            let user = credentials
                .username
                .as_deref()
                .or(username_from_url)
                .unwrap_or("git");
            return Cred::username(user);
        }

        if allowed_types.contains(CredentialType::USER_PASS_PLAINTEXT) {
            let (user, pass) = if let Some(token) = credentials.token.as_deref() {
                (
                    credentials.username.as_deref().unwrap_or("x-access-token"),
                    token,
                )
            } else if let Some(password) = credentials.password.as_deref() {
                (credentials.username.as_deref().unwrap_or("git"), password)
            } else {
                return Err(git2::Error::new(
                    git2::ErrorCode::Auth,
                    git2::ErrorClass::Http,
                    "HTTP authentication required but no credentials were provided",
                ));
            };
            return Cred::userpass_plaintext(user, pass);
        }

        if allowed_types.contains(CredentialType::DEFAULT) {
            return Cred::default();
        }

        Err(git2::Error::from_str("unsupported credential type"))
    }

    /// Evaluate the configured retry/backoff policy and return the delay to
    /// wait before the next attempt.
    fn backoff_delay(&self, attempt: u32) -> Duration {
        let factor_u64: u64 = match self.resilience.backoff {
            BackoffMethod::Exponential => 2u64.saturating_pow(attempt),
            BackoffMethod::Fibonacci => {
                let (mut a, mut b) = (1u64, 1u64);
                for _ in 0..attempt {
                    let next = a.saturating_add(b);
                    a = b;
                    b = next;
                }
                b
            }
        };
        let factor = u32::try_from(factor_u64).unwrap_or(u32::MAX);
        RETRY_INITIAL_BACKOFF
            .saturating_mul(factor)
            .min(RETRY_MAX_BACKOFF)
    }

    fn is_permanent_error(err: &git2::Error) -> bool {
        use git2::ErrorClass;
        use git2::ErrorCode;

        match err.code() {
            ErrorCode::Auth | ErrorCode::Certificate => true,
            _ => {
                matches!(err.class(), ErrorClass::Http | ErrorClass::Ssh)
                    && err.message().to_ascii_lowercase().contains("403")
            }
        }
    }

    /// Open (or create) the cache repository, bring the configured reference
    /// up to date, and return the repository with the commit it resolves to.
    /// Applies the configured retry/backoff policy around transient network
    /// errors and latches the connector into a disabled state if a permanent
    /// error is observed (e.g. 401 Unauthorized).
    async fn get_repository(&self) -> Result<(Repository, Oid)> {
        if self.resilience.disabled.load(Ordering::SeqCst) {
            return Err(Error::ConnectorDisabled);
        }

        let _permit = if let Some(semaphore) = self.resilience.semaphore.clone() {
            Some(
                semaphore
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::InvalidConfiguration {
                        message: "Git connector semaphore was closed".to_string(),
                    })?,
            )
        } else {
            None
        };

        // RAII inflight tracking. Using a drop-guard (rather than manual
        // fetch_add/fetch_sub pairs) ensures the gauge is always decremented
        // even if the future is cancelled mid-operation.
        let _inflight = InflightGuard::enter(Arc::<AtomicU64>::clone(&self.resilience.inflight));

        self.get_repository_inner().await
    }

    async fn get_repository_inner(&self) -> Result<(Repository, Oid)> {
        let mut attempt: u32 = 0;
        loop {
            match self.try_get_repository().await {
                Ok(fetched) => return Ok(fetched),
                // A reference the remote does not have, or one no fetch can
                // name, fails the same way on every attempt.
                Err(err @ Error::InvalidConfiguration { .. }) => return Err(err),
                Err(err) => {
                    let is_permanent = matches!(&err, Error::AuthenticationFailed { .. })
                        || matches!(&err, Error::GitError { source } if Self::is_permanent_error(source));

                    let sanitized_url = sanitize_repo_url(&self.repo_url);

                    if is_permanent && self.resilience.disable_on_permanent_error {
                        self.resilience.disabled.store(true, Ordering::SeqCst);
                        tracing::error!(
                            repo_url = %sanitized_url,
                            "Permanent error from Git remote; disabling connector. {err}"
                        );
                        return Err(err);
                    }

                    // The directory's contents do not change between attempts.
                    let retryable = !is_permanent
                        && !matches!(
                            &err,
                            Error::CacheHoldsAnotherRepository { .. }
                                | Error::CacheHoldsUnknownRepository { .. }
                        );
                    if !retryable || attempt >= self.resilience.max_retries {
                        return Err(err);
                    }

                    let delay = self.backoff_delay(attempt);
                    tracing::warn!(
                        repo_url = %sanitized_url,
                        attempt = attempt + 1,
                        max_retries = self.resilience.max_retries,
                        delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                        "Transient error fetching Git repository, retrying. {err}"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn try_get_repository(&self) -> Result<(Repository, Oid)> {
        // The caller holds the per-cache-path mutex, so mutations of the shared
        // on-disk cache never interleave.
        let repo_url = self.repo_url.clone();
        let cache_path = self.cache_path.clone();
        let credentials = self.credentials.clone();
        let enable_lfs = self.enable_lfs;
        let reference = self.reference.clone();

        let (repo, commit_oid) = task::spawn_blocking(move || -> Result<(Repository, Oid)> {
            let repo = Self::open_or_init_cache(&cache_path, &repo_url)?;
            let commit_oid =
                Self::fetch_reference(&repo, reference.as_deref(), &repo_url, &credentials)?;

            // When LFS is enabled we read file content from the working tree.
            // That requires the working tree to reflect the requested
            // reference; otherwise queries against non-HEAD refs (or
            // concurrent queries against different refs sharing the same
            // cache) would surface whatever happens to be checked out.
            if enable_lfs {
                let commit = repo.find_commit(commit_oid).context(GitSnafu)?;
                let object = commit.as_object().clone();
                let mut checkout = git2::build::CheckoutBuilder::new();
                checkout.force();
                repo.checkout_tree(&object, Some(&mut checkout))
                    .context(GitSnafu)?;
                repo.set_head_detached(commit_oid).context(GitSnafu)?;
            }

            Ok((repo, commit_oid))
        })
        .await
        .context(SpawnBlockingSnafu)??;

        if enable_lfs {
            run_git_lfs(
                &self.cache_path,
                commit_oid,
                &self.repo_url,
                &self.credentials,
            )
            .await?;
        }

        Ok((repo, commit_oid))
    }

    /// Open the cache repository, or create an empty one with no objects. The
    /// repository's history arrives only through [`Self::fetch_reference`], so
    /// the cache never holds branches or tags other than the one configured.
    fn open_or_init_cache(cache_path: &Path, repo_url: &str) -> Result<Repository> {
        if holds_files(cache_path).context(IoSnafu)? {
            tracing::debug!("Opening existing repository at {}", cache_path.display());
            let repo = Repository::open(cache_path)
                .map_err(|source| classify_remote_error(source, repo_url))?;
            // A commit named by its id is read from the cache without a fetch, so the
            // cache is checked here, before anything is read from it.
            adopt_clone(&repo, cache_path, repo_url)?;
            return Ok(repo);
        }
        tracing::info!(
            "Cloning repository {} to {}",
            sanitize_repo_url(repo_url),
            cache_path.display()
        );
        std::fs::create_dir_all(cache_path).context(IoSnafu)?;
        let repo = Repository::init(cache_path).context(GitSnafu)?;
        // Name the remote before the first fetch, so a cache whose first fetch fails is
        // still recognized as this repository's when it is opened again.
        repo.remote("origin", repo_url).context(GitSnafu)?;
        Ok(repo)
    }

    /// Download the history of the configured reference, and nothing else,
    /// and return the commit it names.
    ///
    /// A branch or tag name (or the remote's default branch, when none is
    /// configured) is fetched by that one name. A short name is looked up as a
    /// branch first and then as a tag. Fetching every branch and tag would
    /// download objects no query reads, which anyone able to push to the
    /// repository can make arbitrarily large.
    ///
    /// A full commit SHA needs no download once the commit is cached, since its
    /// history cannot change. Otherwise it is fetched as a branch or a tag that
    /// the remote lists at that commit, or else by id. A server that does not
    /// serve commits by id gets one fetch of its default branch, and the
    /// commit must be on it.
    ///
    /// Each fetch writes to a reference of its own while [`FETCHED_REF`] keeps the
    /// commit the previous fetch resolved, so the negotiation tells the server
    /// which history the cache already has and only new objects are sent.
    fn fetch_reference(
        repo: &Repository,
        reference: Option<&str>,
        repo_url: &str,
        credentials: &GitCredentials,
    ) -> Result<Oid> {
        if let Some(commit_oid) = reference.and_then(commit_id_reference) {
            return Self::fetch_commit(repo, commit_oid, repo_url, credentials);
        }

        let name = reference.unwrap_or("HEAD");
        let candidates = reference_candidates(name).ok_or_else(|| unresolved_reference(name))?;
        let mut remote = Self::origin_remote(repo, repo_url)?;
        for source in &candidates {
            if let Some(fetched) =
                Self::fetch_into_incoming(repo, &mut remote, source, repo_url, credentials)?
            {
                let commit_oid = repo
                    .find_object(fetched, None)
                    .and_then(|object| object.peel_to_commit())
                    .map(|commit| commit.id())
                    .map_err(|_| unresolved_reference(name))?;
                Self::record_fetched(repo, commit_oid)?;
                return Ok(commit_oid);
            }
        }
        Err(unresolved_reference(name))
    }

    /// Bring the commit a full SHA names into the cache; see
    /// [`Self::fetch_reference`].
    fn fetch_commit(
        repo: &Repository,
        commit_oid: Oid,
        repo_url: &str,
        credentials: &GitCredentials,
    ) -> Result<Oid> {
        // Declared before `remote`, which is dropped first: the connection that
        // `advertised` leaves open points at these options' callbacks.
        let mut listing_options = Self::fetch_options_without_tags(credentials);
        // A remote for the URL of `origin` with no fetch refspec of its own.
        // Through `origin`, a fetch of a branch also writes
        // `refs/remotes/origin/<branch>`, and fails when the cache holds a
        // reference under or above that name.
        let mut remote = repo.remote_anonymous(repo_url).context(GitSnafu)?;
        let by_id = commit_oid.to_string();
        let advertised = Self::advertised(&mut remote, &mut listing_options, repo_url)?;
        // Reuse the object only after the current credentials open the remote.
        if repo.find_commit(commit_oid).is_ok() {
            return Ok(commit_oid);
        }
        // A branch or a tag at the commit is fetched by its name, which every
        // server serves. Otherwise the commit is fetched by its id.
        let source = reference_at(&advertised, commit_oid)
            .or_else(|| unshadowed_commit_id(&by_id, &advertised));
        let served = match &source {
            Some(source) => {
                match Self::fetch_into_incoming(repo, &mut remote, source, repo_url, credentials) {
                    Ok(fetched) if fetched == Some(commit_oid) => true,
                    // A fetch that brings another object brought a reference
                    // in place of the commit.
                    Ok(_) => return Err(unresolved_reference(&by_id)),
                    Err(Error::GitError { source }) if is_object_want_refused(&source) => {
                        tracing::debug!(
                            repo_url = %sanitize_repo_url(repo_url),
                            "The Git remote does not serve commit {commit_oid} by id, so fetching its default branch to find it. {source}"
                        );
                        false
                    }
                    Err(err) => return Err(err),
                }
            }
            None => false,
        };
        if !served {
            // Which advertised reference leads to the commit is unknown
            // without downloading it, and fetching them all is what lets
            // any pusher fill the cache. The default branch is the one
            // reference a pinned commit is most likely on.
            Self::fetch_into_incoming(repo, &mut remote, "HEAD", repo_url, credentials)?;
            if repo.find_commit(commit_oid).is_err() {
                return Err(Error::InvalidConfiguration {
                    message: pinned_commit_not_fetched(commit_oid, source.is_some()),
                });
            }
        }
        let commit_oid = repo
            .find_commit(commit_oid)
            .map(|commit| commit.id())
            .map_err(|_| unresolved_reference(&by_id))?;
        Self::record_fetched(repo, commit_oid)?;
        Ok(commit_oid)
    }

    /// The references the remote lists, each with the object it names, read on
    /// a connection that the next fetch on `remote` uses. The connection keeps
    /// a pointer to the callbacks of `fetch_options`, which the caller keeps
    /// until that fetch or until `remote` is dropped.
    ///
    /// The connection is opened by a download whose refspec matches no
    /// reference, which asks the remote for no objects: `Remote::connect_auth`
    /// takes no fetch options, so it would follow a redirect that
    /// [`Self::fetch_options`] refuses. The names are read from libgit2 as
    /// bytes: Git allows a name that is not UTF-8, and
    /// `git2::RemoteHead::name` panics on one.
    fn advertised(
        remote: &mut git2::Remote<'_>,
        fetch_options: &mut FetchOptions<'_>,
        repo_url: &str,
    ) -> Result<Vec<(Vec<u8>, Oid)>> {
        let unmatched = incoming_reference();
        remote
            .download(&[unmatched.as_str()], Some(fetch_options))
            .map_err(|source| classify_remote_error(source, repo_url))?;

        let mut heads: *mut *const libgit2_sys::git_remote_head = std::ptr::null_mut();
        let mut count = 0;
        // SAFETY: `remote` owns a live `git_remote`. On success libgit2 points
        // `heads` at `count` entries, each with a NUL-terminated `name`, that
        // stay valid until the remote's next network operation. The names and
        // ids are copied before `remote` is used again.
        unsafe {
            let code = libgit2_sys::git_remote_ls(
                &raw mut heads,
                &raw mut count,
                git2::Binding::raw(&*remote),
            );
            if code < 0 {
                return Err(Error::GitError {
                    source: git2::Error::last_error(code),
                });
            }
            if heads.is_null() {
                return Ok(Vec::new());
            }
            Ok(std::slice::from_raw_parts(heads, count)
                .iter()
                .map(|head| {
                    (
                        CStr::from_ptr((**head).name).to_bytes().to_vec(),
                        git2::Binding::from_raw(&raw const (**head).oid),
                    )
                })
                .collect())
        }
    }

    /// Fetch `source` (a reference name, `HEAD` or a commit id) and return the
    /// object it names, or `None` when the remote has no such reference.
    ///
    /// The fetch writes to a local reference that no other fetch uses, and
    /// reads the object back from it. Processes that load one repository share
    /// its default cache directory, and a query that is cancelled leaves its
    /// fetch running, so with one reference for every fetch, a fetch could
    /// return the object that another fetch downloaded for another reference.
    fn fetch_into_incoming(
        repo: &Repository,
        remote: &mut git2::Remote<'_>,
        source: &str,
        repo_url: &str,
        credentials: &GitCredentials,
    ) -> Result<Option<Oid>> {
        let incoming = incoming_reference();
        let refspec = fetch_refspec(source, &incoming);
        let fetched = Self::fetch_refspecs(remote, &[refspec.as_str()], repo_url, credentials)
            .and_then(|()| match repo.find_reference(&incoming) {
                Ok(reference) => Ok(reference.target()),
                Err(err) if err.code() == git2::ErrorCode::NotFound => Ok(None),
                Err(source) => Err(Error::GitError { source }),
            });
        // The downloaded objects stay in the cache without the reference, and
        // [`FETCHED_REF`] names the commit once it is resolved.
        let deleted = Self::delete_reference(repo, &incoming);
        let fetched = fetched?;
        deleted?;
        Ok(fetched)
    }

    /// Point [`FETCHED_REF`] at the commit the last fetch resolved, so the next
    /// negotiation offers that commit's history.
    fn record_fetched(repo: &Repository, commit_oid: Oid) -> Result<()> {
        repo.reference(FETCHED_REF, commit_oid, true, "fetch")
            .context(GitSnafu)?;
        Ok(())
    }

    fn delete_reference(repo: &Repository, name: &str) -> Result<()> {
        match repo.find_reference(name) {
            Ok(mut reference) => reference.delete().context(GitSnafu),
            Err(err) if err.code() == git2::ErrorCode::NotFound => Ok(()),
            Err(source) => Err(Error::GitError { source }),
        }
    }

    /// The `origin` remote, created when a cache was initialized without one.
    fn origin_remote<'repo>(
        repo: &'repo Repository,
        repo_url: &str,
    ) -> Result<git2::Remote<'repo>> {
        match repo.find_remote("origin") {
            Ok(remote) => Ok(remote),
            Err(err) if err.code() == git2::ErrorCode::NotFound => {
                repo.remote("origin", repo_url).context(GitSnafu)
            }
            Err(source) => Err(Error::GitError { source }),
        }
    }

    /// Fetch `refspecs` from `remote`.
    fn fetch_refspecs(
        remote: &mut git2::Remote<'_>,
        refspecs: &[&str],
        repo_url: &str,
        credentials: &GitCredentials,
    ) -> Result<()> {
        let mut fetch_options = Self::fetch_options_without_tags(credentials);
        remote
            .fetch(refspecs, Some(&mut fetch_options), None)
            .map_err(|source| classify_remote_error(source, repo_url))
    }

    fn remote_callbacks(credentials: &GitCredentials) -> RemoteCallbacks<'static> {
        let mut callbacks = RemoteCallbacks::new();
        let creds = credentials.clone();
        let mut offered_to = None;
        callbacks.credentials(move |url, username_from_url, allowed_types| {
            let credential = Self::resolve_credentials(&creds, username_from_url, allowed_types)?;
            if let Some(server) = http_server(url)
                && offered_to.replace(server.to_string()).as_deref() == Some(server)
            {
                return Err(rejected_credentials());
            }
            Ok(credential)
        });
        // Intentionally no `certificate_check` override: libgit2's default
        // verification is used, which validates TLS certificates for HTTPS
        // remotes.
        callbacks
    }

    /// Fetches from the remote, and returns the commit the dataset's reference names and the number
    /// of rows a scan of it with `options` returns. With a `filter`, also returns which of those rows
    /// it selects.
    async fn resolve_commit(
        &self,
        options: &ReadOptions,
        schema: &SchemaRef,
        filter: Option<Arc<dyn PhysicalExpr>>,
    ) -> Result<(Oid, usize, Option<BooleanBuffer>)> {
        self.rate_limiter.check_rate_limit().await.ok();
        let cache_guard = cache_mutex_for(&self.cache_path).lock_owned().await;
        let (repo, commit) = self.get_repository().await?;
        let count_only = ReadOptions {
            fetch_content: false,
            fetch_timestamps: false,
            ..options.clone()
        };
        let schema = Arc::clone(schema);
        task::spawn_blocking(move || {
            let _cache_guard = cache_guard;
            let mut rows = 0;
            let mut selected = filter.as_ref().map(|_| BooleanBufferBuilder::new(0));
            Self::read_commit(&repo, commit, &count_only, &schema, &|| false, |batch| {
                rows += batch.num_rows();
                if let Some((filter, selected)) = filter.as_ref().zip(selected.as_mut()) {
                    let matches = filter
                        .evaluate(&batch)
                        .and_then(|matches| matches.into_array(batch.num_rows()))
                        .map_err(ArrowError::from)
                        .context(UnableToConstructRecordBatchSnafu)?;
                    let matches = matches.as_boolean();
                    // A filter that is NULL for a file does not select it.
                    match matches.nulls() {
                        Some(nulls) => selected.append_buffer(&(matches.values() & nulls.inner())),
                        None => selected.append_buffer(matches.values()),
                    }
                }
                Ok(true)
            })?;
            Ok((commit, rows, selected.map(|mut selected| selected.finish())))
        })
        .await
        .context(SpawnBlockingSnafu)?
    }

    /// Fetches from the remote and reads the files into memory.
    pub async fn fetch_files(
        &self,
        limit: Option<usize>,
        include: Option<Arc<GlobSet>>,
        fetch_content: bool,
        schema: SchemaRef,
    ) -> Result<Vec<RecordBatch>> {
        self.rate_limiter.check_rate_limit().await.ok();

        // Acquire the per-cache-path mutex once, and hold it through
        // clone/fetch/checkout, `git lfs checkout`, and the working-tree
        // scan so that concurrent queries against the same on-disk cache
        // cannot interleave mutations with reads.
        let cache_guard = cache_mutex_for(&self.cache_path).lock_owned().await;

        let (repo, commit) = self.get_repository().await?;
        let options = ReadOptions {
            limit,
            include,
            fetch_content,
            fetch_timestamps: true,
            max_file_bytes: self.max_file_bytes,
            // When LFS is enabled we must read file contents from the working
            // tree rather than the blob — `git lfs checkout` materializes the
            // real object on disk, but the Git object in the tree is still the
            // pointer file. Reading the blob would surface the pointer's
            // metadata instead of the actual content.
            lfs_content_root: self.enable_lfs.then(|| self.cache_path.clone()),
            batch_rows: DEFAULT_BATCH_ROWS,
            blob_load_lock: blob_load_lock_for(&self.cache_path),
            selected: None,
        };

        task::spawn_blocking(move || {
            // Keep the cache mutex alive until the scan finishes.
            let _cache_guard = cache_guard;
            let mut batches = Vec::new();
            Self::read_commit(&repo, commit, &options, &schema, &|| false, |batch| {
                batches.push(batch);
                Ok(true)
            })?;
            Ok(batches)
        })
        .await
        .context(SpawnBlockingSnafu)?
    }

    /// Walks the tree of `commit_oid` and passes its files to `emit` in batches, until the limit or
    /// until `emit` returns `false`. Once `stopped` returns `true` nobody reads the rows, so the walk
    /// ends without them.
    fn read_commit(
        repo: &Repository,
        commit_oid: Oid,
        options: &ReadOptions,
        schema: &SchemaRef,
        stopped: &dyn Fn() -> bool,
        mut emit: impl FnMut(RecordBatch) -> Result<bool>,
    ) -> Result<()> {
        let commit = repo.find_commit(commit_oid).context(GitSnafu)?;
        let tree = commit.tree().context(GitSnafu)?;
        let tree_sha = tree.id().to_string();
        let commit_sha = commit.id().to_string();
        let version = commit.id().to_string()[..7].to_string();

        let mut entries = Vec::new();
        let mut content_bytes = 0;
        let mut count = 0;
        // What stopped the walk early, other than the limit or `emit`.
        let mut failure = None;
        let objects = repo.odb().context(GitSnafu)?;

        walk_tree(repo, tree, |raw_path, entry| {
            if stopped() {
                return TreeWalkResult::Abort;
            }

            // Apply limit if specified
            if let Some(limit) = options.limit
                && count >= limit
            {
                return TreeWalkResult::Abort;
            }

            // Only process blob entries (files)
            if entry.kind() != Some(git2::ObjectType::Blob) {
                return TreeWalkResult::Ok;
            }

            // Git does not require names to be UTF-8, and the columns are, so any other byte is
            // replaced with U+FFFD.
            let entry_name = String::from_utf8_lossy(entry.name_bytes());
            let full_path = String::from_utf8_lossy(raw_path).into_owned();
            let file_path = path_from_git(raw_path);

            // Apply glob filtering
            if let Some(glob_set) = &options.include
                && !glob_set.is_match(&full_path)
            {
                return TreeWalkResult::Ok;
            }

            // The header gives the size without loading the file, which can be far larger than
            // `max_file_bytes`.
            let blob_size = match objects.read_header(entry.id()) {
                Ok((size, _)) => size,
                // The clone lost the object. Skipping the file would drop its row silently.
                Err(source) => {
                    failure = Some(Error::GitError { source });
                    return TreeWalkResult::Abort;
                }
            };

            // Determine the authoritative on-disk byte length. For
            // LFS-tracked files the blob itself only holds the pointer,
            // so `blob_size` is ~150 bytes regardless of the real
            // payload. When `enable_lfs` is on we stat the working-tree
            // entry and use that size both for the row's `size` column
            // and for the `max_file_bytes` check.
            //
            // Security hardening: `symlink_metadata` + `is_symlink`
            // rejects tracked symlinks so a malicious repository cannot
            // coerce us into reading host files outside `cache_path`.
            let lfs_on_disk_size = if let Some(root) = options.lfs_content_root.as_ref() {
                match std::fs::symlink_metadata(root.join(&file_path)) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        tracing::debug!(
                            "Skipping LFS-tracked symlink {} to avoid reading files outside the repository cache",
                            full_path
                        );
                        return TreeWalkResult::Ok;
                    }
                    Ok(meta) if !meta.file_type().is_file() => {
                        tracing::debug!(
                            "Skipping LFS entry {} because it is not a regular file",
                            full_path
                        );
                        return TreeWalkResult::Ok;
                    }
                    Ok(meta) => Some(usize::try_from(meta.len()).unwrap_or(usize::MAX)),
                    Err(err) => {
                        tracing::warn!(
                            "Failed to stat LFS-materialized file {}: {err}. Falling back to blob size.",
                            full_path
                        );
                        None
                    }
                }
            } else {
                None
            };
            let effective_size = lfs_on_disk_size.unwrap_or(blob_size);

            let Ok(size) = i64::try_from(effective_size) else {
                tracing::warn!(
                    "File {} is too large to represent ({} bytes), skipping",
                    full_path,
                    effective_size
                );
                return TreeWalkResult::Ok;
            };
            if effective_size > options.max_file_bytes {
                tracing::debug!(
                    "Skipping {} because it exceeds the configured max file size ({} bytes)",
                    full_path,
                    effective_size
                );
                return TreeWalkResult::Ok;
            }

            let position = count;
            count += 1;
            if let Some(selected) = &options.selected
                && position < selected.len()
                && !selected.value(position)
            {
                return TreeWalkResult::Ok;
            }

            let sha = entry.id().to_string();
            let mode = format!("{:o}", entry.filemode());

            let decode = |bytes: &[u8]| -> Option<String> {
                if let Ok(text) = std::str::from_utf8(bytes) {
                    Some(text.to_string())
                } else {
                    tracing::debug!(
                        "File {} is not valid UTF-8, skipping content",
                        full_path
                    );
                    None
                }
            };

            let content = if options.fetch_content {
                if let Some(root) = options.lfs_content_root.as_ref() {
                    let candidate = root.join(&file_path);
                    // Re-check symlink-ness immediately before reading to
                    // narrow the TOCTOU window and ensure we never open a
                    // symlink that points outside the repository cache.
                    let follow_safe = matches!(
                        std::fs::symlink_metadata(&candidate),
                        Ok(meta) if meta.file_type().is_file()
                    );
                    let inside_root = candidate
                        .canonicalize()
                        .ok()
                        .zip(root.canonicalize().ok())
                        .is_some_and(|(abs, abs_root)| abs.starts_with(&abs_root));
                    if !follow_safe || !inside_root {
                        tracing::debug!(
                            "Refusing to read {}: symlink or path escapes repository cache",
                            full_path
                        );
                        None
                    } else {
                        match std::fs::read(&candidate) {
                            Ok(bytes) => decode(&bytes),
                            Err(err) => {
                                tracing::warn!(
                                    "Failed to read LFS-materialized content for {}: {err}. Leaving content NULL.",
                                    full_path
                                );
                                None
                            }
                        }
                    }
                } else {
                    let _loading = options.blob_load_lock.lock();
                    match repo.find_blob(entry.id()) {
                        Ok(blob) => decode(blob.content()),
                        Err(source) => {
                            failure = Some(Error::GitError { source });
                            return TreeWalkResult::Abort;
                        }
                    }
                }
            } else {
                None
            };

            // Get commit history for this file to determine created/updated times
            let (created_at, updated_at) = if options.fetch_timestamps {
                Self::get_file_timestamps(repo, &file_path, commit_oid, stopped)
            } else {
                (None, None)
            };
            content_bytes += content.as_ref().map_or(0, String::len);

            entries.push(GitFileEntry {
                name: entry_name.into_owned(),
                path: full_path,
                size,
                sha,
                mode,
                tree_sha: tree_sha.clone(),
                commit_sha: Some(commit_sha.clone()),
                version: Some(version.clone()),
                created_at,
                updated_at,
                content,
            });

            if entries.len() < options.batch_rows && content_bytes < MAX_BATCH_CONTENT_BYTES {
                return TreeWalkResult::Ok;
            }
            let sent = Self::entries_to_record_batch(&entries, Arc::clone(schema))
                .and_then(&mut emit);
            entries.clear();
            content_bytes = 0;
            match sent {
                Ok(true) => TreeWalkResult::Ok,
                Ok(false) => TreeWalkResult::Abort,
                Err(err) => {
                    failure = Some(err);
                    TreeWalkResult::Abort
                }
            }
        })
        .context(GitSnafu)?;

        if let Some(err) = failure {
            return Err(err);
        }
        if stopped() {
            return Ok(());
        }
        if !entries.is_empty() {
            emit(Self::entries_to_record_batch(&entries, Arc::clone(schema))?)?;
        }
        Ok(())
    }

    /// Get timestamps for a file by walking its commit history, until `stopped` returns `true`
    fn get_file_timestamps(
        repo: &Repository,
        path: &Path,
        start_commit: Oid,
        stopped: &dyn Fn() -> bool,
    ) -> (Option<i64>, Option<i64>) {
        let Ok(mut revwalk) = repo.revwalk() else {
            return (None, None);
        };

        if revwalk.push(start_commit).is_err() {
            return (None, None);
        }

        let mut first_commit_time = None;
        let mut last_commit_time = None;

        for oid in revwalk.flatten() {
            if stopped() {
                break;
            }
            let Ok(commit) = repo.find_commit(oid) else {
                continue;
            };

            let Ok(tree) = commit.tree() else {
                continue;
            };

            // Check if this commit contains the file
            if tree.get_path(path).is_ok() {
                let timestamp = commit.time().seconds() * 1000; // Convert to milliseconds

                if last_commit_time.is_none() {
                    last_commit_time = Some(timestamp);
                }
                first_commit_time = Some(timestamp);
            }
        }

        (first_commit_time, last_commit_time)
    }

    /// Convert file entries to Arrow `RecordBatch`
    fn entries_to_record_batch(entries: &[GitFileEntry], schema: SchemaRef) -> Result<RecordBatch> {
        let mut name_builder = StringBuilder::new();
        let mut path_builder = StringBuilder::new();
        let mut size_builder = Int64Builder::new();
        let mut sha_builder = StringBuilder::new();
        let mut mode_builder = StringBuilder::new();
        let mut tree_sha_builder = StringBuilder::new();
        let mut commit_sha_builder = StringBuilder::new();
        let mut version_builder = StringBuilder::new();
        let mut created_at_builder = TimestampMillisecondBuilder::new();
        let mut updated_at_builder = TimestampMillisecondBuilder::new();
        let mut content_builder = if schema.fields().iter().any(|f| f.name() == "content") {
            // At its final size, because growing it leaves a trail of freed buffers of up to twice
            // the size of the content, which the allocator keeps.
            let bytes = entries
                .iter()
                .filter_map(|entry| entry.content.as_ref())
                .map(String::len)
                .sum();
            Some(StringBuilder::with_capacity(entries.len(), bytes))
        } else {
            None
        };

        for entry in entries {
            name_builder.append_value(&entry.name);
            path_builder.append_value(&entry.path);
            size_builder.append_value(entry.size);
            sha_builder.append_value(&entry.sha);
            mode_builder.append_value(&entry.mode);
            tree_sha_builder.append_value(&entry.tree_sha);

            if let Some(ref commit_sha) = entry.commit_sha {
                commit_sha_builder.append_value(commit_sha);
            } else {
                commit_sha_builder.append_null();
            }

            if let Some(ref version) = entry.version {
                version_builder.append_value(version);
            } else {
                version_builder.append_null();
            }

            if let Some(created_at) = entry.created_at {
                created_at_builder.append_value(created_at);
            } else {
                created_at_builder.append_null();
            }

            if let Some(updated_at) = entry.updated_at {
                updated_at_builder.append_value(updated_at);
            } else {
                updated_at_builder.append_null();
            }

            if let Some(ref mut builder) = content_builder {
                if let Some(ref content) = entry.content {
                    builder.append_value(content);
                } else {
                    builder.append_null();
                }
            }
        }

        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(name_builder.finish()),
            Arc::new(path_builder.finish()),
            Arc::new(size_builder.finish()),
            Arc::new(sha_builder.finish()),
            Arc::new(mode_builder.finish()),
            Arc::new(tree_sha_builder.finish()),
            Arc::new(commit_sha_builder.finish()),
            Arc::new(version_builder.finish()),
            Arc::new(created_at_builder.finish()),
            Arc::new(updated_at_builder.finish()),
        ];

        if let Some(mut builder) = content_builder {
            columns.push(Arc::new(builder.finish()));
        }

        RecordBatch::try_new(schema, columns).context(UnableToConstructRecordBatchSnafu)
    }
}

/// Calls `visit` with each entry of `tree` and its path from the root, in the order `git ls-tree -r -t`
/// lists them, until it returns [`TreeWalkResult::Abort`].
///
/// [`git2::Tree::walk`] fails on a directory whose name is not UTF-8, so it cannot be used here.
fn walk_tree(
    repo: &Repository,
    tree: git2::Tree<'_>,
    mut visit: impl FnMut(&[u8], &git2::TreeEntry<'_>) -> TreeWalkResult,
) -> std::result::Result<(), git2::Error> {
    let mut path = Vec::new();
    // Each open directory, its next entry, and the length of its path. A stack of its own, because a
    // repository chooses how deep its directories go.
    let mut open = vec![(tree, 0, 0)];
    while let Some((tree, next, path_len)) = open.last_mut() {
        path.truncate(*path_len);
        let Some(entry) = tree.get(*next) else {
            open.pop();
            continue;
        };
        *next += 1;
        path.extend_from_slice(entry.name_bytes());
        match visit(&path, &entry) {
            TreeWalkResult::Abort => return Ok(()),
            TreeWalkResult::Skip => continue,
            TreeWalkResult::Ok => {}
        }
        let directory = (entry.kind() == Some(git2::ObjectType::Tree)).then(|| entry.id());
        drop(entry);
        if let Some(directory) = directory {
            let directory = repo.find_tree(directory)?;
            path.push(b'/');
            let path_len = path.len();
            open.push((directory, 0, path_len));
        }
    }
    Ok(())
}

/// The path of a file in the working tree from its bytes in a Git tree.
#[cfg(unix)]
fn path_from_git(path: &[u8]) -> PathBuf {
    use std::os::unix::ffi::OsStrExt as _;
    PathBuf::from(std::ffi::OsStr::from_bytes(path))
}

/// The path of a file in the working tree from its bytes in a Git tree. Windows paths cannot hold
/// arbitrary bytes.
#[cfg(not(unix))]
fn path_from_git(path: &[u8]) -> PathBuf {
    PathBuf::from(String::from_utf8_lossy(path).into_owned())
}

/// The repository a Git URL names: the URL without HTTP(S) credentials, which can change while the
/// repository does not, or trailing slashes.
///
/// Everything else can name a different repository or connection, so it is kept: an SSH user, whose
/// home directory relative paths start from; the scheme; and a `.git` suffix, because a server or a
/// directory can hold both `repo` and `repo.git`.
fn repository_identity(repo_url: &str) -> String {
    let Ok(mut url) = Url::parse(repo_url) else {
        // `git@host:org/repo`, which is not a URL.
        return repo_url.trim_end_matches('/').to_string();
    };
    // These fail only for a URL without a host, which has no user or password.
    let _ = url.set_password(None);
    if matches!(url.scheme(), "http" | "https") {
        let _ = url.set_username("");
    }
    let path = url.path().trim_end_matches('/').to_string();
    url.set_path(&path);
    url.to_string()
}

/// The directory name of a dataset's default cache: a readable form of the repository, then a digest
/// of the URL. The readable form alone is not unique, because `/`, `:` and `_` all read as `_`, so
/// `host/a/b_c` and `host/a_b/c` would share one clone. The digest covers credentials in the URL,
/// because a server can show each user different branches of one repository.
///
/// The readable form is cut short so that a long URL still makes a file name, which most file
/// systems limit to 255 bytes.
fn default_cache_dir_name(repo_url: &str) -> String {
    let readable = repository_identity(repo_url)
        .replace("https://", "")
        .replace("git@", "")
        .replace([':', '/'], "_");
    let readable = &readable[..readable.floor_char_boundary(200)];
    let digest = Sha256::digest(repo_url.as_bytes());
    let suffix = digest[..8].iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    });
    format!("{readable}-{suffix}")
}

/// Prepares an existing clone to be fetched for `repo_url`, or refuses it when it is a clone of
/// another repository, whose rows would otherwise be returned as this dataset's.
///
/// Fetches, `git lfs` included, connect to the clone's `origin`. It is set to this dataset's URL so
/// that they never use credentials that another dataset, or an earlier configuration, put in it.
fn adopt_clone(repo: &Repository, cache_path: &Path, repo_url: &str) -> Result<()> {
    // Read from the clone's own configuration. `Remote::url` applies `url.<base>.insteadOf`
    // rewrites, and the merged configuration also answers from the user's and the system's Git
    // configuration, which say nothing about the repository this clone holds.
    let config = repo
        .config()
        .and_then(|config| config.open_level(git2::ConfigLevel::Local))
        .context(GitSnafu)?;
    let cached_url = match config.get_string("remote.origin.url") {
        Ok(cached_url) => cached_url,
        Err(err) if err.code() == git2::ErrorCode::NotFound => {
            // A clone that names no `origin` cannot be shown to be this dataset's repository,
            // and a commit named by its id is read from it without a fetch. One that holds no
            // objects, and no file but its own, has nothing to read: it was created, and the
            // process stopped before its remote was named.
            ensure!(
                holds_no_objects(repo)? && holds_only_the_repository(repo, cache_path)?,
                CacheHoldsUnknownRepositorySnafu {
                    cache_path: cache_path.display().to_string(),
                    repo_url: sanitize_repo_url(repo_url),
                }
            );
            repo.remote("origin", repo_url).context(GitSnafu)?;
            return Ok(());
        }
        Err(source) => return Err(Error::GitError { source }),
    };
    ensure!(
        repository_identity(&cached_url) == repository_identity(repo_url),
        CacheHoldsAnotherRepositorySnafu {
            cache_path: cache_path.display().to_string(),
            cached_url: sanitize_repo_url(&cached_url),
            repo_url: sanitize_repo_url(repo_url),
        }
    );
    if cached_url != repo_url {
        repo.remote_set_url("origin", repo_url).context(GitSnafu)?;
    }
    Ok(())
}

/// Whether the repository's object database is empty, so that nothing can be read from it
/// before a fetch.
fn holds_no_objects(repo: &Repository) -> Result<bool> {
    let mut empty = true;
    let walked = repo.odb().context(GitSnafu)?.foreach(|_| {
        empty = false;
        false
    });
    // Ending the walk at the first object is not a failure to read the database.
    if empty {
        walked.context(GitSnafu)?;
    }
    Ok(empty)
}

/// Whether `cache_path` holds only what creating a cache leaves there: the repository in a
/// `.git` directory of its own, with `cache_path` as the directory its files are checked out
/// into. With LFS, file content is read from `cache_path`, so it must hold only what a checkout
/// of this repository wrote.
fn holds_only_the_repository(repo: &Repository, cache_path: &Path) -> Result<bool> {
    let same_directory = |one: &Path, other: &Path| {
        one.canonicalize()
            .ok()
            .zip(other.canonicalize().ok())
            .is_some_and(|(one, other)| one == other)
    };
    let git_dir = cache_path.join(".git");
    // A `.git` file, or a link, names a repository that is somewhere else.
    let has_its_own_git_dir = std::fs::symlink_metadata(&git_dir)
        .is_ok_and(|metadata| metadata.file_type().is_dir())
        && same_directory(repo.path(), &git_dir);
    let checks_out_here = repo
        .workdir()
        .is_some_and(|workdir| same_directory(workdir, cache_path));
    if !has_its_own_git_dir || !checks_out_here {
        return Ok(false);
    }
    for entry in std::fs::read_dir(cache_path).context(IoSnafu)? {
        if entry.context(IoSnafu)?.file_name() != ".git" {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether something is at `cache_path` that a clone must not be written over.
///
/// A missing or empty directory is cloned into. libgit2 empties the directory it was cloning
/// into when the clone fails but leaves the directory itself, so an empty one must not be taken
/// for a repository: opening it would fail on every later attempt.
fn holds_files(cache_path: &Path) -> std::io::Result<bool> {
    match std::fs::read_dir(cache_path) {
        Ok(mut entries) => Ok(entries.next().transpose()?.is_some()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) if err.kind() == std::io::ErrorKind::NotADirectory => Ok(true),
        Err(err) => Err(err),
    }
}

/// The part of an HTTP(S) URL before its path, as written. `None` for any other URL.
///
/// Compared as text because libgit2 does so when it decides whether a server has the credentials
/// already: to it, `LOCALHOST` and `localhost` are two servers. It also writes an IPv6 address
/// without brackets, which a URL parser refuses.
fn http_server(url: &str) -> Option<&str> {
    let (scheme, rest) = url.split_once("://")?;
    let host_len = rest.find('/').unwrap_or(rest.len());
    matches!(scheme, "http" | "https").then(|| &url[..scheme.len() + "://".len() + host_len])
}

/// The error for an HTTP server that asks for credentials twice in a row in one clone or fetch.
/// libgit2 sends the credentials it was given with every later request to the same scheme, host and
/// port, so a second challenge from there means the server refused them. After a redirect to another
/// port, or to HTTPS, that server's first challenge is not a refusal; libgit2 1.9.8 and later name
/// the server that asks. Left to itself, libgit2 offers refused credentials until its replay limit,
/// and then reports an error that does not say authentication failed.
fn rejected_credentials() -> git2::Error {
    git2::Error::new(
        git2::ErrorCode::Auth,
        git2::ErrorClass::Http,
        "the server rejected the credentials",
    )
}

fn classify_remote_error(err: git2::Error, repo_url: &str) -> Error {
    if matches!(err.code(), git2::ErrorCode::Auth) {
        Error::AuthenticationFailed {
            // Store the sanitized URL so user-facing messages, debug output,
            // and log scrapes never surface inline credentials.
            repo_url: sanitize_repo_url(repo_url),
            source: err,
        }
    } else {
        Error::GitError { source: err }
    }
}

/// The local reference that holds the commit the last fetch resolved, under
/// its own namespace so it never collides with refs a cache created by an
/// earlier version holds. It stays in place during the next fetch so the
/// negotiation offers its history to the server.
const FETCHED_REF: &str = "refs/spice/fetched";

/// The namespace of the local references that fetches write the remote
/// reference to, one for each fetch, before the result is checked and recorded
/// in [`FETCHED_REF`].
const INCOMING_REFS: &str = "refs/spice/fetching";

/// A local reference name that no other fetch uses, in this process or in
/// another one that shares the cache: a number drawn once for the process, and
/// the count of its fetches.
///
/// A fetch removes its reference when it is done. One that a process leaves
/// behind when it stops during a fetch is never read: it names an object of
/// the dataset's repository, which the next fetch offers to the server as
/// history the cache already has.
fn incoming_reference() -> String {
    // `RandomState` is seeded from the operating system's random source.
    static PROCESS: LazyLock<u64> =
        LazyLock::new(|| RandomState::new().hash_one(std::process::id()));
    static FETCHES: AtomicU64 = AtomicU64::new(0);
    format!(
        "{INCOMING_REFS}/{:016x}-{}",
        *PROCESS,
        FETCHES.fetch_add(1, Ordering::Relaxed)
    )
}

/// The refspec that fetches `source` into the local reference `incoming`.
///
/// libgit2 reads a source that does not start with `refs/` as a short name
/// before it reads it as written: a fetch of `HEAD` brings `refs/heads/HEAD`
/// or `refs/tags/HEAD` when the remote has one (`git_refspec__dwim_one`). A
/// source with a wildcard is matched against the names the remote lists, and
/// no reference name holds a wildcard. A Git server lists `HEAD` and names
/// under `refs/`, so `HEAD*` is the remote's `HEAD` alone.
fn fetch_refspec(source: &str, incoming: &str) -> String {
    if source == "HEAD" {
        format!("+HEAD*:{incoming}*")
    } else {
        format!("+{source}:{incoming}")
    }
}

/// `commit_id`, in lower-case hexadecimal, in a letter case in which no
/// reference the remote lists is fetched in place of the commit. `None` when
/// every letter case is taken.
///
/// A fetch cannot name a commit id in full, and libgit2 reads it as a short
/// name first (see [`fetch_refspec`]): when the remote has `refs/<id>`,
/// `refs/tags/<id>` or `refs/heads/<id>`, it fetches that reference. It reads
/// the digits of an id in either letter case and compares names as written,
/// so the id is spelled in the first letter case, counted up from all lower
/// case, that none of those names is in.
fn unshadowed_commit_id(commit_id: &str, advertised: &[(Vec<u8>, Oid)]) -> Option<String> {
    let taken: HashSet<&[u8]> = advertised
        .iter()
        .flat_map(|(name, _)| {
            [&b"refs/"[..], b"refs/tags/", b"refs/heads/"]
                .into_iter()
                .filter_map(|prefix| name.strip_prefix(prefix))
        })
        .filter(|short| short.eq_ignore_ascii_case(commit_id.as_bytes()))
        .collect();
    // Bit `n` of a letter case puts the id's letter `n` in upper case.
    let letters = commit_id
        .bytes()
        .filter(u8::is_ascii_alphabetic)
        .count()
        .min(63);
    (0..1_u64 << letters)
        .take(taken.len().saturating_add(1))
        .map(|case| {
            let mut letter = 0;
            commit_id
                .chars()
                .map(|digit| {
                    if !digit.is_ascii_alphabetic() {
                        return digit;
                    }
                    let upper = letter < letters && case >> letter & 1 == 1;
                    letter += 1;
                    if upper {
                        digit.to_ascii_uppercase()
                    } else {
                        digit
                    }
                })
                .collect::<String>()
        })
        .find(|spelling| !taken.contains(spelling.as_bytes()))
}

/// A branch or a tag the remote lists at `commit_oid`, by the full name a
/// fetch takes as written. A fetch of it brings what a fetch of the commit by
/// its id brings.
///
/// An annotated tag of the commit is not such a reference. The remote lists
/// the tag's own id under its name, and the commit under that name followed by
/// `^{}`, which is not a reference name. A fetch of the tag brings the tag
/// object too, and anyone who can push a tag sets its size.
fn reference_at(advertised: &[(Vec<u8>, Oid)], commit_oid: Oid) -> Option<String> {
    advertised
        .iter()
        .filter(|(_, target)| *target == commit_oid)
        .filter_map(|(name, _)| std::str::from_utf8(name).ok())
        .find(|name| name.starts_with("refs/") && git2::Reference::is_valid_name(name))
        .map(str::to_string)
}

/// The error for a pinned commit that could not be fetched by its id and is
/// not on the default branch: the server refused the fetch (`refused`), or
/// every letter case of the id names a reference (see
/// [`unshadowed_commit_id`]).
fn pinned_commit_not_fetched(commit_oid: Oid, refused: bool) -> String {
    if refused {
        format!(
            "Could not resolve reference '{commit_oid}' to a commit. The Git server does not serve commits by id, and the commit is not on the default branch. Reference the branch or tag that contains it, or allow fetching commits by id on the server (`uploadpack.allowReachableSHA1InWant`)"
        )
    } else {
        format!(
            "Could not resolve reference '{commit_oid}' to a commit. The Git repository has a reference named as the commit id in each letter case, so the commit cannot be fetched by its id, and it is not on the default branch. Reference the branch or tag that contains it"
        )
    }
}

/// The commit a reference names when it is a full commit SHA.
fn commit_id_reference(reference: &str) -> Option<Oid> {
    if reference.len() == FULL_SHA_LEN && reference.bytes().all(|b| b.is_ascii_hexdigit()) {
        Oid::from_str(reference).ok()
    } else {
        None
    }
}

/// The remote references `name` can mean, in the order they are tried: `HEAD`
/// or a name under `refs/` as given, and a short name as a branch, then as a
/// tag. `None` when `name` is not one valid reference name: wildcards, refspec
/// separators and other characters Git does not allow in a reference name
/// could otherwise fetch more than one reference.
///
/// `refs/remotes/origin/<branch>` is the name a full clone gives a branch of
/// the remote. The cache keeps no such references and the remote has none by
/// that name, so it is fetched as the branch it stands for.
fn reference_candidates(name: &str) -> Option<Vec<String>> {
    let candidates = if let Some(branch) = name.strip_prefix("refs/remotes/origin/") {
        if branch == "HEAD" {
            vec![branch.to_string()]
        } else {
            vec![format!("refs/heads/{branch}")]
        }
    } else if name == "HEAD" || name.starts_with("refs/") {
        vec![name.to_string()]
    } else {
        vec![format!("refs/heads/{name}"), format!("refs/tags/{name}")]
    };
    candidates
        .iter()
        .all(|candidate| candidate == "HEAD" || git2::Reference::is_valid_name(candidate))
        .then_some(candidates)
}

/// Whether the configured reference can name what a fetch downloads: a full
/// commit SHA, `HEAD`, or one valid branch or tag name.
fn is_valid_reference(reference: &str) -> bool {
    commit_id_reference(reference).is_some() || reference_candidates(reference).is_some()
}

/// Whether libgit2 refused a fetch by commit id because the server does not
/// allow requesting objects that are not reference tips.
fn is_object_want_refused(err: &git2::Error) -> bool {
    err.class() == git2::ErrorClass::Invalid
        && err
            .message()
            .contains("cannot fetch a specific object from the remote repository")
}

fn unresolved_reference(reference: &str) -> Error {
    Error::InvalidConfiguration {
        message: format!("Could not resolve reference '{reference}' to a commit"),
    }
}

async fn run_git_lfs(
    cache_path: &Path,
    commit_oid: Oid,
    repo_url: &str,
    credentials: &GitCredentials,
) -> Result<()> {
    let cache_path = cache_path.to_path_buf();
    let commit_sha = commit_oid.to_string();
    let credentials = LfsCredentials {
        remote: CredentialOrigin::of_remote(repo_url),
        endpoint: lfs_endpoint_of_remote(repo_url),
        credentials: credentials.clone(),
    };
    let repo_url = repo_url.to_string();

    task::spawn_blocking(move || -> Result<()> {
        ensure_git_lfs_available()?;

        // Send LFS requests only to the configured remote's endpoint, whatever the
        // checked-out `.lfsconfig` names: the cache's own configuration outranks it. It is
        // decided on every run, so a cache created before the pin existed gets it too.
        let repo = Repository::open(&cache_path).context(GitSnafu)?;
        pin_lfs_endpoint(&repo, &cache_path, &repo_url, &credentials.endpoint)?;

        // Install filters into the local repo config (idempotent).
        run_git_lfs_command(
            &cache_path,
            &["install", "--local"],
            "install",
            &credentials,
        )?;

        // Pull LFS objects only for the commit checked out. We never run
        // `git lfs fetch --all` — that can pull the repository's entire LFS
        // history, which is expensive for large repos. Users who need the full
        // LFS history can run `git lfs fetch --all` manually against the cache
        // directory. The commit is named by SHA because the cache holds no
        // local branch or tag for `git lfs` to resolve a name against.
        run_git_lfs_command(
            &cache_path,
            &["fetch", "origin", commit_sha.as_str()],
            "fetch",
            &credentials,
        )?;

        run_git_lfs_command(&cache_path, &["checkout"], "checkout", &credentials)?;
        Ok(())
    })
    .await
    .context(SpawnBlockingSnafu)?
}

fn ensure_git_lfs_available() -> Result<()> {
    let output = Command::new("git")
        .arg("lfs")
        .arg("version")
        .output()
        .map_err(|_| Error::GitLfsMissing)?;

    if output.status.success() {
        Ok(())
    } else {
        Err(Error::GitLfsMissing)
    }
}

/// Strip sensitive substrings from subprocess output before surfacing it in
/// an error. Redacts:
/// - configured passwords/tokens/passphrases,
/// - userinfo embedded in an HTTP(S) URL, and
/// - any `Authorization: Basic|Bearer <value>` header string that git or its
///   HTTP backend may have echoed via trace output.
fn sanitize_subprocess_output(text: &str, credentials: &GitCredentials) -> String {
    let mut cleaned = text.to_string();
    for secret in [
        credentials.password.as_deref(),
        credentials.token.as_deref(),
        credentials.ssh_passphrase.as_deref(),
    ]
    .into_iter()
    .flatten()
    .filter(|s| !s.is_empty())
    {
        cleaned = cleaned.replace(secret, "<redacted>");
    }

    // Redact any Authorization header (Basic / Bearer / custom scheme) the
    // subprocess might have printed. The match is scoped to the remainder of
    // the line so surrounding log context is preserved.
    let cleaned = AUTH_HEADER_RE
        .replace_all(&cleaned, "${1}<redacted>")
        .into_owned();

    // Redact userinfo in any URL the subprocess may have echoed.
    let mut out = String::with_capacity(cleaned.len());
    let mut rest = cleaned.as_str();
    while let Some(scheme_idx) = rest.find("://") {
        let after_scheme = scheme_idx + 3;
        // Look up to the first `/`, `?`, or whitespace to bound the authority.
        let authority_end = rest[after_scheme..]
            .find(['/', '?', ' ', '\t', '\n'])
            .map_or(rest.len(), |i| after_scheme + i);
        let authority = &rest[after_scheme..authority_end];
        if let Some(at_idx) = authority.rfind('@') {
            out.push_str(&rest[..after_scheme]);
            out.push_str("<redacted>@");
            out.push_str(&authority[at_idx + 1..]);
            rest = &rest[authority_end..];
        } else {
            out.push_str(&rest[..authority_end]);
            rest = &rest[authority_end..];
        }
    }
    out.push_str(rest);
    out
}

/// Environment variables that can cause `git` / `curl` / Git credential
/// helpers to emit verbose trace output containing headers and credentials.
/// We explicitly clear them on any subprocess we launch so sensitive
/// material isn't echoed into our captured stderr.
const GIT_TRACE_ENV_VARS: &[&str] = &[
    "GIT_TRACE",
    "GIT_TRACE_CURL",
    "GIT_TRACE_CURL_NO_DATA",
    "GIT_TRACE_PACKET",
    "GIT_TRACE_PACK_ACCESS",
    "GIT_TRACE_PERFORMANCE",
    "GIT_TRACE_SETUP",
    "GIT_TRACE_SHALLOW",
    "GIT_CURL_VERBOSE",
    "GCM_TRACE",
];

/// The connector's credentials together with the remote they belong to.
struct LfsCredentials {
    remote: Option<CredentialOrigin>,
    /// The LFS endpoint of the configured remote, which every `git lfs` command is pinned to.
    endpoint: String,
    credentials: GitCredentials,
}

/// The Git LFS endpoint `git lfs` derives from the configured remote when nothing overrides it.
///
/// A repository's `.lfsconfig` can set `lfs.url` (and `remote.<name>.lfsurl`) to any URL, and
/// `git lfs` would then send its requests there from the runtime's network, including to
/// loopback, private and cloud metadata addresses the repository's authors cannot reach.
/// The repository's own Git configuration outranks `.lfsconfig`, so the connector sets
/// `lfs.url` to this value in the cache's configuration before every `git lfs` run, and LFS
/// traffic goes only to the remote the dataset names.
///
/// This follows the derivation `git lfs` applies to a clone URL: one trailing `/` is dropped,
/// a `file://` URL is used as it is, and any other URL gets `/info/lfs` appended when it ends
/// in `.git`, and `.git/info/lfs` otherwise. An SSH remote is given as it is: `git lfs` then
/// asks the server over SSH for the endpoint (`git-lfs-authenticate`, or the SSH transfer
/// protocol), as it does by default. See [`pins_lfs_endpoint`] for the one way that value
/// differs from the endpoint `git lfs` derives itself.
fn lfs_endpoint_of_remote(remote: &str) -> String {
    if is_ssh_remote(remote) {
        return remote.to_string();
    }
    let url = remote.strip_suffix('/').unwrap_or(remote);
    if url.starts_with("file://") {
        return url.to_string();
    }
    let repository = url.strip_suffix(".git").unwrap_or(url);
    format!("{repository}.git/info/lfs")
}

/// Whether `lfs.url` is set in the cache's configuration for `remote`.
///
/// No `lfs.url` gives an SSH remote the endpoint `git lfs` derives for it. `git lfs` reads the
/// HTTPS address it falls back to from the same value as the SSH host and path: given the
/// remote, it uses `https://host/path.git` in place of the `https://host/path.git/info/lfs`
/// it derives from a clone URL, and a server whose `git-lfs-authenticate` answer names no
/// `href` is then asked at the wrong path. So an SSH remote is pinned only when the
/// repository has a `.lfsconfig`, which is the only place a repository can name another
/// endpoint, and is otherwise left to derive the endpoint as it does without the pin.
fn pins_lfs_endpoint(remote: &str, repository_has_lfsconfig: bool) -> bool {
    repository_has_lfsconfig || !is_ssh_remote(remote)
}

/// Whether `git lfs` would read a `.lfsconfig` in this repository. It reads the one in the
/// working tree, or else the one in the index, or else the one in `HEAD`. A place that cannot
/// be read counts as holding one, which keeps the endpoint pinned.
fn has_lfsconfig(repo: &Repository, cache_path: &Path) -> bool {
    const LFSCONFIG: &str = ".lfsconfig";
    let in_working_tree = match cache_path.join(LFSCONFIG).symlink_metadata() {
        Ok(_) => true,
        Err(err) => err.kind() != std::io::ErrorKind::NotFound,
    };
    let in_index = repo.index().map_or(true, |index| {
        index.get_path(Path::new(LFSCONFIG), 0).is_some()
    });
    let in_head = match repo.head().and_then(|head| head.peel_to_tree()) {
        Ok(tree) => tree.get_name(LFSCONFIG).is_some(),
        Err(err) => !matches!(
            err.code(),
            git2::ErrorCode::UnbornBranch | git2::ErrorCode::NotFound
        ),
    };
    in_working_tree || in_index || in_head
}

/// Set `lfs.url` in the cache's own configuration to `endpoint`, or remove it where
/// [`pins_lfs_endpoint`] leaves the endpoint to `git lfs`, so that a pin an earlier run wrote
/// does not outlive the `.lfsconfig` it was written for.
fn pin_lfs_endpoint(
    repo: &Repository,
    cache_path: &Path,
    remote: &str,
    endpoint: &str,
) -> Result<()> {
    let mut config = repo
        .config()
        .and_then(|config| config.open_level(ConfigLevel::Local))
        .context(GitSnafu)?;
    if pins_lfs_endpoint(remote, has_lfsconfig(repo, cache_path)) {
        return config.set_str("lfs.url", endpoint).context(GitSnafu);
    }
    match config.remove("lfs.url") {
        Ok(()) => Ok(()),
        Err(err) if err.code() == git2::ErrorCode::NotFound => Ok(()),
        Err(source) => Err(Error::GitError { source }),
    }
}

/// Whether git reaches `remote` over SSH: an `ssh://` URL, or the scp-like `[user@]host:path`
/// form, which git recognizes by a `:` before any `/`.
fn is_ssh_remote(remote: &str) -> bool {
    match remote.split_once("://") {
        Some((scheme, _)) => matches!(
            scheme.to_ascii_lowercase().as_str(),
            "ssh" | "git+ssh" | "ssh+git"
        ),
        None => remote
            .split_once(':')
            .is_some_and(|(before, _)| !before.is_empty() && !before.contains('/')),
    }
}

/// The `protocol` and `host` git names when it asks a credential helper for the HTTP(S)
/// credentials of a URL. The connector's credentials belong to the configured remote, so they
/// are given only for its origin.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CredentialOrigin {
    protocol: String,
    /// The host as git writes it: with the port only when the URL names one. Both spellings of
    /// a default port name one origin, so both are accepted.
    hosts: Vec<String>,
}

impl CredentialOrigin {
    /// The origin whose credential requests the connector answers, for the configured remote.
    ///
    /// Git LFS reaches an HTTP(S) remote's own origin, and an SSH remote's host over HTTPS.
    /// A local or `file://` remote has no HTTP origin, so no credential is given for it.
    fn of_remote(remote: &str) -> Option<Self> {
        if remote.contains("://") {
            let url = Url::parse(remote).ok()?;
            let host = url.host_str()?.to_ascii_lowercase();
            return match url.scheme() {
                "https" | "http" => {
                    let mut hosts = vec![];
                    match (url.port(), url.port_or_known_default()) {
                        (Some(port), _) => hosts.push(format!("{host}:{port}")),
                        (None, Some(default)) => {
                            hosts.push(host.clone());
                            hosts.push(format!("{host}:{default}"));
                        }
                        (None, None) => hosts.push(host),
                    }
                    Some(Self {
                        protocol: url.scheme().to_string(),
                        hosts,
                    })
                }
                "ssh" | "git+ssh" | "ssh+git" => Some(Self::https(&host)),
                _ => None,
            };
        }
        // scp-like `[user@]host:path`, with an IPv6 host in brackets.
        let host = if let Some((before, rest)) = remote.split_once('[') {
            if before.contains(':') || before.contains('/') {
                return None;
            }
            format!("[{}]", rest.split_once(']')?.0)
        } else {
            let (authority, _) = remote.split_once(':')?;
            authority.rsplit('@').next()?.to_string()
        };
        let host = host.to_ascii_lowercase();
        (!host.is_empty() && !host.contains('/')).then(|| Self::https(&host))
    }

    fn https(host: &str) -> Self {
        Self {
            protocol: "https".to_string(),
            hosts: vec![host.to_string(), format!("{host}:443")],
        }
    }
}

/// Ephemeral on-disk git credential helper that gives the connector's configured HTTP(S)
/// credentials to `git lfs`, and only for the configured remote's origin.
///
/// Git LFS asks for credentials for whatever endpoint it reaches. The connector pins that
/// endpoint to the remote's (see [`lfs_endpoint_of_remote`]), but the server can still
/// redirect a transfer elsewhere. The helper reads the `protocol` and `host` git sends and
/// answers only when they are the remote's, so no other server receives the connector's token.
///
/// Command-line arguments for processes are observable via `ps` on most hosts, so the
/// credentials are not put in argv (`-c http.extraHeader=...`); the helper script holds them.
/// The backing temp dir is 0o700 and is removed automatically when this value drops.
struct TempCredentialHelper {
    _dir: tempfile::TempDir,
    script: PathBuf,
}

impl TempCredentialHelper {
    fn new(lfs: &LfsCredentials) -> Result<Option<Self>> {
        let Some((user, pass)) = basic_auth_parts(&lfs.credentials) else {
            return Ok(None);
        };
        let Some(remote) = lfs.remote.as_ref() else {
            return Ok(None);
        };
        let dir = tempfile::Builder::new()
            .prefix("spice-git-credential-")
            .tempdir()
            .context(IoSnafu)?;
        let script = dir.path().join("credential-helper.sh");
        std::fs::write(&script, credential_helper_script(remote, &user, &pass)).context(IoSnafu)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
                .context(IoSnafu)?;
        }
        Ok(Some(Self { _dir: dir, script }))
    }

    /// The `credential.helper` value that runs this script: a shell snippet (`!`), so a
    /// temporary directory with a space in its path still runs.
    fn config_value(&self) -> String {
        format!("!{}", sh_single_quote(&self.script.to_string_lossy()))
    }
}

/// A git credential helper (`git help credentials`) that answers `get` with `user` and `pass`
/// when git asks for `remote`'s protocol and host, and with nothing otherwise.
fn credential_helper_script(remote: &CredentialOrigin, user: &str, pass: &str) -> String {
    let hosts = remote
        .hosts
        .iter()
        .map(|host| sh_single_quote(host))
        .collect::<Vec<_>>()
        .join("|");
    format!(
        "#!/bin/sh\n\
         [ \"$1\" = get ] || exit 0\n\
         protocol=\n\
         host=\n\
         while IFS='=' read -r key value; do\n\
         \x20 case \"$key\" in\n\
         \x20   protocol) protocol=$value ;;\n\
         \x20   host) host=$value ;;\n\
         \x20 esac\n\
         done\n\
         [ \"$protocol\" = {protocol} ] || exit 0\n\
         host=$(printf '%s' \"$host\" | tr '[:upper:]' '[:lower:]')\n\
         case \"$host\" in\n\
         \x20 {hosts}) printf 'username=%s\\npassword=%s\\n' {user} {pass} ;;\n\
         esac\n",
        protocol = sh_single_quote(&remote.protocol),
        user = sh_single_quote(user),
        pass = sh_single_quote(pass),
    )
}

fn basic_auth_parts(credentials: &GitCredentials) -> Option<(String, String)> {
    if let Some(token) = credentials.token.as_deref() {
        let user = credentials.username.as_deref().unwrap_or("x-access-token");
        return Some((user.to_string(), token.to_string()));
    }
    credentials.password.as_deref().map(|pass| {
        let user = credentials.username.as_deref().unwrap_or("git");
        (user.to_string(), pass.to_string())
    })
}

fn sh_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn run_git_lfs_command(
    cache_path: &Path,
    args: &[&str],
    label: &str,
    lfs: &LfsCredentials,
) -> Result<()> {
    let credentials = &lfs.credentials;
    let mut cmd = Command::new("git");
    cmd.current_dir(cache_path);

    // Force `git` and all child processes (including `git lfs`) to operate
    // non-interactively and to authenticate with the connector's configured
    // credentials rather than with whatever happens to be on the host.
    cmd.env("GIT_TERMINAL_PROMPT", "0");

    // Clear any ambient tracing that would echo request headers or credential
    // helper input/output into stderr.
    for key in GIT_TRACE_ENV_VARS {
        cmd.env_remove(key);
    }

    // HTTP(S): answer credential requests through a temporary credential
    // helper bound to the remote's origin, instead of embedding the secret in
    // argv via `-c http.extraHeader=...`, which would leak the credential to
    // anyone able to enumerate processes on the host. An askpass program is
    // not used: it sees only a prompt, so it cannot tell the remote from an
    // endpoint the repository chose.
    let helper = TempCredentialHelper::new(lfs)?;
    if let Some(ref helper) = helper {
        cmd.env_remove("GIT_ASKPASS");
        cmd.env_remove("SSH_ASKPASS");
        cmd.arg("-c")
            .arg(format!("credential.helper={}", helper.config_value()));
    }

    // SSH: point `ssh` at the configured private key. The passphrase (if
    // any) is expected to be cached by ssh-agent; we do not persist it to
    // disk.
    if let Some(ref key_path) = credentials.ssh_key_path {
        let ssh_cmd = format!(
            "ssh -i {} -o IdentitiesOnly=yes -o BatchMode=yes",
            sh_single_quote(&key_path.to_string_lossy())
        );
        cmd.env("GIT_SSH_COMMAND", ssh_cmd);
    } else if !credentials.ssh_use_agent {
        // Reject agent-based auth if the operator explicitly disabled it.
        cmd.env(
            "GIT_SSH_COMMAND",
            "ssh -o IdentitiesOnly=yes -o BatchMode=yes",
        );
    }

    cmd.arg("lfs").args(args);

    let output = cmd.output().context(IoSnafu)?;
    drop(helper); // release the credential helper's temp dir before we return

    if output.status.success() {
        Ok(())
    } else {
        let raw_stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let message = if raw_stderr.is_empty() {
            format!("exit code {:?}", output.status.code())
        } else {
            sanitize_subprocess_output(&raw_stderr, credentials)
        };
        Err(Error::GitLfsFailed {
            operation: label.to_string(),
            message,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct TestRateLimiter;

    #[async_trait]
    impl RateLimiter for TestRateLimiter {
        async fn update_from_headers(&self, _headers: &reqwest::header::HeaderMap) {}
        async fn check_rate_limit(
            &self,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }

    fn test_client(url: &str) -> Result<GitClient> {
        let rate_limiter: Arc<dyn RateLimiter> = Arc::new(TestRateLimiter);
        GitClient::new(
            url,
            None,
            rate_limiter,
            Some(std::env::temp_dir().join("spice_git_test_cache")),
            DEFAULT_MAX_FILE_BYTES,
            GitCredentials::default(),
            false,
            GitResilienceConfig::default(),
        )
    }

    fn lfs_credentials(remote: &str, token: &str) -> LfsCredentials {
        LfsCredentials {
            remote: CredentialOrigin::of_remote(remote),
            endpoint: lfs_endpoint_of_remote(remote),
            credentials: GitCredentials {
                token: Some(token.to_string()),
                ..GitCredentials::default()
            },
        }
    }

    /// What `git credential fill` returns for `protocol://host` when the only credential
    /// helper is `helper`: the request `git lfs` makes for an endpoint before it sends
    /// credentials there. Host-level helpers and prompts are switched off, so the answer is
    /// the helper's alone.
    fn credential_fill(helper: &TempCredentialHelper, protocol: &str, host: &str) -> String {
        use std::io::Write;
        use std::process::Stdio;

        let home = tempfile::tempdir().expect("an empty HOME for git");
        let mut child = Command::new("git")
            .args(["-c", "credential.helper="])
            .arg("-c")
            .arg(format!("credential.helper={}", helper.config_value()))
            .args(["credential", "fill"])
            .env("HOME", home.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env_remove("GIT_ASKPASS")
            .env_remove("SSH_ASKPASS")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("git runs");
        child
            .stdin
            .take()
            .expect("git's stdin")
            .write_all(format!("protocol={protocol}\nhost={host}\n\n").as_bytes())
            .expect("git reads the request");
        let output = child.wait_with_output().expect("git finishes");
        String::from_utf8(output.stdout).expect("git prints text")
    }

    /// The finding this guards against: a repository's `.lfsconfig` can send `git lfs` to any
    /// server, which then asks for credentials. The helper gives the connector's token to the
    /// configured remote's origin and to nothing else: not another host, not plaintext HTTP,
    /// and not another port.
    #[test]
    fn the_lfs_credential_helper_answers_only_for_the_remote() {
        let lfs = lfs_credentials("https://github.com/owner/repo.git", "t0k'en");
        let helper = TempCredentialHelper::new(&lfs)
            .expect("the helper is written")
            .expect("a token for an https remote yields a helper");

        let answered =
            "protocol=https\nhost=github.com\nusername=x-access-token\npassword=t0k'en\n";
        assert_eq!(credential_fill(&helper, "https", "github.com"), answered);
        assert_eq!(
            credential_fill(&helper, "https", "GitHub.com"),
            "protocol=https\nhost=GitHub.com\nusername=x-access-token\npassword=t0k'en\n",
            "host names compare without case"
        );
        assert_eq!(
            credential_fill(&helper, "https", "github.com:443"),
            "protocol=https\nhost=github.com:443\nusername=x-access-token\npassword=t0k'en\n"
        );
        for (protocol, host) in [
            ("https", "lfs.attacker.example"),
            ("https", "github.com.attacker.example"),
            ("http", "github.com"),
            ("https", "github.com:8443"),
        ] {
            assert_eq!(
                credential_fill(&helper, protocol, host),
                "",
                "{protocol}://{host} must not receive the token"
            );
        }
    }

    #[test]
    fn the_lfs_credential_origin_follows_the_remote() {
        let origin = |remote: &str| CredentialOrigin::of_remote(remote);
        assert_eq!(
            origin("git@github.com:owner/repo.git"),
            Some(CredentialOrigin {
                protocol: "https".to_string(),
                hosts: vec!["github.com".to_string(), "github.com:443".to_string()],
            })
        );
        assert_eq!(
            origin("http://git.internal:8080/repo.git"),
            Some(CredentialOrigin {
                protocol: "http".to_string(),
                hosts: vec!["git.internal:8080".to_string()],
            })
        );
        assert_eq!(
            origin("GitHub.com:owner/repo.git"),
            Some(CredentialOrigin {
                protocol: "https".to_string(),
                hosts: vec!["github.com".to_string(), "github.com:443".to_string()],
            }),
            "an scp-like remote without a user"
        );
        assert_eq!(origin("file:///tmp/repo"), None);
        assert_eq!(origin("/srv/git/repo.git"), None);
        assert!(
            TempCredentialHelper::new(&lfs_credentials("file:///tmp/repo", "token"))
                .expect("nothing to write")
                .is_none(),
            "a local remote has no origin to give credentials to"
        );
    }

    /// The endpoint each remote form pins `git lfs` to. The expected values are what
    /// `git lfs env` (git-lfs 3.6.1) prints as `Endpoint=` for that remote with no
    /// `.lfsconfig`, and, given each value as `lfs.url`, it prints the same endpoint again. For
    /// an SSH remote it prints the same `SSH=` host and path.
    #[test]
    fn the_lfs_endpoint_is_the_remotes_own() {
        for (remote, endpoint) in [
            (
                "https://github.com/owner/repo.git",
                "https://github.com/owner/repo.git/info/lfs",
            ),
            (
                "https://github.com/owner/repo",
                "https://github.com/owner/repo.git/info/lfs",
            ),
            (
                "https://github.com/owner/repo/",
                "https://github.com/owner/repo.git/info/lfs",
            ),
            (
                "http://127.0.0.1:8080/repo.git",
                "http://127.0.0.1:8080/repo.git/info/lfs",
            ),
            (
                "git://example.com/owner/repo",
                "git://example.com/owner/repo.git/info/lfs",
            ),
            ("file:///srv/repo.git", "file:///srv/repo.git"),
            ("file:///srv/repo", "file:///srv/repo"),
            ("/srv/repo.git", "/srv/repo.git/info/lfs"),
            (
                "ssh://git@example.com/owner/repo.git",
                "ssh://git@example.com/owner/repo.git",
            ),
            (
                "git@example.com:owner/repo.git",
                "git@example.com:owner/repo.git",
            ),
        ] {
            assert_eq!(lfs_endpoint_of_remote(remote), endpoint, "remote {remote}");
        }
    }

    /// `lfs.url` in the configuration of the repository at `path`.
    fn pinned_lfs_url(path: &Path) -> Option<String> {
        Repository::open(path)
            .expect("open the repository")
            .config()
            .expect("the repository's configuration")
            .open_level(ConfigLevel::Local)
            .expect("the repository's own configuration")
            .get_string("lfs.url")
            .ok()
    }

    /// An SSH remote is pinned while the repository has a `.lfsconfig`, which could name
    /// another endpoint, and is otherwise left with no `lfs.url`: `git lfs env` (git-lfs
    /// 3.6.0) prints `Endpoint=https://example.com/owner/repo.git/info/lfs` for that remote
    /// with no `lfs.url`, and `Endpoint=https://example.com/owner/repo.git` with `lfs.url`
    /// set to the remote. Every other remote is always pinned.
    #[test]
    fn an_ssh_remote_is_pinned_only_when_the_repository_has_an_lfsconfig() {
        const SSH: &str = "git@example.com:owner/repo.git";
        const HTTPS: &str = "https://example.com/owner/repo.git";
        let dir = tempfile::tempdir().expect("a directory for the repository");
        let repo = Repository::init(dir.path()).expect("create the repository");
        let pin = |remote: &str| {
            pin_lfs_endpoint(&repo, dir.path(), remote, &lfs_endpoint_of_remote(remote))
                .expect("decide the pin");
            pinned_lfs_url(dir.path())
        };

        assert_eq!(pin(SSH), None, "no `.lfsconfig`");
        assert_eq!(
            pin(HTTPS).as_deref(),
            Some("https://example.com/owner/repo.git/info/lfs"),
            "an HTTPS remote is pinned without a `.lfsconfig`"
        );
        assert_eq!(pin(SSH), None, "the pin of an earlier run is removed");

        // In the working tree only.
        let lfsconfig = dir.path().join(".lfsconfig");
        std::fs::write(&lfsconfig, "[lfs]\n\turl = http://169.254.169.254/\n")
            .expect("write .lfsconfig");
        assert_eq!(
            pin(SSH).as_deref(),
            Some(SSH),
            "`.lfsconfig` in the working tree"
        );

        // In the index only.
        let mut index = repo.index().expect("the index");
        index
            .add_path(Path::new(".lfsconfig"))
            .expect("add .lfsconfig to the index");
        index.write().expect("write the index");
        std::fs::remove_file(&lfsconfig).expect("remove .lfsconfig");
        assert!(pin(HTTPS).is_some(), "an HTTPS remote is pinned");
        assert_eq!(pin(SSH).as_deref(), Some(SSH), "`.lfsconfig` in the index");

        // In `HEAD` only.
        let tree = repo
            .find_tree(index.write_tree().expect("write the tree"))
            .expect("the tree");
        let author = git2::Signature::now("test", "test@example.com").expect("a signature");
        repo.commit(Some("HEAD"), &author, &author, "add .lfsconfig", &tree, &[])
            .expect("commit .lfsconfig");
        index
            .remove_path(Path::new(".lfsconfig"))
            .expect("remove from the index");
        index.write().expect("write the index");
        assert_eq!(pin(SSH).as_deref(), Some(SSH), "`.lfsconfig` in HEAD");
    }

    #[test]
    fn validate_https_repo_url() {
        GitClient::validate_repo_url("https://github.com/spiceai/spiceai.git")
            .expect("valid https url");
    }

    #[test]
    fn validate_git_ssh_repo_url() {
        GitClient::validate_repo_url("git@github.com:spiceai/spiceai.git").expect("valid ssh url");
    }

    #[test]
    fn validate_file_scheme_repo_url() {
        GitClient::validate_repo_url("file:///tmp/spiceai-repo").expect("valid file url");
    }

    #[test]
    fn reject_unknown_scheme_repo_url() {
        let err = GitClient::validate_repo_url("ftp://github.com/spiceai/spiceai.git")
            .expect_err("should fail");
        match err {
            Error::InvalidConfiguration { message } => {
                assert!(message.contains("Unsupported Git URL scheme"));
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn backoff_method_parse() {
        assert_eq!(
            BackoffMethod::parse("exponential").expect("valid"),
            BackoffMethod::Exponential
        );
        assert_eq!(
            BackoffMethod::parse("FIBONACCI").expect("valid"),
            BackoffMethod::Fibonacci
        );
        let Err(_) = BackoffMethod::parse("bogus") else {
            panic!("bogus backoff should error")
        };
    }

    #[test]
    fn exponential_backoff_is_bounded() {
        let client = test_client("https://github.com/spiceai/spiceai.git").expect("valid client");
        let long_delay = client.backoff_delay(50);
        assert!(long_delay <= RETRY_MAX_BACKOFF);
    }

    #[test]
    fn credentials_empty_when_unset() {
        let creds = GitCredentials::default();
        assert!(creds.is_empty());
    }

    #[test]
    fn resolve_credentials_rejects_userpass_without_creds() {
        let creds = GitCredentials::default();
        let result =
            GitClient::resolve_credentials(&creds, None, CredentialType::USER_PASS_PLAINTEXT);
        let Err(err) = result else {
            panic!("expected error when no credentials are configured");
        };
        assert!(
            err.message().to_ascii_lowercase().contains("credentials"),
            "unexpected error message: {}",
            err.message()
        );
        // Missing creds must be classified as auth so the retry loop treats
        // them as permanent, not transient.
        assert_eq!(err.code(), git2::ErrorCode::Auth);
    }

    #[test]
    fn sanitize_repo_url_strips_userinfo() {
        assert_eq!(
            sanitize_repo_url("https://user:token@github.com/owner/repo.git"),
            "https://github.com/owner/repo.git"
        );
        assert_eq!(
            sanitize_repo_url("https://github.com/owner/repo.git"),
            "https://github.com/owner/repo.git"
        );
        // Non-URL shorthand (SSH `git@host:path`) passes through unchanged.
        assert_eq!(
            sanitize_repo_url("git@github.com:owner/repo.git"),
            "git@github.com:owner/repo.git"
        );
    }

    /// The libgit2 credential type `cred` was built as. `credtype()` is a C
    /// enum whose width is platform dependent (`u32`, or `i32` under MSVC), so
    /// both sides of a comparison are widened to `i64`.
    fn credtype_of(cred: &Cred) -> i64 {
        i64::from(cred.credtype())
    }

    fn credtype_bits(kind: CredentialType) -> i64 {
        i64::from(kind.bits())
    }

    /// Reads one request's head from `stream`. `None` when the client goes away.
    fn read_request_head(stream: &mut std::net::TcpStream) -> Option<String> {
        use std::io::Read;

        let mut request_bytes = Vec::new();
        let mut chunk = [0_u8; 1024];
        while !request_bytes.windows(4).any(|window| window == b"\r\n\r\n") {
            let received = stream.read(&mut chunk).ok()?;
            if received == 0 {
                return None;
            }
            request_bytes.extend_from_slice(&chunk[..received]);
        }
        Some(String::from_utf8_lossy(&request_bytes).to_ascii_lowercase())
    }

    const BASIC_CHALLENGE: &str = concat!(
        "HTTP/1.1 401 Unauthorized\r\n",
        "WWW-Authenticate: Basic realm=\"spice-test\"\r\n",
        "Content-Length: 0\r\n\r\n",
    );

    /// Answers a request without credentials with a `401` Basic challenge, and one that carries them
    /// with `response`. Returns the URL of a repository on it, and the number of requests received
    /// that carried credentials. The thread serves until the test process ends.
    fn start_auth_server(response: String) -> (String, Arc<AtomicU64>) {
        use std::io::Write;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local port");
        let addr = listener.local_addr().expect("the server's address");
        let offers = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&offers);
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                while let Some(head) = read_request_head(&mut stream) {
                    let answer = if head.contains("\r\nauthorization:") {
                        counted.fetch_add(1, Ordering::SeqCst);
                        response.as_str()
                    } else {
                        BASIC_CHALLENGE
                    };
                    if stream.write_all(answer.as_bytes()).is_err() {
                        break;
                    }
                }
            }
        });
        (format!("http://{addr}/owner/repo.git"), offers)
    }

    fn client_with_token(
        repo_url: &str,
        cache: &Path,
        disable_on_permanent_error: bool,
    ) -> GitClient {
        GitClient::new(
            repo_url,
            None,
            Arc::new(TestRateLimiter),
            Some(cache.to_path_buf()),
            DEFAULT_MAX_FILE_BYTES,
            GitCredentials {
                token: Some("wrong".to_string()),
                ..GitCredentials::default()
            },
            false,
            GitResilienceConfig {
                disable_on_permanent_error,
                ..GitResilienceConfig::default()
            },
        )
        .expect("a client")
    }

    #[tokio::test]
    async fn a_rejected_token_disables_the_connector() {
        let (repo_url, offers) = start_auth_server(BASIC_CHALLENGE.to_string());
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let client = client_with_token(&repo_url, &cache.path().join("cache"), true);

        let Err(error) = client.get_repository().await else {
            panic!("the server rejects every token");
        };
        assert!(
            matches!(&error, Error::AuthenticationFailed { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "Authentication failed for Git repository {repo_url}: the server rejected the credentials; class=Http (34); code=Auth (-16). Verify the credentials and ensure the host is reachable."
            )
        );
        assert_eq!(offers.load(Ordering::SeqCst), 1);

        assert!(matches!(
            client.get_repository().await,
            Err(Error::ConnectorDisabled)
        ));
        assert_eq!(offers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_rejected_token_is_offered_again_by_the_next_scan_when_disabling_is_off() {
        let (repo_url, offers) = start_auth_server(BASIC_CHALLENGE.to_string());
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let client = client_with_token(&repo_url, &cache.path().join("cache"), false);

        for scan in 1..=2 {
            assert!(matches!(
                client.get_repository().await,
                Err(Error::AuthenticationFailed { .. })
            ));
            assert_eq!(offers.load(Ordering::SeqCst), scan);
        }
    }

    #[test]
    fn http_server_is_the_url_before_its_path_as_written() {
        for (url, server) in [
            ("http://LOCALHOST:9418/r.git", Some("http://LOCALHOST:9418")),
            ("http://localhost:9418/r.git", Some("http://localhost:9418")),
            ("https://localhost/r.git", Some("https://localhost")),
            ("http://::1:9418/r.git", Some("http://::1:9418")),
            ("https://host", Some("https://host")),
            ("ssh://git@host/r.git", None),
            ("git@host:r.git", None),
        ] {
            assert_eq!(http_server(url), server, "{url}");
        }
    }

    #[tokio::test]
    async fn each_server_of_a_redirect_chain_is_offered_the_credentials() {
        let redirect_to = |target: &str| {
            format!(
                "HTTP/1.1 302 Found\r\nLocation: {target}/info/refs?service=git-upload-pack\r\nContent-Length: 0\r\n\r\n"
            )
        };
        let (last, last_offers) =
            start_auth_server("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string());
        let (middle, middle_offers) = start_auth_server(redirect_to(&last));
        let (repo_url, offers) = start_auth_server(redirect_to(&middle));
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let mut client = client_with_token(&repo_url, &cache.path().join("cache"), true);
        client.resilience.max_retries = 0;

        let Err(error) = client.get_repository().await else {
            panic!("the last server has no repository");
        };
        assert_eq!(
            error.to_string(),
            "Failed to access Git repository: unexpected http status code: 404; class=Http (34)"
        );
        for offers in [offers, middle_offers, last_offers] {
            assert_eq!(offers.load(Ordering::SeqCst), 1);
        }
    }

    /// A local HTTP server that answers every request with a `401` Basic
    /// challenge until one arrives carrying an `Authorization` header, answers
    /// that one with `404`, and hands back the header. libgit2 only sends
    /// credentials in reply to a challenge, so the captured header is exactly
    /// the username and password the credentials callback produced.
    struct BasicAuthChallenge {
        url: String,
        addr: std::net::SocketAddr,
        stop: Arc<AtomicBool>,
        handle: std::thread::JoinHandle<Option<String>>,
    }

    impl BasicAuthChallenge {
        fn start() -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0")
                .expect("bind a local port for the auth challenge server");
            let addr = listener
                .local_addr()
                .expect("local address of the auth challenge server");
            let stop = Arc::new(AtomicBool::new(false));
            let stop_flag = Arc::clone(&stop);
            let handle = std::thread::spawn(move || {
                for stream in listener.incoming() {
                    if stop_flag.load(Ordering::SeqCst) {
                        return None;
                    }
                    let Ok(mut stream) = stream else {
                        continue;
                    };
                    if let Some(authorization) = Self::serve(&mut stream) {
                        return Some(authorization);
                    }
                }
                None
            });
            Self {
                url: format!("http://{addr}/owner/repo.git"),
                addr,
                stop,
                handle,
            }
        }

        /// Serves requests on one connection until one carries an
        /// `Authorization` header (returned), or the client goes away.
        fn serve(stream: &mut std::net::TcpStream) -> Option<String> {
            use std::io::{Read, Write};

            const CHALLENGE: &str = concat!(
                "HTTP/1.1 401 Unauthorized\r\n",
                "WWW-Authenticate: Basic realm=\"spice-test\"\r\n",
                "Content-Length: 0\r\n",
                "\r\n",
            );
            const NOT_FOUND: &str = concat!(
                "HTTP/1.1 404 Not Found\r\n",
                "Content-Length: 0\r\n",
                "Connection: close\r\n",
                "\r\n",
            );

            let read_timeout = Some(Duration::from_secs(10));
            stream.set_read_timeout(read_timeout).ok()?;
            loop {
                let mut request_bytes = Vec::new();
                let mut chunk = [0_u8; 1024];
                while !request_bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    let received = stream.read(&mut chunk).ok()?;
                    if received == 0 {
                        return None;
                    }
                    request_bytes.extend_from_slice(&chunk[..received]);
                }
                let request = String::from_utf8_lossy(&request_bytes).into_owned();
                let authorization = request.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.trim()
                        .eq_ignore_ascii_case("authorization")
                        .then(|| value.trim().to_string())
                });
                if let Some(authorization) = authorization {
                    // Best effort: the header is already captured, and the
                    // client fails the connection either way.
                    let _ = stream.write_all(NOT_FOUND.as_bytes());
                    return Some(authorization);
                }
                stream.write_all(CHALLENGE.as_bytes()).ok()?;
            }
        }

        /// Stops the server and returns the `Authorization` header it
        /// captured, if the client ever sent one.
        fn finish(self) -> Option<String> {
            self.stop.store(true, Ordering::SeqCst);
            // Wake the accept loop in case the client never came back with
            // credentials; refused once the server has already returned.
            let _ = std::net::TcpStream::connect(self.addr);
            self.handle
                .join()
                .expect("auth challenge server thread must not panic")
        }
    }

    #[test]
    fn resolve_credentials_token_is_used_for_userpass() {
        let creds = GitCredentials {
            token: Some("ghp_token".to_string()),
            ..Default::default()
        };
        let cred =
            GitClient::resolve_credentials(&creds, None, CredentialType::USER_PASS_PLAINTEXT)
                .expect("a token must produce a userpass credential");
        assert_eq!(
            credtype_of(&cred),
            credtype_bits(CredentialType::USER_PASS_PLAINTEXT)
        );

        // `Cred` does not expose the username and password it carries, so let
        // libgit2 put them on the wire through the same callback the client
        // installs, and read them back off the challenge server.
        let server = BasicAuthChallenge::start();
        let mut remote = git2::Remote::create_detached(server.url.as_str())
            .expect("detached remote for the auth challenge server");
        let mut callbacks = RemoteCallbacks::new();
        callbacks.credentials(|_url, username_from_url, allowed_types| {
            GitClient::resolve_credentials(&creds, username_from_url, allowed_types)
        });
        // The server answers the authenticated request with 404, so the
        // connection itself fails once the header has been captured.
        let outcome = remote
            .connect_auth(git2::Direction::Fetch, Some(callbacks), None)
            .map(|_connection| ());
        drop(remote);

        assert_eq!(
            server.finish().as_deref(),
            // base64("x-access-token:ghp_token")
            Some("Basic eC1hY2Nlc3MtdG9rZW46Z2hwX3Rva2Vu"),
            "a token must be the password of user `x-access-token`; connect: {outcome:?}"
        );
    }

    /// A remote on `127.0.0.1` that answers every request with a redirect to the same path on
    /// `localhost` at `target`'s port: another host, as a repository moved to another server
    /// is. Returns its URL.
    fn redirecting_remote(target: std::net::SocketAddr) -> String {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("bind a local port for the redirecting remote");
        let addr = listener
            .local_addr()
            .expect("local address of the redirecting remote");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else {
                    continue;
                };
                let mut request = Vec::new();
                let mut chunk = [0_u8; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    match stream.read(&mut chunk) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => request.extend_from_slice(&chunk[..n]),
                    }
                }
                let request = String::from_utf8_lossy(&request).into_owned();
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/")
                    .to_string();
                let _ = stream.write_all(
                    format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://localhost:{port}{path}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        port = target.port()
                    )
                    .as_bytes(),
                );
            }
        });
        format!("http://{addr}/owner/repo.git")
    }

    /// libgit2 follows a redirect of its first request to another host and answers that host's
    /// authentication challenge with the remote's credentials, while its credentials callback is
    /// still told the remote's URL. The connector's fetch options keep a credentialed fetch on
    /// the remote's host.
    #[test]
    fn credentials_are_not_given_to_a_host_a_redirect_names() {
        let creds = GitCredentials {
            token: Some("ghp_token".to_string()),
            ..Default::default()
        };
        let challenge = BasicAuthChallenge::start();
        let remote_url = redirecting_remote(challenge.addr);
        let dir = tempfile::tempdir().expect("a directory for the repository");
        let repo = Repository::init_bare(dir.path()).expect("an empty repository");
        let mut remote = repo
            .remote_anonymous(&remote_url)
            .expect("a remote for the redirecting server");

        let mut callbacks = RemoteCallbacks::new();
        callbacks.credentials(|_url, username_from_url, allowed_types| {
            GitClient::resolve_credentials(&creds, username_from_url, allowed_types)
        });
        let mut options = GitClient::fetch_options(callbacks, &creds);
        let outcome = remote.fetch(
            &["refs/heads/*:refs/remotes/origin/*"],
            Some(&mut options),
            None,
        );
        drop(remote);

        let message = outcome
            .expect_err("the fetch does not follow the redirect")
            .message()
            .to_string();
        assert_eq!(
            challenge.finish(),
            None,
            "the host the redirect named must not receive the remote's token; fetch: {message}"
        );
    }

    #[test]
    fn resolve_credentials_ssh_agent_only_when_enabled() {
        // With ssh_use_agent = false and no ssh_key_path, SSH_KEY must fall
        // through — not auto-use the agent based on URL shape — and with no
        // other credential type allowed there is nothing left to offer.
        let disabled = GitCredentials::default();
        let Err(err) =
            GitClient::resolve_credentials(&disabled, Some("git"), CredentialType::SSH_KEY)
        else {
            panic!("an ssh-agent credential must not be offered while `ssh_use_agent` is off");
        };
        assert_eq!(err.message(), "unsupported credential type");
        assert_eq!(err.code(), git2::ErrorCode::GenericError);

        // With the agent enabled, the same request is answered from the agent.
        let enabled = GitCredentials {
            ssh_use_agent: true,
            ..Default::default()
        };
        let cred = GitClient::resolve_credentials(&enabled, Some("git"), CredentialType::SSH_KEY)
            .expect("`ssh_use_agent` must produce an ssh-agent credential");
        assert_eq!(credtype_of(&cred), credtype_bits(CredentialType::SSH_KEY));
    }

    /// A repository on disk that a test's `file://` remote URL names.
    struct LocalRemote {
        dir: tempfile::TempDir,
    }

    impl LocalRemote {
        /// The parent directory only: the repository does not exist yet, so a clone fails.
        fn missing() -> Self {
            Self {
                dir: tempfile::tempdir().expect("create the remote's parent directory"),
            }
        }

        fn path(&self) -> PathBuf {
            self.dir.path().join("remote")
        }

        fn url(&self) -> String {
            Url::from_file_path(self.path())
                .expect("a temporary directory is an absolute path")
                .to_string()
        }

        /// Creates the repository with one commit holding `README.md` and `src/lib.rs`.
        fn create(&self) {
            self.create_with("src/lib.rs");
        }

        /// Creates the repository with one commit holding `README.md` and `file`.
        fn create_with(&self, file: &str) {
            let repo = Repository::init(self.path()).expect("create the remote repository");
            std::fs::create_dir_all(self.path().join("src")).expect("create src/");
            std::fs::write(self.path().join("README.md"), "# Readme\n").expect("write README.md");
            std::fs::write(self.path().join(file), "").expect("write the second file");
            let mut index = repo.index().expect("open the index");
            index
                .add_all(["*"], git2::IndexAddOption::DEFAULT, None)
                .expect("stage the files");
            let tree = index.write_tree().expect("write the tree");
            let tree = repo.find_tree(tree).expect("find the tree");
            let author = git2::Signature::now("Spice Test", "test@example.com")
                .expect("build the commit signature");
            repo.commit(Some("HEAD"), &author, &author, "Add files", &tree, &[])
                .expect("commit the files");
        }
    }

    /// Loads a dataset over `remote` with one attempt, and returns the paths a scan reads.
    async fn load_paths(remote: &LocalRemote, cache_path: &Path) -> Result<Vec<String>> {
        load_url_paths(&remote.url(), cache_path).await
    }

    async fn load_url_paths(repo_url: &str, cache_path: &Path) -> Result<Vec<String>> {
        load_reference_paths(repo_url, None, cache_path).await
    }

    async fn load_reference_paths(
        repo_url: &str,
        reference: Option<&str>,
        cache_path: &Path,
    ) -> Result<Vec<String>> {
        let provider = GitTableProvider::new(
            repo_url,
            reference,
            None,
            GitTableConfig {
                fetch_content: false,
                rate_limiter: Arc::new(TestRateLimiter),
                cache_path: Some(cache_path.to_path_buf()),
                max_files: DEFAULT_MAX_FILES,
                max_file_bytes: DEFAULT_MAX_FILE_BYTES,
                credentials: GitCredentials::default(),
                enable_lfs: false,
                resilience: GitResilienceConfig {
                    max_retries: 0,
                    ..GitResilienceConfig::default()
                },
            },
        )
        .await?;
        let batches = provider
            .client
            .fetch_files(None, None, false, Arc::clone(&provider.schema))
            .await?;
        let mut paths = Vec::new();
        for batch in &batches {
            let column = batch
                .column_by_name("path")
                .and_then(|c| c.as_any().downcast_ref::<arrow::array::StringArray>())
                .expect("path is a Utf8 column");
            paths.extend(column.iter().flatten().map(ToString::to_string));
        }
        paths.sort();
        Ok(paths)
    }

    /// A provider over a repository of `files`, with the directories that hold the repository and
    /// its clone. Every scan fetches from the repository, so both have to outlive the provider.
    async fn provider_of(
        files: &[(String, String)],
    ) -> (GitTableProvider, (LocalRemote, tempfile::TempDir)) {
        let remote = LocalRemote::missing();
        remote.create();
        for (path, content) in files {
            std::fs::write(remote.path().join(path), content).expect("write a file");
        }
        let repo = Repository::open(remote.path()).expect("open the remote repository");
        let mut index = repo.index().expect("open the index");
        index
            .add_all(["*"], git2::IndexAddOption::DEFAULT, None)
            .expect("stage the files");
        let tree = index.write_tree().expect("write the tree");
        let tree = repo.find_tree(tree).expect("find the tree");
        let author = git2::Signature::new(
            "Spice Test",
            "test@example.com",
            &git2::Time::new(4_000_000_000, 0),
        )
        .expect("build the commit signature");
        let parent = repo
            .head()
            .and_then(|head| head.peel_to_commit())
            .expect("find the first commit");
        repo.commit(Some("HEAD"), &author, &author, "Add", &tree, &[&parent])
            .expect("commit the files");

        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let provider = GitTableProvider::new(
            &remote.url(),
            None,
            None,
            GitTableConfig {
                fetch_content: true,
                rate_limiter: Arc::new(TestRateLimiter),
                cache_path: Some(cache.path().join("clone")),
                max_files: DEFAULT_MAX_FILES,
                max_file_bytes: DEFAULT_MAX_FILE_BYTES,
                credentials: GitCredentials::default(),
                enable_lfs: false,
                resilience: GitResilienceConfig::default(),
            },
        )
        .await
        .expect("load the dataset");
        (provider, (remote, cache))
    }

    fn numbered_files(count: usize) -> Vec<(String, String)> {
        (0..count)
            .map(|i| (format!("f{i:02}.txt"), format!("content of file {i}")))
            .collect()
    }

    /// A session whose scans send one row per batch.
    fn one_row_batches() -> datafusion::prelude::SessionContext {
        datafusion::prelude::SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .with_batch_size(1)
                .with_target_partitions(1),
        )
    }

    /// A scan that waits for its reader leaves the clone free. Were it to keep the lock, a query
    /// that reads two datasets of one clone in turn would never end.
    #[tokio::test]
    async fn a_scan_whose_reader_stopped_does_not_block_another_scan_of_the_clone() {
        use futures::StreamExt;
        let (provider, _directories) = provider_of(&numbered_files(10)).await;
        let ctx = one_row_batches();
        let state = ctx.state();
        let plan = provider
            .scan(&state, None, &[], None)
            .await
            .expect("plan the first scan");
        let mut first = plan
            .execute(0, ctx.task_ctx())
            .expect("start the first scan");
        let batch = first
            .next()
            .await
            .expect("the first scan has rows")
            .expect("read the first batch");
        assert_eq!(batch.num_rows(), 1, "the batch size bounds each batch");

        let second = async {
            let plan = provider
                .scan(&state, None, &[], None)
                .await
                .expect("plan the second scan");
            datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("read the second scan")
        };
        let second = tokio::time::timeout(Duration::from_secs(30), second)
            .await
            .expect("the second scan ends while the first waits for its reader");
        // `README.md`, `src/lib.rs` and the 10 numbered files.
        assert_eq!(second.iter().map(RecordBatch::num_rows).sum::<usize>(), 12);

        let mut rest = 0;
        while let Some(batch) = first.next().await {
            rest += batch.expect("read on after the pause").num_rows();
        }
        assert_eq!(rest, 11, "the paused scan still returns every other row");
    }

    /// A query for some of the columns returns the values a query for all of them does, and a limit
    /// or an empty projection counts the same rows.
    #[tokio::test]
    async fn a_projection_returns_the_values_of_the_full_scan() {
        let (provider, _directories) = provider_of(&numbered_files(5)).await;
        let ctx = one_row_batches();
        let state = ctx.state();
        let schema = provider.schema();
        let read = async |projection: Option<&[usize]>, limit| {
            let plan = provider
                .scan(&state, projection, &[], limit)
                .await
                .expect("plan the scan");
            let schema = plan.schema();
            let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("read the scan");
            arrow::compute::concat_batches(&schema, &batches).expect("one schema for every batch")
        };

        let all = read(None, None).await;
        assert_eq!(all.num_rows(), 7);
        let contents = all
            .column_by_name("content")
            .and_then(|c| c.as_any().downcast_ref::<arrow::array::StringArray>())
            .expect("content is a Utf8 column");
        assert!(
            contents.iter().flatten().any(|c| c == "content of file 3"),
            "the full scan reads the text of the files"
        );
        for column in ["content", "created_at", "updated_at"] {
            let values = all.column_by_name(column).expect("the column exists");
            assert_eq!(values.null_count(), 0, "{column} is set for every file");
        }

        for index in 0..schema.fields().len() {
            let one = read(Some(&[index]), None).await;
            assert_eq!(one, all.project(&[index]).expect("project the full scan"));
        }
        let reversed: Vec<usize> = (0..schema.fields().len()).rev().collect();
        assert_eq!(
            read(Some(&reversed), None).await,
            all.project(&reversed).expect("project the full scan")
        );
        assert_eq!(read(Some(&[]), None).await.num_rows(), 7);
        assert_eq!(read(None, Some(3)).await, all.slice(0, 3));
    }

    /// A walk whose reader is gone ends at the next file. Otherwise it would hold its thread, and
    /// read the history of every file left, for rows that nobody takes.
    #[tokio::test]
    async fn a_walk_whose_reader_is_gone_ends_at_the_next_file() {
        let (provider, _directories) = provider_of(&numbered_files(10)).await;
        let repo = Repository::open(&provider.client.cache_path).expect("open the clone");
        let options = ReadOptions {
            limit: None,
            include: None,
            fetch_content: true,
            fetch_timestamps: false,
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            lfs_content_root: None,
            batch_rows: DEFAULT_BATCH_ROWS,
            blob_load_lock: Arc::default(),
            selected: None,
        };
        let (commit, rows, _) = provider
            .client
            .resolve_commit(&options, &provider.schema, None)
            .await
            .expect("resolve the commit");
        assert_eq!(rows, 12);
        let read_until = |entries: usize| {
            let checks = std::cell::Cell::new(0);
            let mut rows = 0;
            GitClient::read_commit(
                &repo,
                commit,
                &options,
                &provider.schema,
                &|| {
                    checks.set(checks.get() + 1);
                    checks.get() > entries
                },
                |batch| {
                    rows += batch.num_rows();
                    Ok(true)
                },
            )
            .expect("a walk without a reader is not an error");
            (checks.get(), rows)
        };
        // The check that ends the walk, and the one after it that drops the rows read so far.
        assert_eq!(read_until(3), (5, 0));
        // 13 tree entries (12 files and `src/`), then the check before the last batch.
        assert_eq!(read_until(usize::MAX), (14, 12));
    }

    /// The row count a plan reports as exact is the number of rows it returns, whatever leaves files
    /// out, because `DataFusion` answers `COUNT(*)` with it.
    #[tokio::test]
    async fn the_row_count_of_a_plan_is_exact() {
        let mut files = numbered_files(10);
        files.push(("large.txt".to_string(), "x".repeat(2_000)));
        let (mut provider, _directories) = provider_of(&files).await;
        let ctx = one_row_batches();
        let state = ctx.state();
        let numbered = globset::GlobSetBuilder::new()
            .add(globset::Glob::new("f*.txt").expect("a valid pattern"))
            .build()
            .expect("a valid set");
        // (include, max_file_bytes, max_files, limit of the query, rows)
        let cases = [
            (None, 5_000, 100, None, 13),
            (None, 1_000, 100, None, 12),
            (Some(Arc::new(numbered)), 5_000, 100, None, 10),
            (None, 5_000, 4, None, 4),
            (None, 5_000, 100, Some(3), 3),
            (Some(Arc::new(GlobSet::empty())), 5_000, 100, None, 0),
        ];
        for (include, max_file_bytes, max_files, limit, rows) in cases {
            provider.include = include;
            provider.client.max_file_bytes = max_file_bytes;
            provider.max_files = max_files;
            let plan = provider
                .scan(&state, None, &[], limit)
                .await
                .expect("plan the scan");
            let statistics = datafusion::physical_plan::statistics::StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .expect("compute the statistics");
            assert_eq!(statistics.num_rows, Precision::Exact(rows));
            let read = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("read the scan");
            assert_eq!(read.iter().map(RecordBatch::num_rows).sum::<usize>(), rows);
        }
    }

    /// A filter on what the tree says about a file returns the rows `DataFusion` keeps when it
    /// filters every row, and the scan reads only those files.
    #[tokio::test]
    async fn a_filter_reads_only_the_files_it_selects() {
        let mut files = numbered_files(10);
        files.push(("Mixed.TXT".to_string(), "upper".to_string()));
        let (provider, _directories) = provider_of(&files).await;
        let provider = Arc::new(provider);
        // One row per batch, so the positions of the selected files span batches.
        let ctx = one_row_batches();
        let state = ctx.state();
        let every_row = provider
            .scan(&state, None, &[], None)
            .await
            .expect("plan the full scan");
        let every_row = datafusion::physical_plan::collect(every_row, ctx.task_ctx())
            .await
            .expect("read the full scan");
        let sha = every_row
            .iter()
            .flat_map(|batch| {
                strings(batch, "path")
                    .into_iter()
                    .zip(strings(batch, "sha"))
            })
            .find_map(|(path, sha)| (path == "f03.txt").then(|| sha.to_string()))
            .expect("the full scan has f03.txt");
        let copy = datafusion::datasource::MemTable::try_new(provider.schema(), vec![every_row])
            .expect("copy the full scan");
        ctx.register_table("files", Arc::<GitTableProvider>::clone(&provider))
            .expect("register the dataset");
        ctx.register_table("copy", Arc::new(copy))
            .expect("register the copy");

        // (filter, files the scan reads, rows of the query). `README.md`, `src/lib.rs`,
        // `Mixed.TXT` and the 10 numbered files make 13.
        let cases = [
            ("path = 'f03.txt'".to_string(), 1, 1),
            ("'f03.txt' = path".to_string(), 1, 1),
            (format!("sha = '{sha}'"), 1, 1),
            ("name = 'lib.rs'".to_string(), 1, 1),
            ("path = 'missing'".to_string(), 0, 0),
            ("path <> 'f03.txt'".to_string(), 12, 12),
            ("path LIKE 'f0%'".to_string(), 10, 10),
            ("path NOT LIKE 'f0%'".to_string(), 3, 3),
            ("path ILIKE '%.txt'".to_string(), 11, 11),
            ("path IN ('f01.txt', 'f09.txt', 'no')".to_string(), 2, 2),
            ("path BETWEEN 'f02.txt' AND 'f04.txt'".to_string(), 3, 3),
            ("size = 5".to_string(), 1, 1),
            ("path = 'f01.txt' OR name = 'lib.rs'".to_string(), 2, 2),
            ("path > 'f05.txt' AND size > 10".to_string(), 4, 4),
            // Only the part on the path chooses files. The rest needs their text or history.
            (
                "path LIKE 'f0%' AND content = 'content of file 3'".to_string(),
                10,
                1,
            ),
            (
                "path = 'f03.txt' OR content = 'content of file 4'".to_string(),
                13,
                2,
            ),
            ("content = 'content of file 3'".to_string(), 13, 1),
            ("updated_at IS NOT NULL".to_string(), 13, 13),
        ];
        for (filter, read, rows) in cases {
            let query = async |table: &str| {
                let plan = ctx
                    .sql(&format!(
                        "SELECT * FROM {table} WHERE {filter} ORDER BY path"
                    ))
                    .await
                    .expect("plan the query")
                    .create_physical_plan()
                    .await
                    .expect("plan the query's execution");
                let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
                    .await
                    .expect("run the query");
                let batch = arrow::compute::concat_batches(&plan.schema(), &batches)
                    .expect("one schema for every batch");
                (plan, batch)
            };
            let (plan, answer) = query("files").await;
            let (_, expected) = query("copy").await;
            assert_eq!(answer, expected, "{filter}");
            assert_eq!(answer.num_rows(), rows, "{filter}");
            assert_eq!(rows_scanned(&plan), Some(read), "{filter}");
        }
    }

    /// The rows the `GitExec` of an executed plan returned.
    fn rows_scanned(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
        if plan.name() == "GitExec" {
            return plan.metrics().and_then(|metrics| metrics.output_rows());
        }
        plan.children().into_iter().find_map(rows_scanned)
    }

    /// `max_files` bounds the files a scan visits and a query's limit the rows it returns, so a
    /// filter does not reach a file past `max_files`, and a limit does not hide one that matches.
    #[tokio::test]
    async fn a_filter_keeps_max_files_and_the_limit() {
        use datafusion::prelude::{col, lit};
        let (mut provider, _directories) = provider_of(&numbered_files(10)).await;
        let ctx = one_row_batches();
        let state = ctx.state();
        // (max_files, file, limit, rows). The walk visits `README.md`, then `f00.txt` and on.
        let cases = [
            (100, "f03.txt", None, 1),
            (100, "f03.txt", Some(1), 1),
            (5, "f03.txt", None, 1),
            (4, "f03.txt", None, 0),
        ];
        for (max_files, file, limit, rows) in cases {
            provider.max_files = max_files;
            let plan = provider
                .scan(&state, None, &[col("path").eq(lit(file))], limit)
                .await
                .expect("plan the scan");
            let statistics = datafusion::physical_plan::statistics::StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .expect("compute the statistics");
            assert_eq!(statistics.num_rows, Precision::Exact(rows));
            let read = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .expect("read the scan");
            let paths: Vec<_> = read
                .iter()
                .flat_map(|batch| strings(batch, "path"))
                .collect();
            assert_eq!(
                paths,
                vec![file; rows],
                "max_files {max_files}, limit {limit:?}"
            );
        }
    }

    /// A query over the content of many files reads them one batch at a time. A `RepartitionExec`
    /// would gather them all first.
    #[tokio::test]
    async fn an_aggregate_over_the_content_does_not_gather_every_file_first() {
        let (provider, _directories) = provider_of(&numbered_files(10)).await;
        let ctx = datafusion::prelude::SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(4),
        );
        ctx.register_table("files", Arc::new(provider))
            .expect("register the table");
        let plan = ctx
            .sql("SELECT sum(octet_length(content)) FROM files")
            .await
            .expect("plan the query")
            .create_physical_plan()
            .await
            .expect("plan the query's execution");
        let plan = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(false)
            .to_string();
        assert!(plan.contains("GitExec: "), "{plan}");
        assert!(!plan.contains("RepartitionExec"), "{plan}");
    }

    /// A file whose object the clone lost fails the query. It must not go missing from the rows.
    #[tokio::test]
    async fn a_file_whose_object_is_lost_fails_the_scan() {
        let (provider, _directories) = provider_of(&numbered_files(3)).await;
        let ctx = one_row_batches();
        let blob = Oid::hash_object(git2::ObjectType::Blob, b"content of file 1")
            .expect("hash the content");
        // The clone holds its objects in one pack. Write them again as loose objects, without `blob`.
        let git_dir = provider.client.cache_path.join(".git");
        let mut kept = Vec::new();
        {
            let repo = Repository::open(&git_dir).expect("open the clone");
            let objects = repo.odb().expect("open the clone's objects");
            let mut ids = Vec::new();
            objects
                .foreach(|id| {
                    ids.push(*id);
                    true
                })
                .expect("list the objects");
            assert!(ids.contains(&blob), "the clone starts with the file");
            for id in ids.into_iter().filter(|id| *id != blob) {
                let object = objects.read(id).expect("read an object");
                kept.push((object.kind(), object.data().to_vec()));
            }
        }
        std::fs::remove_dir_all(git_dir.join("objects/pack")).expect("delete the pack");
        std::fs::create_dir(git_dir.join("objects/pack")).expect("leave an empty pack directory");
        let repo = Repository::open(&git_dir).expect("open the clone without its pack");
        let objects = repo.odb().expect("open the empty object store");
        for (kind, data) in &kept {
            objects.write(*kind, data).expect("write a loose object");
        }

        let err = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect_err("a lost file is an error");
        assert!(
            err.to_string().contains(&blob.to_string()),
            "names the object: {err}"
        );
    }

    // regression test for #17769
    #[tokio::test]
    async fn a_dataset_loads_once_the_remote_exists_after_a_failed_first_clone() {
        let remote = LocalRemote::missing();
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let cache_path = cache.path().join("clone");

        load_paths(&remote, &cache_path)
            .await
            .expect_err("the remote does not exist yet");
        // The same cause is reported again, not the state the first attempt left behind.
        let second = load_paths(&remote, &cache_path)
            .await
            .expect_err("the remote still does not exist")
            .to_string();
        assert!(
            !second.contains(&*cache_path.to_string_lossy()),
            "the error must name the remote's failure, not the cache directory: {second}"
        );

        remote.create();
        // Two datasets on one repository share the cache directory.
        let (first, second) = tokio::join!(
            load_paths(&remote, &cache_path),
            load_paths(&remote, &cache_path)
        );
        let expected = vec!["README.md".to_string(), "src/lib.rs".to_string()];
        assert_eq!(first.expect("the first dataset loads"), expected);
        assert_eq!(second.expect("the second dataset loads"), expected);
    }

    #[tokio::test]
    async fn a_cache_path_holding_other_files_is_refused_and_left_unchanged() {
        let remote = LocalRemote::missing();
        remote.create();
        let cache = tempfile::tempdir().expect("create the cache directory");
        let kept = cache.path().join("notes.txt");
        std::fs::write(&kept, "keep me").expect("write a file that is not a clone's");

        let error = load_paths(&remote, cache.path())
            .await
            .expect_err("a directory holding other files is not a clone");
        assert!(
            matches!(&error, Error::GitError { source } if source.code() == git2::ErrorCode::NotFound),
            "expected a missing repository, got {error:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&kept).expect("the file is still there"),
            "keep me"
        );
        assert_eq!(
            std::fs::read_dir(cache.path())
                .expect("list the cache directory")
                .count(),
            1,
            "nothing was cloned beside the existing file"
        );
    }

    #[tokio::test]
    async fn a_cache_path_holding_another_repository_is_refused_and_left_unchanged() {
        let (cached, other) = (LocalRemote::missing(), LocalRemote::missing());
        cached.create();
        other.create_with("src/other.rs");
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let cache_path = cache.path().join("clone");
        let expected = vec!["README.md".to_string(), "src/lib.rs".to_string()];
        assert_eq!(
            load_paths(&cached, &cache_path)
                .await
                .expect("the first repository loads"),
            expected
        );

        let error = load_paths(&other, &cache_path)
            .await
            .expect_err("the clone's rows are not this repository's");
        let path = cache_path.display();
        assert_eq!(
            error.to_string(),
            format!(
                "The `cache_path` directory '{path}' holds a clone of {}, not of {}. Set `cache_path` to a directory of its own for this repository, or delete '{path}' to clone again. See https://spiceai.org/docs/components/data-connectors/git",
                cached.url(),
                other.url()
            )
        );

        assert_eq!(
            load_paths(&cached, &cache_path)
                .await
                .expect("the first repository still loads from its clone"),
            expected
        );
    }

    /// A clone at `cache_path` that names no `origin` cannot be shown to be this dataset's
    /// repository, so it is refused, as a clone of another repository is. A commit the
    /// dataset names by its id is read without a fetch once the clone holds it, so nothing
    /// later would notice that the clone is another repository's.
    #[tokio::test]
    async fn a_cache_path_holding_a_clone_without_an_origin_is_refused() {
        let (cached, other) = (LocalRemote::missing(), LocalRemote::missing());
        cached.create();
        other.create_with("src/other.rs");
        let commit = Repository::open(cached.path())
            .expect("open the first repository")
            .head()
            .and_then(|head| head.peel_to_commit())
            .expect("the first repository's commit")
            .id()
            .to_string();

        // A clone of the first repository whose remote is not named `origin`.
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let cache_path = cache.path().join("clone");
        Repository::init(&cache_path)
            .expect("create the clone")
            .remote("upstream", &cached.url())
            .expect("name the clone's remote")
            .fetch(&["+refs/heads/*:refs/remotes/upstream/*"], None, None)
            .expect("fetch the first repository");

        let error = load_reference_paths(&other.url(), Some(&commit), &cache_path)
            .await
            .expect_err("the clone's rows are not this repository's");
        assert!(
            matches!(&error, Error::CacheHoldsUnknownRepository { .. }),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "The `cache_path` directory '{path}' holds a Git repository with no `origin` remote, so it cannot be used as the clone of {url}. Set `cache_path` to a directory of its own for this repository, or delete '{path}' to clone again. See https://spiceai.org/docs/components/data-connectors/git",
                path = cache_path.display(),
                url = other.url(),
            )
        );
    }

    /// A cache that was created and never fetched into holds nothing a query could read:
    /// the process stopped between creating it and naming its remote. It is filled from the
    /// dataset's repository, not refused on every later load.
    #[tokio::test]
    async fn a_cache_created_without_an_origin_and_never_fetched_is_filled() {
        let remote = LocalRemote::missing();
        remote.create();
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let cache_path = cache.path().join("clone");
        Repository::init(&cache_path).expect("create the cache with no remote");

        for attempt in ["the first load", "a later load"] {
            assert_eq!(
                load_paths(&remote, &cache_path).await.expect(attempt),
                vec!["README.md".to_string(), "src/lib.rs".to_string()],
                "{attempt}"
            );
        }
        let origin = Repository::open(&cache_path)
            .expect("open the cache")
            .find_remote("origin")
            .expect("the cache names its remote")
            .url()
            .map(str::to_string)
            .expect("the remote's URL");
        assert_eq!(origin, remote.url());
    }

    /// Leaves something at a cache path before the repository is loaded into it.
    type PrepareCache<'a> = &'a dyn Fn(&Path);

    /// A cache with no `origin` is filled only when it is what creating a cache leaves: content
    /// is read from the cache directory when LFS is on, so a file already there, or a work tree
    /// somewhere else, could be returned as the repository's.
    #[tokio::test]
    async fn a_cache_without_an_origin_that_is_not_newly_created_is_refused() {
        let remote = LocalRemote::missing();
        remote.create();
        let elsewhere = tempfile::tempdir().expect("create another work tree");
        let other_repository = tempfile::tempdir().expect("create another repository's directory");

        let holds_a_file = |cache_path: &Path| {
            Repository::init(cache_path).expect("create the cache with no remote");
            std::fs::write(cache_path.join("README.md"), "another repository's")
                .expect("leave a file in the cache");
        };
        let checks_out_elsewhere = |cache_path: &Path| {
            Repository::init(cache_path)
                .and_then(|repo| repo.config())
                .and_then(|mut config| {
                    config.set_str(
                        "core.worktree",
                        elsewhere.path().to_str().expect("a UTF-8 path"),
                    )
                })
                .expect("point the cache's work tree elsewhere");
        };
        let names_a_repository_elsewhere = |cache_path: &Path| {
            Repository::init(other_repository.path()).expect("create a repository elsewhere");
            std::fs::create_dir_all(cache_path).expect("create the cache directory");
            std::fs::write(
                cache_path.join(".git"),
                format!(
                    "gitdir: {}\n",
                    other_repository.path().join(".git").display()
                ),
            )
            .expect("point the cache at the repository elsewhere");
        };
        let cases: [(&str, PrepareCache<'_>); 3] = [
            ("a file beside the repository", &holds_a_file),
            ("a work tree elsewhere", &checks_out_elsewhere),
            (
                "a `.git` file that names a repository elsewhere",
                &names_a_repository_elsewhere,
            ),
        ];
        for (case, prepare) in cases {
            let cache = tempfile::tempdir().expect("create the cache's parent directory");
            let cache_path = cache.path().join("clone");
            prepare(&cache_path);

            let error = load_paths(&remote, &cache_path)
                .await
                .expect_err("the cache is not filled");
            assert!(
                matches!(&error, Error::CacheHoldsUnknownRepository { .. }),
                "{case}: {error:?}"
            );
            assert!(
                Repository::open(&cache_path)
                    .expect("open the cache")
                    .find_remote("origin")
                    .is_err(),
                "{case}: the cache is left as it was"
            );
        }
    }

    /// The environment variables that name the remote repository and the cache to a re-executed
    /// [`concurrent_fetches_into_one_cache_resolve_their_own_reference`].
    const CONCURRENT_FETCHES_REMOTE: &str = "SPICE_GIT_CONCURRENT_FETCHES_REMOTE";
    const CONCURRENT_FETCHES_CACHE: &str = "SPICE_GIT_CONCURRENT_FETCHES_CACHE";
    /// How many times each thread of that test fetches its reference.
    const CONCURRENT_FETCHES: usize = 400;

    /// Two `spiced` processes that load one repository share its default cache directory, and a
    /// query that is cancelled leaves its fetch running beside the next one. Each fetch resolves
    /// the commit of the reference it asked for, never the commit another fetch downloaded at the
    /// same time.
    ///
    /// Two copies of this test process fetch into one cache at the same time, each with one
    /// thread for each of two references.
    #[test]
    fn concurrent_fetches_into_one_cache_resolve_their_own_reference() {
        if let (Some(remote), Some(cache)) = (
            std::env::var_os(CONCURRENT_FETCHES_REMOTE),
            std::env::var_os(CONCURRENT_FETCHES_CACHE),
        ) {
            fetch_two_references(Path::new(&remote), Path::new(&cache));
            return;
        }

        let remote = LocalRemote::missing();
        remote.create();
        {
            let repo = Repository::open(remote.path()).expect("open the remote repository");
            let commit = repo
                .head()
                .and_then(|head| head.peel_to_commit())
                .expect("the default branch's commit");
            let author = git2::Signature::now("Spice Test", "test@example.com")
                .expect("build the commit signature");
            let tree = commit.tree().expect("the commit's tree");
            repo.commit(
                Some("refs/heads/other"),
                &author,
                &author,
                "Another commit",
                &tree,
                &[&commit],
            )
            .expect("commit to another branch");
        }
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let cache_path = cache.path().join("clone");
        GitClient::open_or_init_cache(&cache_path, &remote.url()).expect("create the cache");

        let name = std::thread::current()
            .name()
            .expect("the test harness names the test thread")
            .to_string();
        let start = || {
            let mut command = std::process::Command::new(
                std::env::current_exe().expect("the test executable path"),
            );
            command
                .arg("--exact")
                .arg(&name)
                .arg("--test-threads=1")
                .arg("--nocapture")
                .env(CONCURRENT_FETCHES_REMOTE, remote.path())
                .env(CONCURRENT_FETCHES_CACHE, &cache_path)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
            for (key, _) in std::env::vars_os() {
                if key.to_string_lossy().starts_with("NEXTEST") {
                    command.env_remove(key);
                }
            }
            command.spawn().expect("re-execute the test binary")
        };
        // Both processes are started before either is waited for, so that they fetch at the same
        // time. Both end before either is judged, so that none is left fetching into a cache this
        // test removes.
        let outputs = [start(), start()].map(|process| {
            process
                .wait_with_output()
                .expect("wait for the fetching process")
        });
        let every_fetch_resolved_its_own =
            format!("({CONCURRENT_FETCHES}, 0) and ({CONCURRENT_FETCHES}, 0)");
        for output in outputs {
            let stderr = String::from_utf8_lossy(&output.stderr);
            for line in stderr.lines().filter(|line| line.contains("fetches each")) {
                eprintln!("{line}");
            }
            assert!(
                output.status.success() && stderr.contains(&every_fetch_resolved_its_own),
                "a fetching process ended with {:?} and did not report '{every_fetch_resolved_its_own}'\nstdout:\n{}\nstderr:\n{stderr}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
            );
        }

        let left_behind: Vec<String> = Repository::open(&cache_path)
            .expect("open the cache")
            .references_glob(&format!("{INCOMING_REFS}/*"))
            .expect("list the references the fetches wrote to")
            .map(|reference| {
                let reference = reference.expect("read a reference");
                String::from_utf8_lossy(reference.name_bytes()).into_owned()
            })
            .collect();
        assert_eq!(
            left_behind,
            Vec::<String>::new(),
            "each fetch removes the reference it wrote to"
        );
        // libgit2 removes the emptied directories of a deleted branch or tag, and of no other
        // reference. If it removed this one, a fetch could fail to create its lock file in it,
        // and would be tried again here as one that met another writer.
        assert!(
            cache_path.join(".git").join(INCOMING_REFS).is_dir(),
            "the directory of the fetches' references stays in place between fetches"
        );
    }

    /// Fetches the remote's default branch and its `other` branch into the cache, in one thread
    /// each, and checks the commit every fetch resolves.
    fn fetch_two_references(remote_path: &Path, cache_path: &Path) {
        const ROUNDS: usize = CONCURRENT_FETCHES;
        /// For how long one fetch is tried again when it meets another on a file both write.
        const PATIENCE: Duration = Duration::from_secs(60);

        /// Whether a fetch failed on a file of the cache that another fetch was writing: libgit2
        /// locks each file while it writes it, and says which lock file it could not take. The
        /// error's code is lost on the way out of a fetch, so its text is read. The load tries
        /// such a fetch again.
        fn met_another_writer(err: &Error) -> bool {
            let text = err.to_string();
            text.contains("failed to lock file") || text.contains("failed to create locked file")
        }

        let url = Url::from_file_path(remote_path)
            .expect("an absolute path")
            .to_string();
        let (branch, branch_commit, other_commit) = {
            let repo = Repository::open(remote_path).expect("open the remote repository");
            let head = repo.head().expect("the remote's HEAD");
            let other = repo
                .refname_to_id("refs/heads/other")
                .expect("the other branch's commit");
            (
                head.shorthand().expect("a branch name").to_string(),
                head.peel_to_commit().expect("the branch's commit").id(),
                other,
            )
        };
        assert_ne!(branch_commit, other_commit);

        let fetch = |reference: String, expected: Oid| {
            let (url, cache_path) = (url.clone(), cache_path.to_path_buf());
            std::thread::spawn(move || {
                let repo = Repository::open(&cache_path).expect("open the cache");
                let (mut own, mut another) = (0_usize, 0_usize);
                for _ in 0..ROUNDS {
                    let started = std::time::Instant::now();
                    let commit = loop {
                        match GitClient::fetch_reference(
                            &repo,
                            Some(&reference),
                            &url,
                            &GitCredentials::default(),
                        ) {
                            Ok(commit) => break commit,
                            Err(err)
                                if started.elapsed() < PATIENCE && met_another_writer(&err) =>
                            {
                                std::thread::sleep(Duration::from_millis(1));
                            }
                            Err(err) => return Err(format!("the fetch of '{reference}': {err}")),
                        }
                    };
                    if commit == expected {
                        own += 1;
                    } else {
                        another += 1;
                    }
                }
                Ok((own, another))
            })
        };
        let first = fetch(branch, branch_commit);
        let second = fetch("other".to_string(), other_commit);
        let first = first
            .join()
            .expect("the first thread ends")
            .expect("the first fetches");
        let second = second
            .join()
            .expect("the second thread ends")
            .expect("the second fetches");

        eprintln!(
            "process {}: of {ROUNDS} fetches each, (own commit, another's commit): {first:?} and {second:?}",
            std::process::id()
        );
        assert_eq!(
            (first, second),
            ((ROUNDS, 0), (ROUNDS, 0)),
            "(own commit, another's commit) of {ROUNDS} fetches each"
        );
    }

    /// Fetches use the clone's `origin`, credentials in it included, so it must be the URL of the
    /// dataset that fetches, not of the one that cloned.
    #[tokio::test]
    async fn a_reused_clone_fetches_from_the_dataset_s_own_url() {
        let remote = LocalRemote::missing();
        remote.create();
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let cache_path = cache.path().join("clone");
        for url in [remote.url(), format!("{}/", remote.url()), remote.url()] {
            assert_eq!(
                load_url_paths(&url, &cache_path)
                    .await
                    .expect("both spellings name the cloned repository"),
                vec!["README.md".to_string(), "src/lib.rs".to_string()]
            );
            let origin = Repository::open(&cache_path)
                .and_then(|clone| clone.config())
                .and_then(|config| config.get_string("remote.origin.url"))
                .expect("read the clone's origin");
            assert_eq!(origin, url);
        }
    }

    #[test]
    fn different_repositories_never_share_a_default_cache_directory() {
        let urls = [
            "https://example.com/a/b_c",
            "https://example.com/a/b_c.git",
            "https://example.com/a_b/c",
            "https://example.com/a:b/c",
            "https://example.com/A/b_c",
            "https://example.com:8443/a/b_c",
            "http://example.com/a/b_c",
            "git@example.com:a/b_c",
            "git@example.com:a/b_c.git",
            "alice@example.com:a/b_c",
            "ssh://git@example.com/a/b_c",
            "ssh://alice@example.com/~/repo",
            "ssh://bob@example.com/~/repo",
            "file:///srv/repo",
            "file:///srv/repo.git",
        ];
        let names: std::collections::HashSet<_> =
            urls.iter().map(|url| default_cache_dir_name(url)).collect();
        assert_eq!(names.len(), urls.len(), "{names:?}");
        for name in &names {
            assert!(!name.contains(['/', ':']), "one path component: {name}");
        }
    }

    #[test]
    fn credentials_in_a_url_separate_default_caches_without_being_readable() {
        // The digests are from `printf %s <url> | shasum -a 256`.
        for (url, name) in [
            (
                "https://example.com/a/b_c",
                "example.com_a_b_c-b1d957e520b4dae6",
            ),
            (
                "https://user:s3cret@example.com/a/b_c",
                "example.com_a_b_c-d1cceb8d54decdaf",
            ),
        ] {
            assert_eq!(default_cache_dir_name(url), name);
        }
    }

    #[test]
    fn a_long_url_still_makes_a_file_name() {
        for group in ["group/", "\u{e9}\u{6f22}/"] {
            let groups = group.repeat(100);
            let names = ["one", "two"].map(|repo| {
                let name = default_cache_dir_name(&format!("git@example.com:{groups}{repo}"));
                assert!(name.len() <= 255, "{} bytes: {name}", name.len());
                name
            });
            assert_ne!(names[0], names[1], "the digest covers the whole URL");
        }
    }

    #[test]
    fn one_repository_has_one_identity_however_its_url_is_spelled() {
        for url in [
            "https://example.com/a/b_c",
            "https://example.com/a/b_c/",
            "https://Example.com:443/a/b_c",
            "https://user:s3cret@example.com/a/b_c",
            "https://rotated@example.com/a/b_c",
        ] {
            assert_eq!(repository_identity(url), "https://example.com/a/b_c");
        }
        for (url, identity) in [
            ("git@example.com:a/b.git/", "git@example.com:a/b.git"),
            (
                "ssh://git:s3cret@example.com/a/b.git",
                "ssh://git@example.com/a/b.git",
            ),
            ("file:///srv/repo/", "file:///srv/repo"),
        ] {
            assert_eq!(repository_identity(url), identity);
        }
    }

    /// Writes a commit of `files` to a bare `repo` without a working tree, so a name can hold bytes
    /// the file system refuses, and returns it.
    fn commit_files(repo: &Repository, files: &[(&[u8], &[u8])]) -> Oid {
        let mut root = repo.treebuilder(None).expect("start the root tree");
        let mut directories = std::collections::BTreeMap::<&[u8], git2::TreeBuilder<'_>>::new();
        for (path, content) in files {
            let blob = repo.blob(content).expect("write the file");
            let mut parts = path.rsplitn(2, |byte| *byte == b'/');
            let name = parts.next().expect("a path has a name");
            let builder = match parts.next() {
                Some(directory) => directories
                    .entry(directory)
                    .or_insert_with(|| repo.treebuilder(None).expect("start a directory")),
                None => &mut root,
            };
            builder.insert(name, blob, 0o100_644).expect("add the file");
        }
        for (name, directory) in directories {
            let tree = directory.write().expect("write the directory");
            root.insert(name, tree, 0o040_000)
                .expect("add the directory");
        }
        let tree = root.write().expect("write the root tree");
        let tree = repo.find_tree(tree).expect("find the root tree");
        let author = git2::Signature::new(
            "Spice Test",
            "test@example.com",
            &git2::Time::new(1_700_000_000, 0),
        )
        .expect("build the commit signature");
        repo.commit(None, &author, &author, "Commit", &tree, &[])
            .expect("write the commit")
    }

    /// Scans the files of `reference`, cloning `remote` into `cache_path` the first time.
    async fn load_reference(
        remote: &LocalRemote,
        cache_path: &Path,
        reference: &str,
    ) -> Result<RecordBatch> {
        let provider = GitTableProvider::new(
            &remote.url(),
            Some(reference),
            None,
            GitTableConfig {
                fetch_content: true,
                rate_limiter: Arc::new(TestRateLimiter),
                cache_path: Some(cache_path.to_path_buf()),
                max_files: DEFAULT_MAX_FILES,
                max_file_bytes: DEFAULT_MAX_FILE_BYTES,
                credentials: GitCredentials::default(),
                enable_lfs: false,
                resilience: GitResilienceConfig {
                    max_retries: 0,
                    ..GitResilienceConfig::default()
                },
            },
        )
        .await?;
        let batches = provider
            .client
            .fetch_files(None, None, true, Arc::clone(&provider.schema))
            .await?;
        Ok(arrow::compute::concat_batches(&provider.schema, &batches)
            .expect("batches of one schema"))
    }

    fn strings<'a>(batch: &'a RecordBatch, column: &str) -> Vec<&'a str> {
        batch
            .column_by_name(column)
            .and_then(|c| c.as_any().downcast_ref::<arrow::array::StringArray>())
            .expect("a Utf8 column")
            .iter()
            .map(|value| value.expect("a value"))
            .collect()
    }

    /// `git rev-parse` resolves each of these names to the branch or tag.
    #[tokio::test]
    async fn a_branch_or_tag_named_with_hex_digits_is_not_read_as_a_commit() {
        let remote = LocalRemote::missing();
        let repo = Repository::init_bare(remote.path()).expect("create the remote repository");
        let main = commit_files(&repo, &[(b"main.txt", b"")]);
        let tagged = commit_files(&repo, &[(b"tagged.txt", b"")]);
        let branched = commit_files(&repo, &[(b"branched.txt", b"")]);
        let reference = |name: &str, commit| {
            repo.reference(name, commit, true, "test")
                .expect("write the reference");
        };
        reference("refs/heads/main", main);
        repo.set_head("refs/heads/main").expect("set HEAD");
        reference("refs/tags/20241201", tagged);
        reference("refs/heads/2024", branched);
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let clone = cache.path().join("clone");

        for (name, file) in [
            ("20241201", "tagged.txt"),
            ("2024", "branched.txt"),
            (tagged.to_string().as_str(), "tagged.txt"),
        ] {
            let batch = load_reference(&remote, &clone, name)
                .await
                .expect("the reference exists");
            assert_eq!(strings(&batch, "path"), [file], "{name}");
        }
        let error = load_reference(&remote, &clone, "20241202")
            .await
            .expect_err("no such reference")
            .to_string();
        assert!(
            error.contains("Could not resolve reference '20241202' to a commit"),
            "{error}"
        );
    }

    /// A clone made before a reference was rewritten returns what a new clone does.
    #[tokio::test]
    async fn a_moved_tag_and_a_rewritten_branch_are_read_at_their_new_commit() {
        let remote = LocalRemote::missing();
        let repo = Repository::init_bare(remote.path()).expect("create the remote repository");
        let old = commit_files(&repo, &[(b"old.txt", b"")]);
        let new = commit_files(&repo, &[(b"new.txt", b"")]);
        let names = ["refs/heads/main", "refs/heads/dev", "refs/tags/stable"];
        let point_at = |commit| {
            for name in names {
                repo.reference(name, commit, true, "test")
                    .expect("write the reference");
            }
        };
        point_at(old);
        repo.set_head("refs/heads/main").expect("set HEAD");
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let clone = cache.path().join("clone");

        for (commit, file) in [(old, "old.txt"), (new, "new.txt")] {
            point_at(commit);
            for name in ["refs/remotes/origin/main", "dev", "stable"] {
                let batch = load_reference(&remote, &clone, name)
                    .await
                    .expect("the reference exists");
                assert_eq!(strings(&batch, "path"), [file], "{name}");
            }
        }
    }

    /// A remote whose default branch is `main` at a commit of `main.txt`, and two more commits
    /// that no reference names yet.
    fn remote_with_spare_commits() -> (LocalRemote, Repository, [Oid; 3]) {
        let remote = LocalRemote::missing();
        let repo = Repository::init_bare(remote.path()).expect("create the remote repository");
        let main = commit_files(&repo, &[(b"main.txt", b"")]);
        let tagged = commit_files(&repo, &[(b"tagged.txt", b"")]);
        let branched = commit_files(&repo, &[(b"branched.txt", b"")]);
        repo.reference("refs/heads/main", main, true, "test")
            .expect("write the default branch");
        repo.set_head("refs/heads/main").expect("set HEAD");
        (remote, repo, [main, tagged, branched])
    }

    /// Moves `main` to a new commit on top of `parent`, so that `parent` is on the default
    /// branch and no reference names it.
    fn commit_on_main(repo: &Repository, parent: Oid) {
        let parent = repo.find_commit(parent).expect("find the parent commit");
        let tree = parent.tree().expect("read the parent's tree");
        let who = git2::Signature::new("t", "t@example.com", &git2::Time::new(1_700_000_000, 0))
            .expect("a signature");
        let child = repo
            .commit(None, &who, &who, "next", &tree, &[&parent])
            .expect("write the next commit");
        repo.reference("refs/heads/main", child, true, "test")
            .expect("move the default branch");
    }

    /// `git ls-remote <url> HEAD` lists the default branch's commit whatever other references
    /// are named `HEAD`, and that commit is what a dataset without a reference reads. libgit2
    /// fetches a tag or a branch named `HEAD` in place of the remote's `HEAD`.
    #[tokio::test]
    async fn a_tag_or_branch_named_head_is_not_read_as_the_default_branch() {
        let (remote, repo, [main, tagged, branched]) = remote_with_spare_commits();
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        let cases: [&[(&str, Oid)]; 3] = [
            &[("refs/tags/HEAD", tagged)],
            &[("refs/heads/HEAD", branched)],
            &[
                ("refs/HEAD", tagged),
                ("refs/tags/HEAD", tagged),
                ("refs/heads/HEAD", branched),
            ],
        ];
        for (case, named_head) in cases.into_iter().enumerate() {
            for (name, commit) in named_head {
                repo.reference(name, *commit, true, "test")
                    .expect("write the reference named HEAD");
            }
            for (spelling, reference) in [None, Some("HEAD"), Some("refs/remotes/origin/HEAD")]
                .into_iter()
                .enumerate()
            {
                // A cache of its own, so that each load is its first fetch.
                let clone = cache.path().join(format!("clone-{case}-{spelling}"));
                let paths = load_reference_paths(&remote.url(), reference, &clone)
                    .await
                    .expect("the remote has a default branch");
                assert_eq!(paths, ["main.txt"], "{named_head:?} read as {reference:?}");
            }
            for (name, _) in named_head {
                repo.find_reference(name)
                    .expect("find the reference named HEAD")
                    .delete()
                    .expect("delete the reference named HEAD");
            }
        }

        // A cache that has loaded the default branch keeps reading it, and a tag named `HEAD`
        // is still read when the dataset names it in full.
        let clone = cache.path().join("clone");
        for named_head in [false, true] {
            if named_head {
                repo.reference("refs/tags/HEAD", tagged, true, "test")
                    .expect("write the tag named HEAD");
            }
            let paths = load_reference_paths(&remote.url(), None, &clone)
                .await
                .expect("the remote has a default branch");
            assert_eq!(paths, ["main.txt"], "tag named HEAD: {named_head}");
        }
        let paths = load_reference_paths(&remote.url(), Some("refs/tags/HEAD"), &clone)
            .await
            .expect("the tag exists");
        assert_eq!(paths, ["tagged.txt"]);

        // A `HEAD` that names a commit and no branch, with no other reference at that commit.
        repo.set_head_detached(main).expect("detach HEAD");
        repo.reference("refs/heads/main", branched, true, "test")
            .expect("move the branch off the commit of HEAD");
        let paths = load_reference_paths(&remote.url(), None, &cache.path().join("detached"))
            .await
            .expect("the remote has a HEAD");
        assert_eq!(paths, ["main.txt"]);
    }

    fn listed(names: &[&str]) -> Vec<(Vec<u8>, Oid)> {
        names
            .iter()
            .map(|name| (name.as_bytes().to_vec(), Oid::ZERO_SHA1))
            .collect()
    }

    /// The id is spelled in the first letter case that no `refs/<id>`, `refs/tags/<id>` or
    /// `refs/heads/<id>` is named in, counted up from all lower case.
    #[test]
    fn a_commit_id_is_spelled_in_a_letter_case_no_reference_is_named_in() {
        let id = "0a1b000000000000000000000000000000000000";
        let spelled = |names: &[&str]| unshadowed_commit_id(id, &listed(names));

        assert_eq!(spelled(&[]).as_deref(), Some(id));
        // Names that a fetch of the id does not bring.
        let mut others = listed(&[
            "HEAD",
            "refs/heads/main",
            id,
            &format!("refs/heads/release/{id}"),
            &format!("refs/remotes/{id}"),
            &format!("refs/heads/{id}0"),
        ]);
        others.push((b"refs/heads/\xff\xfe".to_vec(), Oid::ZERO_SHA1));
        assert_eq!(unshadowed_commit_id(id, &others).as_deref(), Some(id));
        // A name in a letter case that the id is not spelled in anyway.
        assert_eq!(
            spelled(&["refs/heads/0A1B000000000000000000000000000000000000"]).as_deref(),
            Some(id)
        );

        let first_letter = "0A1b000000000000000000000000000000000000";
        let second_letter = "0a1B000000000000000000000000000000000000";
        let both_letters = "0A1B000000000000000000000000000000000000";
        for prefix in ["refs/", "refs/tags/", "refs/heads/"] {
            assert_eq!(
                spelled(&[&format!("{prefix}{id}")]).as_deref(),
                Some(first_letter),
                "{prefix}"
            );
        }
        assert_eq!(
            spelled(&[
                &format!("refs/heads/{id}"),
                &format!("refs/tags/{first_letter}")
            ])
            .as_deref(),
            Some(second_letter)
        );
        assert_eq!(
            spelled(&[
                &format!("refs/{id}"),
                &format!("refs/tags/{first_letter}"),
                &format!("refs/heads/{second_letter}"),
            ])
            .as_deref(),
            Some(both_letters)
        );
        assert_eq!(
            spelled(&[
                &format!("refs/{id}"),
                &format!("refs/tags/{first_letter}"),
                &format!("refs/heads/{second_letter}"),
                &format!("refs/heads/{both_letters}"),
            ]),
            None
        );

        // An id with no letter has one spelling.
        let digits = "0123456789012345678901234567890123456789";
        assert_eq!(unshadowed_commit_id(digits, &[]).as_deref(), Some(digits));
        assert_eq!(
            unshadowed_commit_id(digits, &listed(&[&format!("refs/tags/{digits}")])),
            None
        );
    }

    /// A branch or a tag at the commit is named in full. An annotated tag of the commit, which
    /// the remote lists a second time with `^{}` for the commit, is not.
    #[test]
    fn a_reference_at_the_commit_is_named_in_full() {
        let commit = Oid::from_str("1111111111111111111111111111111111111111").expect("an id");
        let other = Oid::from_str("2222222222222222222222222222222222222222").expect("an id");
        let at = |listed: &[(&[u8], Oid)]| {
            let listed: Vec<(Vec<u8>, Oid)> = listed
                .iter()
                .map(|(name, target)| (name.to_vec(), *target))
                .collect();
            reference_at(&listed, commit)
        };

        assert_eq!(at(&[]), None);
        assert_eq!(
            at(&[(b"HEAD", commit), (b"refs/heads/main", other)]),
            None,
            "HEAD is not a name a fetch takes as written"
        );
        assert_eq!(
            at(&[
                (b"HEAD", commit),
                (b"refs/heads/main", other),
                (b"refs/heads/release", commit),
            ])
            .as_deref(),
            Some("refs/heads/release")
        );
        assert_eq!(
            at(&[(
                b"refs/heads/1111111111111111111111111111111111111111",
                commit
            )])
            .as_deref(),
            Some("refs/heads/1111111111111111111111111111111111111111"),
            "a branch named as the commit's id is a branch at the commit"
        );
        assert_eq!(
            at(&[(b"refs/tags/v1", other), (b"refs/tags/v1^{}", commit)]),
            None,
            "a fetch of an annotated tag brings the tag object too"
        );
        assert_eq!(
            at(&[
                (b"refs/heads/\xff", commit),
                (b"refs/heads/a..b", commit),
                (b"refs/tags/v1^{}", commit),
                (b"refs/tags/v2", commit),
            ])
            .as_deref(),
            Some("refs/tags/v2"),
            "a name that is not UTF-8, or not a valid reference name, is passed over"
        );
    }

    /// The two errors for a pinned commit that the default branch does not hold.
    #[test]
    fn a_pinned_commit_that_is_not_fetched_says_why() {
        let commit = Oid::from_str("1111111111111111111111111111111111111111").expect("an id");
        assert_eq!(
            pinned_commit_not_fetched(commit, true),
            "Could not resolve reference '1111111111111111111111111111111111111111' to a commit. The Git server does not serve commits by id, and the commit is not on the default branch. Reference the branch or tag that contains it, or allow fetching commits by id on the server (`uploadpack.allowReachableSHA1InWant`)"
        );
        assert_eq!(
            pinned_commit_not_fetched(commit, false),
            "Could not resolve reference '1111111111111111111111111111111111111111' to a commit. The Git repository has a reference named as the commit id in each letter case, so the commit cannot be fetched by its id, and it is not on the default branch. Reference the branch or tag that contains it"
        );
    }

    /// A dataset pinned to a commit id fetches that commit when the remote has a reference
    /// named as the id, in each place that libgit2 looks for one. The source that the listing
    /// leads to brings the commit, and the lower-case id brings one of the references.
    #[tokio::test]
    async fn a_reference_named_as_a_commit_id_is_not_fetched_as_that_commit() {
        let (remote, repo, [main, tagged, branched]) = remote_with_spare_commits();
        commit_on_main(&repo, main);
        for (prefix, commit) in [
            ("refs/", tagged),
            ("refs/tags/", tagged),
            ("refs/heads/", branched),
        ] {
            repo.reference(&format!("{prefix}{main}"), commit, true, "test")
                .expect("write the reference named as the commit");
        }
        let cache = tempfile::tempdir().expect("create the cache's parent directory");

        {
            let credentials = GitCredentials::default();
            let mut options = GitClient::fetch_options_without_tags(&credentials);
            let clone = Repository::init(cache.path().join("fetches")).expect("create a cache");
            let mut origin = clone
                .remote("origin", &remote.url())
                .expect("name the remote");
            let advertised = GitClient::advertised(&mut origin, &mut options, &remote.url())
                .expect("list the remote");
            let mut names: Vec<String> = advertised
                .iter()
                .map(|(name, _)| String::from_utf8_lossy(name).into_owned())
                .collect();
            names.sort();
            assert_eq!(
                names,
                [
                    "HEAD".to_string(),
                    format!("refs/{main}"),
                    format!("refs/heads/{main}"),
                    "refs/heads/main".to_string(),
                    format!("refs/tags/{main}"),
                ]
            );
            assert!(
                advertised.contains(&(format!("refs/heads/{main}").into_bytes(), branched)),
                "{advertised:?}"
            );
            assert_eq!(reference_at(&advertised, main), None);

            let source =
                unshadowed_commit_id(&main.to_string(), &advertised).expect("a free spelling");
            assert_ne!(source, main.to_string());
            let mut fetch = |source: &str| {
                GitClient::fetch_into_incoming(
                    &clone,
                    &mut origin,
                    source,
                    &remote.url(),
                    &credentials,
                )
                .expect("the remote serves the commit")
            };
            assert_eq!(fetch(&source), Some(main), "fetched as {source}");
            assert_eq!(fetch(&main.to_string()), Some(branched));
        }

        let paths = load_reference_paths(
            &remote.url(),
            Some(&main.to_string()),
            &cache.path().join("clone"),
        )
        .await
        .expect("the remote serves the commit");
        assert_eq!(paths, ["main.txt"]);
    }

    /// A pinned commit at the tip of a branch is fetched as that branch, by its full name, and
    /// not as the branch named as the commit's id. An annotated tag of the commit is not fetched
    /// for it: the remote lists the tag twice, under its name with the tag's own id, and under
    /// its name and `^{}` with the commit's. `FETCH_HEAD` records what each fetch asked for.
    #[tokio::test]
    async fn a_pinned_commit_at_a_listed_reference_is_fetched_by_that_name() {
        let (remote, repo, [main, tagged, branched]) = remote_with_spare_commits();
        let cache = tempfile::tempdir().expect("create the cache's parent directory");
        // A cache that an earlier dataset left a reference in, under the name that a fetch of
        // `release` through `origin` would write. It is filled before any reference reaches
        // the pinned commit: libgit2 copies every object of a `file://` remote.
        let by_name = cache.path().join("by-name");
        let paths = load_url_paths(&remote.url(), &by_name)
            .await
            .expect("the remote has a default branch");
        assert_eq!(paths, ["main.txt"]);
        Repository::open(&by_name)
            .expect("open the cache")
            .reference("refs/remotes/origin/release/1.0", main, true, "test")
            .expect("write the reference an earlier dataset left");

        let who = git2::Signature::new("t", "t@example.com", &git2::Time::new(1_700_000_000, 0))
            .expect("a signature");
        let target = repo.find_object(tagged, None).expect("find the commit");
        let tag = repo
            .tag("v1", &target, &who, "v1", false)
            .expect("write the annotated tag");
        assert_ne!(tag, tagged);
        repo.reference(&format!("refs/heads/{tagged}"), branched, true, "test")
            .expect("write the branch named as the commit");
        let list = |clone: &Path| {
            let credentials = GitCredentials::default();
            let mut options = GitClient::fetch_options_without_tags(&credentials);
            let clone = Repository::init(clone).expect("create a cache");
            let mut origin = clone
                .remote("origin", &remote.url())
                .expect("name the remote");
            GitClient::advertised(&mut origin, &mut options, &remote.url())
                .expect("list the remote")
        };
        let fetch_head = |clone: &Path| {
            std::fs::read_to_string(clone.join(".git").join("FETCH_HEAD"))
                .expect("read what the last fetch asked for")
        };

        let advertised = list(&cache.path().join("listing"));
        assert!(
            advertised.contains(&(b"refs/tags/v1".to_vec(), tag))
                && advertised.contains(&(b"refs/tags/v1^{}".to_vec(), tagged)),
            "{advertised:?}"
        );
        assert_eq!(reference_at(&advertised, tagged), None);
        let by_id = cache.path().join("by-id");
        let paths = load_reference_paths(&remote.url(), Some(&tagged.to_string()), &by_id)
            .await
            .expect("the remote serves the commit");
        assert_eq!(paths, ["tagged.txt"]);
        let spelled =
            unshadowed_commit_id(&tagged.to_string(), &advertised).expect("a free spelling");
        assert_ne!(spelled, tagged.to_string());
        assert_eq!(
            fetch_head(&by_id),
            format!("{tagged}\t\t'{spelled}' of {}\n", remote.url())
        );

        repo.reference("refs/heads/release", tagged, true, "test")
            .expect("write the branch at the commit");
        let advertised = list(&cache.path().join("listing-with-branch"));
        assert_eq!(
            reference_at(&advertised, tagged).as_deref(),
            Some("refs/heads/release")
        );
        let paths = load_reference_paths(&remote.url(), Some(&tagged.to_string()), &by_name)
            .await
            .expect("the branch is at the commit");
        assert_eq!(paths, ["tagged.txt"]);
        assert_eq!(
            fetch_head(&by_name),
            format!("{tagged}\t\tbranch 'release' of {}\n", remote.url())
        );
        let mut tracking: Vec<String> = Repository::open(&by_name)
            .expect("open the cache")
            .references_glob("refs/remotes/*")
            .expect("list the cache's references")
            .map(|reference| {
                let reference = reference.expect("read a reference");
                reference.name().expect("a UTF-8 name").to_string()
            })
            .collect();
        tracking.sort();
        assert_eq!(tracking, ["refs/remotes/origin/release/1.0"]);
    }

    /// A commit whose id has one letter, with a reference named as the id in each of its two
    /// letter cases: no fetch can name the commit by its id. It is read from the default branch
    /// when it is on it, and the error says why when it is not.
    #[tokio::test]
    async fn a_commit_id_taken_in_every_letter_case_is_read_from_the_default_branch() {
        let (remote, repo, [_, _, branched]) = remote_with_spare_commits();
        let blob = repo.blob(b"").expect("write the file");
        let mut tree = repo.treebuilder(None).expect("start the tree");
        tree.insert("pinned.txt", blob, 0o100_644)
            .expect("add the file");
        let tree = tree.write().expect("write the tree");
        assert_eq!(tree.to_string(), "9b21236af50401817388999b99053ac5f2a3ec8a");
        // The last line was counted up until the commit's SHA-1 had one letter.
        let pinned = repo
            .odb()
            .expect("open the object database")
            .write(
                git2::ObjectType::Commit,
                b"tree 9b21236af50401817388999b99053ac5f2a3ec8a\nauthor t <t@example.com> 1700000000 +0000\ncommitter t <t@example.com> 1700000000 +0000\n\n004761171\n",
            )
            .expect("write the commit");
        let id = "5875498280603095412775273413004838f73418";
        assert_eq!(pinned.to_string(), id);
        // In two directories: a file system that ignores case holds one of the two names in each.
        repo.reference(&format!("refs/heads/{id}"), branched, true, "test")
            .expect("write the branch named as the commit");
        repo.reference(
            &format!("refs/tags/{}", id.to_uppercase()),
            branched,
            true,
            "test",
        )
        .expect("write the tag named as the commit in upper case");
        let cache = tempfile::tempdir().expect("create the cache's parent directory");

        let err = load_reference_paths(&remote.url(), Some(id), &cache.path().join("absent"))
            .await
            .expect_err("no reference reaches the commit");
        assert_eq!(
            err.to_string(),
            Error::InvalidConfiguration {
                message: pinned_commit_not_fetched(pinned, false)
            }
            .to_string()
        );

        commit_on_main(&repo, pinned);
        let paths = load_reference_paths(&remote.url(), Some(id), &cache.path().join("on-main"))
            .await
            .expect("the commit is on the default branch");
        assert_eq!(paths, ["pinned.txt"]);
    }

    /// The order is the one `git ls-tree -r` lists.
    #[tokio::test]
    async fn a_name_that_is_not_utf8_keeps_its_row_and_its_directory() {
        let remote = LocalRemote::missing();
        let repo = Repository::init_bare(remote.path()).expect("create the remote repository");
        let commit = commit_files(
            &repo,
            &[
                (b"a.txt", b"1"),
                (b"caf\xe9.txt", b"2"),
                (b"d\xe9p/in.txt", b"3"),
                (b"d\xe9p/na\xefve.txt", b"4"),
                (b"z.txt", b"5"),
            ],
        );
        // Not the default branch: a first clone checks that one out, and macOS refuses these names.
        let main = commit_files(&repo, &[(b"main.txt", b"")]);
        for (name, commit) in [("refs/heads/main", main), ("refs/heads/latin", commit)] {
            repo.reference(name, commit, true, "test")
                .expect("write the branch");
        }
        repo.set_head("refs/heads/main").expect("set HEAD");
        let cache = tempfile::tempdir().expect("create the cache's parent directory");

        let batch = load_reference(&remote, &cache.path().join("clone"), "latin")
            .await
            .expect("the branch exists");
        assert_eq!(
            strings(&batch, "path"),
            [
                "a.txt",
                "caf\u{fffd}.txt",
                "d\u{fffd}p/in.txt",
                "d\u{fffd}p/na\u{fffd}ve.txt",
                "z.txt"
            ]
        );
        assert_eq!(
            strings(&batch, "name"),
            [
                "a.txt",
                "caf\u{fffd}.txt",
                "in.txt",
                "na\u{fffd}ve.txt",
                "z.txt"
            ]
        );
        assert_eq!(strings(&batch, "content"), ["1", "2", "3", "4", "5"]);
        let created_at = batch
            .column_by_name("created_at")
            .expect("the column exists");
        assert_eq!(created_at.null_count(), 0, "every file has a history");
    }
}
