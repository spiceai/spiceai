/*
Copyright 2025 The Spice.ai OSS Authors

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
use chrono::DateTime;
use futures::{StreamExt, future};
use globset::GlobSet;
use serde_json::Value;
use snafu::{ResultExt, Snafu};

use crate::identity::{push_identity_columns, push_identity_fields};
use arrow::{
    array::{
        ArrayRef, Int64Builder, RecordBatch, StringArray, StringBuilder,
        TimestampMillisecondBuilder,
    },
    buffer::Buffer,
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use connector_graphql::graphql;
use data_components::rate_limit::RateLimiter;
use datafusion::{
    catalog::Session,
    datasource::{TableProvider, TableType},
    error::DataFusionError,
    execution::{
        SendableRecordBatchStream, TaskContext,
        memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    },
    logical_expr::{Expr, Operator, TableProviderFilterPushDown},
    physical_plan::{
        ExecutionPlan,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
    scalar::ScalarValue,
};
use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};
use token_provider::TokenProvider;
use tokio::sync::{Semaphore, SemaphorePermit};
use util::ExponentialBackoff;
use util::fibonacci_backoff::{Backoff, FibonacciBackoffBuilder};

use reqwest::{
    StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue, USER_AGENT},
};
use serde::Deserialize;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to process GitHub API response: {source}"))]
    UnableToConstructRecordBatchError { source: arrow::error::ArrowError },

    #[snafu(display("{source}"))]
    GithubApiError {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("{message}"))]
    RateLimited { message: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::RateLimited { .. } => true,
            Self::GithubApiError { source } => {
                let message = source.to_string().to_ascii_lowercase();
                [
                    "rate limit exceeded",
                    "temporarily unavailable",
                    "timed out",
                    "could not connect",
                    "throttled the request",
                    "retried automatically",
                    "after automatic retries",
                ]
                .iter()
                .any(|needle| message.contains(needle))
            }
            Self::UnableToConstructRecordBatchError { .. } => false,
        }
    }
}

#[derive(Debug)]
pub struct GithubFilesTableProvider {
    client: GithubRestClient,
    dataset_name: Arc<str>,
    owner: Arc<str>,
    repo: Arc<str>,
    requested_ref: Option<Arc<str>>,
    default_ref: Option<Arc<str>>,
    schema: SchemaRef,
    include: Option<Arc<GlobSet>>,
    fetch_content: bool,
    include_commits: bool,
    /// The runtime's query memory pool, which downloaded file content is charged to.
    memory_pool: Arc<dyn MemoryPool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GithubRef {
    pub name: String,
    pub qualified_name: String,
}

impl GithubFilesTableProvider {
    #[expect(clippy::too_many_arguments)]
    pub async fn new(
        client: GithubRestClient,
        dataset_name: &str,
        owner: &str,
        repo: &str,
        requested_ref: Option<&str>,
        include: Option<Arc<GlobSet>>,
        fetch_content: bool,
        include_commits: bool,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Result<Self> {
        let requested_ref = requested_ref.filter(|ref_name| !ref_name.is_empty());
        let default_ref = if requested_ref.is_none() {
            match client.fetch_default_branch(owner, repo).await {
                Ok(default_ref) => Some(Arc::<str>::from(default_ref)),
                Err(err) if err.is_transient() => {
                    tracing::warn!(
                        "Failed to retrieve the default branch for GitHub repository {owner}/{repo} during provider initialization: {err} The branch will be resolved lazily on the next query or refresh."
                    );
                    None
                }
                Err(err) => return Err(err),
            }
        } else {
            None
        };

        let mut fields = vec![
            Field::new("ref", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("path", DataType::Utf8, true),
            Field::new("size", DataType::Int64, true),
            Field::new("sha", DataType::Utf8, true),
            Field::new("mode", DataType::Utf8, true),
            Field::new("url", DataType::Utf8, true),
            Field::new("download_url", DataType::Utf8, true),
        ];

        if include_commits {
            fields.push(Field::new(
                "created_at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                true,
            ));
            fields.push(Field::new(
                "updated_at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                true,
            ));
        }

        if fetch_content {
            fields.push(Field::new("content", DataType::Utf8, true));
        }

        push_identity_fields(&mut fields, true);

        let schema = Arc::new(Schema::new(fields));

        if let Some(effective_ref) = requested_ref.or(default_ref.as_deref()) {
            // Ensure the ref resolves when GitHub is currently reachable. Only the tree is
            // read: file contents and commit metadata are read when the table is scanned.
            if let Err(err) = client
                .fetch_git_tree(owner, repo, effective_ref)
                .await
                .context(GithubApiSnafu)
            {
                if err.is_transient() {
                    tracing::warn!(
                        "GitHub provider initialization for repository {owner}/{repo} could not validate ref `{effective_ref}` because GitHub is temporarily unavailable: {err} The dataset will retry on the next query or refresh."
                    );
                } else {
                    return Err(err);
                }
            }
        }

        Ok(Self {
            client,
            dataset_name: dataset_name.into(),
            owner: owner.into(),
            repo: repo.into(),
            requested_ref: requested_ref.map(Arc::from),
            default_ref,
            schema,
            include,
            fetch_content,
            include_commits,
            memory_pool,
        })
    }
}

fn scalar_utf8_value(scalar: &ScalarValue) -> Option<&str> {
    match scalar {
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => Some(v.as_str()),
        _ => None,
    }
}

fn ref_from_filter(expr: &Expr) -> Option<String> {
    match expr {
        Expr::BinaryExpr(binary_expr) if binary_expr.op == Operator::Eq => {
            match (&*binary_expr.left, &*binary_expr.right) {
                (Expr::Column(column), Expr::Literal(value, _))
                | (Expr::Literal(value, _), Expr::Column(column))
                    if column.name == "ref" =>
                {
                    scalar_utf8_value(value)
                        .filter(|v| !v.is_empty())
                        .map(ToString::to_string)
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn expr_references_ref(expr: &Expr) -> bool {
    expr.column_refs().iter().any(|column| column.name == "ref")
}

fn unsupported_ref_filter_error() -> DataFusionError {
    DataFusionError::Execution(
        "GitHub files only support a single non-empty ref = '<value>' predicate. Queries using ref with OR, IN, inequality, or multiple values are not supported because they can return incorrect results.".to_string(),
    )
}

fn merge_requested_refs(
    current: Option<String>,
    next: Option<String>,
) -> datafusion::error::Result<Option<String>> {
    match (current, next) {
        (Some(current), Some(next)) if current != next => Err(unsupported_ref_filter_error()),
        (Some(current), _) => Ok(Some(current)),
        (None, Some(next)) => Ok(Some(next)),
        (None, None) => Ok(None),
    }
}

fn requested_ref_from_filter(expr: &Expr) -> datafusion::error::Result<Option<String>> {
    match expr {
        Expr::BinaryExpr(binary_expr) if binary_expr.op == Operator::And => merge_requested_refs(
            requested_ref_from_filter(binary_expr.left.as_ref())?,
            requested_ref_from_filter(binary_expr.right.as_ref())?,
        ),
        _ => {
            if let Some(value) = ref_from_filter(expr) {
                return Ok(Some(value));
            }

            if expr_references_ref(expr) {
                return Err(unsupported_ref_filter_error());
            }

            Ok(None)
        }
    }
}

fn requested_ref_from_filters(filters: &[Expr]) -> datafusion::error::Result<Option<String>> {
    filters.iter().try_fold(None, |current, filter| {
        merge_requested_refs(current, requested_ref_from_filter(filter)?)
    })
}

#[async_trait]
impl TableProvider for GithubFilesTableProvider {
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
        Ok(filters
            .iter()
            .map(|filter| {
                if ref_from_filter(filter).is_some() {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let requested_ref = if let Some(requested_ref) = requested_ref_from_filters(filters)?
            .or_else(|| self.requested_ref.as_deref().map(ToString::to_string))
        {
            requested_ref
        } else if let Some(default_ref) = self.default_ref.as_deref() {
            default_ref.to_string()
        } else {
            self.client
                .fetch_default_branch(&self.owner, &self.repo)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?
        };

        // A column the query does not read is filled with nulls instead of being fetched:
        // the projection below drops it.
        let projected = |name: &str| {
            projection.is_none_or(|indices| {
                indices
                    .iter()
                    .any(|&index| self.schema.field(index).name() == name)
            })
        };

        let files = Arc::new(GithubFilesPartition {
            scan: Arc::new(GithubFilesScan {
                client: self.client.clone(),
                dataset_name: Arc::clone(&self.dataset_name),
                owner: Arc::clone(&self.owner),
                repo: Arc::clone(&self.repo),
                git_ref: requested_ref.into(),
                include: self.include.clone(),
                // Every filter this provider receives is an exact `ref` predicate, so the
                // first `limit` files of the tree are the first `limit` rows.
                limit,
                content: match (self.fetch_content, projected("content")) {
                    (false, _) => ContentColumn::Absent,
                    (true, false) => ContentColumn::Unread,
                    (true, true) => ContentColumn::Download,
                },
                include_commits: self.include_commits,
                fetch_commits: self.include_commits
                    && (projected("created_at") || projected("updated_at")),
                schema: Arc::clone(&self.schema),
                memory_pool: Arc::clone(&self.memory_pool),
            }),
        });

        Ok(Arc::new(StreamingTableExec::try_new(
            Arc::clone(&self.schema),
            vec![files as Arc<dyn PartitionStream>],
            projection,
            Vec::new(),
            false,
            limit,
        )?))
    }
}

/// Whether a scan of GitHub files has a `content` column, and whether it is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContentColumn {
    /// The table has no `content` column.
    Absent,
    /// The table has a `content` column the query does not read: it is left null.
    Unread,
    /// The table has a `content` column the query reads: each file is downloaded.
    Download,
}

/// The most files one batch of a GitHub files scan holds.
const FILES_PER_BATCH: usize = 1024;

/// The most file content, by the sizes the tree declares, one batch of a GitHub files
/// scan downloads, unless a single file is larger. What is downloaded is charged to the
/// query memory pool as it arrives, whatever size the tree declared.
const CONTENT_BYTES_PER_BATCH: u64 = 16 * 1024 * 1024;

/// One scan of the files of a GitHub repository at one ref.
#[derive(Debug)]
struct GithubFilesScan {
    client: GithubRestClient,
    dataset_name: Arc<str>,
    owner: Arc<str>,
    repo: Arc<str>,
    git_ref: Arc<str>,
    include: Option<Arc<GlobSet>>,
    limit: Option<usize>,
    content: ContentColumn,
    include_commits: bool,
    fetch_commits: bool,
    schema: SchemaRef,
    /// The runtime's query memory pool, which downloaded content is charged to.
    memory_pool: Arc<dyn MemoryPool>,
}

/// The files of a scan, read as a stream of bounded batches. Downloaded content
/// remains charged to the query memory pool while its Arrow buffer is held.
#[derive(Debug)]
struct GithubFilesPartition {
    scan: Arc<GithubFilesScan>,
}

impl PartitionStream for GithubFilesPartition {
    fn schema(&self) -> &SchemaRef {
        &self.scan.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let scan = Arc::clone(&self.scan);
        // Charged to the runtime's query memory pool rather than the task's: an
        // acceleration refresh runs this scan in a session of its own, whose pool has no
        // limit, and a refresh is when the content is read.
        let reservation = MemoryConsumer::new(format!(
            "GitHub file contents of {}/{}",
            scan.owner, scan.repo
        ))
        .register(&scan.memory_pool);
        let state = FilesStreamState {
            scan,
            files: None,
            next: 0,
            reservation,
        };

        let stream = futures::stream::try_unfold(state, |mut state| async move {
            if state.files.is_none() {
                state.files = Some(state.scan.list_files().await?);
            }
            let Some(files) = state.files.as_deref() else {
                return Ok(None);
            };
            let Some(remaining) = files.get(state.next..).filter(|rest| !rest.is_empty()) else {
                return Ok(None);
            };

            let len = batch_len(remaining, state.scan.content == ContentColumn::Download);
            let batch = state
                .scan
                .build_batch(&remaining[..len], &state.reservation)
                .await?;
            state.next += len;
            Ok::<_, DataFusionError>(Some((batch, state)))
        });

        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.scan.schema),
            stream,
        ))
    }
}

struct FilesStreamState {
    scan: Arc<GithubFilesScan>,
    /// The files to read, once the tree has been listed.
    files: Option<Vec<GitTreeNode>>,
    /// The index in `files` of the first file of the next batch.
    next: usize,
    /// The memory consumer shared by downloads and the returned content buffers.
    reservation: MemoryReservation,
}

struct ReservedFileContent {
    values: Buffer,
    _reservation: MemoryReservation,
}

impl AsRef<[u8]> for ReservedFileContent {
    fn as_ref(&self) -> &[u8] {
        self.values.as_slice()
    }
}

fn retain_content_reservation(
    content: StringArray,
    reservation: MemoryReservation,
) -> datafusion::error::Result<StringArray> {
    let (offsets, values, nulls) = content.into_parts();
    let values = Buffer::from(bytes::Bytes::from_owner(ReservedFileContent {
        values,
        _reservation: reservation,
    }));
    Ok(StringArray::try_new(offsets, values, nulls)?)
}

/// How many of `files`, at least one, go in the next batch: up to [`FILES_PER_BATCH`],
/// and, when their content is downloaded, up to [`CONTENT_BYTES_PER_BATCH`] of it.
fn batch_len(files: &[GitTreeNode], download_content: bool) -> usize {
    let mut len = 0;
    let mut bytes: u64 = 0;
    for file in files.iter().take(FILES_PER_BATCH) {
        if download_content {
            let size = file
                .size
                .and_then(|size| u64::try_from(size).ok())
                .unwrap_or(0);
            bytes = bytes.saturating_add(size);
            if len > 0 && bytes > CONTENT_BYTES_PER_BATCH {
                break;
            }
        }
        len += 1;
    }
    len
}

impl GithubFilesScan {
    /// The blobs of the tree at the scan's ref that the `include` patterns select, up to
    /// the scan's limit.
    async fn list_files(&self) -> datafusion::error::Result<Vec<GitTreeNode>> {
        tracing::debug!(
            owner = %self.owner,
            repo = %self.repo,
            ref_name = %self.git_ref,
            "Fetching GitHub files"
        );

        let git_tree = self
            .client
            .fetch_git_tree(&self.owner, &self.repo, &self.git_ref)
            .await
            .map_err(DataFusionError::External)?;

        let mut files: Vec<GitTreeNode> = git_tree
            .tree
            .into_iter()
            .filter(|node| node.node_type == "blob")
            .filter(|node| {
                self.include
                    .as_ref()
                    .is_none_or(|pattern| pattern.is_match(&node.path))
            })
            .collect();

        if let Some(limit) = self.limit {
            files.truncate(limit);
        }

        Ok(files)
    }

    /// The rows of `files`, with each file's downloaded content charged to
    /// `reservation`, which keeps the charge for the content the batch holds.
    async fn build_batch(
        &self,
        files: &[GitTreeNode],
        reservation: &MemoryReservation,
    ) -> datafusion::error::Result<RecordBatch> {
        let owner = self.owner.as_ref();
        let repo = self.repo.as_ref();
        let tree_sha = self.git_ref.as_ref();

        let mut ref_builder = StringBuilder::new();
        let mut name_builder = StringBuilder::new();
        let mut path_builder = StringBuilder::new();
        let mut size_builder = Int64Builder::new();
        let mut sha_builder = StringBuilder::new();
        let mut mode_builder = StringBuilder::new();
        let mut url_builder = StringBuilder::new();
        let mut download_url_builder = StringBuilder::new();

        for node in files {
            ref_builder.append_value(tree_sha);
            name_builder.append_value(extract_name_from_path(&node.path).unwrap_or_default());
            path_builder.append_value(&node.path);
            size_builder.append_value(node.size.unwrap_or(0));
            sha_builder.append_value(&node.sha);
            mode_builder.append_value(&node.mode);
            match &node.url {
                Some(url) => url_builder.append_value(url),
                None => url_builder.append_null(),
            }
            download_url_builder.append_value(get_download_url(owner, repo, tree_sha, &node.path));
        }

        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(ref_builder.finish()),
            Arc::new(name_builder.finish()),
            Arc::new(path_builder.finish()),
            Arc::new(size_builder.finish()),
            Arc::new(sha_builder.finish()),
            Arc::new(mode_builder.finish()),
            Arc::new(url_builder.finish()),
            Arc::new(download_url_builder.finish()),
        ];

        if self.include_commits {
            let (created_at, updated_at) = self.commit_columns(files).await;
            columns.push(Arc::new(created_at));
            columns.push(Arc::new(updated_at));
        }

        match self.content {
            ContentColumn::Absent => {}
            ContentColumn::Unread => {
                let mut content_builder = StringBuilder::new();
                content_builder.append_nulls(files.len());
                columns.push(Arc::new(content_builder.finish()));
            }
            ContentColumn::Download => {
                columns.push(Arc::new(self.content_column(files, reservation).await?));
            }
        }

        push_identity_columns(&mut columns, owner, Some(repo), files.len());

        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }

    /// The `created_at` and `updated_at` columns of `files`: null for every file when the
    /// query reads neither, and for a file whose commits cannot be read.
    async fn commit_columns(
        &self,
        files: &[GitTreeNode],
    ) -> (
        arrow::array::TimestampMillisecondArray,
        arrow::array::TimestampMillisecondArray,
    ) {
        let mut created_at_builder = TimestampMillisecondBuilder::with_capacity(files.len());
        let mut updated_at_builder = TimestampMillisecondBuilder::with_capacity(files.len());

        if !self.fetch_commits {
            created_at_builder.append_nulls(files.len());
            updated_at_builder.append_nulls(files.len());
            return (created_at_builder.finish(), updated_at_builder.finish());
        }

        // `buffered` keeps the files' order; the client's request limit bounds how many
        // of these are in flight at once.
        // Each future owns its path, so the stream does not borrow `files` with a lifetime
        // the scan's `Send` stream cannot name.
        let results: Vec<_> = futures::stream::iter(
            files
                .iter()
                .map(|node| node.path.clone())
                .collect::<Vec<String>>(),
        )
        .map(|path| async move {
            self.client
                .fetch_file_commits(&self.owner, &self.repo, &self.git_ref, &path)
                .await
        })
        .buffered(NUM_FILE_CONTENT_DOWNLOAD_WORKERS)
        .collect()
        .await;

        for result in results {
            let commits = result.unwrap_or_default();
            // The first commit is the most recent (updated_at), the last the oldest
            // (created_at).
            let timestamp = |commit: Option<&GitCommit>| {
                commit.and_then(|commit| {
                    DateTime::parse_from_rfc3339(&commit.commit.author.date)
                        .ok()
                        .as_ref()
                        .map(DateTime::timestamp_millis)
                })
            };
            updated_at_builder.append_option(timestamp(commits.first()));
            created_at_builder.append_option(timestamp(commits.last()));
        }

        (created_at_builder.finish(), updated_at_builder.finish())
    }

    /// The `content` column of `files`, each file downloaded and charged to the query
    /// memory pool as it arrives. A file that cannot be downloaded is null, with a
    /// warning; content the pool cannot hold fails the scan, since a null would read as
    /// a file that has no content.
    async fn content_column(
        &self,
        files: &[GitTreeNode],
        reservation: &MemoryReservation,
    ) -> datafusion::error::Result<StringArray> {
        let owner = self.owner.as_ref();
        let repo = self.repo.as_ref();
        let tree_sha = self.git_ref.as_ref();

        // Each download holds its own charge until the column is built from it.
        let downloads = futures::stream::iter(
            files
                .iter()
                .map(|node| node.path.clone())
                .collect::<Vec<String>>(),
        )
        .map(|path| {
            let file_reservation = reservation.new_empty();
            async move {
                let result = self
                    .client
                    .fetch_file_content(
                        owner,
                        repo,
                        tree_sha,
                        &path,
                        file_reservation,
                        &self.dataset_name,
                    )
                    .await;
                (path, result)
            }
        })
        .buffered(NUM_FILE_CONTENT_DOWNLOAD_WORKERS);
        futures::pin_mut!(downloads);

        let mut contents = Vec::with_capacity(files.len());
        while let Some((path, result)) = downloads.next().await {
            match result {
                Ok(downloaded) => contents.push(Some(downloaded)),
                Err(err) => match err.downcast::<DataFusionError>() {
                    Ok(memory_refusal) => return Err(*memory_refusal),
                    Err(err) => {
                        tracing::warn!(
                            "Failed to download file content for GitHub repository {owner}/{repo} path {path} at ref `{tree_sha}`: {err} The 'content' column will be null for this row."
                        );
                        contents.push(None);
                    }
                },
            }
        }

        // The column is a copy of the downloaded content, so it is charged before it is
        // built, and the downloads' own charges are returned once they are released.
        let content_bytes = contents
            .iter()
            .flatten()
            .map(|(content, _)| content.len())
            .fold(0usize, usize::saturating_add);
        let column_reservation = reservation.new_empty();
        column_reservation.try_grow(content_bytes).map_err(|source| {
            DataFusionError::ResourcesExhausted(format!(
                "Failed to read the content of {} files at ref `{tree_sha}` of GitHub repository '{owner}/{repo}' for dataset '{}': holding them would pass the query memory limit: {source}. Raise `runtime.query.memory_limit`, or select fewer files with the `include` parameter. See: https://spiceai.org/docs/reference/memory",
                files.len(),
                self.dataset_name,
            ))
        })?;

        let mut content_builder = StringBuilder::with_capacity(files.len(), content_bytes);
        for downloaded in contents {
            match downloaded {
                Some((content, _charge)) => content_builder.append_value(content),
                None => content_builder.append_null(),
            }
        }
        retain_content_reservation(content_builder.finish(), column_reservation)
    }
}

#[derive(Clone)]
pub struct GithubRestClient {
    client: reqwest::Client,
    token: Option<Arc<dyn TokenProvider>>,
    rate_limiter: Arc<dyn RateLimiter>,
    /// Bounds the requests a scan fans out per file (content and commit metadata) to the
    /// authentication context's `max_concurrent_requests`.
    semaphore: Option<Arc<Semaphore>>,
}

impl std::fmt::Debug for GithubRestClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GithubRestClient")
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .finish_non_exhaustive()
    }
}

fn add_optional_github_auth(headers: &mut HeaderMap, token: Option<&Arc<dyn TokenProvider>>) {
    if let Some(token) = token
        && let Ok(header) = HeaderValue::from_str(&format!("token {}", token.get_token()))
    {
        headers.insert(AUTHORIZATION, header);
    }
}

static SPICE_USER_AGENT: &str = "spice";
const NUM_FILE_CONTENT_DOWNLOAD_WORKERS: usize = 10;

#[derive(Debug, Clone, Copy)]
enum RetryableErrorType {
    RateLimit,   // 408, 429 - use exponential backoff
    ServerError, // 5xx - use fibonacci backoff
    Network,     // connection/timeout errors - use fibonacci backoff
}

/// Determines if a reqwest error should be retried and what type of error it is
fn classify_retryable_error(error: &reqwest::Error) -> Option<RetryableErrorType> {
    // Check for network errors first
    if error.is_connect() || error.is_timeout() {
        return Some(RetryableErrorType::Network);
    }

    // Check HTTP status codes
    if let Some(status) = error.status() {
        let code = status.as_u16();
        match code {
            408 | 429 => Some(RetryableErrorType::RateLimit),
            500..=599 => Some(RetryableErrorType::ServerError),
            _ => None,
        }
    } else {
        None
    }
}

/// Retry with adaptive backoff - exponential for rate limits, fibonacci for server errors
/// The `rate_limiter` is checked before each retry attempt to ensure concurrency control
async fn retry_with_adaptive_backoff<F, Fut, T>(
    operation_name: &str,
    max_retries: usize,
    rate_limiter: &Arc<dyn RateLimiter>,
    operation: F,
) -> Result<T, reqwest::Error>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<T, reqwest::Error>>,
{
    let mut fibonacci_backoff = FibonacciBackoffBuilder::new()
        .max_retries(Some(max_retries))
        .build();

    let mut exponential_backoff = ExponentialBackoff {
        max_elapsed_time: Some(std::time::Duration::from_mins(5)), // 5 minutes max total retry time
        ..ExponentialBackoff::default()
    };

    let mut exponential_retry_count = 0_usize;

    loop {
        // Check rate limit before each attempt
        // The rate limiter handles waiting based on rate limit info from previous responses
        // This always returns Ok(()) after waiting if needed
        if let Err(err) = rate_limiter.check_rate_limit().await {
            tracing::warn!(
                "Failed to evaluate GitHub API rate limits before {operation_name}: {err}"
            );
        }

        match operation().await {
            Ok(result) => return Ok(result),
            Err(e) => {
                match classify_retryable_error(&e) {
                    Some(RetryableErrorType::RateLimit) => {
                        // Check if we've exceeded max retries
                        if exponential_retry_count >= max_retries {
                            tracing::warn!(
                                "GitHub API request to {operation_name} remained rate limited after {max_retries} retries: {e}"
                            );
                            return Err(e);
                        }
                        exponential_retry_count += 1;

                        // For rate limits, the response headers have been updated in the rate limiter.
                        // On the next loop iteration, check_rate_limit() will handle the waiting
                        // based on the retry-after or x-ratelimit-reset header from the response.
                        // We add a small exponential backoff as additional protection.
                        if let Some(duration) = Backoff::next_backoff(&mut exponential_backoff) {
                            tracing::warn!(
                                "GitHub API rate limited {operation_name}; retrying attempt {exponential_retry_count}/{max_retries} after {duration:?}: {e}"
                            );
                            tokio::time::sleep(duration).await;
                        } else {
                            return Err(e);
                        }
                    }
                    Some(RetryableErrorType::ServerError | RetryableErrorType::Network) => {
                        // Use fibonacci backoff for server errors and network issues
                        if let Some(duration) = Backoff::next_backoff(&mut fibonacci_backoff) {
                            tracing::warn!(
                                "GitHub API request to {operation_name} failed; retrying in {duration:?}: {e}",
                            );
                            tokio::time::sleep(duration).await;
                        } else {
                            return Err(e);
                        }
                    }
                    None => {
                        // Non-retryable error
                        return Err(e);
                    }
                }
            }
        }
    }
}

fn github_response_message(response: &Value) -> Option<String> {
    let message = response
        .get("message")
        .and_then(Value::as_str)
        .or_else(|| {
            response
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
        })
        .or_else(|| {
            response
                .get("errors")
                .and_then(Value::as_array)
                .and_then(|errors| {
                    errors
                        .iter()
                        .find_map(|error| error.get("message").and_then(Value::as_str))
                })
        })
        .map(str::trim)
        .filter(|message| !message.is_empty())
        .map(ToString::to_string);

    let documentation_url = response
        .get("documentation_url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|url| !url.is_empty());

    match (message, documentation_url) {
        (Some(message), Some(documentation_url)) if !message.contains(documentation_url) => {
            Some(format!("{message} See {documentation_url}"))
        }
        (Some(message), _) => Some(message),
        (None, Some(documentation_url)) => Some(format!("See {documentation_url}")),
        (None, None) => None,
    }
}

fn github_response_message_from_text(response_text: &str) -> Option<String> {
    let trimmed = response_text.trim();
    if trimmed.is_empty() {
        return None;
    }

    serde_json::from_str::<Value>(trimmed)
        .ok()
        .as_ref()
        .and_then(github_response_message)
        .or_else(|| Some(sanitize_github_error_detail(trimmed)))
}

fn github_is_rate_limit_message(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("rate limit") || message.contains("secondary rate")
}

fn sanitize_github_error_detail(detail: &str) -> String {
    detail.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn append_github_error_detail(mut message: String, detail: Option<&str>) -> String {
    if let Some(detail) = detail
        .map(sanitize_github_error_detail)
        .filter(|detail| !detail.is_empty())
        && !message.contains(&detail)
    {
        message.push_str(" Details: ");
        message.push_str(&detail);
    }

    message
}

fn format_github_status_error(
    action: &str,
    owner: &str,
    repo: &str,
    status: StatusCode,
    detail: Option<&str>,
) -> String {
    let repo_name = format!("{owner}/{repo}");
    let message = match status {
        StatusCode::UNAUTHORIZED => format!(
            "Failed to {action} for GitHub repository {repo_name}: authentication failed (HTTP {status}). Verify the GitHub token is correct."
        ),
        StatusCode::FORBIDDEN if detail.is_some_and(github_is_rate_limit_message) => format!(
            "Failed to {action} for GitHub repository {repo_name}: GitHub API rate limit exceeded (HTTP {status}). Reduce GitHub request concurrency or retry later."
        ),
        StatusCode::FORBIDDEN => format!(
            "Failed to {action} for GitHub repository {repo_name}: permission denied (HTTP {status}). Verify the GitHub token has the required permissions."
        ),
        StatusCode::NOT_FOUND => format!(
            "Failed to {action} for GitHub repository {repo_name}: the requested resource was not found or is not accessible (HTTP {status})."
        ),
        StatusCode::GONE => format!(
            "Failed to {action} for GitHub repository {repo_name}: the requested resource is no longer available (HTTP {status})."
        ),
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => format!(
            "Failed to {action} for GitHub repository {repo_name}: GitHub timed out or throttled the request (HTTP {status}). Spice retried automatically."
        ),
        _ if status.is_server_error() => format!(
            "Failed to {action} for GitHub repository {repo_name}: GitHub is temporarily unavailable (HTTP {status}). Spice retried automatically."
        ),
        _ => format!("Failed to {action} for GitHub repository {repo_name} (HTTP {status})."),
    };

    append_github_error_detail(message, detail)
}

fn format_github_request_error(
    action: &str,
    owner: &str,
    repo: &str,
    error: &reqwest::Error,
) -> String {
    let repo_name = format!("{owner}/{repo}");

    if let Some(status) = error.status() {
        return format_github_status_error(action, owner, repo, status, None);
    }

    if error.is_timeout() {
        return format!(
            "Failed to {action} for GitHub repository {repo_name}: the request timed out after automatic retries."
        );
    }

    if error.is_connect() {
        return format!(
            "Failed to {action} for GitHub repository {repo_name}: could not connect to GitHub after automatic retries."
        );
    }

    if error.is_body() || error.is_decode() {
        return format!(
            "Failed to {action} for GitHub repository {repo_name}: GitHub returned an unreadable response after automatic retries: {error}"
        );
    }

    format!("Failed to {action} for GitHub repository {repo_name}: {error}")
}

fn github_api_error_from_message(message: String) -> Error {
    Error::GithubApiError {
        source: message.into(),
    }
}

fn boxed_github_request_error(
    action: &str,
    owner: &str,
    repo: &str,
    error: &reqwest::Error,
) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(github_api_error_from_message(format_github_request_error(
        action, owner, repo, error,
    )))
}

fn boxed_github_status_error(
    action: &str,
    owner: &str,
    repo: &str,
    status: StatusCode,
    detail: Option<&str>,
) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(github_api_error_from_message(format_github_status_error(
        action, owner, repo, status, detail,
    )))
}

async fn read_github_error_response(
    response: reqwest::Response,
) -> (HeaderMap, StatusCode, Option<Value>, Option<String>) {
    let response_headers = response.headers().clone();
    let response_status = response.status();
    let response_text = response
        .text()
        .await
        .unwrap_or_else(|err| format!("Unable to read GitHub API response body: {err}"));
    let response_json = serde_json::from_str::<Value>(&response_text).ok();
    let detail = response_json
        .as_ref()
        .and_then(github_response_message)
        .or_else(|| github_response_message_from_text(&response_text));

    (response_headers, response_status, response_json, detail)
}

impl GithubRestClient {
    pub fn new(
        token: Option<Arc<dyn TokenProvider>>,
        rate_limiter: Arc<dyn RateLimiter>,
    ) -> reqwest::Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_mins(2))
            .build()?;

        Ok(GithubRestClient {
            client,
            token,
            rate_limiter,
            semaphore: None,
        })
    }

    /// Holds the requests made for each file of a scan to the permits of `semaphore`,
    /// the request limit shared by every dataset of the authentication context.
    #[must_use]
    pub fn with_semaphore(mut self, semaphore: Arc<Semaphore>) -> Self {
        self.semaphore = Some(semaphore);
        self
    }

    /// A permit of the client's request limit, held while one file's request and its
    /// response body are read.
    async fn acquire_request_permit(
        &self,
    ) -> Result<Option<SemaphorePermit<'_>>, Box<dyn std::error::Error + Send + Sync>> {
        match &self.semaphore {
            Some(semaphore) => Ok(Some(semaphore.acquire().await?)),
            None => Ok(None),
        }
    }

    async fn fetch_git_tree(
        &self,
        owner: &str,
        repo: &str,
        tree_sha: &str,
    ) -> Result<GitTree, Box<dyn std::error::Error + Send + Sync>> {
        self.rate_limiter.check_rate_limit().await?;

        let endpoint = format!(
            "https://api.github.com/repos/{owner}/{repo}/git/trees/{tree_sha}?recursive=true"
        );
        let action = format!("retrieve the file tree for ref `{tree_sha}`");

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let response = retry_with_adaptive_backoff(&action, 5, rate_limiter, || async {
            let mut headers = HeaderMap::new();
            headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/vnd.github.v3+json"),
            );

            add_optional_github_auth(&mut headers, token.as_ref());

            tracing::debug!(owner, repo, ref_name = tree_sha, endpoint = %endpoint, "Requesting GitHub file tree");

            client.get(&endpoint).headers(headers).send().await
        })
        .await
        .map_err(|e: reqwest::Error| -> Box<dyn std::error::Error + Send + Sync> {
            boxed_github_request_error(&action, owner, repo, &e)
        })?;

        rate_limiter.update_from_headers(response.headers()).await;

        if response.status().is_success() {
            let git_tree = response.json::<GitTree>().await?;
            tracing::trace!(
                owner,
                repo,
                ref_name = tree_sha,
                entries = git_tree.tree.len(),
                "Received GitHub file tree"
            );
            return Ok(git_tree);
        }

        let (response_headers, response_status, response_json, detail) =
            read_github_error_response(response).await;

        if let Some(response_json) = response_json.as_ref() {
            error_checker(&response_headers, response_json).map_err(|e| {
                if let graphql::Error::RateLimited { message, .. } = e {
                    Error::RateLimited { message }
                } else {
                    Error::GithubApiError { source: e.into() }
                }
            })?;
        }

        Err(boxed_github_status_error(
            &action,
            owner,
            repo,
            response_status,
            detail.as_deref(),
        ))
    }

    async fn fetch_default_branch(&self, owner: &str, repo: &str) -> Result<String> {
        self.rate_limiter
            .check_rate_limit()
            .await
            .context(GithubApiSnafu)?;

        let endpoint = format!("https://api.github.com/repos/{owner}/{repo}");
        let action = "retrieve the default branch".to_string();

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
            let mut headers = HeaderMap::new();
            headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/vnd.github.v3+json"),
            );

            add_optional_github_auth(&mut headers, token.as_ref());

            tracing::debug!(owner, repo, endpoint = %endpoint, "Requesting GitHub repository metadata");

            client.get(&endpoint).headers(headers).send().await
        })
        .await
        .map_err(|e: reqwest::Error| Error::GithubApiError {
            source: format_github_request_error(&action, owner, repo, &e).into(),
        })?;

        rate_limiter.update_from_headers(response.headers()).await;

        if response.status().is_success() {
            let repo_metadata = response
                .json::<GitHubRepository>()
                .await
                .map_err(|e| Error::GithubApiError { source: e.into() })?;
            return Ok(repo_metadata.default_branch);
        }

        let (response_headers, response_status, response_json, detail) =
            read_github_error_response(response).await;

        if let Some(response_json) = response_json.as_ref() {
            error_checker(&response_headers, response_json).map_err(|e| {
                if let graphql::Error::RateLimited { message, .. } = e {
                    Error::RateLimited { message }
                } else {
                    Error::GithubApiError { source: e.into() }
                }
            })?;
        }

        Err(Error::GithubApiError {
            source: format_github_status_error(
                &action,
                owner,
                repo,
                response_status,
                detail.as_deref(),
            )
            .into(),
        })
    }

    pub async fn fetch_refs(
        &self,
        owner: &str,
        repo: &str,
    ) -> Result<Vec<String>, Box<dyn std::error::Error + Send + Sync>> {
        let mut refs = self
            .fetch_qualified_refs(owner, repo)
            .await?
            .into_iter()
            .map(|git_ref| git_ref.name)
            .collect::<Vec<_>>();
        refs.sort_unstable();
        refs.dedup();
        Ok(refs)
    }

    pub async fn fetch_qualified_refs(
        &self,
        owner: &str,
        repo: &str,
    ) -> Result<Vec<GithubRef>, Box<dyn std::error::Error + Send + Sync>> {
        let mut refs = self
            .fetch_refs_for_resource(owner, repo, "branches", "refs/heads/", None)
            .await?;
        refs.extend(
            self.fetch_refs_for_resource(owner, repo, "tags", "refs/tags/", None)
                .await?,
        );
        refs.sort_unstable_by(|left, right| left.qualified_name.cmp(&right.qualified_name));
        refs.dedup_by(|left, right| left.qualified_name == right.qualified_name);
        Ok(refs)
    }

    pub async fn fetch_qualified_refs_bounded(
        &self,
        owner: &str,
        repo: &str,
        max_refs: usize,
    ) -> Result<Vec<GithubRef>, Box<dyn std::error::Error + Send + Sync>> {
        let mut refs = self
            .fetch_refs_for_resource(owner, repo, "branches", "refs/heads/", Some(max_refs))
            .await?;
        let remaining_refs = max_refs.saturating_sub(refs.len());
        if remaining_refs == 0 {
            refs.sort_unstable_by(|left, right| left.qualified_name.cmp(&right.qualified_name));
            refs.dedup_by(|left, right| left.qualified_name == right.qualified_name);
            return Ok(refs);
        }

        refs.extend(
            self.fetch_refs_for_resource(owner, repo, "tags", "refs/tags/", Some(remaining_refs))
                .await?,
        );
        refs.sort_unstable_by(|left, right| left.qualified_name.cmp(&right.qualified_name));
        refs.dedup_by(|left, right| left.qualified_name == right.qualified_name);
        Ok(refs)
    }

    pub async fn fetch_qualified_ref(
        &self,
        owner: &str,
        repo: &str,
        qualified_name: &str,
    ) -> Result<Option<GithubRef>, Box<dyn std::error::Error + Send + Sync>> {
        self.rate_limiter.check_rate_limit().await?;

        let Some(git_ref_path) = qualified_name.strip_prefix("refs/") else {
            return Ok(None);
        };

        let action = format!("retrieve GitHub ref {qualified_name}");
        let endpoint = git_ref_endpoint(owner, repo, git_ref_path)?;

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
            let mut headers = HeaderMap::new();
            headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/vnd.github.v3+json"),
            );

            add_optional_github_auth(&mut headers, token.as_ref());

            tracing::debug!(owner, repo, qualified_name, endpoint = %endpoint, "Requesting GitHub ref");

            client.get(endpoint.clone()).headers(headers).send().await
        })
        .await
        .map_err(|e: reqwest::Error| -> Box<dyn std::error::Error + Send + Sync> {
            boxed_github_request_error(&action, owner, repo, &e)
        })?;

        rate_limiter.update_from_headers(response.headers()).await;

        if response.status().is_success() {
            let git_ref = response.json::<GitQualifiedRef>().await?;
            return Ok(Some(GithubRef {
                name: short_ref_name(&git_ref.qualified_name),
                qualified_name: git_ref.qualified_name,
            }));
        }

        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }

        let (response_headers, response_status, response_json, detail) =
            read_github_error_response(response).await;

        if let Some(response_json) = response_json.as_ref() {
            error_checker(&response_headers, response_json).map_err(|e| {
                if let graphql::Error::RateLimited { message, .. } = e {
                    Error::RateLimited { message }
                } else {
                    Error::GithubApiError { source: e.into() }
                }
            })?;
        }

        Err(boxed_github_status_error(
            &action,
            owner,
            repo,
            response_status,
            detail.as_deref(),
        ))
    }

    async fn fetch_refs_for_resource(
        &self,
        owner: &str,
        repo: &str,
        resource: &str,
        qualified_name_prefix: &str,
        max_refs: Option<usize>,
    ) -> Result<Vec<GithubRef>, Box<dyn std::error::Error + Send + Sync>> {
        if max_refs == Some(0) {
            return Ok(Vec::new());
        }

        self.rate_limiter.check_rate_limit().await?;

        let action = format!("retrieve GitHub {resource} refs");
        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let mut refs = Vec::new();
        let mut page = 1;
        let per_page = 100;

        loop {
            let endpoint = format!(
                "https://api.github.com/repos/{owner}/{repo}/{resource}?per_page={per_page}&page={page}"
            );

            let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
                let mut headers = HeaderMap::new();
                headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
                headers.insert(
                    ACCEPT,
                    HeaderValue::from_static("application/vnd.github.v3+json"),
                );

                add_optional_github_auth(&mut headers, token.as_ref());

                tracing::debug!(owner, repo, resource, page, endpoint = %endpoint, "Requesting GitHub refs");

                client.get(&endpoint).headers(headers).send().await
            })
            .await
            .map_err(|e: reqwest::Error| -> Box<dyn std::error::Error + Send + Sync> {
                boxed_github_request_error(&action, owner, repo, &e)
            })?;

            rate_limiter.update_from_headers(response.headers()).await;

            if !response.status().is_success() {
                let (response_headers, response_status, response_json, detail) =
                    read_github_error_response(response).await;

                if let Some(response_json) = response_json.as_ref() {
                    error_checker(&response_headers, response_json).map_err(|e| {
                        if let graphql::Error::RateLimited { message, .. } = e {
                            Error::RateLimited { message }
                        } else {
                            Error::GithubApiError { source: e.into() }
                        }
                    })?;
                }

                return Err(boxed_github_status_error(
                    &action,
                    owner,
                    repo,
                    response_status,
                    detail.as_deref(),
                ));
            }

            let page_refs = response.json::<Vec<GitRefName>>().await?;
            if page_refs.is_empty() {
                break;
            }

            let page_len = page_refs.len();
            if let Some(max_refs) = max_refs
                && refs.len() + page_len > max_refs
            {
                // Truncate to max_refs instead of erroring so dynamic scans
                // work on repos with more refs than the limit. Only the first
                // max_refs refs are included; the caller is responsible for
                // documenting that dynamic ref scans are best-effort.
                let take = max_refs.saturating_sub(refs.len());
                refs.extend(page_refs.into_iter().take(take).map(|git_ref| GithubRef {
                    qualified_name: format!("{qualified_name_prefix}{}", git_ref.name),
                    name: git_ref.name,
                }));
                break;
            }

            refs.extend(page_refs.into_iter().map(|git_ref| GithubRef {
                qualified_name: format!("{qualified_name_prefix}{}", git_ref.name),
                name: git_ref.name,
            }));

            if page_len < per_page {
                break;
            }

            page += 1;
        }

        Ok(refs)
    }

    /// The content of the file at `path`, charged to `reservation` as it arrives; the
    /// reservation keeps the charge for the returned text. Content the query memory pool
    /// cannot hold is refused with a [`DataFusionError::ResourcesExhausted`].
    async fn fetch_file_content(
        &self,
        owner: &str,
        repo: &str,
        tree_sha: &str,
        path: &str,
        reservation: MemoryReservation,
        dataset_name: &str,
    ) -> Result<(String, MemoryReservation), Box<dyn std::error::Error + Send + Sync>> {
        let _permit = self.acquire_request_permit().await?;
        self.rate_limiter.check_rate_limit().await?;

        let download_url = get_download_url(owner, repo, tree_sha, path);
        let action = format!("download file content for `{path}` at ref `{tree_sha}`");

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
            let mut headers = HeaderMap::new();
            headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));

            add_optional_github_auth(&mut headers, token.as_ref());

            client.get(&download_url).headers(headers).send().await
        })
        .await
        .map_err(
            |e: reqwest::Error| -> Box<dyn std::error::Error + Send + Sync> {
                boxed_github_request_error(&action, owner, repo, &e)
            },
        )?;

        rate_limiter.update_from_headers(response.headers()).await;

        if response.status().is_success() {
            let memory_refusal = |source: http_body_limit::Error| {
                Box::new(DataFusionError::ResourcesExhausted(format!(
                    "Failed to read the content of `{path}` at ref `{tree_sha}` of GitHub \
                     repository '{owner}/{repo}' for dataset '{dataset_name}': {source}. Raise \
                     `runtime.query.memory_limit`, or leave the file out with the `include` \
                     parameter. See: https://spiceai.org/docs/reference/memory"
                ))) as Box<dyn std::error::Error + Send + Sync>
            };
            let read_failure = |source: http_body_limit::Error| match source {
                source @ http_body_limit::Error::MemoryLimit { .. } => memory_refusal(source),
                other => Box::new(other) as Box<dyn std::error::Error + Send + Sync>,
            };

            // The body is charged as it arrives, then the text decoded from it; once the
            // body is released, the charge is what the text holds.
            let response =
                http_body_limit::buffer(response, http_body_limit::Limit::Reserve(&reservation))
                    .await
                    .map_err(read_failure)?;
            let content = http_body_limit::text(response, &reservation)
                .await
                .map_err(read_failure)?;
            reservation
                .try_resize(content.capacity())
                .map_err(|source| memory_refusal(http_body_limit::Error::MemoryLimit { source }))?;
            Ok((content, reservation))
        } else {
            let (response_headers, response_status, response_json, detail) =
                read_github_error_response(response).await;

            if let Some(response_json) = response_json.as_ref() {
                error_checker(&response_headers, response_json).map_err(|e| {
                    if let graphql::Error::RateLimited { message, .. } = e {
                        Error::RateLimited { message }
                    } else {
                        Error::GithubApiError { source: e.into() }
                    }
                })?;
            }

            Err(boxed_github_status_error(
                &action,
                owner,
                repo,
                response_status,
                detail.as_deref(),
            ))
        }
    }

    async fn fetch_file_commits(
        &self,
        owner: &str,
        repo: &str,
        tree_sha: &str,
        path: &str,
    ) -> Result<Vec<GitCommit>, Box<dyn std::error::Error + Send + Sync>> {
        let _permit = self.acquire_request_permit().await?;
        self.rate_limiter.check_rate_limit().await?;

        let endpoint = format!(
            "https://api.github.com/repos/{owner}/{repo}/commits?sha={tree_sha}&path={path}&per_page=100"
        );
        let action = format!("retrieve commit metadata for file `{path}` at ref `{tree_sha}`");

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
            let mut headers = HeaderMap::new();
            headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/vnd.github.v3+json"),
            );

            add_optional_github_auth(&mut headers, token.as_ref());

            client.get(&endpoint).headers(headers).send().await
        })
        .await;

        let response = match response {
            Ok(resp) => resp,
            Err(e) => {
                // Return empty vec on error rather than failing the entire operation
                tracing::warn!(
                    "{} The file metadata columns 'created_at' and 'updated_at' will be null.",
                    format_github_request_error(&action, owner, repo, &e)
                );
                return Ok(Vec::new());
            }
        };

        rate_limiter.update_from_headers(response.headers()).await;

        if response.status().is_success() {
            let commits = response.json::<Vec<GitCommit>>().await?;
            Ok(commits)
        } else {
            let (_, response_status, _, detail) = read_github_error_response(response).await;
            let message = format_github_status_error(
                &action,
                owner,
                repo,
                response_status,
                detail.as_deref(),
            );

            if matches!(response_status, StatusCode::NOT_FOUND | StatusCode::GONE) {
                tracing::debug!(
                    "{} The file metadata columns 'created_at' and 'updated_at' will be null.",
                    message
                );
            } else {
                tracing::warn!(
                    "{} The file metadata columns 'created_at' and 'updated_at' will be null.",
                    message
                );
            }

            Ok(Vec::new())
        }
    }

    /// The runs of `workflow_id` as one batch. With `logs`, each run's logs
    /// are fetched too, and every byte of them held, from the downloaded archives to the
    /// extracted text, is charged to that pool (the pool of the query reading them) until
    /// the batch is built.
    pub async fn fetch_workflow_runs(
        self: Arc<Self>,
        owner: Arc<str>,
        repo: Arc<str>,
        workflow_id: Arc<str>,
        query_params: Option<HashMap<String, String>>,
        limit: Option<usize>,
        logs: Option<WorkflowLogs>,
    ) -> Result<SendableRecordBatchStream, Box<dyn std::error::Error + Send + Sync>> {
        self.rate_limiter.check_rate_limit().await?;

        let endpoint = format!(
            "https://api.github.com/repos/{owner}/{repo}/actions/workflows/{workflow_id}/runs"
        );
        let action = format!("retrieve workflow runs for workflow `{workflow_id}`");

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let mut all_runs = Vec::new();
        let mut page = 1;
        let per_page = 100; // Maximum allowed by GitHub API

        loop {
            let mut url = url::Url::parse(&endpoint)?;
            url.query_pairs_mut()
                .append_pair("per_page", &per_page.to_string())
                .append_pair("page", &page.to_string());

            // Add query parameters if provided
            if let Some(ref params) = query_params {
                for (key, value) in params {
                    url.query_pairs_mut().append_pair(key, value);
                }
            }

            let url = url.to_string();

            let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
                let mut headers = HeaderMap::new();
                headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
                headers.insert(
                    ACCEPT,
                    HeaderValue::from_static("application/vnd.github.v3+json"),
                );

                add_optional_github_auth(&mut headers, token.as_ref());

                tracing::debug!(owner = %owner, repo = %repo, workflow_id = %workflow_id, endpoint = %url, "Requesting GitHub workflow runs");

                client.get(&url).headers(headers).send().await
            })
            .await
            .map_err(|e: reqwest::Error| -> Box<dyn std::error::Error + Send + Sync> {
                boxed_github_request_error(&action, &owner, &repo, &e)
            })?;

            rate_limiter.update_from_headers(response.headers()).await;

            if !response.status().is_success() {
                let (response_headers, response_status, response_json, detail) =
                    read_github_error_response(response).await;

                if let Some(response_json) = response_json.as_ref() {
                    error_checker(&response_headers, response_json).map_err(|e| {
                        if let graphql::Error::RateLimited { message, .. } = e {
                            Error::RateLimited { message }
                        } else {
                            Error::GithubApiError { source: e.into() }
                        }
                    })?;
                }

                return Err(boxed_github_status_error(
                    &action,
                    &owner,
                    &repo,
                    response_status,
                    detail.as_deref(),
                ));
            }

            let runs_response: WorkflowRunsResponse = response.json().await?;

            if runs_response.workflow_runs.is_empty() {
                break;
            }

            let num_runs = runs_response.workflow_runs.len();
            all_runs.extend(runs_response.workflow_runs);

            // Check if we've reached the limit
            if let Some(limit) = limit
                && all_runs.len() >= limit
            {
                all_runs.truncate(limit);
                break;
            }

            // If we got fewer than per_page results, we've reached the end
            if num_runs < per_page {
                break;
            }

            page += 1;
        }

        // Fetch logs for each run if requested. Each run's logs are downloaded
        // concurrently in bounded chunks (mirroring fetch_files) instead of one
        // serial request per run; the shared rate limiter still throttles overall
        // throughput. Per-run failures stay non-fatal: that run gets an empty logs
        // map, exactly as before, and the run_id key preserves the association
        // regardless of completion order.
        // Held until the batch below is built, so the logs stay charged while they are.
        let mut logs_reservations = Vec::new();
        let run_logs = if let Some(WorkflowLogs {
            memory_pool,
            dataset_name,
        }) = &logs
        {
            let reservation =
                MemoryConsumer::new(format!("GitHub workflow logs of {owner}/{repo}"))
                    .register(memory_pool);
            let mut logs_map = std::collections::HashMap::new();
            for chunk in all_runs.chunks(NUM_FILE_CONTENT_DOWNLOAD_WORKERS) {
                let log_futures = chunk
                    .iter()
                    .map(|run| {
                        self.fetch_workflow_run_logs(
                            &owner,
                            &repo,
                            run.id,
                            reservation.new_empty(),
                            dataset_name,
                        )
                    })
                    .collect::<Vec<_>>();
                // join_all preserves input order, so zip the results back with their runs.
                for (run, result) in chunk.iter().zip(future::join_all(log_futures).await) {
                    match result {
                        Ok((logs, charged)) => {
                            logs_map.insert(run.id, logs);
                            logs_reservations.push(charged);
                        }
                        // Logs the query memory pool cannot hold fail the query: an empty
                        // `logs` column would read as a run that logged nothing.
                        Err(e) if e.downcast_ref::<DataFusionError>().is_some() => {
                            return Err(e);
                        }
                        Err(e) => {
                            tracing::warn!(
                                "Failed to retrieve workflow logs for GitHub repository {}/{} run {}: {} The 'logs' column will be empty for this run.",
                                owner,
                                repo,
                                run.id,
                                e
                            );
                            logs_map.insert(run.id, std::collections::HashMap::new());
                        }
                    }
                }
            }
            Some(logs_map)
        } else {
            None
        };

        // Build the RecordBatch from the collected runs
        let mut id_builder = arrow::array::Int64Builder::new();
        let mut name_builder = arrow::array::StringBuilder::new();
        let mut head_branch_builder = arrow::array::StringBuilder::new();
        let mut head_sha_builder = arrow::array::StringBuilder::new();
        let mut run_number_builder = arrow::array::Int64Builder::new();
        let mut display_title_builder = arrow::array::StringBuilder::new();
        let mut event_builder = arrow::array::StringBuilder::new();
        let mut status_builder = arrow::array::StringBuilder::new();
        let mut conclusion_builder = arrow::array::StringBuilder::new();
        let mut workflow_id_builder = arrow::array::Int64Builder::new();
        let mut run_started_at_builder = arrow::array::TimestampMillisecondBuilder::new();
        let mut jobs_url_builder = arrow::array::StringBuilder::new();

        for run in &all_runs {
            id_builder.append_value(run.id);
            match &run.name {
                Some(name) => name_builder.append_value(name),
                None => name_builder.append_null(),
            }
            match &run.head_branch {
                Some(branch) => head_branch_builder.append_value(branch),
                None => head_branch_builder.append_null(),
            }
            head_sha_builder.append_value(&run.head_sha);
            run_number_builder.append_value(run.run_number);
            display_title_builder.append_value(&run.display_title);
            event_builder.append_value(&run.event);
            match &run.status {
                Some(status) => status_builder.append_value(status),
                None => status_builder.append_null(),
            }
            match &run.conclusion {
                Some(conclusion) => conclusion_builder.append_value(conclusion),
                None => conclusion_builder.append_null(),
            }
            workflow_id_builder.append_value(run.workflow_id);
            match &run.run_started_at {
                Some(timestamp) => {
                    if let Ok(dt) = DateTime::parse_from_rfc3339(timestamp) {
                        run_started_at_builder.append_value(dt.timestamp_millis());
                    } else {
                        run_started_at_builder.append_null();
                    }
                }
                None => run_started_at_builder.append_null(),
            }
            jobs_url_builder.append_value(&run.jobs_url);
        }

        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("head_branch", DataType::Utf8, true),
            Field::new("head_sha", DataType::Utf8, false),
            Field::new("run_number", DataType::Int64, false),
            Field::new("display_title", DataType::Utf8, false),
            Field::new("event", DataType::Utf8, false),
            Field::new("status", DataType::Utf8, true),
            Field::new("conclusion", DataType::Utf8, true),
            Field::new("workflow_id", DataType::Int64, false),
            Field::new(
                "run_started_at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("jobs_url", DataType::Utf8, false),
        ];

        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(id_builder.finish()),
            Arc::new(name_builder.finish()),
            Arc::new(head_branch_builder.finish()),
            Arc::new(head_sha_builder.finish()),
            Arc::new(run_number_builder.finish()),
            Arc::new(display_title_builder.finish()),
            Arc::new(event_builder.finish()),
            Arc::new(status_builder.finish()),
            Arc::new(conclusion_builder.finish()),
            Arc::new(workflow_id_builder.finish()),
            Arc::new(run_started_at_builder.finish()),
            Arc::new(jobs_url_builder.finish()),
        ];

        if let Some(logs_map) = run_logs {
            fields.push(logs_field());
            let mut map_builder = logs_builder();

            for run in &all_runs {
                if let Some(logs) = logs_map.get(&run.id) {
                    for (key, value) in logs {
                        map_builder.keys().append_value(key);
                        map_builder.values().append_value(value);
                    }
                    map_builder.append(true)?;
                } else {
                    map_builder.append(false)?;
                }
            }

            columns.push(Arc::new(map_builder.finish()));
        }

        push_identity_fields(&mut fields, true);
        push_identity_columns(&mut columns, &owner, Some(&*repo), all_runs.len());

        let schema = Arc::new(Schema::new(fields));

        let record_batch = RecordBatch::try_new(Arc::clone(&schema), columns)
            .context(UnableToConstructRecordBatchSnafu)?;
        // The logs are in the batch now; their charge ends with them.
        drop(logs_reservations);

        let stream_adapter = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(vec![Ok(record_batch)]),
        );

        Ok(Box::pin(stream_adapter))
    }

    /// The `.txt` logs at the root of run `run_id`'s log archive, by file name, and the
    /// reservation they are charged to.
    ///
    /// The archive is charged to `reservation` as it downloads and every log as it is
    /// extracted, and the archive's charge is returned once it is released. Logs that the
    /// query memory pool cannot hold fail with a [`DataFusionError::ResourcesExhausted`]
    /// that names the run.
    pub async fn fetch_workflow_run_logs(
        &self,
        owner: &str,
        repo: &str,
        run_id: i64,
        reservation: MemoryReservation,
        dataset_name: &str,
    ) -> Result<
        (std::collections::HashMap<String, String>, MemoryReservation),
        Box<dyn std::error::Error + Send + Sync>,
    > {
        self.rate_limiter.check_rate_limit().await?;

        let endpoint =
            format!("https://api.github.com/repos/{owner}/{repo}/actions/runs/{run_id}/logs");
        let action = format!("retrieve workflow logs for run `{run_id}`");

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        // GitHub returns a redirect to the actual ZIP file location
        let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
            let mut headers = HeaderMap::new();
            headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
            headers.insert(
                ACCEPT,
                HeaderValue::from_static("application/vnd.github.v3+json"),
            );

            add_optional_github_auth(&mut headers, token.as_ref());

            tracing::debug!(owner, repo, run_id, endpoint = %endpoint, "Requesting GitHub workflow logs");

            // Don't follow redirects automatically - we need to handle them manually
            client.get(&endpoint).headers(headers).send().await
        })
        .await
        .map_err(|e: reqwest::Error| -> Box<dyn std::error::Error + Send + Sync> {
            boxed_github_request_error(&action, owner, repo, &e)
        })?;

        rate_limiter.update_from_headers(response.headers()).await;

        if !response.status().is_success() {
            let (_, response_status, _, detail) = read_github_error_response(response).await;
            let message = format_github_status_error(
                &action,
                owner,
                repo,
                response_status,
                detail.as_deref(),
            );

            if matches!(response_status, StatusCode::NOT_FOUND | StatusCode::GONE) {
                tracing::debug!(
                    "{} Workflow logs may have expired or are unavailable for this run.",
                    message
                );
            } else {
                tracing::warn!("{} Workflow logs will be omitted for this run.", message);
            }

            // Return empty map if logs aren't available
            return Ok((std::collections::HashMap::new(), reservation));
        }

        let memory_refusal = |source: http_body_limit::Error| {
            Box::new(DataFusionError::ResourcesExhausted(format!(
                "Failed to read the workflow logs of run {run_id} for GitHub repository \
                 '{owner}/{repo}': {source}. Raise `runtime.query.memory_limit`, or select \
                 fewer runs with a filter or LIMIT. See: https://spiceai.org/docs/reference/memory"
            ))) as Box<dyn std::error::Error + Send + Sync>
        };

        // Download the ZIP file, charged to the query memory pool as it arrives.
        let zip_bytes =
            http_body_limit::read_bytes(response, http_body_limit::Limit::Reserve(&reservation))
                .await
                .map_err(|e| match e {
                    source @ http_body_limit::Error::MemoryLimit { .. } => memory_refusal(source),
                    other => Box::new(other) as Box<dyn std::error::Error + Send + Sync>,
                })?;

        // Offload ZIP parsing to another thread to avoid blocking async runtime
        let (extracted, reservation) = tokio::task::spawn_blocking(move || {
            let logs = extract_root_logs(zip_bytes, &reservation);
            (logs, reservation)
        })
        .await?;
        let logs = extracted.map_err(|e| match e {
            ExtractLogsError::Memory { source } => memory_refusal(source),
            ExtractLogsError::Bomb { job, source } => {
                let message = format!(
                    "Failed to read the log of workflow run {run_id}, job '{job}' for dataset \
                     '{dataset_name}': {source} See: \
                     https://spiceai.org/docs/components/data-connectors/github"
                );
                // Typed, so callers classify it as a refusal of the data, not by its text.
                match http_body_limit::CompressionRefusal::new(message.clone(), &source) {
                    Some(typed) => Box::new(typed) as Box<dyn std::error::Error + Send + Sync>,
                    None => Box::new(DataFusionError::Execution(message)),
                }
            }
            ExtractLogsError::Other { source } => source,
        })?;

        Ok((logs, reservation))
    }

    pub async fn fetch_workflows(
        self: Arc<Self>,
        owner: Arc<str>,
        repo: Arc<str>,
        limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, Box<dyn std::error::Error + Send + Sync>> {
        self.rate_limiter.check_rate_limit().await?;

        let endpoint = format!("https://api.github.com/repos/{owner}/{repo}/actions/workflows");
        let action = "retrieve workflows".to_string();

        let client = &self.client;
        let token = &self.token;
        let rate_limiter = &self.rate_limiter;

        let mut all_workflows = Vec::new();
        let mut page = 1;
        let per_page = 100; // Maximum allowed by GitHub API

        loop {
            let mut url = format!("{endpoint}?per_page={per_page}&page={page}");
            if let Some(limit) = limit {
                let remaining_items = limit.saturating_sub(all_workflows.len());
                if remaining_items == 0 {
                    break;
                }
                let current_per_page = std::cmp::min(per_page, remaining_items);
                url = format!("{endpoint}?per_page={current_per_page}&page={page}");
            }

            tracing::debug!(owner = %owner, repo = %repo, endpoint = %url, "Requesting GitHub workflows");

            let response = retry_with_adaptive_backoff(&action, 3, rate_limiter, || async {
                let mut headers = HeaderMap::new();
                headers.insert(USER_AGENT, HeaderValue::from_static(SPICE_USER_AGENT));
                headers.insert(ACCEPT, HeaderValue::from_static("application/json"));

                add_optional_github_auth(&mut headers, token.as_ref());

                client.get(&url).headers(headers).send().await
            })
            .await
            .map_err(
                |e: reqwest::Error| -> Box<dyn std::error::Error + Send + Sync> {
                    boxed_github_request_error(&action, &owner, &repo, &e)
                },
            )?;

            rate_limiter.update_from_headers(response.headers()).await;

            if !response.status().is_success() {
                let (response_headers, response_status, response_json, detail) =
                    read_github_error_response(response).await;

                if let Some(response_json) = response_json.as_ref() {
                    error_checker(&response_headers, response_json).map_err(|e| {
                        if let graphql::Error::RateLimited { message, .. } = e {
                            Error::RateLimited { message }
                        } else {
                            Error::GithubApiError { source: e.into() }
                        }
                    })?;
                }

                return Err(boxed_github_status_error(
                    &action,
                    &owner,
                    &repo,
                    response_status,
                    detail.as_deref(),
                ));
            }

            let workflows_response: WorkflowsResponse = response.json().await?;

            if workflows_response.workflows.is_empty() {
                break;
            }

            all_workflows.extend(workflows_response.workflows);

            if let Some(limit) = limit
                && all_workflows.len() >= limit
            {
                all_workflows.truncate(limit);
                break;
            }

            if all_workflows.len()
                >= usize::try_from(workflows_response.total_count).map_err(Box::new)?
            {
                break;
            }

            page += 1;
        }

        // Build the RecordBatch from the collected workflows
        let mut id_builder = arrow::array::Int64Builder::new();
        let mut name_builder = arrow::array::StringBuilder::new();
        let mut path_builder = arrow::array::StringBuilder::new();
        let mut state_builder = arrow::array::StringBuilder::new();
        let mut created_at_builder = arrow::array::TimestampMillisecondBuilder::new();
        let mut updated_at_builder = arrow::array::TimestampMillisecondBuilder::new();
        let mut badge_url_builder = arrow::array::StringBuilder::new();

        for workflow in &all_workflows {
            id_builder.append_value(workflow.id);
            name_builder.append_value(&workflow.name);
            path_builder.append_value(&workflow.path);
            state_builder.append_value(&workflow.state);

            // Parse created_at timestamp
            if let Ok(dt) = DateTime::parse_from_rfc3339(&workflow.created_at) {
                created_at_builder.append_value(dt.timestamp_millis());
            } else {
                created_at_builder.append_null();
            }

            // Parse updated_at timestamp
            if let Ok(dt) = DateTime::parse_from_rfc3339(&workflow.updated_at) {
                updated_at_builder.append_value(dt.timestamp_millis());
            } else {
                updated_at_builder.append_null();
            }

            badge_url_builder.append_value(&workflow.badge_url);
        }

        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("path", DataType::Utf8, false),
            Field::new("state", DataType::Utf8, false),
            Field::new(
                "created_at",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new(
                "updated_at",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("badge_url", DataType::Utf8, false),
        ];

        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(id_builder.finish()),
            Arc::new(name_builder.finish()),
            Arc::new(path_builder.finish()),
            Arc::new(state_builder.finish()),
            Arc::new(created_at_builder.finish()),
            Arc::new(updated_at_builder.finish()),
            Arc::new(badge_url_builder.finish()),
        ];

        push_identity_fields(&mut fields, true);
        push_identity_columns(&mut columns, &owner, Some(&*repo), all_workflows.len());

        let schema = Arc::new(Schema::new(fields));

        let record_batch = RecordBatch::try_new(Arc::clone(&schema), columns)
            .context(UnableToConstructRecordBatchSnafu)?;

        let stream_adapter = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(vec![Ok(record_batch)]),
        );

        Ok(Box::pin(stream_adapter))
    }
}

fn extract_name_from_path(path: &str) -> Option<&str> {
    Path::new(path).file_name().and_then(|name| name.to_str())
}

fn get_download_url(owner: &str, repo: &str, tree_sha: &str, path: &str) -> String {
    format!("https://raw.githubusercontent.com/{owner}/{repo}/{tree_sha}/{path}")
}

#[derive(Debug, Deserialize)]
struct GitTree {
    tree: Vec<GitTreeNode>,
}

#[derive(Debug, Deserialize)]
struct GitHubRepository {
    default_branch: String,
}

#[derive(Debug, Deserialize)]
struct GitRefName {
    name: String,
}

#[derive(Debug, Deserialize)]
struct GitQualifiedRef {
    #[serde(rename = "ref")]
    qualified_name: String,
}

fn short_ref_name(qualified_name: &str) -> String {
    qualified_name
        .strip_prefix("refs/heads/")
        .or_else(|| qualified_name.strip_prefix("refs/tags/"))
        .or_else(|| qualified_name.strip_prefix("refs/"))
        .unwrap_or(qualified_name)
        .to_string()
}

fn git_ref_endpoint(
    owner: &str,
    repo: &str,
    git_ref_path: &str,
) -> Result<Url, Box<dyn std::error::Error + Send + Sync>> {
    let mut endpoint = Url::parse(&format!(
        "https://api.github.com/repos/{owner}/{repo}/git/ref/"
    ))
    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?;

    {
        let mut path_segments = endpoint.path_segments_mut().map_err(|()| {
            Box::new(std::io::Error::other(format!(
                "Failed to construct GitHub ref URL for {owner}/{repo}: {git_ref_path}"
            ))) as Box<dyn std::error::Error + Send + Sync>
        })?;
        path_segments.pop_if_empty();
        for segment in git_ref_path.split('/') {
            path_segments.push(segment);
        }
    }

    Ok(endpoint)
}

#[derive(Debug, Deserialize)]
struct GitTreeNode {
    path: String,
    mode: String,
    #[serde(rename = "type")]
    node_type: String,
    sha: String,
    size: Option<i64>,
    url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GitCommit {
    /// SHA of the commit. Required for deserialization but not used.
    #[serde(rename = "sha")]
    _sha: String,
    commit: GitCommitDetails,
}

#[derive(Debug, Deserialize)]
struct GitCommitDetails {
    author: GitCommitAuthor,
    /// Committer information. Required for deserialization but not used.
    #[serde(rename = "committer")]
    _committer: GitCommitAuthor,
}

#[derive(Debug, Deserialize)]
struct GitCommitAuthor {
    date: String,
}

#[derive(Debug, Deserialize)]
pub struct WorkflowsResponse {
    pub total_count: i64,
    pub workflows: Vec<Workflow>,
}

#[derive(Debug, Deserialize)]
pub struct Workflow {
    pub id: i64,
    pub name: String,
    pub path: String,
    pub state: String,
    pub created_at: String,
    pub updated_at: String,
    pub badge_url: String,
}

#[derive(Debug, Deserialize)]
pub struct WorkflowRunsResponse {
    pub total_count: i64,
    pub workflow_runs: Vec<WorkflowRun>,
}

#[derive(Debug, Deserialize)]
pub struct WorkflowRun {
    pub id: i64,
    pub name: Option<String>,
    pub head_branch: Option<String>,
    pub head_sha: String,
    pub run_number: i64,
    pub display_title: String,
    pub event: String,
    pub status: Option<String>,
    pub conclusion: Option<String>,
    pub workflow_id: i64,
    pub run_started_at: Option<String>,
    pub jobs_url: String,
}

// For GitHub, first checks if an explicit rate limit error was returned, then checks the headers
pub fn error_checker(
    headers: &HeaderMap<HeaderValue>,
    response: &Value,
) -> Result<(), graphql::Error> {
    // check if there's an explicit rate limit error
    let rate_limited: Option<bool> = response["message"]
        .as_str()
        .map(|s| s.to_lowercase().contains("rate limit"));
    if rate_limited == Some(true) {
        // A secondary rate limit was exceeded
        return Err(graphql::Error::RateLimited {
            message: "GitHub API rate limit exceeded. Consider reducing dataset 'max_concurrent_requests' or runtime.source_rate_control.github_concurrent_connections_limit in your spicepod to avoid rate limits. See: https://spiceai.org/docs/components/data-connectors/github".to_string(),
            retry_after: graphql::response::retry_after_from_headers(headers),
        });
    }

    // Check if the primary rate limit is exceeded
    if let Some(ratelimit_remaining) = headers.get("x-ratelimit-remaining") {
        let ratelimit_remaining = ratelimit_remaining
            .to_str()
            .unwrap_or("1")
            .parse::<u32>()
            .unwrap_or(1);
        if ratelimit_remaining == 0 {
            return Err(graphql::Error::RateLimited {
                message: "GitHub API rate limit exceeded. Consider reducing dataset 'max_concurrent_requests' or runtime.source_rate_control.github_concurrent_connections_limit in your spicepod to avoid rate limits. See: https://spiceai.org/docs/components/data-connectors/github".to_string(),
                retry_after: graphql::response::retry_after_from_headers(headers),
            });
        }
    }

    Ok(())
}

/// Where a query's workflow logs are charged, and the dataset a refused log names.
pub struct WorkflowLogs {
    /// The query memory pool the logs are held in.
    pub memory_pool: Arc<dyn MemoryPool>,
    /// The dataset's name.
    pub dataset_name: Arc<str>,
}

/// The codec a log entry is checked as, or `None` for an entry stored uncompressed.
fn log_codec(method: zip::CompressionMethod) -> Option<http_body_limit::Codec> {
    match method {
        zip::CompressionMethod::Stored => None,
        zip::CompressionMethod::Bzip2 => Some(http_body_limit::Codec::Bzip2),
        zip::CompressionMethod::Zstd => Some(http_body_limit::Codec::Zstd),
        zip::CompressionMethod::Lzma | zip::CompressionMethod::Xz => {
            Some(http_body_limit::Codec::Xz)
        }
        // Deflate, and anything else, holds to deflate's lower threshold.
        _ => Some(http_body_limit::Codec::Deflate),
    }
}

/// The job a log entry belongs to: GitHub names each root log `{index}_{job}.txt`.
fn job_name(entry: &str) -> &str {
    let stem = entry.strip_suffix(".txt").unwrap_or(entry);
    match stem.split_once('_') {
        Some((index, job)) if index.chars().all(|c| c.is_ascii_digit()) => job,
        _ => stem,
    }
}

/// Why the logs of one archive could not be extracted.
enum ExtractLogsError {
    /// The query memory pool could not hold them.
    Memory { source: http_body_limit::Error },
    /// A log entry expanded past what real logs compress to: a compression bomb.
    Bomb {
        job: String,
        source: http_body_limit::Error,
    },
    Other {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl ExtractLogsError {
    fn other(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Other {
            source: source.into(),
        }
    }
}

/// The `.txt` logs at the root of a workflow run's log archive, by file name.
///
/// The archive is already charged to `reservation`; each log is charged as it
/// decompresses, since an archive's entries can expand to far more than the archive and
/// every byte of them is kept, and the archive's charge is returned once it is released.
fn extract_root_logs(
    archive: bytes::Bytes,
    reservation: &MemoryReservation,
) -> Result<HashMap<String, String>, ExtractLogsError> {
    let archive_len = archive.len();
    let mut zip =
        zip::ZipArchive::new(std::io::Cursor::new(archive)).map_err(ExtractLogsError::other)?;
    let mut logs = HashMap::new();
    for i in 0..zip.len() {
        let file = zip.by_index(i).map_err(ExtractLogsError::other)?;
        let file_name = file.name().map_err(ExtractLogsError::other)?.into_owned();

        // Only process .txt files in the root (no directory separator)
        if std::path::Path::new(&file_name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("txt"))
            && !file_name.contains('/')
        {
            // Each log is checked against its own compressed size, so one that expands
            // past what real logs compress to is refused as a compression bomb. An entry
            // that gives no compressed size is refused once it passes the floor.
            let codec = log_codec(file.compression());
            let compressed_size = usize::try_from(file.compressed_size()).unwrap_or(usize::MAX);
            let job = job_name(&file_name).to_string();
            let read = match codec {
                Some(codec) => {
                    let expansion =
                        http_body_limit::Expansion::new(codec, http_body_limit::Input::Log);
                    expansion.received(compressed_size);
                    http_body_limit::read_to_end(
                        expansion.check_output(file),
                        http_body_limit::Limit::Reserve(reservation),
                    )
                }
                None => {
                    http_body_limit::read_to_end(file, http_body_limit::Limit::Reserve(reservation))
                }
            };
            let content = read.map_err(|e| match e {
                source @ http_body_limit::Error::MemoryLimit { .. } => {
                    ExtractLogsError::Memory { source }
                }
                source @ http_body_limit::Error::CompressionRatio { .. } => {
                    ExtractLogsError::Bomb { job, source }
                }
                other => ExtractLogsError::other(other),
            })?;
            logs.insert(
                file_name,
                String::from_utf8(content).map_err(ExtractLogsError::other)?,
            );
        }
    }
    // The logs stay charged; the archive they came from is released here.
    drop(zip);
    reservation.shrink(archive_len.min(reservation.size()));
    Ok(logs)
}

/// The `logs` column of a workflow run: its log files by name.
fn logs_field() -> Field {
    Field::new(
        "logs",
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("keys", DataType::Utf8, false),
                        Field::new("values", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        ),
        true,
    )
}

/// A builder of [`logs_field`] values. It names the map's fields as declared there; the
/// builder's own names are `key` and `value`.
fn logs_builder() -> arrow::array::MapBuilder<StringBuilder, StringBuilder> {
    arrow::array::MapBuilder::new(
        Some(arrow::array::MapFieldNames {
            entry: "entries".to_string(),
            key: "keys".to_string(),
            value: "values".to_string(),
        }),
        StringBuilder::new(),
        StringBuilder::new(),
    )
}

#[cfg(test)]
mod logs_column_tests {
    use std::sync::Arc;

    use arrow::array::{Array, RecordBatch};
    use arrow::datatypes::Schema;

    use super::{logs_builder, logs_field};

    /// A run with a log file and a run without logs make a batch of the declared schema.
    #[test]
    fn the_logs_builder_builds_the_declared_column() {
        let mut logs = logs_builder();
        logs.keys().append_value("0_build.txt");
        logs.values().append_value("done");
        logs.append(true).expect("a run with a log");
        logs.append(false).expect("a run without logs");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![logs_field()])),
            vec![Arc::new(logs.finish())],
        )
        .expect("the column has the declared type");
        assert_eq!((batch.num_rows(), batch.column(0).null_count()), (2, 1));
    }
}

/// Workflow log archives are held to the query memory pool, however far their
/// entries expand.
#[cfg(test)]
mod log_archive_tests {
    use std::io::Write;
    use std::sync::Arc;

    use datafusion::execution::memory_pool::{
        GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation, UnboundedMemoryPool,
    };
    use zip::write::SimpleFileOptions;

    use super::{ExtractLogsError, extract_root_logs};

    const MIB: usize = 1024 * 1024;

    /// An archive like the one GitHub serves: a root log of `log_bytes` repeated lines,
    /// which deflate shrinks over a hundred times, beside a step log in a directory and a
    /// file that is not a log.
    fn archive(log_bytes: usize) -> bytes::Bytes {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let deflated =
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
        zip.start_file("0_build.txt", deflated).expect("start log");
        let line = b"2026-01-01T00:00:00.0000000Z Waiting for a runner to pick up this job...\n";
        let mut written = 0;
        while written < log_bytes {
            let n = line.len().min(log_bytes - written);
            zip.write_all(&line[..n]).expect("write log");
            written += n;
        }
        zip.start_file("build/1_step.txt", deflated)
            .expect("start step log");
        zip.write_all(b"step").expect("write step log");
        zip.start_file("summary.json", deflated)
            .expect("start json");
        zip.write_all(b"{}").expect("write json");
        zip.finish().expect("finish archive").into_inner().into()
    }

    fn reservation(pool_bytes: Option<usize>) -> MemoryReservation {
        let pool: Arc<dyn MemoryPool> = match pool_bytes {
            Some(bytes) => Arc::new(GreedyMemoryPool::new(bytes)),
            None => Arc::new(UnboundedMemoryPool::default()),
        };
        MemoryConsumer::new("GitHub workflow logs").register(&pool)
    }

    #[test]
    fn root_logs_are_extracted_and_stay_charged() {
        let archive = archive(3 * MIB);
        let held = reservation(None);
        held.grow(archive.len());

        let logs = extract_root_logs(archive, &held)
            .unwrap_or_else(|_| panic!("a log the pool can hold is extracted"));
        assert_eq!(logs.len(), 1, "only root .txt entries are logs");
        assert_eq!(logs["0_build.txt"].len(), 3 * MIB);
        assert_eq!(
            held.size(),
            3 * MIB,
            "the log is charged; the archive is not"
        );
    }

    #[test]
    fn a_log_that_expands_past_deflate_s_threshold_is_refused_as_a_bomb() {
        // One byte repeated: deflate shrinks it about 1,000 times, past real logs' reach.
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        zip.start_file(
            "3_build and test.txt",
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated),
        )
        .expect("start log");
        let block = vec![b'A'; MIB];
        for _ in 0..96 {
            zip.write_all(&block).expect("write log");
        }
        let archive: bytes::Bytes = zip.finish().expect("finish archive").into_inner().into();
        let held = reservation(None);

        let Err(ExtractLogsError::Bomb { job, source }) = extract_root_logs(archive, &held) else {
            panic!("a log past deflate's threshold is refused as a compression bomb");
        };
        assert_eq!(job, "build and test");
        assert!(
            source
                .to_string()
                .starts_with("the deflate-compressed log expanded more than 400:1 ("),
            "{source}"
        );
        assert_eq!(super::job_name("12_lint.txt"), "lint");
        assert_eq!(super::job_name("notes.txt"), "notes");
    }

    #[test]
    fn an_archive_that_expands_past_the_pool_is_refused() {
        // A couple of megabytes that decompress to 256 MiB, against a 64 MiB pool.
        let archive = archive(256 * MIB);
        assert!(
            archive.len() < 4 * MIB,
            "{} bytes on the wire",
            archive.len()
        );
        let held = reservation(Some(64 * MIB));
        held.try_grow(archive.len()).expect("the archive fits");

        let Err(ExtractLogsError::Memory { source }) = extract_root_logs(archive, &held) else {
            panic!("an archive that expands past the pool is refused");
        };
        assert!(
            source
                .to_string()
                .starts_with("holding the decoded data would pass the query memory limit"),
            "{source}"
        );
        assert!(
            held.size() < 64 * MIB,
            "the refused log returned its charge; {} bytes held",
            held.size()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Error, boxed_github_status_error, format_github_status_error, git_ref_endpoint,
        github_response_message, github_response_message_from_text, ref_from_filter,
        requested_ref_from_filters,
    };
    use datafusion::prelude::{col, lit};
    use datafusion::scalar::ScalarValue;
    use reqwest::StatusCode;
    use serde_json::json;

    #[test]
    fn content_reservation_lives_as_long_as_an_arrow_slice() {
        use super::retain_content_reservation;
        use arrow::array::StringArray;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
        use std::sync::Arc;

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16));
        let reservation = MemoryConsumer::new("GitHub file content").register(&pool);
        reservation.try_grow(6).expect("the contents fit");
        let original =
            retain_content_reservation(StringArray::from(vec!["abc", "def"]), reservation)
                .expect("attach the reservation to the Arrow buffer");
        let slice = original.slice(1, 1);

        drop(original);
        assert_eq!(slice.value(0), "def");
        assert_eq!(pool.reserved(), 6);

        drop(slice);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn test_ref_from_filter_supports_simple_equality() {
        let expr = col("ref").eq(lit("trunk"));

        assert_eq!(ref_from_filter(&expr).as_deref(), Some("trunk"));
    }

    #[test]
    fn test_ref_from_filter_supports_utf8view_literal() {
        use datafusion::logical_expr::Expr;
        let expr = col("ref").eq(Expr::Literal(
            ScalarValue::Utf8View(Some("trunk".to_string())),
            None,
        ));

        assert_eq!(ref_from_filter(&expr).as_deref(), Some("trunk"));
    }

    #[test]
    fn test_ref_from_filter_supports_large_utf8_literal() {
        use datafusion::logical_expr::Expr;
        let expr = col("ref").eq(Expr::Literal(
            ScalarValue::LargeUtf8(Some("trunk".to_string())),
            None,
        ));

        assert_eq!(ref_from_filter(&expr).as_deref(), Some("trunk"));
    }

    #[test]
    fn test_ref_from_filter_rejects_empty_string() {
        let expr = col("ref").eq(lit(""));

        assert_eq!(ref_from_filter(&expr), None);
    }

    #[test]
    fn test_requested_ref_from_filters_uses_first_supported_ref_filter() {
        let filters = vec![
            col("ref").eq(lit("release/v1")),
            col("path").eq(lit("README.md")),
        ];

        assert_eq!(
            requested_ref_from_filters(&filters)
                .expect("simple ref filter should be supported")
                .as_deref(),
            Some("release/v1")
        );
    }

    #[test]
    fn test_requested_ref_from_filters_supports_conjunctive_filter() {
        let filters = vec![
            col("ref")
                .eq(lit("trunk"))
                .and(col("path").eq(lit("README.md"))),
        ];

        assert_eq!(
            requested_ref_from_filters(&filters)
                .expect("conjunctive ref filter should be supported")
                .as_deref(),
            Some("trunk")
        );
    }

    /// The refusal for any `ref` predicate a single-ref listing cannot answer
    /// exactly; serving one ref's files for it would return wrong rows.
    const UNSUPPORTED_REF_FILTER_MESSAGE: &str = "GitHub files only support a single non-empty ref = '<value>' predicate. Queries using ref with OR, IN, inequality, or multiple values are not supported because they can return incorrect results.";

    fn assert_unsupported_ref_filter(filters: &[datafusion::logical_expr::Expr]) {
        let err = requested_ref_from_filters(filters)
            .expect_err("an unsupported ref predicate must be rejected");
        assert!(
            matches!(
                &err,
                datafusion::error::DataFusionError::Execution(message)
                    if message == UNSUPPORTED_REF_FILTER_MESSAGE
            ),
            "expected the unsupported ref filter error for {filters:?}, got: {err:?}"
        );
    }

    #[test]
    fn test_requested_ref_from_filters_rejects_multiple_ref_values() {
        assert_unsupported_ref_filter(&[col("ref").eq(lit("trunk")), col("ref").eq(lit("main"))]);
        // The same pair inside one conjunction is rejected the same way.
        assert_unsupported_ref_filter(&[col("ref")
            .eq(lit("trunk"))
            .and(col("ref").eq(lit("main")))]);
    }

    #[test]
    fn test_requested_ref_from_filters_rejects_unsupported_ref_or_predicate() {
        assert_unsupported_ref_filter(&[col("ref")
            .eq(lit("trunk"))
            .or(col("ref").eq(lit("main")))]);
        // An OR that mixes ref with another column cannot be answered from one
        // ref's listing either.
        assert_unsupported_ref_filter(&[col("ref")
            .eq(lit("trunk"))
            .or(col("path").eq(lit("README.md")))]);
    }

    #[test]
    fn test_github_response_message_prefers_message_and_docs_url() {
        let response = json!({
            "message": "Resource not accessible by integration",
            "documentation_url": "https://docs.github.com/rest"
        });

        assert_eq!(
            github_response_message(&response).as_deref(),
            Some("Resource not accessible by integration See https://docs.github.com/rest")
        );
    }

    #[test]
    fn test_format_github_status_error_includes_detail_and_no_newlines() {
        let message = format_github_status_error(
            "retrieve workflows",
            "spiceai",
            "spiceai",
            StatusCode::FORBIDDEN,
            Some("Resource not accessible by integration"),
        );

        assert!(message.contains("spiceai/spiceai"));
        assert!(message.contains("required permissions"));
        assert!(message.contains("Resource not accessible by integration"));
        assert!(!message.contains('\n'));
    }

    #[test]
    fn test_github_response_message_from_text_sanitizes_newlines() {
        assert_eq!(
            github_response_message_from_text("first line\nsecond line\r\nthird line").as_deref(),
            Some("first line second line third line")
        );
    }

    #[test]
    fn test_boxed_github_status_error_preserves_github_error_type() {
        let err = boxed_github_status_error(
            "retrieve workflows",
            "spiceai",
            "spiceai",
            StatusCode::SERVICE_UNAVAILABLE,
            Some("GitHub is down"),
        );

        assert!(matches!(
            err.downcast_ref::<Error>(),
            Some(Error::GithubApiError { .. })
        ));
    }

    #[test]
    fn test_git_ref_endpoint_percent_encodes_each_path_segment() {
        let endpoint =
            git_ref_endpoint("spiceai", "spiceai", "heads/feature#1").expect("valid endpoint");

        assert_eq!(
            endpoint.as_str(),
            "https://api.github.com/repos/spiceai/spiceai/git/ref/heads/feature%231"
        );
    }
}
