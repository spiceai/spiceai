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

mod completeness;
pub use completeness::{HttpFetchCompletion, RequestPages};

use super::json_nest::{HttpJsonNesting, decompose_json_row};
use crate::rate_limit::RateLimiter;
use arrow::{
    array::{ArrayRef, MapBuilder, MapFieldNames, RecordBatch, StringArray, StringBuilder},
    compute::cast,
    datatypes::{DataType, Field, Schema, SchemaRef},
    error::ArrowError,
};
use arrow_array::UInt16Array;
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{Constraints, TableReference, project_schema, runtime::IoWaitExt},
    datasource::{TableProvider, TableType},
    error::{DataFusionError, Result as DataFusionResult},
    execution::{
        SendableRecordBatchStream, TaskContext,
        memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    },
    logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown, expr::InList},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet},
        stream::RecordBatchStreamAdapter,
    },
    scalar::ScalarValue,
};
use globset::{Glob, GlobSet, GlobSetBuilder};
use http::Uri;
use reqwest::{
    Client,
    header::{CACHE_CONTROL, HeaderMap, HeaderName, HeaderValue},
};
use runtime_rate_control::{Permit, RateController, RequestOutcome};
use runtime_request_context::{TRACEPARENT_HEADER, resolve_request_context};
use snafu::prelude::*;
use std::collections::{HashSet, VecDeque};
use std::{
    borrow::ToOwned,
    fmt,
    hash::{BuildHasher, Hash, RandomState},
    sync::{Arc, LazyLock},
    time::Instant,
    time::{Duration, SystemTime},
};
use url::Url;
use util::{
    RetryError, format_datafusion_error, retry,
    retry_strategy::{BackoffMethod, RetryBackoff, RetryBackoffBuilder},
};

#[derive(Debug, Snafu)]
pub enum Error {
    /// Build with [`Error::http_request`].
    #[snafu(display("HTTP request to {endpoint} failed: {source}{refusal}"))]
    HttpRequest {
        endpoint: String,
        source: reqwest::Error,
        /// `": {reason}"` when a destination guard refused the request, which `source`'s
        /// `Display` does not show; empty otherwise.
        refusal: String,
    },

    #[snafu(display(
        "Failed to fetch {endpoint} for {dataset}: {source}. Point the dataset at the URL the \
         server redirects to. See: https://spiceai.org/docs/components/data-connectors/https"
    ))]
    RedirectRefused {
        endpoint: String,
        dataset: String,
        source: http_egress::RedirectRefused,
    },

    #[snafu(display("HTTP client error ({status}): {message}"))]
    HttpClientError { status: u16, message: String },

    #[snafu(display("HTTP request was rate limited: {message}"))]
    RateLimited { message: String },

    #[snafu(display("Invalid URL: {source}"))]
    InvalidUrl { source: url::ParseError },

    #[snafu(display("Failed to process HTTP response data: {source}"))]
    Arrow { source: ArrowError },

    #[snafu(display("Failed to execute HTTP query: {}", format_datafusion_error(source)))]
    DataFusion { source: DataFusionError },

    #[snafu(display("Filter rejected: {message}"))]
    FilterRejected { message: String },

    /// A query whose request filters, or a subquery's values, combine into more
    /// requests than `max_request_partitions` allows. Typed, so callers classify it
    /// as a refused request by type (see `crate::refusal`), not by its message.
    #[snafu(display("{message}"))]
    TooManyRequests { message: String },

    #[snafu(display("HTTP provider configuration error: {message}"))]
    Configuration { message: String },

    #[snafu(display("HTTP pagination error: {message}"))]
    Pagination { message: String },

    #[snafu(display("Failed to decompose HTTP response row into declared columns: {source}"))]
    JsonNesting { source: super::json_nest::Error },

    #[snafu(display(
        "Failed to fetch {endpoint} for {dataset}: the origin answered {status}, so the request \
        failed rather than becoming data. {} \
        See: https://spiceai.org/docs/components/data-connectors/https",
        error_response_remedy(*status)
    ))]
    ErrorResponse {
        status: u16,
        endpoint: String,
        dataset: String,
    },

    #[snafu(display(
        "Failed to read the response from {endpoint} for {dataset}: {source} \
        See: https://spiceai.org/docs/components/data-connectors/https"
    ))]
    CompressionRatio {
        endpoint: String,
        dataset: String,
        source: http_body_limit::Error,
    },

    #[snafu(display("Failed to read the response from {endpoint} for {dataset}: {source}"))]
    ResponseDecode {
        endpoint: String,
        dataset: String,
        source: http_body_limit::Error,
    },

    #[snafu(display(
        "Failed to read the response from {endpoint} for {dataset}: {source}. Raise \
        `runtime.query.memory_limit`, or request less data per call with filters or \
        pagination. See: https://spiceai.org/docs/reference/memory"
    ))]
    ResponseMemory {
        endpoint: String,
        dataset: String,
        source: http_body_limit::Error,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// `n` with a comma between each group of three digits, as error messages print counts.
fn thousands(n: usize) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// How a message refers to the dataset: by name when there is one, and by a phrase that
/// still reads as a sentence when there is not.
fn dataset_subject(dataset_name: Option<&str>) -> String {
    dataset_name.map_or_else(
        || "this dataset".to_string(),
        |name| format!("dataset '{name}'"),
    )
}

/// The part of a *configured* endpoint that is safe to put in an error or a log line:
/// scheme, host and port, and nothing else.
///
/// **Pass the dataset's `base_url`, never a built request URL.** Everything a query
/// contributes to a request is out of bounds: `request_query_filters` puts a query's own
/// values in the query string, and `build_request_url` appends a `request_path` the query
/// chose — which `allowed_request_paths` admits by glob, so a wildcard allowlist lets a
/// filter name any path under the endpoint.
///
/// **The path is dropped even though the operator wrote it**, because a path is a place
/// credentials are routinely kept rather than a merely descriptive part of a URL: a
/// webhook endpoint carries its whole secret there, and so do the "unguessable URL"
/// designs several APIs use in place of a header. The reader of these messages is whoever
/// ran the query, who need not be the operator who can see the spicepod, so the path is
/// theirs to keep. Nothing is lost that the reader needs: every message built from this
/// also names the dataset, which identifies the endpoint uniquely and is what an operator
/// looks up to fix it.
fn endpoint_label(url: &Url) -> String {
    // `Origin::ascii_serialization` renders scheme, host and a non-default port and can
    // carry nothing else — no path, query, fragment or userinfo — so the redaction is a
    // property of the type rather than of remembering to clear each field.
    url.origin().ascii_serialization()
}

/// The key every request digest in this module is computed with. It is drawn at random
/// once per process: equal values get equal digests within one process's log, which is
/// what a reader following a request through it needs, while a digest cannot be checked
/// against a guessed value — `/users/42`, a short token — anywhere else.
static REQUEST_DIGEST_KEY: LazyLock<RandomState> = LazyLock::new(RandomState::new);

/// A digest of a request, or of a part of one, that a log line or an error can carry in
/// place of the request itself. See [`request_value_label`] for why the value cannot go
/// there.
fn request_digest(value: &impl Hash) -> u64 {
    REQUEST_DIGEST_KEY.hash_one(value)
}

/// How a log line refers to a value a query contributes to a request: the
/// `request_path`, `request_query`, `request_body` or `request_headers` it filtered on.
///
/// **The value itself is never written.** The query chose it, so it can be a token, a
/// signed parameter, an identifier or a whole payload, and the reader of a diagnostic
/// log is not the caller who chose it — the boundary [`endpoint_label`] draws for the
/// configured endpoint. Nor is escaping enough: a body may hold line breaks or terminal
/// control sequences that, written as they are, start a line a plain-text log reader
/// takes for one the runtime wrote. What a reader needs to follow a request through the
/// log is its size and which values repeat, so the label carries the length and a
/// [`request_digest`] and nothing a query can shape.
fn request_value_label(value: &str) -> String {
    format!(
        "<redacted {} bytes, digest {:016x}>",
        value.len(),
        request_digest(&value)
    )
}

/// [`request_value_label`] for a request part a partition may leave unset.
fn optional_request_value_label(value: Option<&str>) -> String {
    value.map_or_else(|| "<none>".to_string(), request_value_label)
}

/// The half of an [`Error::ErrorResponse`] message that tells the operator what to do.
///
/// It differs by status class because only client errors are selectable — see
/// [`ErrorResponseAction`] for why. Offering `warn` for any other status would name a
/// remedy that does not work.
fn error_response_remedy(status: u16) -> &'static str {
    if HttpTableProvider::is_retryable_status(status) {
        "The origin did not recover after the configured retries, and a server error is never \
         recorded as a row, so the dataset keeps its previous contents. Fix the origin, or raise \
         `max_retries` if it recovers on its own."
    } else if (300..400).contains(&status) {
        "Only a client error can be recorded as a row, so the dataset keeps its previous \
         contents. A `304` answers a conditional header such as `If-None-Match` sent through \
         `http_headers` or a `request_headers` filter, and any other `3xx` is a redirect that \
         was not followed: change the request."
    } else if !HttpTableProvider::is_recordable_status(status) {
        "Only a client error can be recorded as a row, so the dataset keeps its previous \
         contents. Fix the origin or the request."
    } else {
        "`on_error_response` treats it as a failed request. Fix the origin, or set \
         `on_error_response: warn` on this dataset to record the body as a row and log that a \
         full refresh would replace the dataset's previous contents. `store` records it without \
         the log line and is not recommended."
    }
}

/// What the connector does with a response the origin did not mark as successful.
///
/// A non-2xx body is otherwise recorded as an ordinary row, and on a dataset with
/// `refresh_mode: full` that row *replaces* the previously good contents — a transient
/// origin failure substitutes error pages for data without the query result marking it
/// (spiceai/spiceai#13515).
///
/// [`Warn`] and [`Store`] reach only client errors, a 4xx other than 429: the class
/// whose body answers for the resource. Any other status outside 2xx fails the request
/// whatever the action says. A `3xx` carries no content to record — a `304` answering
/// a conditional request would replace the dataset with one empty row on a full
/// refresh. A 5xx or 429 that outlives the retry ladder is a statement about the
/// origin's health rather than about the resource (RFC 9110 S15.6) — the same line
/// `cache::batches_cacheable` draws when it keeps a row carrying such a status out of
/// the results cache. Because the status is refused
/// before it becomes a row, a caller that keeps its previous result when the origin
/// fails tells it apart from other failures with [`is_transient_origin_failure`].
/// Without that scoping, the setting a dataset picks to keep a meaningful 404 working
/// would also let an outage overwrite its contents (spiceai/spiceai#13578).
///
/// [`Warn`]: ErrorResponseAction::Warn
/// [`Store`]: ErrorResponseAction::Store
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ErrorResponseAction {
    /// Fail the request, so a refresh fails and the accelerated table keeps what it had.
    #[default]
    Error,
    /// Record a client error's response (a 4xx other than 429) as a row, and warn that
    /// it happened. Any other status still fails — see the type's documentation.
    Warn,
    /// Record a client error's response (a 4xx other than 429) as a row, silently. Any
    /// other status still fails — see the type's documentation.
    Store,
}

impl ErrorResponseAction {
    /// The value that selects this variant in a dataset's `params`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorResponseAction::Error => "error",
            ErrorResponseAction::Warn => "warn",
            ErrorResponseAction::Store => "store",
        }
    }

    /// Every action, in the order they are listed to the user. Holds the variants
    /// rather than their spellings so the list and [`Self::as_str`] cannot disagree.
    pub const VARIANTS: [Self; 3] = [Self::Error, Self::Warn, Self::Store];

    /// The accepted values, joined for a message that has to list them.
    #[must_use]
    pub fn accepted_values() -> String {
        Self::VARIANTS
            .iter()
            .map(|action| action.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl std::fmt::Display for ErrorResponseAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ErrorResponseAction {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "error" => Ok(ErrorResponseAction::Error),
            "warn" => Ok(ErrorResponseAction::Warn),
            "store" => Ok(ErrorResponseAction::Store),
            _ => Err(()),
        }
    }
}

impl Error {
    /// A transport failure on a request to `endpoint`. `reqwest::Error`'s `Display` appends
    /// the full request URL, so it is stripped and only [`endpoint_label`] is named.
    fn http_request(endpoint: &Url, source: reqwest::Error) -> Self {
        let refusal = std::iter::successors(
            Some(&source as &(dyn std::error::Error + 'static)),
            |error| error.source(),
        )
        .find_map(|error| error.downcast_ref::<object_store_spawn::DestinationRefused>())
        .map(|refused| format!(": {refused}"))
        .unwrap_or_default();
        Error::HttpRequest {
            endpoint: endpoint_label(endpoint),
            source: source.without_url(),
            refusal,
        }
    }
}

/// Whether `error`, or any error it was built from, is this connector refusing a status it
/// retries (5xx/429) once its retries ran out: an origin that is down, rather than an
/// answer about the resource.
///
/// The connector refuses such a status before it becomes a row (see
/// [`ErrorResponseAction`]), so a caller that keeps its previous result when the origin
/// fails sees it as an error rather than as a row carrying the status. This is how such a
/// caller tells the two kinds of failure apart; the error may arrive wrapped in any number
/// of `DataFusionError` layers.
#[must_use]
pub fn is_transient_origin_failure(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(err) = current {
        if let Some(Error::ErrorResponse { status, .. }) = err.downcast_ref::<Error>()
            && HttpTableProvider::is_retryable_status(*status)
        {
            return true;
        }
        current = err.source();
    }
    false
}

impl From<Error> for DataFusionError {
    fn from(err: Error) -> Self {
        match err {
            // Client errors (4xx) are query/plan errors - user's fault
            Error::HttpClientError { status, message } => {
                DataFusionError::Plan(format!("HTTP client error ({status}): {message}"))
            }
            // The origin answered, and said the answer was not a success. Which
            // DataFusionError this becomes decides whether a *refresh* retries it:
            // `check_and_mark_retriable_error` wraps everything except `Plan`/`SQL`/
            // `SchemaError` as retriable, so an `External` 404 would have one refresh
            // invocation re-asking an origin that will keep saying no. The statuses worth
            // re-asking are the ones the request ladder already retries, so both read the
            // same predicate rather than two taxonomies that can drift apart.
            //
            // The retryable case keeps the typed error rather than its text, so a caller
            // can still tell an origin that is down from any other failure once the error
            // has been wrapped on its way out of the plan — see
            // [`is_transient_origin_failure`].
            Error::ErrorResponse { status, .. } => {
                if HttpTableProvider::is_retryable_status(status) {
                    DataFusionError::External(Box::new(err))
                } else {
                    DataFusionError::Plan(err.to_string())
                }
            }
            Error::RateLimited { message } => DataFusionError::External(Box::new(
                std::io::Error::other(format!("HTTP request was rate limited: {message}")),
            )),
            // All other errors are internal/external errors
            Error::InvalidUrl { source } => DataFusionError::External(Box::new(source)),
            Error::Arrow { source } => DataFusionError::ArrowError(Box::new(source), None),
            Error::DataFusion { source } => source,
            // Kept typed. `TooManyRequests` and `CompressionRatio` are refusals callers
            // classify by type (see `crate::refusal`): `/v1/sql` answers them as JSON, and a
            // refresh does not ask again for a query or a response that would be refused
            // again.
            err @ (Error::HttpRequest { .. }
            | Error::JsonNesting { .. }
            | Error::TooManyRequests { .. }
            | Error::CompressionRatio { .. }) => DataFusionError::External(Box::new(err)),
            Error::FilterRejected { message } | Error::Configuration { message } => {
                DataFusionError::Plan(message)
            }
            // `Plan`, so a refresh does not re-ask: the origin will redirect the same way.
            err @ Error::RedirectRefused { .. } => DataFusionError::Plan(err.to_string()),
            // The pool's own error kind, so the query fails as any other that ran out of
            // query memory does.
            err @ Error::ResponseMemory { .. } => {
                DataFusionError::ResourcesExhausted(err.to_string())
            }
            err @ Error::ResponseDecode { .. } => {
                DataFusionError::External(Box::new(std::io::Error::other(err.to_string())))
            }
            Error::Pagination { message } => {
                DataFusionError::External(Box::new(std::io::Error::other(message)))
            }
        }
    }
}

pub const DEFAULT_MAX_QUERY_LENGTH: usize = 1024;
pub const DEFAULT_MAX_BODY_BYTES: usize = 16 * 1024; // 16 KiB
pub const DEFAULT_MAX_HEADERS_LENGTH: usize = 16 * 1024; // 16 KiB
pub const DEFAULT_PAGINATION_MAX_PAGES: usize = 100;
/// The most distinct requests one scan of an HTTP dataset may send by default, one for
/// each combination of its request filter values (`max_request_partitions`).
pub const DEFAULT_MAX_REQUEST_PARTITIONS: usize = 1000;
const MAX_REQUEST_PATH_LENGTH: usize = 1024;
const PAGINATION_REPEAT_DETECTION_WINDOW: usize = 1024;
pub type PartitionSpec = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

/// Configuration for paginated HTTP API requests.
///
/// Supports three modes:
/// - **URL mode**: The response body (via `next_pointer`) or HTTP `Link` header contains
///   the full URL for the next page.
/// - **Token mode**: The response contains a cursor/token (via `next_pointer`) that is
///   passed as a query parameter (specified by `token_param`) in the next request.
/// - **Query-parameter mode**: The client drives pagination by expanding a template
///   (`query_params`) with `{offset}`, `{limit}`, and `{page}` variables, stopping
///   when a page returns fewer rows than `page_size`.
#[derive(Clone, Debug)]
pub struct PaginationConfig {
    /// JSON pointer (RFC 6901) to the next page URL or cursor in the response body.
    /// Example: `/next`, `/pagination/cursor`, `/links/next`
    pub next_pointer: Option<String>,

    /// Use the HTTP `Link` header with `rel="next"` for pagination. Default: `true`.
    /// Set to `false` to disable Link header auto-detection.
    pub use_link_header: bool,

    /// When set, the value from `next_pointer` is treated as a cursor/token
    /// and passed as this query parameter name in subsequent requests.
    /// When not set, the value is treated as a full URL.
    pub token_param: Option<String>,

    /// JSON pointer (RFC 6901) to the data array in each page's response.
    /// Example: `/data`, `/results`, `/items`
    /// When set, only the array at this path is returned as data rows.
    pub data_pointer: Option<String>,

    /// Maximum number of pages to fetch. Default: 100. `None` disables the limit.
    pub max_pages: Option<usize>,

    /// When `true`, if the data at `data_pointer` (or the top-level response) is a JSON
    /// object/map, extract its values as rows instead of treating it as a single row.
    pub data_map_to_array: bool,

    /// Query parameter template for client-driven pagination.
    /// Supports `{offset}`, `{limit}`, and `{page}` variables.
    /// Example: `"offset={offset}&limit={limit}"`
    /// Requires `page_size` to be set.
    pub query_params: Option<String>,

    /// Number of items per page for query-parameter pagination.
    /// Used to expand `{limit}` in `query_params` and to detect the last page
    /// (fewer results than `page_size` means done).
    pub page_size: Option<usize>,
}

impl Default for PaginationConfig {
    fn default() -> Self {
        Self {
            next_pointer: None,
            use_link_header: true,
            token_param: None,
            data_pointer: None,
            max_pages: Some(DEFAULT_PAGINATION_MAX_PAGES),
            data_map_to_array: false,
            query_params: None,
            page_size: None,
        }
    }
}

/// The cache directives an origin sent, kept apart from the retention decision
/// so "the origin said nothing" is distinguishable from "the origin said zero" —
/// only the former may fall back to a locally configured TTL.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct CacheDirectives {
    /// Whether a `Cache-Control` header was present at all.
    present: bool,
    max_age: Option<Duration>,
    /// Whether anything the origin sent forbids retention. Set by `no-store`,
    /// `no-cache` and `private`, and also where the origin's intent cannot be
    /// read at all — an unreadable field, an unparseable or conflicting
    /// `max-age` — because this path resolves ambiguity against caching. Named
    /// for what it decides rather than for the one directive that most often
    /// sets it.
    forbid_retention: bool,
    /// `s-maxage`, which overrides `max-age` for a shared cache and is what this
    /// one is: entries are keyed by request shape and served to whichever query
    /// asks next, not held per end user.
    shared_max_age: Option<Duration>,
}

#[derive(Clone)]
struct CachedResponse {
    content: Arc<String>,
    /// How long this response may be retained, resolved at admission from the
    /// origin's directives. The cache expires the entry against this; nothing
    /// here re-checks it.
    max_age: Duration,
    detected_format: Option<String>,
    response_date: Option<SystemTime>,
    response_status: u16,
    response_headers: Arc<Vec<(String, String)>>,
}

impl CachedResponse {
    /// Bytes this entry keeps alive, for the cache's byte budget.
    ///
    /// The body dominates; the rest is counted so a response with many headers
    /// and a tiny body is not billed as free.
    fn retained_bytes(&self) -> usize {
        // Capacities rather than lengths, and the containers as well as their
        // contents: a `Vec` of many short headers is dominated by the tuples
        // themselves, not by the text, so charging only the text can understate
        // a header-heavy response by more than half. What stays outside is the
        // cache backend's own per-entry node, which belongs to the backend.
        std::mem::size_of::<Self>()
            + self.content.capacity()
            + self.detected_format.as_ref().map_or(0, String::capacity)
            + self.response_headers.capacity() * std::mem::size_of::<(String, String)>()
            + self
                .response_headers
                .iter()
                .map(|(name, value)| name.capacity() + value.capacity())
                .sum::<usize>()
    }

    /// Rebuilds the fetch result a caller sees, as it was served from here.
    ///
    /// The reported window is the entry's own retention rather than anything
    /// re-derived: it is already the effective value the entry was admitted
    /// under.
    fn into_fetch_result(self, reservation: MemoryReservation) -> HttpFetchResult {
        HttpFetchResult {
            content: (*self.content).clone(),
            _reservation: reservation,
            directives: CacheDirectives {
                present: true,
                max_age: Some(self.max_age),
                forbid_retention: false,
                // The window carried here is already the effective one this
                // entry was admitted under, so there is no shared/private split
                // left to express.
                shared_max_age: None,
            },
            // Zero rather than the origin's age: the window carried here is
            // already what was left when the entry was admitted.
            response_age: None,
            age_measured_at: Instant::now(),
            detected_format: self.detected_format.unwrap_or_default(),
            response_date: self.response_date,
            response_status: self.response_status,
            response_headers: (*self.response_headers).clone(),
        }
    }
}

/// Default byte budget for [`ResponseCache`] when the dataset does not set one.
///
/// Deliberately modest: this cache exists to serve repeats of the *same* request
/// inside its `max-age`, so its useful working set is small, while the cost of
/// getting it wrong is memory that no other limit bounds.
///
/// Fixed rather than derived from the machine's memory, and the distinction
/// matters: this budget is held **per dataset**, so what actually multiplies it
/// is the number of HTTP datasets, which no per-provider derivation can see.
/// Scaling it with total memory would look like memory accounting while still
/// missing the term that matters, and would make the same pod behave
/// differently on a larger host. A predictable default that a dataset can raise
/// where it earns it is the honest version; bounding the *total* needs one
/// budget shared across datasets, which is a larger change than a default.
pub const DEFAULT_HTTP_CACHE_MAX_SIZE_BYTES: usize = 64 * 1024 * 1024;

/// The connector's response cache: bounded in bytes and expiring per entry.
///
/// Concurrent misses for the same key are *not* collapsed into one origin
/// request. Fetching through the cache is what would give that, and it cannot
/// express this cache's admission rule — whether a response may be kept is only
/// knowable from the response, while a fetch-through cache stores whatever the
/// fetch returns.
///
/// Bounding is the point. The keys are request-shaped — path, query, body and
/// headers — so on a request-keyed workload the number of distinct keys is
/// unbounded by construction, and one entry holds an entire response body. An
/// unbounded map of those grows with traffic for the life of the process, and it
/// is invisible to `runtime.caching` limits because it is not one of those
/// caches.
///
/// `moka` supplies both properties directly: a weigher for the byte budget, and
/// per-entry expiry driven by each response's own retention window.
///
/// # Sharing boundary
///
/// This cache is shared across *queries* but not across *principals*, and the
/// distinction is what keeps it clear of RFC 9111 §3.2 — the rule that a shared
/// cache must not reuse a response to an authenticated request unless the origin
/// permitted it with `public`, `s-maxage` or `must-revalidate`.
///
/// That rule exists to stop one user's authenticated response being served to
/// another. Here there is only ever one: credentials belong to the provider,
/// set once through [`HttpTableProvider::with_auth`], and a query cannot
/// introduce different ones — a `request_headers` filter naming the
/// authenticator's header is refused at planning time rather than merged into
/// the request (see `request_headers_filter_rejects_configured_auth_header_name`).
/// The cache's sharing boundary and the credential's scope are therefore the
/// same object, so every entry can only be served to a request carrying the
/// credentials that produced it.
///
/// A rotated `OAuth2Auth` token does not break this: it is the same principal
/// re-authenticating. For a token's *value* to select a different
/// representation the origin would have to say so with `Vary`, which is
/// honoured separately and refuses retention when it names the auth header.
///
/// **This is a premise, not a property of the cache.** It holds only while
/// credentials stay provider-scoped and query-time headers cannot reach the
/// auth header. If either changes — per-request credentials, or that guard
/// relaxed — admission has to start consulting `public` / `s-maxage` /
/// `must-revalidate` before retaining an authenticated response.
type ResponseCache = moka::future::Cache<CacheKey, CachedResponse>;

/// Per-entry expiry taken from the retention resolved at admission.
///
/// Each response carries its own window — the origin's `max-age`, or a
/// configured fallback where the origin said nothing — so a single cache-wide
/// TTL cannot express it. Every admitted entry has a non-zero window, because
/// a response that may not be retained is never admitted in the first place.
struct RetainForItsOwnWindow;

impl moka::Expiry<CacheKey, CachedResponse> for RetainForItsOwnWindow {
    fn expire_after_create(
        &self,
        _key: &CacheKey,
        value: &CachedResponse,
        _created_at: std::time::Instant,
    ) -> Option<Duration> {
        Some(value.max_age)
    }

    /// Replacing an entry replaces its window too.
    ///
    /// Without this the default keeps the *existing* expiry, so a key
    /// re-admitted with a shorter window keeps the longer one it had — two
    /// concurrent misses that both fetch and both insert would leave a
    /// `max-age=1` response served for the ten minutes its predecessor was
    /// granted.
    fn expire_after_update(
        &self,
        _key: &CacheKey,
        value: &CachedResponse,
        _updated_at: std::time::Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        Some(value.max_age)
    }
}

/// What an entry costs the budget, or `None` when that cannot be represented.
///
/// `moka` weighs in `u32`, so an entry of 4 GiB or more cannot be charged what
/// it holds. Such an entry is not admitted: on a cache configured larger than
/// that, charging two 6 GiB responses 4 GiB each would let 12 GiB sit inside an
/// 8 GiB budget.
fn entry_weight(key: &CacheKey, value: &CachedResponse) -> Option<u32> {
    u32::try_from(key.retained_bytes().saturating_add(value.retained_bytes())).ok()
}

/// Builds a response cache with `max_bytes` of headroom.
///
/// The weigher counts the key as well as the response: the key owns copies of
/// the request's path, query, body and headers, which is not negligible beside a
/// small response on a request-keyed workload.
fn build_response_cache(max_bytes: usize) -> ResponseCache {
    moka::future::Cache::builder()
        .max_capacity(max_bytes as u64)
        .weigher(|key: &CacheKey, value: &CachedResponse| {
            // Saturating is a backstop, not the bound: an entry that does not fit
            // a `u32` is refused at admission by `entry_weight`, because charging
            // it less than it costs is how a budget silently stops holding.
            entry_weight(key, value).unwrap_or(u32::MAX)
        })
        .expire_after(RetainForItsOwnWindow)
        .build()
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
enum RequestFilterKind {
    Path,
    Query,
    Body,
    Headers,
}

#[derive(Default)]
struct PartitionAccumulator {
    paths: HashSet<String>,
    queries: Vec<Option<String>>,
    bodies: Vec<Option<String>>,
    headers: Vec<Option<String>>,
    seen_filters: HashSet<RequestFilterKind>,
}

struct PartitionValues {
    paths: Vec<String>,
    queries: Vec<Option<String>>,
    bodies: Vec<Option<String>>,
    headers: Vec<Option<String>>,
}

impl PartitionAccumulator {
    fn new() -> Self {
        Self::default()
    }

    fn has_filter(&self, kind: RequestFilterKind) -> bool {
        self.seen_filters.contains(&kind)
    }

    fn record_path(&mut self, value: String) {
        self.paths.insert(value);
        self.seen_filters.insert(RequestFilterKind::Path);
    }

    fn record_query(&mut self, value: String) {
        let entry = Some(value);
        if !self.queries.contains(&entry) {
            self.queries.push(entry);
        }
        self.seen_filters.insert(RequestFilterKind::Query);
    }

    fn record_body(&mut self, value: String) {
        let entry = Some(value);
        if !self.bodies.contains(&entry) {
            self.bodies.push(entry);
        }
        self.seen_filters.insert(RequestFilterKind::Body);
    }

    fn record_headers(&mut self, value: String) {
        let entry = Some(value);
        if !self.headers.contains(&entry) {
            self.headers.push(entry);
        }
        self.seen_filters.insert(RequestFilterKind::Headers);
    }

    fn finalize(mut self) -> PartitionValues {
        let has_path_filter = self.has_filter(RequestFilterKind::Path);
        let has_query_filter = self.has_filter(RequestFilterKind::Query);
        let has_body_filter = self.has_filter(RequestFilterKind::Body);
        let has_header_filter = self.has_filter(RequestFilterKind::Headers);

        let mut paths: Vec<String> = if has_path_filter {
            self.paths.into_iter().collect()
        } else {
            vec![String::new()]
        };
        // Sort paths for deterministic ordering
        paths.sort();

        if !has_query_filter {
            self.queries.push(None);
        }
        if !has_body_filter {
            self.bodies.push(None);
        }
        if !has_header_filter {
            self.headers.push(None);
        }
        PartitionValues {
            paths,
            queries: self.queries,
            bodies: self.bodies,
            headers: self.headers,
        }
    }
}

#[derive(Clone)]
struct RequestFilterOptions {
    enabled_filters: HashSet<RequestFilterKind>,
    max_query_length: usize,
    max_body_bytes: usize,
    max_headers_length: usize,
    allowed_headers: HashSet<HeaderName>,
}

impl Default for RequestFilterOptions {
    fn default() -> Self {
        Self {
            enabled_filters: HashSet::new(),
            max_query_length: DEFAULT_MAX_QUERY_LENGTH,
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            max_headers_length: DEFAULT_MAX_HEADERS_LENGTH,
            allowed_headers: HashSet::new(),
        }
    }
}

impl RequestFilterOptions {
    fn enable(&mut self, kind: RequestFilterKind) {
        self.enabled_filters.insert(kind);
    }

    fn is_enabled(&self, kind: RequestFilterKind) -> bool {
        self.enabled_filters.contains(&kind)
    }
}

/// The W3C `traceparent` of the query that a fetch serves. It is sent to the
/// origin, so that a trace links the query to the origin call. It is not part of
/// the response cache key: a response does not depend on the trace that asked for it.
#[derive(Clone, Debug)]
struct ForwardedTraceParent(HeaderValue);

impl ForwardedTraceParent {
    /// The trace context of the request that `context` executes, if it has one.
    /// On a cluster executor, the context arrives as a serialized config extension.
    fn from_task_context(context: &TaskContext) -> Option<Self> {
        let request_context = resolve_request_context(context, false)?;
        let trace_parent = request_context.trace_parent().as_ref()?;
        // Hex digits and dashes only, so the conversion does not fail.
        HeaderValue::try_from(trace_parent.to_string())
            .ok()
            .map(Self)
    }
}

struct HttpFetchResult {
    content: String,
    /// The share of the query memory pool `content` is charged to. Never read: it is
    /// held so the charge lasts exactly as long as the result, and returned when the
    /// result is dropped.
    _reservation: MemoryReservation,
    /// What the origin's `Cache-Control` said. The retention decision is made by
    /// the caller, which is where a configured fallback is in scope.
    directives: CacheDirectives,
    /// How long the response had already been alive when `age_measured_at` was
    /// taken. A response relayed by an intermediary arrives part-spent.
    response_age: Option<Duration>,
    /// When [`Self::response_age`] was taken, so a caller deciding retention
    /// later can bring it forward rather than treat a stale figure as current.
    age_measured_at: Instant,
    detected_format: String,
    response_date: Option<SystemTime>,
    response_status: u16,
    response_headers: Vec<(String, String)>,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct CacheKey {
    path: String,
    query: Option<String>,
    body: Option<String>,
    request_headers: Option<String>,
}

impl CacheKey {
    fn new(
        path: &str,
        query: Option<&str>,
        body: Option<&str>,
        request_headers: Option<&str>,
    ) -> Self {
        Self {
            path: path.to_string(),
            query: query.map(ToString::to_string),
            body: body.map(ToString::to_string),
            request_headers: request_headers.map(ToString::to_string),
        }
    }

    fn redacted_label(&self) -> String {
        format!("http-cache-key:{:016x}", request_digest(self))
    }

    /// Bytes this key keeps alive. Counted alongside the response because the
    /// key holds owned copies of the request's path, query, body and headers —
    /// on a request-keyed workload that is not negligible beside a small
    /// response.
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.path.capacity()
            + self.query.as_ref().map_or(0, String::capacity)
            + self.body.as_ref().map_or(0, String::capacity)
            + self.request_headers.as_ref().map_or(0, String::capacity)
    }
}

/// A table provider that fetches data from HTTP endpoints based on path and query filters
#[derive(Clone)]
pub struct HttpTableProvider {
    table_ref: Option<TableReference>,
    base_url: Url,
    client: Client,
    /// The egress policy every request follows its redirects under; see
    /// [`HttpTableProvider::with_egress`].
    egress: http_egress::Egress,
    /// Which redirects off the dataset's origin are refused; see
    /// [`HttpTableProvider::with_egress`].
    on_origin_change: http_egress::OnOriginChange,
    file_format: String,
    schema: SchemaRef,
    constraints: Constraints,
    cache: ResponseCache,
    /// The cache's byte budget, kept beside it so a response too large to ever
    /// fit can be turned away before it is copied.
    cache_max_bytes: usize,
    /// Occupancy counters, shared with whatever reports them per dataset.
    cache_metrics: Arc<super::metrics::HttpCacheMetrics>,
    /// Retention to apply when the origin sends no `Cache-Control` at all.
    /// `None` means such responses are not cached, which is the default.
    cache_fallback_ttl: Option<Duration>,
    acceleration_enabled: bool,
    retry_strategy: RetryBackoff,
    content_type: Option<String>,
    custom_headers: HeaderMap,
    allowed_paths: Option<(GlobSet, Vec<String>)>,
    request_filter_options: RequestFilterOptions,
    max_request_partitions: usize,
    health_probe: Option<String>,
    pagination: Option<PaginationConfig>,
    auth: Option<Arc<dyn super::auth::HttpAuthenticator>>,
    rate_limiter: Option<Arc<dyn RateLimiter>>,
    rate_controller: Option<Arc<RateController>>,
    /// When set, JSON response rows are decomposed into the declared
    /// static columns plus a catch-all JSON column. Schema is replaced
    /// with the user-declared columns (all `Utf8`).
    json_nesting: Option<HttpJsonNesting>,
    error_response_action: ErrorResponseAction,
    /// The dataset this provider serves, for messages that have to name it. Absent when
    /// the provider is built outside a dataset (tests, the optimizer's fixtures).
    dataset_name: Option<String>,
}

impl std::fmt::Debug for HttpTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTableProvider")
            .field(
                "base_url",
                &redact::redact_url_credentials(self.base_url.as_str()),
            )
            .field("file_format", &self.file_format)
            .field("acceleration_enabled", &self.acceleration_enabled)
            .field("pagination", &self.pagination)
            .field("error_response_action", &self.error_response_action)
            .finish_non_exhaustive()
    }
}

impl HttpTableProvider {
    #[must_use]
    pub fn new(
        base_url: Url,
        client: Client,
        file_format: String,
        acceleration_enabled: bool,
    ) -> Self {
        Self {
            table_ref: None,
            base_url,
            client,
            egress: http_egress::Egress::default(),
            on_origin_change: http_egress::OnOriginChange::Follow,
            file_format,
            schema: Arc::new(Self::base_table_schema()),
            // No primary key constraints - HTTP responses can contain multiple rows
            // with the same (request_path, request_query, request_body) but different content
            // (e.g., search API results). Caching mode uses filter values as cache keys instead.
            constraints: Constraints::new_unverified(vec![]),
            cache: build_response_cache(DEFAULT_HTTP_CACHE_MAX_SIZE_BYTES),
            cache_max_bytes: DEFAULT_HTTP_CACHE_MAX_SIZE_BYTES,
            cache_metrics: super::metrics::HttpCacheMetrics::new(),
            // Off by default: an origin that sends no `Cache-Control` is not
            // cached today, and turning that on silently at upgrade would start
            // retaining responses nobody asked us to retain.
            cache_fallback_ttl: None,
            acceleration_enabled,
            retry_strategy: RetryBackoffBuilder::new()
                .method(BackoffMethod::Fibonacci)
                .max_retries(Some(3))
                .build(),
            content_type: None,
            custom_headers: HeaderMap::new(),
            allowed_paths: None,
            request_filter_options: RequestFilterOptions::default(),
            max_request_partitions: DEFAULT_MAX_REQUEST_PARTITIONS,
            health_probe: None,
            pagination: None,
            auth: None,
            rate_limiter: None,
            rate_controller: None,
            json_nesting: None,
            error_response_action: ErrorResponseAction::default(),
            dataset_name: None,
        }
    }

    /// Name the dataset this provider serves, so a failure can say which one it was.
    /// Several datasets can share one endpoint with different request filters, so the
    /// endpoint alone does not identify the failure for an operator.
    #[must_use]
    pub fn with_dataset_name(mut self, dataset_name: impl Into<String>) -> Self {
        self.dataset_name = Some(dataset_name.into());
        self
    }

    /// The error a response the origin did not mark successful becomes.
    ///
    /// One constructor so every refusal — the retry ladder, the accepting attempt, and
    /// the zero-row guards in `HttpExec` — names the same endpoint and dataset.
    fn error_response(&self, status: u16) -> Error {
        Error::ErrorResponse {
            status,
            endpoint: endpoint_label(&self.base_url),
            dataset: self.dataset_subject(),
        }
    }

    /// How a message refers to the dataset: by name when there is one, and by a phrase
    /// that still reads as a sentence when there is not.
    fn dataset_subject(&self) -> String {
        dataset_subject(self.dataset_name.as_deref())
    }

    /// A reservation on `memory_pool` for one response to this dataset, named so that a
    /// query that runs out of memory says which dataset's response it was holding.
    fn response_reservation(&self, memory_pool: &Arc<dyn MemoryPool>) -> MemoryReservation {
        MemoryConsumer::new(format!("HTTP response for {}", self.dataset_subject()))
            .register(memory_pool)
    }

    /// Set what a response the origin did not mark successful becomes: a failed
    /// request, or, for a client error, a row (with or without a warning). See
    /// [`ErrorResponseAction`].
    #[must_use]
    pub fn with_error_response_action(mut self, action: ErrorResponseAction) -> Self {
        self.error_response_action = action;
        self
    }

    /// Associates this provider with its registered `DataFusion` table.
    #[must_use]
    pub fn with_table_reference(mut self, table_ref: TableReference) -> Self {
        self.table_ref = Some(table_ref);
        self
    }

    /// Returns the registered `DataFusion` table associated with this provider.
    #[must_use]
    pub fn table_reference(&self) -> Option<&TableReference> {
        self.table_ref.as_ref()
    }

    #[must_use]
    pub fn with_rate_limiter(mut self, rate_limiter: Option<Arc<dyn RateLimiter>>) -> Self {
        self.rate_limiter = rate_limiter;
        self
    }

    #[must_use]
    pub fn with_rate_controller(mut self, rate_controller: Option<Arc<RateController>>) -> Self {
        self.rate_controller = rate_controller;
        self
    }

    /// Sets the response cache's byte budget and, optionally, the retention to
    /// apply to a response whose origin sent no `Cache-Control` at all.
    ///
    /// `max_bytes` of zero disables the cache. `ttl` is a fallback, not a
    /// ceiling: it never shortens or overrides what an origin asked for, and an
    /// origin that did send `Cache-Control` is always honoured instead —
    /// including its refusals. Leaving it `None` keeps a header-less response
    /// uncached, so the cache then stores nothing unless the origin sent a
    /// positive `max-age`.
    #[must_use]
    pub fn with_cache_limits(self, max_bytes: usize, ttl: Option<Duration>) -> Self {
        // Replaced rather than mutated: the budget governs a structure that has
        // already been allocated, and anything cached before the limits were
        // known was admitted under the wrong one.
        Self {
            cache: build_response_cache(max_bytes),
            cache_max_bytes: max_bytes,
            cache_fallback_ttl: ttl,
            ..self
        }
    }

    /// Publishes the cache's occupancy into the counters a metrics provider
    /// reports from.
    ///
    /// Without this the cache is invisible: it is not one of the caches under
    /// `runtime.caching`, so nothing else reports it and memory it holds shows
    /// up only as unexplained process RSS.
    fn record_cache_gauges(&self) {
        self.cache_metrics
            .record(self.cache.weighted_size(), self.cache.entry_count());
    }

    /// Reports this provider's cache occupancy into `metrics`.
    ///
    /// The counters are owned by the caller rather than handed out from here,
    /// because the thing that publishes them is registered against the dataset
    /// before the table provider exists.
    #[must_use]
    pub fn with_cache_metrics(self, metrics: Arc<super::metrics::HttpCacheMetrics>) -> Self {
        Self {
            cache_metrics: metrics,
            ..self
        }
    }

    /// Configure JSON schema decomposition. Replaces the provider's
    /// schema with one built from the user-declared columns. Body-derived
    /// columns are typed as `Utf8` (nullable); columns declared with
    /// names matching [`Self::base_table_schema`] fields are passed
    /// through with their original type so queries can reference HTTP
    /// metadata (e.g. filter on `request_path` for direct fetches).
    /// Each scanned JSON response row is decomposed at query time via
    /// [`decompose_json_row`].
    ///
    /// # Panics
    ///
    /// Panics if `nesting.metadata_fields` contains a name that is not
    /// a column in [`Self::base_table_schema`]. Callers (notably
    /// `parse_http_json_nesting` in the HTTPS data connector) are
    /// responsible for validating this invariant.
    #[must_use]
    /// Replace the provider schema with a caller-supplied JSON-nesting
    /// schema. The schema's field order MUST equal `nesting.column_order`,
    /// and it MUST contain a field named `nesting.json_field_name`. Field
    /// types are taken from the supplied schema (typically the catch-all
    /// JSON column is `Utf8`; other static fields use whatever types the
    /// caller declared, defaulting to `Utf8` when no type was specified).
    /// HTTP metadata fields (see [`HttpJsonNesting::metadata_fields`]) MUST
    /// be present in `schema` with the types from
    /// [`Self::base_table_schema`]; the caller is responsible for
    /// resolving them.
    pub fn with_json_nesting(mut self, nesting: HttpJsonNesting, schema: SchemaRef) -> Self {
        self.schema = schema;
        self.json_nesting = Some(nesting);
        self
    }

    pub fn with_allowed_paths<I, S>(mut self, paths: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut patterns = Vec::new();
        let mut builder = GlobSetBuilder::new();

        for path in paths {
            let value = path.into().trim().to_string();
            ensure!(
                !value.is_empty(),
                ConfigurationSnafu {
                    message: "allowed_request_paths entries cannot be empty".to_string()
                }
            );
            ensure!(
                value.starts_with('/'),
                ConfigurationSnafu {
                    message: format!(
                        "allowed_request_paths entries must start with '/'. Invalid entry: {value}"
                    )
                }
            );
            ensure!(
                value.len() <= MAX_REQUEST_PATH_LENGTH,
                ConfigurationSnafu {
                    message: format!(
                        "allowed_request_paths entry {value} exceeds the maximum supported length of {MAX_REQUEST_PATH_LENGTH} characters"
                    )
                }
            );

            let glob = Glob::new(&value).map_err(|e| Error::Configuration {
                message: format!("Invalid glob pattern in allowed_request_paths '{value}': {e}"),
            })?;
            builder.add(glob);
            patterns.push(value);
        }

        self.allowed_paths = if patterns.is_empty() {
            None
        } else {
            let globset = builder.build().map_err(|e| Error::Configuration {
                message: format!("Failed to build glob matcher for allowed_request_paths: {e}"),
            })?;
            Some((globset, patterns))
        };
        Ok(self)
    }

    #[must_use]
    pub fn enable_query_filters(mut self, max_length: usize) -> Self {
        self.request_filter_options.enable(RequestFilterKind::Query);
        self.request_filter_options.max_query_length = max_length.min(DEFAULT_MAX_QUERY_LENGTH * 4);
        self
    }

    #[must_use]
    pub fn enable_body_filters(mut self, max_bytes: usize) -> Self {
        self.request_filter_options.enable(RequestFilterKind::Body);
        self.request_filter_options.max_body_bytes = max_bytes.min(DEFAULT_MAX_BODY_BYTES * 4);
        self
    }

    pub fn enable_header_filters<I, S>(mut self, max_length: usize, header_names: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut allowed_headers = HashSet::new();
        for header_name in header_names {
            let raw = header_name.as_ref().trim();
            ensure!(
                !raw.is_empty(),
                ConfigurationSnafu {
                    message: "request_header_allowlist entries cannot be empty".to_string()
                }
            );
            let parsed = HeaderName::try_from(raw).map_err(|e| Error::Configuration {
                message: format!("Invalid request_header_allowlist entry '{raw}': {e}"),
            })?;
            ensure!(
                !self
                    .auth
                    .as_ref()
                    .is_some_and(|auth| auth.header_name() == parsed),
                ConfigurationSnafu {
                    message: format!(
                        "request_header_allowlist cannot include '{name}' when HTTP authentication is configured; that header carries the auth token. Remove '{name}' from request_header_allowlist or disable HTTP authentication.",
                        name = parsed.as_str(),
                    )
                }
            );
            allowed_headers.insert(parsed);
        }

        ensure!(
            !allowed_headers.is_empty(),
            ConfigurationSnafu {
                message: "request_header_filters requires request_header_allowlist to contain at least one header name".to_string()
            }
        );

        self.request_filter_options
            .enable(RequestFilterKind::Headers);
        self.request_filter_options.max_headers_length =
            max_length.min(DEFAULT_MAX_HEADERS_LENGTH * 4);
        self.request_filter_options.allowed_headers = allowed_headers;
        Ok(self)
    }

    #[must_use]
    pub fn max_request_partitions(&self) -> usize {
        self.max_request_partitions
    }

    #[must_use]
    pub fn with_max_request_partitions(mut self, max_request_partitions: usize) -> Self {
        self.max_request_partitions = max_request_partitions;
        self
    }

    #[must_use]
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.retry_strategy = RetryBackoffBuilder::new()
            .method(self.retry_strategy.method)
            .max_retries(Some(max_retries as usize))
            .randomization_factor(self.retry_strategy.randomization_factor)
            .build();
        self
    }

    #[must_use]
    pub fn with_backoff_method(mut self, method: BackoffMethod) -> Self {
        self.retry_strategy = RetryBackoffBuilder::new()
            .method(method)
            .max_retries(self.retry_strategy.max_retries)
            .max_duration(self.retry_strategy.max_duration)
            .randomization_factor(self.retry_strategy.randomization_factor)
            .build();
        self
    }

    #[must_use]
    pub fn with_max_retry_duration(mut self, max_duration: Option<Duration>) -> Self {
        self.retry_strategy = RetryBackoffBuilder::new()
            .method(self.retry_strategy.method)
            .max_retries(self.retry_strategy.max_retries)
            .max_duration(max_duration)
            .randomization_factor(self.retry_strategy.randomization_factor)
            .build();
        self
    }

    #[must_use]
    pub fn with_retry_jitter(mut self, jitter: f64) -> Self {
        self.retry_strategy = RetryBackoffBuilder::new()
            .method(self.retry_strategy.method)
            .max_retries(self.retry_strategy.max_retries)
            .max_duration(self.retry_strategy.max_duration)
            .randomization_factor(jitter)
            .build();
        self
    }

    #[must_use]
    pub fn with_content_type(mut self, content_type: Option<String>) -> Self {
        self.content_type = content_type;
        self
    }

    /// Follow redirects under `egress`, the state the client's resolver was built with by
    /// [`http_egress::configure`], refusing those `on_origin_change` refuses for the dataset's
    /// credentials. Every request is sent through [`http_egress::send`], so the dataset's
    /// headers and credentials reach only its origin; with a client that follows redirects
    /// itself, `send` sees no redirect to apply the policy to.
    #[must_use]
    pub fn with_egress(
        mut self,
        egress: http_egress::Egress,
        on_origin_change: http_egress::OnOriginChange,
    ) -> Self {
        self.egress = egress;
        self.on_origin_change = on_origin_change;
        self
    }

    #[must_use]
    pub fn with_headers(mut self, headers: HeaderMap) -> Self {
        self.custom_headers = headers;
        self
    }

    /// Read-only access to the currently configured custom headers.
    #[must_use]
    pub fn custom_headers(&self) -> &HeaderMap {
        &self.custom_headers
    }

    /// Attach an [`HttpAuthenticator`](super::auth::HttpAuthenticator) that decorates
    /// every outgoing data request (e.g. to apply an access token refreshed in the
    /// background by [`OAuth2Auth`](super::auth::OAuth2Auth)).
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<dyn super::auth::HttpAuthenticator>) -> Self {
        self.auth = Some(auth);
        self
    }

    pub fn with_health_probe(mut self, health_probe: Option<String>) -> Result<Self> {
        if let Some(ref path) = health_probe {
            // Basic validation for health probe path
            ensure!(
                path.starts_with('/'),
                ConfigurationSnafu {
                    message: format!("health_probe path must start with '/'. Got: '{path}'")
                }
            );
            ensure!(
                path.len() <= MAX_REQUEST_PATH_LENGTH,
                ConfigurationSnafu {
                    message: format!(
                        "health_probe path is too long ({} characters). Maximum allowed is {}",
                        path.len(),
                        MAX_REQUEST_PATH_LENGTH
                    )
                }
            );
        }
        self.health_probe = health_probe;
        Ok(self)
    }

    /// Configure pagination for this HTTP table provider.
    ///
    /// At least one of `next_pointer`, `use_link_header`, or `query_params` must be set.
    pub fn with_pagination(mut self, config: PaginationConfig) -> Result<Self> {
        if let Some(ref template) = config.query_params {
            // Query-param pagination mode
            if config.page_size.is_none() || config.page_size == Some(0) {
                return Err(Error::Configuration {
                    message:
                        "pagination_query_params requires pagination_page_size to be set (and > 0)."
                            .to_string(),
                });
            }
            if config.next_pointer.is_some() || config.token_param.is_some() {
                return Err(Error::Configuration {
                    message: "pagination_query_params is mutually exclusive with pagination_next_pointer and pagination_token_param.".to_string(),
                });
            }
            if !template.contains("{offset}") && !template.contains("{page}") {
                return Err(Error::Configuration {
                    message: "pagination_query_params must contain at least one pagination variable ({offset} or {page}) to advance between pages.".to_string(),
                });
            }
        } else {
            if config.page_size.is_some() {
                return Err(Error::Configuration {
                    message:
                        "pagination_page_size requires pagination_query_params to be configured."
                            .to_string(),
                });
            }
            if config.next_pointer.is_none() && !config.use_link_header {
                return Err(Error::Configuration {
                    message: "Pagination requires either 'pagination_next_pointer', 'pagination_link_header', or 'pagination_query_params' to be configured.".to_string(),
                });
            } else if config.token_param.is_some() && config.next_pointer.is_none() {
                return Err(Error::Configuration {
                    message: "Pagination 'pagination_token_param' requires 'pagination_next_pointer' to be configured.".to_string(),
                });
            }
        }
        if let Some(max_pages) = config.max_pages {
            ensure!(
                max_pages > 0,
                ConfigurationSnafu {
                    message: "pagination_max_pages must be greater than 0".to_string()
                }
            );
        }
        if let Some(ref pointer) = config.next_pointer {
            ensure!(
                pointer.starts_with('/'),
                ConfigurationSnafu {
                    message: format!(
                        "pagination_next_pointer must be a valid JSON Pointer starting with '/': got '{pointer}'"
                    )
                }
            );
        }
        if let Some(ref pointer) = config.data_pointer {
            ensure!(
                pointer.starts_with('/'),
                ConfigurationSnafu {
                    message: format!(
                        "pagination_data_pointer must be a valid JSON Pointer starting with '/': got '{pointer}'"
                    )
                }
            );
        }
        self.pagination = Some(config);
        Ok(self)
    }

    #[must_use]
    pub fn is_paginated(&self) -> bool {
        self.pagination.is_some()
    }

    #[must_use]
    pub fn base_table_schema() -> Schema {
        // The `HTTP_RESPONSE_STATUS_METADATA_KEY` marker lives on the
        // *schema*, not the `response_status` field: it is a provenance
        // signal ("this batch really came from the HTTP connector's own
        // fetch"), not a per-column attribute, so it must survive being
        // rebuilt into a narrower, decomposed schema (see
        // `build_json_nest_schema`) the same way whether or not
        // `response_status` itself is one of the columns kept.
        Schema::new(vec![
            Field::new("request_path", DataType::Utf8, false),
            Field::new("request_query", DataType::Utf8, true),
            Field::new("request_body", DataType::Utf8, true),
            Field::new("request_headers", DataType::Utf8, true),
            Field::new("content", DataType::Utf8, false),
            Field::new("response_status", DataType::UInt16, false),
            Field::new(
                "response_headers",
                DataType::Map(
                    Arc::new(Field::new_struct(
                        "entries",
                        vec![
                            Arc::new(Field::new("keys", DataType::Utf8, false)),
                            Arc::new(Field::new("values", DataType::Utf8, true)),
                        ],
                        false,
                    )),
                    false,
                ),
                true,
            ),
            Field::new(
                "_fetched_at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                true,
            ),
        ])
        .with_metadata(std::collections::HashMap::from([(
            crate::HTTP_RESPONSE_STATUS_METADATA_KEY.to_string(),
            "1".to_string(),
        )]))
    }

    /// Extract path and query from filters
    fn get_cache_key(
        path: &str,
        query: Option<&str>,
        body: Option<&str>,
        request_headers: Option<&str>,
    ) -> CacheKey {
        CacheKey::new(path, query, body, request_headers)
    }

    /// Validates the HTTP endpoint by attempting a request to a custom health probe path if configured,
    /// or a non-existent path otherwise.
    /// This helps detect issues like DNS errors, connection problems,
    /// or invalid URLs early in the initialization process.
    pub async fn validate_endpoint(&self) -> Result<()> {
        let test_url = if let Some(ref health_probe_path) = self.health_probe {
            let mut test_url = self.base_url.clone();
            test_url.set_path(health_probe_path);
            test_url
        } else {
            use rand::RngExt;
            use rand::distr::Alphanumeric;

            // Generate a random path that should return 404
            let random_suffix: String = rand::rng()
                .sample_iter(Alphanumeric)
                .take(16)
                .map(char::from)
                .collect();
            let test_path = format!("/__spice_health_check_{random_suffix}");

            let mut test_url = self.base_url.clone();
            test_url.set_path(&test_path);
            test_url
        };

        // The probe URL keeps the configured query string, so log only its origin.
        let endpoint = endpoint_label(&test_url);
        tracing::debug!("Validating HTTP endpoint: {endpoint}");

        let _rate_control_permit = self.acquire_rate_control_permit().await?;

        let probe = self
            .client
            .get(test_url.clone())
            .build()
            .map_err(|e| Error::http_request(&self.base_url, e))?;
        match http_egress::send(&self.client, probe, &self.egress, self.on_origin_change).await {
            Ok(response) => {
                self.update_rate_limiter_from_headers(response.headers())
                    .await;
                let status = response.status();
                if self.health_probe.is_some() {
                    tracing::debug!(
                        "HTTP endpoint validation response using health probe: {endpoint} (status: {status})"
                    );
                    // For custom health probe, require successful status (2xx)
                    if !status.is_success() {
                        return Err(Error::HttpClientError {
                            status: status.as_u16(),
                            message: format!(
                                "Failed to validate HTTP endpoint {endpoint}: Health probe {} returned non-success status {status}. Ensure the health probe endpoint is accessible and returns a 2xx status code.",
                                test_url.path()
                            ),
                        });
                    }
                } else {
                    tracing::debug!(
                        "HTTP endpoint validation response: {endpoint} (status: {status}). Any status (including 404) is expected for the random probe path."
                    );
                    // Any response (including 404) means the endpoint is reachable
                }
                Ok(())
            }
            Err(e) => Err(self.send_error(e)),
        }
    }

    /// The error a failed [`http_egress::send`] becomes.
    fn send_error(&self, error: http_egress::SendError) -> Error {
        match error {
            http_egress::SendError::Http { source } => Error::http_request(&self.base_url, source),
            http_egress::SendError::Redirect { source } => Error::RedirectRefused {
                endpoint: endpoint_label(&self.base_url),
                dataset: self.dataset_subject(),
                source,
            },
        }
    }

    /// The single-field form, for tests that are not about repetition.
    ///
    /// The fetch path reads every `Cache-Control` field the response carried, so
    /// this exists only to keep those tests legible.
    #[cfg(test)]
    fn parse_cache_control(cache_control_header: Option<&str>) -> CacheDirectives {
        Self::parse_cache_control_values(cache_control_header.map(Some).into_iter())
    }

    /// Reads the directives from every `Cache-Control` field the response
    /// carried.
    ///
    /// HTTP allows the header to be repeated, and the repeats are as binding as
    /// a single combined one: reading only the first would admit a response that
    /// sent `max-age` there and `no-store` in the next field. A `None` item is a
    /// field whose bytes are not valid text — the origin spoke and we could not
    /// read it, which is treated as a refusal rather than as silence, because
    /// the alternative is to fall back to a locally configured TTL on a response
    /// that may well have said `no-store`.
    fn parse_cache_control_values<'a>(
        values: impl Iterator<Item = Option<&'a str>>,
    ) -> CacheDirectives {
        let mut directives = CacheDirectives::default();

        for value in values {
            directives.present = true;
            let Some(header) = value else {
                directives.forbid_retention = true;
                continue;
            };
            for directive in header.split(',') {
                // Directive *names* are case-insensitive, so they are compared
                // that way; splitting name from value also absorbs whitespace
                // around the `=` without a second prefix to try.
                let (name, value) = match directive.split_once('=') {
                    Some((name, value)) => (name.trim(), Some(value.trim())),
                    None => (directive.trim(), None),
                };

                // A freshness directive is usable only if it carries a value we
                // can read and has not already been given. A missing value, an
                // unreadable one, or a second one leaves the origin's intent
                // ambiguous, and ambiguity refuses: `max-age=0, max-age=600`
                // must not be resolved in favour of ten minutes, and leaving it
                // simply unset would let a configured fallback stand in for a
                // directive the origin did send.
                if name.eq_ignore_ascii_case("max-age") {
                    match value.and_then(|value| value.parse::<u64>().ok()) {
                        Some(seconds) if directives.max_age.is_none() => {
                            directives.max_age = Some(Duration::from_secs(seconds));
                        }
                        _ => {
                            directives.max_age = None;
                            directives.forbid_retention = true;
                        }
                    }
                } else if name.eq_ignore_ascii_case("s-maxage") {
                    match value.and_then(|value| value.parse::<u64>().ok()) {
                        Some(seconds) if directives.shared_max_age.is_none() => {
                            directives.shared_max_age = Some(Duration::from_secs(seconds));
                        }
                        _ => {
                            directives.shared_max_age = None;
                            directives.forbid_retention = true;
                        }
                    }
                } else if name.eq_ignore_ascii_case("no-store")
                    || name.eq_ignore_ascii_case("no-cache")
                    // `private` marks a response as belonging to one end user.
                    // This cache is keyed by request shape and serves whichever
                    // query asks next, which is exactly the reuse `private`
                    // exists to forbid.
                    || name.eq_ignore_ascii_case("private")
                {
                    directives.forbid_retention = true;
                }
            }
        }

        directives
    }

    /// How long a response may be retained, or `None` when it must not be
    /// cached at all.
    ///
    /// The origin decides first and its refusal is absolute: `no-store` and
    /// `no-cache` win over everything, including a `max-age` sent alongside
    /// them, and over any locally configured fallback. Only when the origin
    /// said nothing at all does `fallback_ttl` apply — and it is `None` by
    /// default, so a header-less origin stays uncached unless an operator asks
    /// for it.
    fn effective_retention(
        directives: &CacheDirectives,
        fallback_ttl: Option<Duration>,
        response_age: Option<Duration>,
    ) -> Option<Duration> {
        if directives.forbid_retention {
            return None;
        }
        // `s-maxage` is the window addressed to shared caches, and outranks
        // `max-age` where both were sent: an origin that says
        // `s-maxage=0, max-age=600` is telling this cache not to reuse the
        // response at all while allowing a private one ten minutes.
        match directives.shared_max_age.or(directives.max_age) {
            // `max-age` is measured from when the origin generated the response,
            // not from when it reached us, so what may be retained is the part
            // that has not already elapsed. A response relayed with `Age: 599`
            // against `max-age: 600` has a second left, and keeping it for the
            // full window would serve it stale for the rest.
            Some(max_age) if max_age.as_secs() > 0 => {
                let remaining = max_age.saturating_sub(response_age.unwrap_or(Duration::ZERO));
                (!remaining.is_zero()).then_some(remaining)
            }
            // A `Cache-Control` that carried no usable `max-age` is still the
            // origin having spoken, so the local fallback does not step in.
            Some(_) => None,
            None if directives.present => None,
            // The fallback is not reduced by `Age`: it is how long the operator
            // asked us to keep a response the origin said nothing about, rather
            // than a claim about how fresh the origin considered it.
            //
            // A zero fallback is a configured refusal to retain, not a window
            // of no length: returning it would admit an entry that is expired
            // on arrival but still occupies the byte budget.
            None => fallback_ttl.filter(|ttl| !ttl.is_zero()),
        }
    }

    /// How old a response already was when it arrived (RFC 9111 §4.2.3).
    ///
    /// `Age` counts from when the origin generated the response, so the wait for
    /// it to arrive is added to that figure — but *not* to the age its `Date`
    /// implies, which is measured on arrival and already contains that wait.
    /// Adding the wait to both charges it twice and turns away short-lived
    /// responses that are still fresh. The greater of the two is taken, so an
    /// origin that declares an `Age` smaller than its own `Date` implies does
    /// not get the benefit of the smaller figure.
    ///
    /// Saturating, because `Age` is untrusted response data: a value near
    /// `u64::MAX` would otherwise overflow the addition and panic.
    fn age_on_arrival(
        header_age: Option<Duration>,
        apparent_age: Duration,
        response_delay: Duration,
    ) -> Duration {
        apparent_age.max(
            header_age
                .unwrap_or_default()
                .saturating_add(response_delay),
        )
    }

    /// Detect file format from Content-Type header, path extension, or content
    fn detect_file_format(response: &reqwest::Response, path: &str) -> String {
        // 1. Try to detect from Content-Type header
        if let Some(content_type) = response.headers().get(reqwest::header::CONTENT_TYPE)
            && let Ok(content_type_str) = content_type.to_str()
        {
            let content_type_lower = content_type_str.to_lowercase();
            if content_type_lower.contains("application/json")
                || content_type_lower.contains("text/json")
            {
                return "json".to_string();
            } else if content_type_lower.contains("text/csv")
                || content_type_lower.contains("application/csv")
            {
                return "csv".to_string();
            } else if content_type_lower.contains("application/x-ndjson")
                || content_type_lower.contains("application/jsonlines")
                || content_type_lower.contains("application/jsonl")
                || content_type_lower.contains("application/x-jsonl")
            {
                return "ndjson".to_string();
            } else if content_type_lower.contains("application/x-parquet")
                || content_type_lower.contains("parquet")
            {
                return "parquet".to_string();
            } else if content_type_lower.contains("text/xml")
                || content_type_lower.contains("application/xml")
            {
                return "xml".to_string();
            }
        }

        // 2. Try to detect from path extension
        if let Some(extension) = std::path::Path::new(path).extension()
            && let Some(ext_str) = extension.to_str()
        {
            let ext_lower = ext_str.to_lowercase();
            match ext_lower.as_str() {
                "json" => return "json".to_string(),
                "csv" => return "csv".to_string(),
                "ndjson" | "jsonl" => return "ndjson".to_string(),
                "parquet" => return "parquet".to_string(),
                "xml" => return "xml".to_string(),
                _ => {}
            }
        }

        // 3. Return empty string if we can't detect - caller will try content-based detection
        String::new()
    }

    /// Infer file format from content by examining the first line
    fn infer_format_from_content(content: &str) -> String {
        let first_line = content.lines().next().unwrap_or("");
        let trimmed = first_line.trim();

        if trimmed.is_empty() {
            return "json".to_string();
        }

        // Check if it starts with JSON object or array
        if trimmed.starts_with('{') || trimmed.starts_with('[') {
            return "json".to_string();
        }

        // Check if it looks like XML
        if trimmed.starts_with('<') {
            return "xml".to_string();
        }

        // Check if it looks like CSV (has commas and doesn't start with {, [, or <)
        if trimmed.contains(',') && !trimmed.starts_with('{') && !trimmed.starts_with('[') {
            return "csv".to_string();
        }

        // Default to json
        "json".to_string()
    }

    fn build_request_url(&self, path: &str, query: Option<&str>) -> Result<Url> {
        let mut url = self.base_url.clone();

        if !path.is_empty() {
            let base_path = self.base_url.path();
            let full_path = if base_path == "/" || base_path.is_empty() {
                path.to_string()
            } else if path.starts_with('/') {
                format!("{}{}", base_path.trim_end_matches('/'), path)
            } else {
                format!("{}/{}", base_path.trim_end_matches('/'), path)
            };
            url.set_path(&full_path);
        }

        if let Some(q) = query {
            url.set_query(Some(q));
        }

        url.as_str()
            .parse::<Uri>()
            .map_err(|err| Error::FilterRejected {
                message: format!(
                    "Constructed request URI for {} is invalid: {err}",
                    endpoint_label(&url)
                ),
            })?;

        Ok(url)
    }

    async fn acquire_rate_control_permit(&self) -> Result<Option<Permit>> {
        if let Some(rate_limiter) = &self.rate_limiter {
            rate_limiter
                .check_rate_limit()
                .await
                .map_err(|e| Error::RateLimited {
                    message: e.to_string(),
                })?;
        }

        if let Some(rate_controller) = &self.rate_controller {
            return rate_controller
                .acquire()
                .await
                .map(Some)
                .map_err(|e| Error::RateLimited {
                    message: e.to_string(),
                });
        }

        Ok(None)
    }

    async fn update_rate_limiter_from_headers(&self, headers: &HeaderMap) {
        if let Some(rate_limiter) = &self.rate_limiter {
            rate_limiter.update_from_headers(headers).await;
        }
    }

    /// Feed a request's outcome to the origin's rate limiter so an adaptive
    /// controller can raise or lower the effective rate. A no-op for limiters
    /// without adaptive control.
    fn record_request_outcome(&self, outcome: RequestOutcome) {
        if let Some(rate_controller) = &self.rate_controller {
            rate_controller.record_outcome(outcome);
        }
    }

    async fn perform_request_with_retry(
        &self,
        url: Url,
        body: Option<&str>,
        request_headers: Option<&HeaderMap>,
        trace_parent: Option<&ForwardedTraceParent>,
        path_label: &str,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<HttpFetchResult> {
        let retry_strategy = self.retry_strategy.clone();
        let this = self.clone();
        let memory_pool = Arc::clone(memory_pool);
        let url_clone = url.clone();
        let body_owned = body.map(ToOwned::to_owned);
        let request_headers_owned = request_headers.cloned();
        let trace_parent_owned = trace_parent.cloned();
        let path_owned = path_label.to_string();

        // The ladder spends exactly the configured budget: no request follows the last
        // attempt it allows. When that attempt ended on a 5xx/429, its error is the
        // request's answer, because a retryable status is never recorded as a row under
        // any `on_error_response` (see [`ErrorResponseAction`]).
        retry(retry_strategy, || {
            let this = this.clone();
            let url = url_clone.clone();
            let body = body_owned.clone();
            let request_headers = request_headers_owned.clone();
            let trace_parent = trace_parent_owned.clone();
            let path = path_owned.clone();
            let memory_pool = Arc::clone(&memory_pool);

            async move {
                this.perform_single_request(
                    &url,
                    body.as_deref(),
                    request_headers.as_ref(),
                    trace_parent.as_ref(),
                    &path,
                    &memory_pool,
                )
                .await
            }
        })
        .await
    }

    /// Returns true for HTTP status codes that should trigger retry with backoff.
    ///
    /// Currently retries:
    /// - 5xx server errors (transient server issues)
    /// - 429 Too Many Requests (rate limiting)
    fn is_retryable_status(status_code: u16) -> bool {
        (500..600).contains(&status_code) || status_code == 429
    }

    /// Whether `on_error_response: warn` or `store` may record a response with this
    /// status as a row: a client error (4xx) this connector does not retry. Anything
    /// else outside 2xx is refused under every action — see [`ErrorResponseAction`].
    fn is_recordable_status(status_code: u16) -> bool {
        (400..500).contains(&status_code) && !Self::is_retryable_status(status_code)
    }

    /// Perform a single HTTP request without retry logic.
    ///
    /// A 5xx/429 is returned as a transient error, so the ladder retries it while its
    /// budget lasts and answers with it once the budget is spent.
    async fn perform_single_request(
        &self,
        url: &Url,
        body: Option<&str>,
        request_headers: Option<&HeaderMap>,
        trace_parent: Option<&ForwardedTraceParent>,
        path_label: &str,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> std::result::Result<HttpFetchResult, RetryError<Error>> {
        // Held until the body below has been read, so a response still streaming counts
        // against the rate controller's concurrency limit.
        let _rate_control_permit = self
            .acquire_rate_control_permit()
            .await
            .map_err(RetryError::transient)?;

        // The freshness window is spent from the moment the origin generated the
        // response, so the round trip spends it too — waiting on the origin and
        // downloading the body alike. A `max-age=1` response that takes two
        // seconds to arrive is stale before it lands, and timing nothing would
        // admit it for another second. Timed per attempt, so a retry is not
        // charged for the attempt that failed before it.
        let attempt_started = Instant::now();

        let mut request_builder = if let Some(body_content) = body {
            let mut req = self.client.post(url.clone());
            let ct = self.content_type.as_deref().unwrap_or("application/json");
            req = req.header("Content-Type", ct);
            req.body(body_content.to_owned())
        } else {
            self.client.get(url.clone())
        };

        if let Some(request_headers) = request_headers {
            let mut merged_headers = self.custom_headers.clone();
            for (name, value) in request_headers {
                merged_headers.insert(name.clone(), value.clone());
            }
            for (name, value) in &merged_headers {
                request_builder = request_builder.header(name, value);
            }
        } else {
            for (name, value) in &self.custom_headers {
                request_builder = request_builder.header(name, value);
            }
        }

        // A `traceparent` that the dataset or the query sets is sent as written.
        if let Some(trace_parent) = trace_parent
            && !self.custom_headers.contains_key(TRACEPARENT_HEADER)
            && !request_headers.is_some_and(|headers| headers.contains_key(TRACEPARENT_HEADER))
        {
            request_builder = request_builder.header(TRACEPARENT_HEADER, trace_parent.0.clone());
        }

        if let Some(auth) = self.auth.as_ref() {
            request_builder = auth.apply(request_builder);
        }

        let request = request_builder
            .build()
            .map_err(|e| RetryError::Permanent(Error::http_request(&self.base_url, e)))?;
        // Waiting on the origin: a distributed task can lend its slot meanwhile.
        let response =
            http_egress::send(&self.client, request, &self.egress, self.on_origin_change)
                .io_wait()
                .await
                .map_err(|e| {
                    let refused_redirect = e.as_http().is_none();
                    let err = self.send_error(e);
                    tracing::debug!("{err}");
                    if refused_redirect {
                        // The origin answered; asking again gets the same redirect.
                        return RetryError::Permanent(err);
                    }
                    // A timeout or connection error is a failure signal for adaptive
                    // rate control: the origin is unreachable or too slow, so admit
                    // fewer requests until it recovers.
                    self.record_request_outcome(RequestOutcome::Failure);
                    RetryError::transient(err)
                })?;

        let status = response.status();
        let status_code = status.as_u16();
        let response_headers = response.headers().clone();
        self.update_rate_limiter_from_headers(&response_headers)
            .await;
        // Classify the response for adaptive rate control:
        // - retryable (408/429/5xx): a failure signal — the origin is struggling,
        //   so admit fewer requests until it recovers.
        // - 2xx: a success — the origin served the request under load.
        // - anything else (a non-retryable 4xx such as 401/403/404): discarded, not
        //   recorded. The origin answered promptly, but the failure is a
        //   client/auth/config condition that throttling cannot remediate, so it
        //   must move the coefficient in neither direction.
        if crate::resilient_http::status_is_retryable(status) {
            self.record_request_outcome(RequestOutcome::Failure);
        } else if status.is_success() {
            self.record_request_outcome(RequestOutcome::Success);
        }

        // 5xx/429: retry with backoff (transient server issue or rate limiting). The body
        // is not read, on this attempt or on the last one the budget allows: a retryable
        // status fails the request whatever `on_error_response` says, because it is an
        // origin that is down rather than an answer about the resource, and recording one
        // would let the setting a dataset picked to keep a 404 working overwrite its
        // contents during an outage. See [`ErrorResponseAction`].
        if Self::is_retryable_status(status_code) {
            tracing::debug!("HTTP retryable status ({status_code}), will retry");
            return Err(RetryError::transient(self.error_response(status_code)));
        }

        // A non-2xx that reaches here is a status this connector does not retry.
        // `error_response_action` decides whether a client error's body is data — a 404
        // "not found" can be a business fact for an API-shaped dataset. Any other status
        // is refused under every action: a `3xx` (a `304` answering a conditional header,
        // or a redirect that was not followed) carries no content to record. Anything that
        // is not recorded has to answer here rather than downstream of the row: the row is
        // what a full refresh writes over good data with.
        let is_error_response = !(200..300).contains(&status_code);

        if is_error_response
            && (self.error_response_action == ErrorResponseAction::Error
                || !Self::is_recordable_status(status_code))
        {
            // Permanent: asking again would get the same answer.
            return Err(RetryError::Permanent(self.error_response(status_code)));
        }

        let fetched = Self::extract_response(
            response,
            self.response_reservation(memory_pool),
            &self.base_url,
            status_code,
            path_label,
            attempt_started,
            self.auth.as_ref().map(|auth| auth.header_name()),
            self.dataset_name.as_deref(),
        )
        .await?;

        // Warned only once the body is in hand. `extract_response` treats a broken read as
        // transient and the request is retried, so warning before it would claim a row on
        // every attempt, including the ones that never produce one.
        if is_error_response && self.error_response_action == ErrorResponseAction::Warn {
            tracing::warn!(
                "The request to {} for {} answered {status_code}. If that response body parses, it is recorded as a row, and on a full refresh that row replaces the dataset's previous contents. Set `on_error_response: error` to fail the request instead, so a refresh keeps what it had. See: https://spiceai.org/docs/components/data-connectors/https",
                endpoint_label(&self.base_url),
                self.dataset_subject()
            );
        }

        Ok(fetched)
    }

    /// Extract content and metadata from an HTTP response.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is a distinct property of the one response being read"
    )]
    async fn extract_response(
        response: reqwest::Response,
        reservation: MemoryReservation,
        endpoint: &Url,
        status_code: u16,
        path_label: &str,
        attempt_started: Instant,
        auth_header_name: Option<&HeaderName>,
        dataset_name: Option<&str>,
    ) -> std::result::Result<HttpFetchResult, RetryError<Error>> {
        let detected_format = Self::detect_file_format(&response, path_label);
        tracing::debug!(
            "Detected file format from Content-Type header: {}",
            detected_format
        );

        let mut directives = Self::parse_cache_control_values(
            response
                .headers()
                .get_all(CACHE_CONTROL)
                .iter()
                .map(|value| value.to_str().ok()),
        );

        // `Vary` names what the origin selects a representation on, so an entry
        // may only be reused for a request that matches on every named field.
        // Retention is refused unless that can be shown:
        //
        // * `*` never matches a later request, whatever the key holds.
        // * A field whose bytes are not text leaves the selection unknown, and
        //   unknown resolves against caching here as it does elsewhere.
        // * A field naming the authenticator's header is refused because that
        //   value is *not* stable: an `OAuth2Auth` token is refreshed in the
        //   background, so a later request can carry a different credential than
        //   the one the stored representation was selected for.
        //
        // Any other named field is safe here, and this is the reasoning the
        // narrowness rests on: what differs between requests is the path, query,
        // body and the request headers a query supplies, and all four are in the
        // cache key. The connector's remaining headers are fixed when the
        // provider is built.
        let auth_header = auth_header_name;
        for value in &response.headers().get_all(reqwest::header::VARY) {
            let Ok(value) = value.to_str() else {
                directives.forbid_retention = true;
                continue;
            };
            for field in value.split(',') {
                let field = field.trim();
                if field == "*"
                    || auth_header.is_some_and(|name| field.eq_ignore_ascii_case(name.as_str()))
                {
                    directives.forbid_retention = true;
                }
            }
        }

        // What the origin declared about how much of the response's freshness
        // was already spent. Read beside the age its `Date` implies, further
        // down: an intermediary is required to add `Age`, but one that does not
        // still leaves the origin's `Date` behind, and taking only `Age` there
        // would hand a full window to a response that is already spent.
        let header_age = response
            .headers()
            .get(reqwest::header::AGE)
            .and_then(|value| {
                let parsed = value
                    .to_str()
                    .ok()
                    .and_then(|value| value.trim().parse::<u64>().ok())
                    .map(Duration::from_secs);
                // An `Age` we cannot read leaves the response's remaining freshness
                // unknown, and treating it as zero would hand back a full window to
                // a response that may have almost none left. Unreadable resolves
                // against caching here as it does for `Cache-Control`.
                if parsed.is_none() {
                    directives.forbid_retention = true;
                }
                parsed
            });

        // Extract Date header from response
        let response_date = response
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
            .and_then(|date_str| {
                // Parse HTTP date format (RFC 2822/RFC 1123)
                httpdate::parse_http_date(date_str).ok()
            });

        // The response is now in hand, headers and all. Everything after this
        // point is time the entry spends with us rather than time in flight.
        let headers_received = Instant::now();

        // What the response's own `Date` implies about its age, measured against
        // the moment it arrived. Clamped at zero, so an origin clock running
        // ahead of ours reads as "brand new" rather than as negative age; an
        // origin clock running behind makes us cache less, which is the safe
        // direction. This is the age an intermediary that relayed the response
        // without adding `Age` leaves behind.
        let apparent_age = response_date
            .and_then(|date| SystemTime::now().duration_since(date).ok())
            .unwrap_or_default();

        let response_delay = headers_received.saturating_duration_since(attempt_started);
        let age_on_arrival = Self::age_on_arrival(header_age, apparent_age, response_delay);

        // Capture response headers before consuming the response body
        let response_headers: Vec<(String, String)> = response
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();

        // Reading the response body can fail after a successful status line — connection
        // reset, read timeout, truncated body, or a decompression error on a partially
        // received gzip/brotli/zstd stream. These are all transient network conditions an
        // overloaded or rate-limited upstream produces routinely, so retry them like a failed
        // send rather than dropping the row on the first hiccup (previously every body-read
        // failure was classified permanent). Note `reqwest::Error::is_decode()` also fires on a
        // truncated compressed body, so it is NOT a reliable "permanent" signal; this mirrors
        // the retriable-error classification in `graphql/mod.rs`, which groups
        // is_timeout/is_connect/is_body/is_decode together as transient.
        //
        // The body is charged to the query memory pool as it is read, so a response larger
        // than the pool can hold fails the query instead of the process. The client is
        // built with `http_body_limit::decode_manually`, so a compressed body is decoded
        // here and refused once it expands past a ratio real responses do not reach. Both
        // refusals are permanent: asking again gets the same body.
        let memory_error = |source| Error::ResponseMemory {
            endpoint: endpoint_label(endpoint),
            dataset: dataset_subject(dataset_name),
            source,
        };
        let response =
            http_body_limit::buffer(response, http_body_limit::Limit::Reserve(&reservation))
                .io_wait()
                .await
                .map_err(|e| match e {
                    http_body_limit::Error::Read { source } => {
                        RetryError::transient(Error::http_request(endpoint, source))
                    }
                    source @ (http_body_limit::Error::Decode { .. }
                    | http_body_limit::Error::Io { .. }) => {
                        RetryError::transient(Error::ResponseDecode {
                            endpoint: endpoint_label(endpoint),
                            dataset: dataset_subject(dataset_name),
                            source,
                        })
                    }
                    source @ http_body_limit::Error::MemoryLimit { .. } => {
                        RetryError::Permanent(memory_error(source))
                    }
                    source @ (http_body_limit::Error::CompressionRatio { .. }
                    | http_body_limit::Error::TooLarge { .. }) => {
                        RetryError::Permanent(Error::CompressionRatio {
                            endpoint: endpoint_label(endpoint),
                            dataset: dataset_subject(dataset_name),
                            source,
                        })
                    }
                })?;
        // The text is decoded while the body is still held, and in a legacy charset or
        // with invalid UTF-8 it is longer than the body, so it is charged at its exact
        // length before it is made; once the body is released, the charge is what the
        // text holds.
        let content = http_body_limit::text(response, &reservation)
            .io_wait()
            .await
            .map_err(|e| match e {
                http_body_limit::Error::Read { source } => {
                    RetryError::transient(Error::http_request(endpoint, source))
                }
                source @ http_body_limit::Error::MemoryLimit { .. } => {
                    RetryError::Permanent(memory_error(source))
                }
                source => RetryError::Permanent(Error::ResponseDecode {
                    endpoint: endpoint_label(endpoint),
                    dataset: dataset_subject(dataset_name),
                    source,
                }),
            })?;
        reservation
            .try_resize(content.capacity())
            .map_err(|source| {
                RetryError::Permanent(memory_error(http_body_limit::Error::MemoryLimit { source }))
            })?;

        let detected_format = if detected_format.is_empty() {
            let inferred = Self::infer_format_from_content(&content);
            tracing::debug!("Inferred file format from content: {}", inferred);
            inferred
        } else {
            detected_format
        };

        Ok(HttpFetchResult {
            content,
            _reservation: reservation,
            directives,
            // The age on arrival plus the time spent here since — reading the
            // body and getting to admission. Saturating throughout, because
            // `Age` is untrusted response data and a value near `u64::MAX` would
            // otherwise overflow the addition and panic; saturating leaves no
            // freshness to retain, which is the right answer for an absurd age.
            response_age: Some(age_on_arrival.saturating_add(headers_received.elapsed())),
            age_measured_at: Instant::now(),
            detected_format,
            response_date,
            response_status: status_code,
            response_headers,
        })
    }

    async fn fetch_response(
        &self,
        path: &str,
        query: Option<&str>,
        body: Option<&str>,
        request_headers: Option<&str>,
        trace_parent: Option<&ForwardedTraceParent>,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<HttpFetchResult> {
        let url = self.build_request_url(path, query)?;
        let path_owned = path.to_string();
        let body_owned = body.map(ToOwned::to_owned);
        let request_headers_owned = request_headers.map(ToOwned::to_owned);
        let parsed_request_headers = request_headers_owned
            .as_deref()
            .map(|headers| self.parse_request_headers(headers))
            .transpose()?;

        let fetch_result = self
            .perform_request_with_retry(
                url,
                body_owned.as_deref(),
                parsed_request_headers.as_ref(),
                trace_parent,
                &path_owned,
                memory_pool,
            )
            .await?;

        // Fetching only. Whether the result is worth keeping is decided by
        // `get_response`, which is where the configured fallback is in scope;
        // callers that bypass the cache entirely reach this directly.
        Ok(fetch_result)
    }

    /// The response to one request, from the response cache or the origin. Its content
    /// is charged to `memory_pool`, the query memory pool of the query reading it, for as
    /// long as the result is held.
    async fn get_response(
        &self,
        path: &str,
        query: Option<&str>,
        body: Option<&str>,
        request_headers: Option<&str>,
        trace_parent: Option<&ForwardedTraceParent>,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<HttpFetchResult> {
        // When acceleration is enabled, skip HTTP-level caching - the acceleration layer handles it.
        if self.acceleration_enabled {
            return self
                .fetch_response(
                    path,
                    query,
                    body,
                    request_headers,
                    trace_parent,
                    memory_pool,
                )
                .await;
        }

        let cache_key = Self::get_cache_key(path, query, body, request_headers);

        let cached = self.cache.get(&cache_key).await;
        // Reported here rather than only on the hit: a lookup that finds an
        // expired entry drops it, so a miss moves occupancy too.
        self.record_cache_gauges();

        if let Some(cached) = cached {
            if tracing::enabled!(tracing::Level::DEBUG) {
                tracing::debug!(
                    "Serving {} from the response cache",
                    cache_key.redacted_label()
                );
            }
            // The copy handed to the query is charged like a body read from the origin.
            let reservation = self.response_reservation(memory_pool);
            reservation
                .try_grow(cached.content.len())
                .map_err(|source| Error::ResponseMemory {
                    endpoint: endpoint_label(&self.base_url),
                    dataset: self.dataset_subject(),
                    source: http_body_limit::Error::MemoryLimit { source },
                })?;
            return Ok(cached.into_fetch_result(reservation));
        }

        let fetch_result = self
            .fetch_response(
                path,
                query,
                body,
                request_headers,
                trace_parent,
                memory_pool,
            )
            .await?;

        // Retention is resolved here because this is the only place both the
        // origin's directives and the locally configured fallback are in scope.
        // `None` means the response is not to be kept: the origin refused, or
        // said nothing and no fallback was configured.
        //
        // The response is *fetched, then admitted* rather than fetched through
        // the cache, because whether it may be retained is only knowable from
        // the response. Admitting it with a zero window instead — letting expiry
        // stand in for the refusal — does not hold: such an entry is not
        // reliably discarded, and where it is kept it stays resident and counted
        // against the byte budget until something evicts it. A `no-store`
        // workload, which is the API-proxy shape this cache exists for, would
        // then fill the budget with responses the origin forbade storing and
        // evict the ones it was allowed to keep. The refusal has to be honoured
        // here, where it is unconditional.
        // The response's age brought forward to the moment it is asked for,
        // rather than the figure taken when the response arrived.
        let age_now = || {
            fetch_result
                .response_age
                .map(|age| age.saturating_add(fetch_result.age_measured_at.elapsed()))
        };
        let retention_now = || {
            Self::effective_retention(&fetch_result.directives, self.cache_fallback_ttl, age_now())
        };

        // Asked twice, and the first is only a gate: it decides whether copying
        // the response is worth doing at all, so a refused response is never
        // copied. The window actually granted is the second one, taken after the
        // copy, because copying a large body spends real time and a window
        // computed before it would grant freshness the response no longer has.
        if retention_now().is_some() {
            // A body that cannot fit the budget on its own is turned away
            // before it is copied. Admitting it would clone the whole response
            // only for the cache to evict it again, and on the way it would
            // push out every entry that did fit.
            if fetch_result.content.len() > self.cache_max_bytes {
                tracing::debug!(
                    "Not retaining {}: the response is larger than the whole cache budget",
                    cache_key.redacted_label()
                );
                return Ok(fetch_result);
            }

            let content = Arc::new(fetch_result.content.clone());
            let response_headers = Arc::new(fetch_result.response_headers.clone());

            // After the copy: what is left now is what the entry may be granted,
            // and a response whose freshness the copy exhausted is not admitted.
            let Some(retain_for) = retention_now() else {
                tracing::debug!(
                    "Not retaining {}: no freshness left by the time it could be stored",
                    cache_key.redacted_label()
                );
                return Ok(fetch_result);
            };

            let entry = CachedResponse {
                content,
                max_age: retain_for,
                detected_format: Some(fetch_result.detected_format.clone()),
                response_date: fetch_result.response_date,
                response_status: fetch_result.response_status,
                response_headers,
            };
            // An entry the budget cannot charge for is not admitted: it would be
            // billed less than it holds, which is how a byte bound stops binding.
            if entry_weight(&cache_key, &entry).is_some() {
                self.cache.insert(cache_key, entry).await;
                // Occupancy is `moka`'s own deferred bookkeeping, so it answers
                // for the last settled state rather than for this insert.
                // Settling here keeps the gauges from describing a cache one
                // write out of date for as long as the dataset stays idle. Only
                // on admission: a hit moves nothing worth the housekeeping.
                self.cache.run_pending_tasks().await;
            } else {
                tracing::debug!(
                    "Not retaining {}: the response is larger than the cache can account for",
                    cache_key.redacted_label()
                );
            }
            self.record_cache_gauges();
        }

        Ok(fetch_result)
    }

    fn get_projected_schema(
        schema: &SchemaRef,
        projection: Option<&Vec<usize>>,
    ) -> DataFusionResult<SchemaRef> {
        let mut projected_schema = project_schema(schema, projection)?;
        if projected_schema.fields.is_empty() {
            // Fall back to a single column so downstream operators
            // (e.g. COUNT(*)) have something to scan. Prefer `content`
            // for the default schema; otherwise use the first field
            // (e.g. when `with_json_nesting` has replaced the schema).
            let idx = schema.index_of("content").unwrap_or(0);
            if !schema.fields.is_empty() {
                projected_schema = SchemaRef::from(schema.project(&[idx])?);
            }
        }
        Ok(projected_schema)
    }
}

#[async_trait]
impl TableProvider for HttpTableProvider {
    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.constraints)
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        // Push down filters as Inexact - they'll be used in scan() but not as partitions
        // This allows DataFusion to apply the filters while we extract values for HTTP requests
        Ok(filters
            .iter()
            .map(|f| {
                // Check if this specific filter can be pushed down
                if Self::can_pushdown_filter(f) {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        tracing::trace!(
            "HTTP scan called with {} filters, limit={:?}",
            filters.len(),
            limit
        );
        // A filter is named by the columns it reads, not printed: its literals are the
        // request values `request_value_label` keeps out of the log.
        if tracing::enabled!(tracing::Level::TRACE) {
            for (i, filter) in filters.iter().enumerate() {
                let mut columns = filter
                    .column_refs()
                    .into_iter()
                    .map(|column| column.name.as_str())
                    .collect::<Vec<_>>();
                columns.sort_unstable();
                tracing::trace!("  Filter {i} reads columns {columns:?}");
            }
        }

        // Extract all (path, query, body) combinations that are allowed for this provider
        let partitions = self.extract_partitions(filters)?;

        tracing::trace!("Extracted {} partitions from filters", partitions.len());
        for (i, (path, query, body, request_headers)) in partitions.iter().enumerate() {
            tracing::trace!(
                "  Partition {i}: path={}, query={}, body={}, headers={}",
                optional_request_value_label(path.as_deref()),
                optional_request_value_label(query.as_deref()),
                optional_request_value_label(body.as_deref()),
                optional_request_value_label(request_headers.as_deref()),
            );
        }

        Ok(Arc::new(HttpExec::new(
            Self::get_projected_schema(&self.schema, projection)?,
            Arc::new(self.clone()),
            partitions,
            limit,
        )))
    }
}

#[derive(Clone)]
pub struct HttpExec {
    projected_schema: SchemaRef,
    provider: Arc<HttpTableProvider>,
    partitions: Vec<PartitionSpec>,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
    /// When `true`, the partitions are a template that will be expanded
    /// at runtime by `HttpWithDeferredParamsExec`. Display shows `partitions=deferred`.
    deferred_partitions: bool,
    /// Counts fetches that turned into a successful batch despite carrying a
    /// retryable `response_status` (5xx/429) — see
    /// [`crate::HTTP_TRANSIENT_FAILURE_METRIC_NAME`]. Lives on the plan tree
    /// rather than the batch schema, so it survives a user projection that
    /// prunes `response_status` out of the batch before `cache::batches_cacheable`
    /// ever sees it.
    metrics: ExecutionPlanMetricsSet,
    completion: Option<HttpFetchCompletion>,
}

impl HttpExec {
    /// Clone a cache-owned source execution with a fresh completion token.
    /// Execute each partition once; reuse invalidates this execution's token.
    /// Request and response metadata are unchanged.
    #[must_use]
    pub fn for_cache_fetch(&self) -> (Self, HttpFetchCompletion) {
        let completion = HttpFetchCompletion::new(self.partitions.len());
        let completion = if self.provider.is_paginated() {
            completion.for_paginated_source()
        } else {
            completion
        };
        let mut plan = self.clone();
        plan.completion = Some(completion.clone());
        plan.metrics = ExecutionPlanMetricsSet::new();
        (plan, completion)
    }

    /// Returns the provider used by this exec.
    #[must_use]
    pub fn provider(&self) -> &Arc<HttpTableProvider> {
        &self.provider
    }

    /// Returns the maximum number of request partitions allowed, if configured.
    #[must_use]
    pub fn max_request_partitions(&self) -> usize {
        self.provider.max_request_partitions()
    }

    /// Returns the partition specs.
    #[must_use]
    pub fn partitions(&self) -> &[PartitionSpec] {
        &self.partitions
    }

    /// Returns the limit.
    #[must_use]
    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Returns the projected schema.
    #[must_use]
    pub fn projected_schema(&self) -> &SchemaRef {
        &self.projected_schema
    }

    #[must_use]
    pub fn new(
        projected_schema: SchemaRef,
        provider: Arc<HttpTableProvider>,
        partitions: Vec<PartitionSpec>,
        limit: Option<usize>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&projected_schema)),
            Partitioning::UnknownPartitioning(partitions.len()),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            projected_schema,
            provider,
            partitions,
            limit,
            properties,
            deferred_partitions: false,
            metrics: ExecutionPlanMetricsSet::new(),
            completion: None,
        }
    }

    /// Mark this `HttpExec` as having dynamic partitions that will be
    /// expanded at runtime. Affects EXPLAIN display only.
    #[must_use]
    pub fn with_deferred_partitions(mut self) -> Self {
        self.deferred_partitions = true;
        self
    }

    /// Create a new `HttpExec` whose partitions are the cross-product of the
    /// current partitions and the given `values`, injected into the column
    /// identified by `col_name` (`request_path`, `request_query`,
    /// `request_body`, or `request_headers`).
    ///
    /// Returns an error if the resulting partition count would exceed
    /// `max_request_partitions`.
    pub fn with_expanded_params(
        &self,
        col_name: &str,
        values: &[String],
    ) -> DataFusionResult<Self> {
        let existing = &self.partitions;
        let max = self.max_request_partitions();
        let new_count = existing.len().checked_mul(values.len());
        let new_count = match new_count {
            Some(count) if count <= max => count,
            _ => {
                let needed = new_count.map_or_else(
                    || "more requests than can be counted".to_string(),
                    |count| format!("{} requests", thousands(count)),
                );
                return Err(DataFusionError::External(Box::new(
                    Error::TooManyRequests {
                        message: format!(
                            "Failed to run the query on {} (https): the values a subquery supplied for {col_name} combine into {needed}, more than the {} allowed. Filter the subquery, or set `max_request_partitions` on the dataset. See: https://spiceai.org/docs/components/data-connectors/https",
                            self.provider.dataset_subject(),
                            thousands(max),
                        ),
                    },
                )));
            }
        };

        let mut new_partitions = Vec::with_capacity(new_count);

        for partition in existing {
            for value in values {
                let mut p = partition.clone();
                match col_name {
                    "request_path" => {
                        p.0 = Some(self.provider.ensure_allowed_path(value)?);
                    }
                    "request_query" => {
                        p.1 = Some(self.provider.ensure_allowed_query(value)?);
                    }
                    "request_body" => {
                        p.2 = Some(self.provider.ensure_allowed_body(value)?);
                    }
                    "request_headers" => {
                        p.3 = Some(self.provider.ensure_allowed_headers(value)?);
                    }
                    other => {
                        return Err(DataFusionError::Internal(format!(
                            "HttpExec::with_expanded_params: unsupported column '{other}'. Expected one of: request_path, request_query, request_body, request_headers"
                        )));
                    }
                }
                new_partitions.push(p);
            }
        }

        tracing::debug!(
            "HttpExec::with_expanded_params: replacing partitions with {} (was {}) for column '{col_name}'",
            new_partitions.len(),
            existing.len(),
        );

        // Share `self.metrics` rather than starting a fresh
        // `ExecutionPlanMetricsSet`: `HttpWithDeferredParamsExec::execute`
        // dynamically rewrites and runs a fresh `HttpExec` built from this
        // method, discarding it once the stream completes, while the plan
        // tree `cache::plan_saw_transient_http_failure` walks still holds
        // only the original, pre-rewrite `HttpExec` template. Cloning
        // `ExecutionPlanMetricsSet` shares its underlying metrics set, so a
        // counter incremented on the rewritten exec is visible through the
        // template's `metrics()` too.
        let mut expanded = Self::new(
            Arc::clone(&self.projected_schema),
            Arc::clone(&self.provider),
            new_partitions,
            self.limit,
        );
        expanded.metrics = self.metrics.clone();
        Ok(expanded)
    }

    async fn fetch_and_create_batch(
        &self,
        provider: &HttpTableProvider,
        partition: usize,
        trace_parent: Option<&ForwardedTraceParent>,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> DataFusionResult<RecordBatch> {
        let (path, query, body, request_headers) = &self.partitions[partition];

        // Use the filter path or empty string (base URL only)
        let path_val = path.as_deref().unwrap_or("");
        let query_val = query.as_deref();
        let body_val = body.as_deref();
        let request_headers_val = request_headers.as_deref();

        tracing::debug!(
            "HttpExec fetching partition {partition}: request_path={}, request_query={}, request_body={}, request_headers={}",
            optional_request_value_label(path.as_deref()),
            optional_request_value_label(query_val),
            optional_request_value_label(body_val),
            optional_request_value_label(request_headers_val),
        );

        // Fetch content with path, query, and body
        let result = provider
            .get_response(
                path_val,
                query_val,
                body_val,
                request_headers_val,
                trace_parent,
                memory_pool,
            )
            .await
            .map_err(DataFusionError::from)?;

        // Parse content to determine how many rows we'll create
        let map_to_array = provider
            .pagination
            .as_ref()
            .is_some_and(|p| p.data_map_to_array);
        let content_rows =
            parse_content_with_map_to_array(&result.content, self.limit, map_to_array);

        let batch = self.create_batch_from_rows(
            path.as_deref(),
            query.as_deref(),
            body.as_deref(),
            request_headers.as_deref(),
            &content_rows,
            &result,
        )?;

        if HttpTableProvider::is_retryable_status(result.response_status) {
            MetricBuilder::new(&self.metrics)
                .counter(crate::HTTP_TRANSIENT_FAILURE_METRIC_NAME, partition)
                .add(1);
        }

        Ok(batch)
    }

    /// `self.projected_schema` with [`crate::HTTP_RESPONSE_STATUS_METADATA_KEY`]
    /// overridden to `status`, so a batch carries the real HTTP status of the
    /// fetch that produced it even when a JSON-decomposed dataset's declared
    /// schema has no `response_status` column to hold it. The value also
    /// doubles as the provenance signal `cache::http_fetch_status` checks
    /// (only this connector ever sets it) -- a plain presence check, not a
    /// fixed sentinel, since the value now varies per fetch.
    fn schema_with_fetch_status(&self, status: u16) -> SchemaRef {
        let mut metadata = self.projected_schema.metadata().clone();
        metadata.insert(
            crate::HTTP_RESPONSE_STATUS_METADATA_KEY.to_string(),
            status.to_string(),
        );
        Arc::new(Schema::new_with_metadata(
            self.projected_schema.fields().clone(),
            metadata,
        ))
    }

    /// Create a `RecordBatch` from pre-parsed content rows and HTTP response metadata.
    fn create_batch_from_rows(
        &self,
        path: Option<&str>,
        query: Option<&str>,
        body: Option<&str>,
        request_headers: Option<&str>,
        content_rows: &[String],
        fetch_result: &HttpFetchResult,
    ) -> DataFusionResult<RecordBatch> {
        // A body that decomposes to zero rows is ambiguous on its own: for a 2xx
        // response it is a legitimate empty result, but for a retryable failure
        // (5xx/429, e.g. an empty or `[]` error body) there are no rows to carry
        // `response_status` on at all — an empty batch here would be
        // indistinguishable from a real empty result to `cache::batches_cacheable`
        // and to any caller, which is the empty-result shape #14157 was reported
        // against. A row-count-independent signal is needed, and this connector
        // has no side channel to carry one through `TableProvider::scan` — so
        // surface it as an actual fetch error instead of a successful empty
        // batch. `CacheRefreshHelper::handle_cache_miss`'s existing `Err` arm
        // already implements stale-if-error correctly (serve the cached copy
        // inside the window, propagate the error past it or with nothing
        // cached), and for any other refresh mode or an unaccelerated query the
        // error reaches the caller directly rather than being cached by the
        // independent SQL results cache as if it were data.
        let num_rows = content_rows.len();

        if num_rows == 0 {
            if HttpTableProvider::is_retryable_status(fetch_result.response_status) {
                return Err(if fetch_result.response_status == 429 {
                    Error::RateLimited {
                        message: "the origin answered 429 Too Many Requests with an empty body"
                            .to_string(),
                    }
                } else {
                    self.provider.error_response(fetch_result.response_status)
                }
                .into());
            }
            return RecordBatch::try_new(
                Arc::clone(&self.projected_schema),
                self.projected_schema
                    .fields()
                    .iter()
                    .map(|f| arrow::array::new_empty_array(f.data_type()))
                    .collect(),
            )
            .map_err(DataFusionError::from);
        }

        if let Some(nesting) = &self.provider.json_nesting {
            return self.create_batch_from_rows_nested(
                path,
                query,
                body,
                request_headers,
                content_rows,
                fetch_result,
                nesting,
            );
        }

        // Store the actual values from the partition for the primary key
        let path_for_batch = path.unwrap_or("");
        let query_for_batch = query.unwrap_or("");
        let body_for_batch = body.unwrap_or("");
        let headers_for_batch = request_headers.unwrap_or("");

        tracing::debug!(
            "Creating batch with request_path={}, content_len={}, num_rows={}",
            optional_request_value_label(path),
            fetch_result.content.len(),
            num_rows
        );

        // Use response Date header if available, otherwise use current time
        let timestamp_nanos = Self::compute_fetched_at_nanos(fetch_result)?;

        let columns = self
            .projected_schema
            .fields()
            .iter()
            .map(|field| {
                Self::build_metadata_array(
                    field.name().as_str(),
                    path_for_batch,
                    query_for_batch,
                    body_for_batch,
                    headers_for_batch,
                    content_rows,
                    fetch_result,
                    timestamp_nanos,
                    num_rows,
                )
            })
            .collect::<DataFusionResult<Vec<ArrayRef>>>()?;

        let batch = RecordBatch::try_new(
            self.schema_with_fetch_status(fetch_result.response_status),
            columns,
        )
        .map_err(DataFusionError::from)?;
        Ok(batch)
    }

    /// Build a single Arrow array for one of the HTTP connector's
    /// built-in metadata columns. Used by both the default scan path
    /// and the JSON-decomposition path so that metadata columns behave
    /// identically in both modes.
    #[expect(clippy::too_many_arguments)]
    fn build_metadata_array(
        name: &str,
        path_for_batch: &str,
        query_for_batch: &str,
        body_for_batch: &str,
        headers_for_batch: &str,
        content_rows: &[String],
        fetch_result: &HttpFetchResult,
        timestamp_nanos: i64,
        num_rows: usize,
    ) -> DataFusionResult<ArrayRef> {
        match name {
            "request_path" => {
                Ok(Arc::new(StringArray::from(vec![path_for_batch; num_rows])) as ArrayRef)
            }
            "request_query" => {
                Ok(Arc::new(StringArray::from(vec![query_for_batch; num_rows])) as ArrayRef)
            }
            "request_body" => {
                Ok(Arc::new(StringArray::from(vec![body_for_batch; num_rows])) as ArrayRef)
            }
            "request_headers" => {
                Ok(Arc::new(StringArray::from(vec![headers_for_batch; num_rows])) as ArrayRef)
            }
            "content" => {
                let bytes = Self::content_byte_capacity(content_rows.iter().map(String::len))?;
                let mut builder = StringBuilder::with_capacity(content_rows.len(), bytes);
                for row in content_rows {
                    builder.append_value(row);
                }
                Ok(Arc::new(builder.finish()) as ArrayRef)
            }
            "response_status" => Ok(Arc::new(UInt16Array::from(vec![
                fetch_result.response_status;
                num_rows
            ])) as ArrayRef),
            "response_headers" => {
                let mut builder = MapBuilder::new(
                    Some(MapFieldNames {
                        entry: "entries".to_string(),
                        key: "keys".to_string(),
                        value: "values".to_string(),
                    }),
                    StringBuilder::new(),
                    StringBuilder::new(),
                );
                for _ in 0..num_rows {
                    for (k, v) in &fetch_result.response_headers {
                        builder.keys().append_value(k);
                        builder.values().append_value(v);
                    }
                    builder
                        .append(true)
                        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
                }
                Ok(Arc::new(builder.finish()) as ArrayRef)
            }
            "_fetched_at" => {
                use arrow::array::TimestampNanosecondArray;
                Ok(Arc::new(TimestampNanosecondArray::from(vec![
                    timestamp_nanos;
                    num_rows
                ])) as ArrayRef)
            }
            other => Err(DataFusionError::Execution(format!(
                "Unsupported field name: {other}"
            ))),
        }
    }

    fn content_byte_capacity(mut lengths: impl Iterator<Item = usize>) -> DataFusionResult<usize> {
        let bytes = lengths.try_fold(0usize, |bytes, length| {
            bytes.checked_add(length).ok_or_else(|| {
                DataFusionError::Execution("HTTP content byte length overflow".into())
            })
        })?;
        i32::try_from(bytes).map_err(|_| {
            DataFusionError::Execution("HTTP content exceeds Utf8's 32-bit offset capacity".into())
        })?;
        Ok(bytes)
    }

    /// Compute the per-batch `_fetched_at` timestamp in nanoseconds since
    /// the Unix epoch, preferring the response `Date` header and falling
    /// back to the current system time.
    fn compute_fetched_at_nanos(fetch_result: &HttpFetchResult) -> DataFusionResult<i64> {
        if let Some(date) = fetch_result.response_date {
            i64::try_from(
                date.duration_since(std::time::UNIX_EPOCH)
                    .map_err(|e| DataFusionError::Execution(format!("Invalid response date: {e}")))?
                    .as_nanos(),
            )
            .map_err(|e| DataFusionError::Execution(format!("Timestamp overflow: {e}")))
        } else {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|e| {
                    DataFusionError::Execution(format!("Failed to get current time: {e}"))
                })?;
            i64::try_from(now.as_nanos())
                .map_err(|e| DataFusionError::Execution(format!("Timestamp overflow: {e}")))
        }
    }

    /// Create a `RecordBatch` for the user-declared columns by
    /// decomposing each JSON response row according to the nesting
    /// configuration. Body-derived columns are produced as `Utf8` from
    /// the decomposed JSON; columns whose names match HTTP metadata
    /// fields (see [`HttpJsonNesting::metadata_fields`]) are populated
    /// from the request/response metadata via [`Self::build_metadata_array`]
    /// with their original types.
    ///
    /// Fast path: when the catch-all column is not in the projected
    /// schema we skip building the catch-all `BTreeMap` and re-
    /// serializing it, which is the dominant cost for wide JSON rows.
    /// Non-object rows still fall through to `decompose_json_row` so
    /// static columns become NULL and no data is dropped.
    #[expect(clippy::too_many_arguments)]
    fn create_batch_from_rows_nested(
        &self,
        path: Option<&str>,
        query: Option<&str>,
        body: Option<&str>,
        request_headers: Option<&str>,
        content_rows: &[String],
        fetch_result: &HttpFetchResult,
        nesting: &HttpJsonNesting,
    ) -> DataFusionResult<RecordBatch> {
        let fields = self.projected_schema.fields();
        let num_rows = content_rows.len();

        // Per-batch values for metadata columns. Computed lazily-ish:
        // cheap enough to always derive, and only used when at least
        // one metadata column is projected.
        let path_for_batch = path.unwrap_or("");
        let query_for_batch = query.unwrap_or("");
        let body_for_batch = body.unwrap_or("");
        let headers_for_batch = request_headers.unwrap_or("");
        let timestamp_nanos = Self::compute_fetched_at_nanos(fetch_result)?;

        // Identify which projected fields are body-derived vs metadata.
        let body_field_names: Vec<&str> = fields
            .iter()
            .filter(|f| !nesting.metadata_fields.contains(f.name()))
            .map(|f| f.name().as_str())
            .collect();
        let catchall_projected = body_field_names.contains(&nesting.json_field_name());

        // Build body-derived columns via string builders, in projected
        // (not full-schema) order, restricted to non-metadata fields.
        let mut body_builders: Vec<StringBuilder> = std::iter::repeat_with(StringBuilder::new)
            .take(body_field_names.len())
            .collect();

        for row in content_rows {
            if !catchall_projected
                && let Ok(serde_json::Value::Object(obj)) =
                    serde_json::from_str::<serde_json::Value>(row)
            {
                for (builder, name) in body_builders.iter_mut().zip(body_field_names.iter()) {
                    match obj.get(*name) {
                        None | Some(serde_json::Value::Null) => builder.append_null(),
                        Some(serde_json::Value::String(s)) => builder.append_value(s),
                        Some(other) => builder.append_value(other.to_string()),
                    }
                }
                continue;
            }

            let decomposed = decompose_json_row(row, nesting).map_err(|source| {
                DataFusionError::External(Box::new(Error::JsonNesting { source }))
            })?;
            for (builder, name) in body_builders.iter_mut().zip(body_field_names.iter()) {
                match decomposed.get(*name).and_then(|v| v.as_deref()) {
                    Some(v) => builder.append_value(v),
                    None => builder.append_null(),
                }
            }
        }

        let mut body_arrays: std::collections::VecDeque<ArrayRef> = body_builders
            .into_iter()
            .zip(body_field_names.iter())
            .map(|(mut b, name)| {
                let arr: ArrayRef = Arc::new(b.finish());
                let field = fields.iter().find(|f| f.name() == *name).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "json-nested batch: body field `{name}` missing from projected schema"
                    ))
                })?;
                if field.data_type() == &DataType::Utf8 {
                    Ok(arr)
                } else {
                    cast(&arr, field.data_type()).map_err(|e| {
                        DataFusionError::External(Box::new(ArrowError::CastError(format!(
                            "failed to cast json_nest column `{}` from Utf8 to {:?}: {e}",
                            field.name(),
                            field.data_type()
                        ))))
                    })
                }
            })
            .collect::<DataFusionResult<_>>()?;

        // Stitch together the final column list in projected-schema
        // order, slotting metadata-built arrays where appropriate.
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
        for field in fields {
            if nesting.metadata_fields.contains(field.name()) {
                columns.push(Self::build_metadata_array(
                    field.name().as_str(),
                    path_for_batch,
                    query_for_batch,
                    body_for_batch,
                    headers_for_batch,
                    content_rows,
                    fetch_result,
                    timestamp_nanos,
                    num_rows,
                )?);
            } else {
                let array = body_arrays.pop_front().ok_or_else(|| {
                    DataFusionError::Internal(
                        "json-nested batch: body array count does not match non-metadata projected fields"
                            .to_string(),
                    )
                })?;
                columns.push(array);
            }
        }

        RecordBatch::try_new(
            self.schema_with_fetch_status(fetch_result.response_status),
            columns,
        )
        .map_err(DataFusionError::from)
    }

    /// Parse content into individual rows
    /// - For JSON arrays: each element becomes a row
    /// - For JSON objects: single row
    /// - For newline-delimited JSON: each line becomes a row
    /// - For other content: single row
    ///
    /// If limit is provided, only returns up to that many rows
    fn parse_content(content: &str, limit: Option<usize>) -> Vec<String> {
        let trimmed = content.trim();

        // Handle empty content - return a single row with empty content
        // This is important for HTTP responses that return empty bodies (e.g., 5xx errors)
        if trimmed.is_empty() {
            return vec![content.to_string()];
        }

        // Try to parse as JSON
        if let Ok(json_value) = serde_json::from_str::<serde_json::Value>(trimmed) {
            match json_value {
                serde_json::Value::Array(arr) => {
                    // JSON array: each element is a row
                    let mut rows: Vec<String> = arr
                        .into_iter()
                        .take(limit.unwrap_or(usize::MAX))
                        .map(|item| item.to_string())
                        .collect();
                    if let Some(lim) = limit
                        && rows.len() > lim
                    {
                        rows.truncate(lim);
                    }
                    return rows;
                }
                _ => {
                    // Single JSON object or primitive value: one row
                    return vec![json_value.to_string()];
                }
            }
        }

        // Try newline-delimited JSON (NDJSON)
        if trimmed.lines().all(|line| {
            let line_trimmed = line.trim();
            !line_trimmed.is_empty()
                && serde_json::from_str::<serde_json::Value>(line_trimmed).is_ok()
        }) {
            return trimmed
                .lines()
                .filter(|line| !line.trim().is_empty())
                .take(limit.unwrap_or(usize::MAX))
                .map(std::string::ToString::to_string)
                .collect();
        }

        // For non-JSON content (CSV, plain text, etc.), return as single row
        // In the future, we could parse CSV here too
        vec![content.to_string()]
    }
}

impl std::fmt::Debug for HttpExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "HttpExec")
    }
}

impl DisplayAs for HttpExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        // Any caller can `EXPLAIN` a query against the dataset, so the configured URL is
        // shown as `/v1/datasets` shows it: without a key or password it carries.
        write!(
            f,
            "HttpExec: base_url={}, format={}, ",
            redact::redact_url_credentials(self.provider.base_url.as_str()),
            self.provider.file_format
        )?;

        if self.deferred_partitions {
            return write!(f, "partitions=deferred");
        }

        write!(f, "partitions=[")?;

        for (i, (path, query, body, request_headers)) in self.partitions.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(
                f,
                "(path={:?}, query={:?}, body={:?}, request_headers_present={})",
                path.as_deref().unwrap_or(""),
                query.as_deref().unwrap_or(""),
                body.as_deref().unwrap_or(""),
                request_headers.is_some()
            )?;
        }

        write!(f, "]")
    }
}

impl ExecutionPlan for HttpExec {
    fn name(&self) -> &'static str {
        "HttpExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        tracing::trace!(
            "HttpExec::execute called for partition {}, total partitions: {}",
            partition,
            self.partitions.len()
        );

        let exec = Arc::new(self.clone());
        let provider = Arc::clone(&self.provider);
        let schema = Arc::clone(&self.projected_schema);
        let trace_parent = ForwardedTraceParent::from_task_context(&context);
        // Every response body this partition reads is charged to the query's memory pool.
        let memory_pool = Arc::clone(context.memory_pool());
        let completion = self
            .completion
            .as_ref()
            .map(|token| token.start(partition, self.limit.is_some()));
        let progress = completion
            .as_ref()
            .map(completeness::CompletionGuard::progress);

        if provider.is_paginated() {
            let (path, query, body, request_headers) = self.partitions[partition].clone();
            let limit = self.limit;

            let initial_state = PaginationState {
                page: 0,
                next_info: None,
                rows_fetched: 0,
                path,
                query,
                body,
                request_headers,
                limit,
                done: false,
                last_page_path: None,
                last_page_query: None,
                recent_page_urls: VecDeque::new(),
            };

            let stream = futures::stream::try_unfold(initial_state, move |mut state| {
                let exec = Arc::clone(&exec);
                let provider = Arc::clone(&provider);
                let progress = progress.clone();
                let trace_parent = trace_parent.clone();
                let memory_pool = Arc::clone(&memory_pool);

                async move {
                    loop {
                        if state.done {
                            return Ok::<_, DataFusionError>(None);
                        }

                        let config = provider.pagination.as_ref().ok_or_else(|| {
                            DataFusionError::Internal("Pagination config missing".to_string())
                        })?;

                        if let Some(max_pages) = config.max_pages
                            && state.page >= max_pages
                        {
                            if let Some(progress) = &progress {
                                progress.truncated();
                            }
                            tracing::warn!(
                                "HTTP pagination reached the configured safety limit of {} pages. Increase `pagination_max_pages` to fetch additional pages.",
                                max_pages
                            );
                            return Ok(None);
                        }

                        if let Some(limit) = state.limit
                            && state.rows_fetched >= limit
                        {
                            return Ok(None);
                        }

                        let page_limit = state.limit.map(|l| l.saturating_sub(state.rows_fetched));

                        // Fetch this page
                        let fetch_result = if state.page == 0 {
                            let path_val = state.path.clone().unwrap_or_default();
                            let merged_query = if let Some(ref template) = config.query_params {
                                let page_size = config.page_size.unwrap_or(0);
                                let expanded =
                                    expand_query_params_template(template, 0, page_size)?;
                                Some(merge_base_and_partition_queries_with_override(
                                    provider.base_url.query(),
                                    state.query.as_deref(),
                                    &expanded,
                                ))
                            } else {
                                merge_base_and_partition_queries(
                                    provider.base_url.query(),
                                    state.query.as_deref(),
                                )
                            };
                            let request_url = provider
                                .build_request_url(&path_val, merged_query.as_deref())
                                .map_err(DataFusionError::from)?;
                            record_pagination_request_url(&mut state, &request_url)
                                .map_err(DataFusionError::from)?;
                            state.last_page_path = state.path.clone();
                            state.last_page_query = merged_query.clone();
                            let body_val = state.body.as_deref();
                            provider
                                .get_response(
                                    &path_val,
                                    merged_query.as_deref(),
                                    body_val,
                                    state.request_headers.as_deref(),
                                    trace_parent.as_ref(),
                                    &memory_pool,
                                )
                                .await
                                .map_err(DataFusionError::from)?
                        } else {
                            if let Some(progress) = &progress {
                                progress.followed_page();
                            }
                            let parsed_request_headers = state
                                .request_headers
                                .as_deref()
                                .map(|headers| provider.parse_request_headers(headers))
                                .transpose()
                                .map_err(DataFusionError::from)?;

                            // Subsequent pages bypass the HTTP cache intentionally:
                            // each page has unique content that shouldn't be cached
                            // under the same key as the base request.
                            match state.next_info.clone() {
                                Some(NextPageInfo::Url(url)) => {
                                    if let Some((globset, patterns)) = &provider.allowed_paths
                                        && !globset.is_match(url.path())
                                    {
                                        return Err(DataFusionError::External(Box::new(
                                            Error::Pagination {
                                                message: format!(
                                                    "Next page URL path '{}' does not match any allowed path patterns: [{}]. Update 'allowed_request_paths' to include a matching pattern.",
                                                    url.path(),
                                                    patterns
                                                        .iter()
                                                        .map(|p| format!("'{p}'"))
                                                        .collect::<Vec<_>>()
                                                        .join(", ")
                                                ),
                                            },
                                        )));
                                    }
                                    record_pagination_request_url(&mut state, &url)
                                        .map_err(DataFusionError::from)?;
                                    state.last_page_path = Some(url.path().to_string());
                                    state.last_page_query = url.query().map(ToString::to_string);
                                    provider
                                        .perform_request_with_retry(
                                            url,
                                            state.body.as_deref(),
                                            parsed_request_headers.as_ref(),
                                            trace_parent.as_ref(),
                                            &format!("page_{}", state.page),
                                            &memory_pool,
                                        )
                                        .await
                                        .map_err(DataFusionError::from)?
                                }
                                Some(NextPageInfo::Token(token)) => {
                                    let path_val = state.path.as_deref().unwrap_or("");
                                    let token_param =
                                        config.token_param.as_deref().unwrap_or("cursor");
                                    let base_query = provider.base_url.query();
                                    let merged_query = merge_queries(
                                        base_query,
                                        state.query.as_deref(),
                                        token_param,
                                        &token,
                                    );
                                    state.last_page_path = state.path.clone();
                                    state.last_page_query = Some(merged_query.clone());
                                    let url = provider
                                        .build_request_url(path_val, Some(&merged_query))
                                        .map_err(DataFusionError::from)?;
                                    record_pagination_request_url(&mut state, &url)
                                        .map_err(DataFusionError::from)?;
                                    provider
                                        .perform_request_with_retry(
                                            url,
                                            state.body.as_deref(),
                                            parsed_request_headers.as_ref(),
                                            trace_parent.as_ref(),
                                            &format!("page_{}", state.page),
                                            &memory_pool,
                                        )
                                        .await
                                        .map_err(DataFusionError::from)?
                                }
                                Some(NextPageInfo::QueryParams { page }) => {
                                    let path_val = state.path.as_deref().unwrap_or("");
                                    let template = config.query_params.as_deref().unwrap_or("");
                                    let page_size = config.page_size.unwrap_or(0);
                                    let expanded =
                                        expand_query_params_template(template, page, page_size)?;
                                    let merged_query =
                                        merge_base_and_partition_queries_with_override(
                                            provider.base_url.query(),
                                            state.query.as_deref(),
                                            &expanded,
                                        );
                                    state.last_page_path = state.path.clone();
                                    state.last_page_query = Some(merged_query.clone());
                                    let url = provider
                                        .build_request_url(path_val, Some(&merged_query))
                                        .map_err(DataFusionError::from)?;
                                    record_pagination_request_url(&mut state, &url)
                                        .map_err(DataFusionError::from)?;
                                    provider
                                        .perform_request_with_retry(
                                            url,
                                            state.body.as_deref(),
                                            parsed_request_headers.as_ref(),
                                            trace_parent.as_ref(),
                                            &format!("page_{}", state.page),
                                            &memory_pool,
                                        )
                                        .await
                                        .map_err(DataFusionError::from)?
                                }
                                None => {
                                    return Err(DataFusionError::Internal(
                                        "page > 0 but no next page info".to_string(),
                                    ));
                                }
                            }
                        };

                        // Parse response JSON once for both next-page and data extraction
                        let parsed_json = if config.next_pointer.is_some()
                            || config.data_pointer.is_some()
                        {
                            Some(
                                    serde_json::from_str::<serde_json::Value>(
                                        &fetch_result.content,
                                    )
                                    .map_err(|source| {
                                        let pointers: Vec<&str> = [
                                            config.next_pointer.as_deref(),
                                            config.data_pointer.as_deref(),
                                        ]
                                        .into_iter()
                                        .flatten()
                                        .collect();
                                        DataFusionError::Execution(format!(
                                            "Failed to parse paginated HTTP response as JSON for pointer(s) {pointers:?}: {source}"
                                        ))
                                    })?,
                                )
                        } else {
                            None
                        };

                        // Extract next page info first (before checking rows)
                        let next_info = extract_next_page_info(
                            parsed_json.as_ref(),
                            &fetch_result.response_headers,
                            config,
                            &provider.base_url,
                            state.page,
                        )
                        .map_err(DataFusionError::from)?;

                        // Extract data rows using data_pointer if configured
                        let content_rows = extract_page_data(
                            &fetch_result.content,
                            parsed_json.as_ref(),
                            config,
                            page_limit,
                        )?;

                        // Update pagination state
                        state.page += 1;
                        state.next_info = next_info;
                        if state.next_info.is_none() {
                            state.done = true;
                        }

                        // Query-param pagination stop condition: fewer rows than page_size = last page
                        if config.query_params.is_some()
                            && config
                                .page_size
                                .is_some_and(|page_size| content_rows.len() < page_size)
                        {
                            state.done = true;
                        }

                        // Skip empty pages internally — loop again instead of yielding.
                        // An empty page is ambiguous the same way a non-paginated empty
                        // body is (see `create_batch_from_rows`): a retryable status
                        // (5xx/429) with no rows means this page carries an origin
                        // failure, not a legitimate end of data, and `state.done` being
                        // true for it — the common case, since a failed page usually
                        // carries no valid `next` link either — would otherwise let
                        // pagination end the stream with `Ok(None)` before this fetch's
                        // status is ever checked, bypassing `create_batch_from_rows`
                        // entirely.
                        if content_rows.is_empty() {
                            if HttpTableProvider::is_retryable_status(fetch_result.response_status)
                            {
                                return Err(if fetch_result.response_status == 429 {
                                    Error::RateLimited {
                                        message: "the origin answered 429 Too Many Requests \
                                            with an empty body"
                                            .to_string(),
                                    }
                                } else {
                                    exec.provider.error_response(fetch_result.response_status)
                                }
                                .into());
                            }
                            if state.done {
                                return Ok(None);
                            }
                            continue;
                        }

                        let num_rows = content_rows.len();
                        // `pagination_query_params` adds to every page's query, the first one
                        // too. A page that kept every parameter of the query the scan asked for
                        // carries that query, which a `request_query` filter compares against.
                        let row_query =
                            match (state.query.as_deref(), state.last_page_query.as_deref()) {
                                (Some(asked), Some(page))
                                    if config.query_params.is_some()
                                        && query_keeps_params(page, asked) =>
                                {
                                    Some(asked)
                                }
                                (_, page) => page,
                            };
                        let batch = exec.create_batch_from_rows(
                            state.last_page_path.as_deref(),
                            row_query,
                            state.body.as_deref(),
                            state.request_headers.as_deref(),
                            &content_rows,
                            &fetch_result,
                        )?;

                        if HttpTableProvider::is_retryable_status(fetch_result.response_status) {
                            if let Some(progress) = &progress {
                                progress.failed();
                            }
                            MetricBuilder::new(&exec.metrics)
                                .counter(crate::HTTP_TRANSIENT_FAILURE_METRIC_NAME, partition)
                                .add(1);
                        }

                        state.rows_fetched += num_rows;

                        tracing::debug!(
                            "Pagination page {}: {} rows fetched, total so far: {}",
                            state.page - 1,
                            num_rows,
                            state.rows_fetched
                        );

                        return Ok(Some((batch, state)));
                    }
                }
            });

            let stream_adapter = RecordBatchStreamAdapter::new(schema, stream);
            Ok(completeness::track(Box::pin(stream_adapter), completion))
        } else {
            // Non-paginated: single fetch
            let stream = futures::stream::once(async move {
                tracing::trace!("Fetching partition {}", partition);
                let batch = exec
                    .fetch_and_create_batch(
                        &provider,
                        partition,
                        trace_parent.as_ref(),
                        &memory_pool,
                    )
                    .await?;
                if batch
                    .schema()
                    .metadata()
                    .get(crate::HTTP_RESPONSE_STATUS_METADATA_KEY)
                    .and_then(|status| status.parse::<u16>().ok())
                    .is_some_and(HttpTableProvider::is_retryable_status)
                    && let Some(progress) = &progress
                {
                    progress.failed();
                }
                tracing::trace!(
                    "Yielding batch for partition {}: {} rows",
                    partition,
                    batch.num_rows()
                );
                Ok(batch)
            });

            let stream_adapter = RecordBatchStreamAdapter::new(schema, stream);
            Ok(completeness::track(Box::pin(stream_adapter), completion))
        }
    }
}

// --- Pagination types and helpers ---

#[derive(Clone, Debug)]
enum NextPageInfo {
    /// Full URL for the next page.
    Url(Url),
    /// Cursor/token to add as a query parameter.
    Token(String),
    /// Client-driven query-parameter pagination; carries the next page number.
    QueryParams { page: usize },
}

struct PaginationState {
    page: usize,
    next_info: Option<NextPageInfo>,
    rows_fetched: usize,
    path: Option<String>,
    query: Option<String>,
    body: Option<String>,
    request_headers: Option<String>,
    limit: Option<usize>,
    done: bool,
    /// The actual path/query used for the most recent page fetch.
    /// Used to populate accurate `request_path`/`request_query` columns.
    last_page_path: Option<String>,
    last_page_query: Option<String>,
    recent_page_urls: VecDeque<String>,
}

const REQUEST_PATH_DOT_SEGMENT_MESSAGE: &str = "The 'request_path' value contains a '.' or '..' segment, including a percent-encoded one such as '%2e%2e', which is not allowed for security reasons. Remove the segment from the path.";

const REQUEST_PATH_REWRITTEN_MESSAGE: &str = "The 'request_path' value would be changed before the request is sent, because URLs cannot contain tabs or newlines and treat '\\' as '/'. Remove those characters, using '/' to separate path segments.";

const REQUEST_PATH_RELATIVE_MESSAGE: &str =
    "The 'request_path' value must start with '/', such as '/api/endpoint'.";

const REQUEST_PATH_DOUBLE_DOT_MESSAGE: &str = "The 'request_path' value contains '..', which is not allowed for security reasons. Remove it from the path.";

/// Rejects a `request_path` the HTTP request would not send as written.
///
/// `allowed_request_paths` is matched against the path as written, but the request goes to
/// the path `Url::set_path` produces, and WHATWG URL parsing resolves percent-encoded dot
/// segments (`%2e%2e`, `.%2e`), removes tabs and newlines, and turns `\` into `/`. Each of
/// these lets a path that matches an allowed pattern reach one that does not, or climb out
/// of the path in the dataset's `from` URL. Comparing the decoded path before and after
/// parsing catches every such rewrite rather than a list of known encodings. The segment
/// check also rejects a dot segment behind an encoded slash (`%2e%2e%2fadmin`), which the
/// URL parser leaves alone but an origin that decodes `%2f` before routing would resolve.
///
/// The messages do not repeat the value: a path can carry identifiers or tokens, and these
/// errors reach logs and query history.
fn ensure_request_path_is_sent_as_written(raw: &str, base_url: &Url) -> Result<()> {
    let decoded = percent_encoding::percent_decode_str(raw).decode_utf8_lossy();
    if decoded
        .split(['/', '\\'])
        .any(|segment| segment == "." || segment == "..")
    {
        return Err(Error::FilterRejected {
            message: REQUEST_PATH_DOT_SEGMENT_MESSAGE.to_string(),
        });
    }

    // Only the request path is compared, so replacing the base path here is deliberate: the
    // base path is joined in front of an accepted value, which cannot remove a segment of it.
    let mut url = base_url.clone();
    url.set_path(raw);
    if percent_encoding::percent_decode_str(url.path()).decode_utf8_lossy() != decoded {
        return Err(Error::FilterRejected {
            message: REQUEST_PATH_REWRITTEN_MESSAGE.to_string(),
        });
    }

    Ok(())
}

fn pagination_request_label(url: &Url) -> String {
    format!(
        "http-pagination-request:{:016x}",
        request_digest(&url.as_str())
    )
}

fn record_pagination_request_url(state: &mut PaginationState, url: &Url) -> Result<()> {
    let request_url = url.as_str().to_string();
    ensure!(
        !state.recent_page_urls.contains(&request_url),
        PaginationSnafu {
            message: format!(
                "HTTP pagination detected a repeated next page request ({}). The connector stopped before fetching duplicate rows. Check pagination_next_pointer, pagination_link_header, pagination_token_param, or pagination_query_params.",
                pagination_request_label(url)
            )
        }
    );
    state.recent_page_urls.push_back(request_url);
    if state.recent_page_urls.len() > PAGINATION_REPEAT_DETECTION_WINDOW {
        state.recent_page_urls.pop_front();
    }
    Ok(())
}

/// Resolve a next-page URL string (absolute or relative) against the base URL
/// and validate same-origin for SSRF protection.
fn resolve_and_validate_url(raw: &str, base_url: &Url, context: &str) -> Result<Url> {
    // Try absolute first, fall back to resolving relative against base
    let resolved = Url::parse(raw)
        .or_else(|_| base_url.join(raw))
        .map_err(|e| Error::Pagination {
            message: format!("Invalid next page URL in {context}: '{raw}': {e}"),
        })?;
    if resolved.origin() != base_url.origin() {
        return Err(Error::Pagination {
            message: format!(
                "{context} URL origin '{}' does not match base URL origin '{}'. The next page URL must stay on the same origin.",
                endpoint_label(&resolved),
                endpoint_label(base_url),
            ),
        });
    }
    Ok(resolved)
}

/// Extract the next page info from an HTTP response body and/or headers.
///
/// When `next_pointer` finds an explicit termination signal (null or empty string),
/// pagination stops immediately. When the pointer path is missing from the response,
/// we fall through to check the `Link` header (if configured) before giving up.
///
/// In query-params mode, always returns `QueryParams { page: current_page + 1 }`;
/// the stop condition (row count < `page_size`) is checked separately in the loop.
fn extract_next_page_info(
    parsed_json: Option<&serde_json::Value>,
    response_headers: &[(String, String)],
    config: &PaginationConfig,
    base_url: &Url,
    current_page: usize,
) -> Result<Option<NextPageInfo>> {
    // Query-param pagination: always return next page; stop is checked by row count
    if config.query_params.is_some() {
        return Ok(Some(NextPageInfo::QueryParams {
            page: current_page + 1,
        }));
    }

    // Try response body JSON pointer first
    if let Some(ref pointer) = config.next_pointer {
        let parsed = parsed_json.ok_or_else(|| Error::Pagination {
            message: format!("JSON not parsed but next_pointer '{pointer}' is configured"),
        })?;

        if let Some(value) = parsed.pointer(pointer) {
            match value {
                serde_json::Value::String(next_str) if !next_str.is_empty() => {
                    if config.token_param.is_some() {
                        return Ok(Some(NextPageInfo::Token(next_str.clone())));
                    }
                    let next_url = resolve_and_validate_url(
                        next_str,
                        base_url,
                        &format!("JSON pointer '{pointer}'"),
                    )?;
                    return Ok(Some(NextPageInfo::Url(next_url)));
                }
                serde_json::Value::Number(n) => {
                    // Numeric values (e.g. page numbers) are only valid in token mode.
                    let token = n.to_string();
                    if config.token_param.is_some() {
                        return Ok(Some(NextPageInfo::Token(token)));
                    }
                    return PaginationSnafu {
                        message: format!(
                            "Failed to extract pagination value from JSON pointer '{pointer}': numeric values require 'pagination_token_param' to be configured"
                        ),
                    }
                    .fail();
                }
                serde_json::Value::Null | serde_json::Value::String(_) => {
                    // Null or empty string is an explicit end of pagination.
                    return Ok(None);
                }
                _ => {
                    return PaginationSnafu {
                        message: format!(
                            "Failed to extract pagination value from JSON pointer '{pointer}': expected a string, number, or null"
                        ),
                    }
                    .fail();
                }
            }
        }
        // Pointer path not found in response — fall through to Link header
        // (the API may not include the field on the last page)
    }

    // Try HTTP Link header with rel="next"
    if config.use_link_header {
        for (name, value) in response_headers {
            if name.eq_ignore_ascii_case("link")
                && let Some(next_url_str) = parse_link_header_next(value)
            {
                let next_url = resolve_and_validate_url(&next_url_str, base_url, "Link header")?;
                return Ok(Some(NextPageInfo::Url(next_url)));
            }
        }
    }

    Ok(None)
}

/// Split a Link header value on a delimiter only when it appears at the
/// top level — outside `<...>` URI references and `"..."` quoted strings.
fn split_link_header_top_level(value: &str, delimiter: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut in_angle = false;
    let mut in_quotes = false;
    let mut escaped = false;

    for (idx, ch) in value.char_indices() {
        if in_quotes {
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                '\\' => escaped = true,
                '"' => in_quotes = false,
                _ => {}
            }
            continue;
        }

        match ch {
            '"' => in_quotes = true,
            '<' => in_angle = true,
            '>' => in_angle = false,
            _ if ch == delimiter && !in_angle => {
                parts.push(value[start..idx].trim());
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }

    parts.push(value[start..].trim());
    parts
}

/// Parse an HTTP `Link` header to find a URI with `rel="next"`.
/// Handles quoted (`rel="next"`), single-quoted (`rel='next'`), and
/// unquoted (`rel=next`) forms, as well as multi-value rel lists
/// (e.g., `rel="next prev"`).
///
/// Splits on commas and semicolons only at the top level (outside `<...>`
/// and `"..."`) so that URIs containing commas are handled correctly per
/// RFC 8288.
fn parse_link_header_next(header_value: &str) -> Option<String> {
    for link in split_link_header_top_level(header_value, ',') {
        let link = link.trim();
        if !link.starts_with('<') {
            continue;
        }

        let end = link.find('>')?;
        let url_part = &link[1..end];
        let params = link[end + 1..].trim();

        let is_next = split_link_header_top_level(params, ';')
            .into_iter()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .any(|param| {
                let Some((name, value)) = param.split_once('=') else {
                    return false;
                };
                if !name.trim().eq_ignore_ascii_case("rel") {
                    return false;
                }
                let value = value.trim().trim_matches('"').trim_matches('\'');
                value
                    .split_whitespace()
                    .any(|relation| relation.eq_ignore_ascii_case("next"))
            });

        if is_next {
            return Some(url_part.to_string());
        }
    }
    None
}

/// Extract data rows from a page response, using `data_pointer` if configured.
fn extract_page_data(
    content: &str,
    parsed_json: Option<&serde_json::Value>,
    config: &PaginationConfig,
    limit: Option<usize>,
) -> DataFusionResult<Vec<String>> {
    if let Some(ref pointer) = config.data_pointer {
        let json = parsed_json.ok_or_else(|| {
            DataFusionError::Execution(format!(
                "JSON not parsed but data_pointer '{pointer}' is configured"
            ))
        })?;

        let data = json.pointer(pointer).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "Failed to extract paginated HTTP response data: configured data pointer '{pointer}' was not found in the response"
            ))
        })?;

        if let Some(arr) = data.as_array() {
            return Ok(arr
                .iter()
                .take(limit.unwrap_or(usize::MAX))
                .map(std::string::ToString::to_string)
                .collect());
        }
        if config.data_map_to_array
            && let Some(obj) = data.as_object()
        {
            return Ok(obj
                .values()
                .take(limit.unwrap_or(usize::MAX))
                .map(std::string::ToString::to_string)
                .collect());
        }
        // Not an array (and not a map-to-array) — return as a single row
        return Ok(vec![data.to_string()]);
    }

    // No data_pointer — use normal parse_content logic
    Ok(parse_content_with_map_to_array(
        content,
        limit,
        config.data_map_to_array,
    ))
}

/// Like `HttpExec::parse_content` but when `data_map_to_array` is `true`,
/// a top-level JSON object has its values extracted as rows.
fn parse_content_with_map_to_array(
    content: &str,
    limit: Option<usize>,
    data_map_to_array: bool,
) -> Vec<String> {
    if data_map_to_array {
        let trimmed = content.trim();
        if let Ok(serde_json::Value::Object(map)) =
            serde_json::from_str::<serde_json::Value>(trimmed)
        {
            return map
                .values()
                .take(limit.unwrap_or(usize::MAX))
                .map(std::string::ToString::to_string)
                .collect();
        }
    }
    HttpExec::parse_content(content, limit)
}

/// Merge base URL query params, partition query params, and a pagination token
/// into a single query string. Base URL params come first, then partition params
/// (overriding any base duplicates), then the token param (overriding any existing).
/// Merge base URL query params with partition query params.
/// Partition params override base params with the same key.
/// Returns `None` if both inputs are `None`.
fn merge_base_and_partition_queries(
    base_query: Option<&str>,
    partition_query: Option<&str>,
) -> Option<String> {
    if base_query.is_none() && partition_query.is_none() {
        return None;
    }

    let mut pairs: Vec<(String, String)> = Vec::new();

    if let Some(base) = base_query {
        pairs.extend(
            url::form_urlencoded::parse(base.as_bytes())
                .map(|(k, v)| (k.into_owned(), v.into_owned())),
        );
    }

    if let Some(partition) = partition_query {
        for (key, value) in url::form_urlencoded::parse(partition.as_bytes()) {
            let key_str: &str = &key;
            pairs.retain(|(k, _)| k != key_str);
            pairs.push((key.into_owned(), value.into_owned()));
        }
    }

    Some(
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish(),
    )
}

fn merge_queries(
    base_query: Option<&str>,
    partition_query: Option<&str>,
    token_param: &str,
    token: &str,
) -> String {
    let override_params = url::form_urlencoded::Serializer::new(String::new())
        .append_pair(token_param, token)
        .finish();
    merge_base_and_partition_queries_with_override(base_query, partition_query, &override_params)
}

/// Expand `{offset}`, `{limit}`, and `{page}` variables in a query-param template.
fn expand_query_params_template(
    template: &str,
    page: usize,
    page_size: usize,
) -> DataFusionResult<String> {
    let offset = page.checked_mul(page_size).ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Pagination offset overflow: page ({page}) * page_size ({page_size}) exceeds maximum"
        ))
    })?;
    Ok(template
        .replace("{offset}", &offset.to_string())
        .replace("{limit}", &page_size.to_string())
        .replace("{page}", &page.to_string()))
}

/// Whether `query` has every parameter of `params`, each with the same value.
fn query_keeps_params(query: &str, params: &str) -> bool {
    let pairs: Vec<_> = url::form_urlencoded::parse(query.as_bytes()).collect();
    url::form_urlencoded::parse(params.as_bytes()).all(|pair| pairs.contains(&pair))
}

/// Merge base + partition queries, then override with additional query params.
/// Override params replace any base/partition params with the same key.
fn merge_base_and_partition_queries_with_override(
    base_query: Option<&str>,
    partition_query: Option<&str>,
    override_params: &str,
) -> String {
    let merged = merge_base_and_partition_queries(base_query, partition_query).unwrap_or_default();

    let mut pairs: Vec<(String, String)> = url::form_urlencoded::parse(merged.as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();

    for (key, value) in url::form_urlencoded::parse(override_params.as_bytes()) {
        let key_str: &str = &key;
        pairs.retain(|(k, _)| k != key_str);
        pairs.push((key.into_owned(), value.into_owned()));
    }

    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

impl HttpTableProvider {
    /// The `allowed_request_paths` patterns, for a log line: the compiled `GlobSet`'s
    /// `Debug` is its automaton, dozens of lines long.
    fn allowed_path_patterns(&self) -> Option<&[String]> {
        self.allowed_paths
            .as_ref()
            .map(|(_, patterns)| patterns.as_slice())
    }

    /// Extract request partition values from filters.
    ///
    /// Path, query, body, and header filters are all used to build the partition
    /// cross product, with each unique combination producing a separate HTTP
    /// request partition.
    fn extract_partitions(&self, filters: &[Expr]) -> DataFusionResult<Vec<PartitionSpec>> {
        tracing::trace!(
            "extract_partitions called with {} filters, allowed_paths={:?}, allow_query_filters={}, allow_body_filters={}, allow_header_filters={}",
            filters.len(),
            self.allowed_path_patterns(),
            self.request_filter_options
                .is_enabled(RequestFilterKind::Query),
            self.request_filter_options
                .is_enabled(RequestFilterKind::Body),
            self.request_filter_options
                .is_enabled(RequestFilterKind::Headers)
        );

        let mut accumulator = PartitionAccumulator::new();

        for filter in filters {
            self.extract_filter_values(filter, &mut accumulator)
                .map_err(DataFusionError::from)?;
        }

        tracing::trace!(
            "After processing filters: has_path_filter={}, has_query_filter={}, has_body_filter={}, has_header_filter={}",
            accumulator.has_filter(RequestFilterKind::Path),
            accumulator.has_filter(RequestFilterKind::Query),
            accumulator.has_filter(RequestFilterKind::Body),
            accumulator.has_filter(RequestFilterKind::Headers)
        );

        let partition_values = accumulator.finalize();

        tracing::trace!(
            "After finalize: {} paths, {} queries, {} bodies, {} header sets",
            partition_values.paths.len(),
            partition_values.queries.len(),
            partition_values.bodies.len(),
            partition_values.headers.len()
        );

        self.ensure_request_partition_count(
            partition_values.paths.len(),
            partition_values.queries.len(),
            partition_values.bodies.len(),
            partition_values.headers.len(),
        )?;

        let mut partitions = vec![];
        for p in &partition_values.paths {
            for q in &partition_values.queries {
                for b in &partition_values.bodies {
                    for h in &partition_values.headers {
                        partitions.push((
                            if p.is_empty() { None } else { Some(p.clone()) },
                            q.clone(),
                            b.clone(),
                            h.clone(),
                        ));
                    }
                }
            }
        }

        Ok(partitions)
    }

    fn extract_filter_values(
        &self,
        filter: &Expr,
        accumulator: &mut PartitionAccumulator,
    ) -> Result<()> {
        match filter {
            Expr::BinaryExpr(expr) => self.handle_binary_expr(expr, accumulator),
            Expr::InList(in_list) => self.handle_in_list(in_list, accumulator),
            _ => Ok(()),
        }
    }

    fn handle_binary_expr(
        &self,
        expr: &BinaryExpr,
        accumulator: &mut PartitionAccumulator,
    ) -> Result<()> {
        match expr.op {
            Operator::Eq => self.handle_equality_expr(expr, accumulator),
            Operator::And => {
                self.extract_filter_values(expr.left.as_ref(), accumulator)?;
                self.extract_filter_values(expr.right.as_ref(), accumulator)
            }
            Operator::Or => {
                // OR within a single HTTP virtual filter column is treated as
                // an IN list (alternative values). OR across different
                // columns would be silently rewritten as a cross product
                // (AND) by the partition accumulator, causing the connector
                // to issue combined HTTP requests instead of separate ones.
                // Reject the cross-column case explicitly. (Note: SQL
                // `IN (...)` is sometimes pre-rewritten by DataFusion into a
                // chain of OR-of-equality, which is why same-column OR must
                // still be accepted.)
                let mut columns = HashSet::new();
                Self::collect_http_filter_columns(expr.left.as_ref(), &mut columns);
                Self::collect_http_filter_columns(expr.right.as_ref(), &mut columns);
                if columns.len() > 1 {
                    let mut names: Vec<&str> = columns.into_iter().collect();
                    names.sort_unstable();
                    return Err(Error::FilterRejected {
                        message: format!(
                            "OR across different HTTP filter columns ({}) is not supported because the connector would otherwise issue combined HTTP requests instead of separate ones. Use IN (...) to enumerate values on a single column, or run separate queries (e.g. UNION ALL) for alternative requests.",
                            names.join(", ")
                        ),
                    });
                }
                self.extract_filter_values(expr.left.as_ref(), accumulator)?;
                self.extract_filter_values(expr.right.as_ref(), accumulator)
            }
            _ => Ok(()),
        }
    }

    /// Walk an expression tree and collect the names of any HTTP virtual
    /// filter columns (`request_path`, `request_query`, `request_body`,
    /// `request_headers`) referenced anywhere inside it.
    fn collect_http_filter_columns(expr: &Expr, columns: &mut HashSet<&'static str>) {
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, right, .. }) => {
                Self::collect_http_filter_columns(left.as_ref(), columns);
                Self::collect_http_filter_columns(right.as_ref(), columns);
            }
            Expr::InList(in_list) => {
                Self::collect_http_filter_columns(in_list.expr.as_ref(), columns);
            }
            Expr::Column(column) => {
                if let Some(static_name) = match column.name.as_str() {
                    "request_path" => Some("request_path"),
                    "request_query" => Some("request_query"),
                    "request_body" => Some("request_body"),
                    "request_headers" => Some("request_headers"),
                    _ => None,
                } {
                    columns.insert(static_name);
                }
            }
            _ => {}
        }
    }

    fn handle_equality_expr(
        &self,
        expr: &BinaryExpr,
        accumulator: &mut PartitionAccumulator,
    ) -> Result<()> {
        if let Expr::Column(column) = expr.left.as_ref()
            && let Expr::Literal(ScalarValue::Utf8(Some(value)), _) = expr.right.as_ref()
        {
            self.apply_literal_filter(column.name.as_str(), value, accumulator)?;
        }
        Ok(())
    }

    fn handle_in_list(
        &self,
        in_list: &InList,
        accumulator: &mut PartitionAccumulator,
    ) -> Result<()> {
        if let Expr::Column(column) = in_list.expr.as_ref()
            && matches!(
                column.name.as_str(),
                "request_path" | "request_query" | "request_body" | "request_headers"
            )
        {
            for expr in &in_list.list {
                if let Expr::Literal(ScalarValue::Utf8(Some(value)), _) = expr {
                    self.apply_literal_filter(column.name.as_str(), value, accumulator)?;
                }
            }
        }
        Ok(())
    }

    fn apply_literal_filter(
        &self,
        column_name: &str,
        value: &str,
        accumulator: &mut PartitionAccumulator,
    ) -> Result<()> {
        tracing::trace!(
            "apply_literal_filter: column={column_name}, value={}",
            request_value_label(value)
        );
        match column_name {
            "request_path" => {
                let normalized = self.ensure_allowed_path(value)?;
                tracing::trace!(
                    "Path filter validated and normalized: {}",
                    request_value_label(&normalized)
                );
                accumulator.record_path(normalized);
            }
            "request_query" => {
                let normalized = self.ensure_allowed_query(value)?;
                tracing::trace!(
                    "Query filter validated and normalized: {}",
                    request_value_label(&normalized)
                );
                accumulator.record_query(normalized);
            }
            "request_body" => {
                let normalized = self.ensure_allowed_body(value)?;
                tracing::trace!(
                    "Body filter validated and normalized: {}",
                    request_value_label(&normalized)
                );
                accumulator.record_body(normalized);
            }
            "request_headers" => {
                let normalized = self.ensure_allowed_headers(value)?;
                tracing::trace!(
                    "Header filter validated: {}",
                    request_value_label(&normalized)
                );
                accumulator.record_headers(normalized);
            }
            _ => {
                tracing::debug!("Ignoring filter on column: {}", column_name);
            }
        }
        Ok(())
    }

    /// The values `filters` make this connector send for the request column
    /// `column` (`request_path`, `request_query` or `request_body`), in filter
    /// order. None means the request goes without one: the dataset's own path
    /// and query, and a GET rather than a POST.
    ///
    /// Follows the shapes `extract_filter_values` records a value from —
    /// `<column> = '<literal>'` and `<column> IN (<literals>)`, under any
    /// nesting of `AND`/`OR` — so a cache keyed on stored request values can
    /// tell which request a lookup will make. Other predicates (`<>`, `LIKE`,
    /// a literal on the left) record nothing.
    #[must_use]
    pub fn request_filter_values<'a>(filters: &'a [Expr], column: &str) -> Vec<&'a str> {
        fn walk<'a>(expr: &'a Expr, name: &str, values: &mut Vec<&'a str>) {
            match expr {
                Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                    Operator::Eq => {
                        if let (
                            Expr::Column(column),
                            Expr::Literal(ScalarValue::Utf8(Some(value)), _),
                        ) = (left.as_ref(), right.as_ref())
                            && column.name == name
                        {
                            values.push(value);
                        }
                    }
                    Operator::And | Operator::Or => {
                        walk(left, name, values);
                        walk(right, name, values);
                    }
                    _ => {}
                },
                Expr::InList(in_list) => {
                    if let Expr::Column(column) = in_list.expr.as_ref()
                        && column.name == name
                    {
                        values.extend(in_list.list.iter().filter_map(|item| match item {
                            Expr::Literal(ScalarValue::Utf8(Some(value)), _) => {
                                Some(value.as_str())
                            }
                            _ => None,
                        }));
                    }
                }
                _ => {}
            }
        }
        let mut values = Vec::new();
        for filter in filters {
            walk(filter, column, &mut values);
        }
        values
    }

    /// Check if a filter expression can be pushed down to HTTP requests
    /// Note: This returns true if the filter is on `request_path`, `request_query`, `request_body`, or `request_headers` columns.
    /// Actual validation (whether the feature is enabled/configured) happens in `extract_partitions` with user-friendly errors.
    fn can_pushdown_filter(filter: &Expr) -> bool {
        match filter {
            // Simple equality on request_path, request_query, or request_body
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op == Operator::Eq => {
                if let Expr::Column(col) = left.as_ref() {
                    if let Expr::Literal(ScalarValue::Utf8(Some(_value)), _) = right.as_ref() {
                        matches!(
                            col.name.as_str(),
                            "request_path" | "request_query" | "request_body" | "request_headers"
                        )
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            // IN list on request_path, request_query, or request_body
            Expr::InList(in_list) => {
                if let Expr::Column(col) = in_list.expr.as_ref() {
                    matches!(
                        col.name.as_str(),
                        "request_path" | "request_query" | "request_body" | "request_headers"
                    )
                } else {
                    false
                }
            }
            // OR/AND expressions - recursively check both sides
            Expr::BinaryExpr(BinaryExpr { left, op, right })
                if *op == Operator::Or || *op == Operator::And =>
            {
                Self::can_pushdown_filter(left) && Self::can_pushdown_filter(right)
            }
            _ => false,
        }
    }

    /// Validates a `request_path` filter value.
    ///
    /// Neither the log line nor the rejections repeat the value, for the reasons
    /// [`request_value_label`] gives; the caller who wrote the filter still has it.
    fn ensure_allowed_path(&self, raw: &str) -> Result<String> {
        tracing::debug!(
            "ensure_allowed_path called with raw={}, allowed_paths={:?}",
            request_value_label(raw),
            self.allowed_path_patterns()
        );

        if raw.is_empty() {
            return Err(Error::FilterRejected {
                message: "The 'request_path' filter cannot be empty. Provide a valid path starting with '/', such as '/api/endpoint'.".to_string(),
            });
        }
        if raw.len() > MAX_REQUEST_PATH_LENGTH {
            return Err(Error::FilterRejected {
                message: format!(
                    "The 'request_path' value is too long ({} characters). Maximum allowed length is {MAX_REQUEST_PATH_LENGTH} characters.",
                    raw.len()
                ),
            });
        }
        if !raw.starts_with('/') {
            return Err(Error::FilterRejected {
                message: REQUEST_PATH_RELATIVE_MESSAGE.to_string(),
            });
        }
        if raw.contains("..") {
            return Err(Error::FilterRejected {
                message: REQUEST_PATH_DOUBLE_DOT_MESSAGE.to_string(),
            });
        }
        ensure_request_path_is_sent_as_written(raw, &self.base_url)?;

        let Some((globset, patterns)) = &self.allowed_paths else {
            tracing::warn!("Path filter attempted but allowed_paths is None");
            return Err(Error::FilterRejected {
                message:
                    "Cannot filter by 'request_path' because path filtering is disabled for this dataset. To enable, add the 'allowed_request_paths' parameter with a comma-separated list of allowed path patterns in your dataset configuration."
                        .to_string(),
            });
        };

        if !globset.is_match(raw) {
            return Err(Error::FilterRejected {
                message: format!(
                    "The 'request_path' value does not match any allowed path patterns. Allowed patterns are: [{}]. Update the 'allowed_request_paths' parameter in your dataset configuration to include a matching pattern.",
                    patterns
                        .iter()
                        .map(|p| format!("'{p}'"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            });
        }

        Ok(raw.to_string())
    }

    fn ensure_allowed_query(&self, raw: &str) -> Result<String> {
        tracing::debug!(
            "ensure_allowed_query called with raw={}, allow_query_filters={}",
            request_value_label(raw),
            self.request_filter_options
                .is_enabled(RequestFilterKind::Query)
        );

        if !self
            .request_filter_options
            .is_enabled(RequestFilterKind::Query)
        {
            tracing::warn!("Query filter attempted but allow_query_filters is false");
            return Err(Error::FilterRejected {
                message:
                    "Cannot filter by 'request_query' because query filtering is disabled for this dataset. To enable, set the 'request_query_filters' parameter to 'enabled' in your dataset configuration.".to_string(),
            });
        }
        if raw.len() > self.request_filter_options.max_query_length {
            return Err(Error::FilterRejected {
                message: format!(
                    "The 'request_query' value is too long ({} characters). Maximum allowed length is {} characters. You can increase this limit using the 'max_request_query_length' parameter.",
                    raw.len(),
                    self.request_filter_options.max_query_length
                ),
            });
        }
        if raw.chars().any(char::is_control) {
            return Err(Error::FilterRejected {
                message: "The 'request_query' value contains control characters, which are not allowed for security reasons.".to_string(),
            });
        }

        let query = raw.strip_prefix('?').unwrap_or(raw);

        // We preserve the original query parameter order without sorting.
        // DataFusion's FilterExec uses the original filter value for matching:
        //   FilterExec: request_query@1 = q=test&page=1
        // If we sorted params to `page=1&q=test`, the stored data wouldn't match
        // the filter and queries would return no results.
        Ok(query.to_string())
    }

    fn ensure_allowed_body(&self, raw: &str) -> Result<String> {
        tracing::debug!(
            "ensure_allowed_body called with raw={}, allow_body_filters={}",
            request_value_label(raw),
            self.request_filter_options
                .is_enabled(RequestFilterKind::Body)
        );

        if !self
            .request_filter_options
            .is_enabled(RequestFilterKind::Body)
        {
            tracing::warn!("Body filter attempted but allow_body_filters is false");
            return Err(Error::FilterRejected {
                message:
                    "Cannot filter by 'request_body' because body filtering is disabled for this dataset. To enable, set the 'request_body_filters' parameter to 'enabled' in your dataset configuration.".to_string(),
            });
        }
        if raw.len() > self.request_filter_options.max_body_bytes {
            return Err(Error::FilterRejected {
                message: format!(
                    "The 'request_body' value is too large ({} bytes). Maximum allowed size is {} bytes. You can increase this limit using the 'max_request_body_bytes' parameter.",
                    raw.len(),
                    self.request_filter_options.max_body_bytes
                ),
            });
        }

        Ok(raw.to_string())
    }

    fn ensure_allowed_headers(&self, raw: &str) -> Result<String> {
        tracing::debug!(
            "ensure_allowed_headers called with allow_header_filters={}, bytes={}",
            self.request_filter_options
                .is_enabled(RequestFilterKind::Headers),
            raw.len()
        );

        if !self
            .request_filter_options
            .is_enabled(RequestFilterKind::Headers)
        {
            tracing::warn!("Header filter attempted but allow_header_filters is false");
            return Err(Error::FilterRejected {
                message:
                    "Cannot filter by 'request_headers' because header filtering is disabled for this dataset. To enable, set the 'request_header_filters' parameter to 'enabled' and configure 'request_header_allowlist' with the header names that may vary."
                        .to_string(),
            });
        }
        if raw.len() > self.request_filter_options.max_headers_length {
            return Err(Error::FilterRejected {
                message: format!(
                    "The 'request_headers' value is too large ({} bytes). Maximum allowed size is {} bytes. You can increase this limit using the 'max_request_headers_length' parameter.",
                    raw.len(),
                    self.request_filter_options.max_headers_length
                ),
            });
        }

        self.parse_request_headers(raw)?;
        Ok(raw.to_string())
    }

    fn parse_request_headers(&self, raw: &str) -> Result<HeaderMap> {
        let parsed = serde_json::from_str::<serde_json::Value>(raw).map_err(|e| {
            Error::FilterRejected {
                message: format!(
                    "The 'request_headers' value must be a JSON object with string header values. Failed to parse JSON: {e}"
                ),
            }
        })?;

        let serde_json::Value::Object(headers_object) = parsed else {
            return Err(Error::FilterRejected {
                message: "The 'request_headers' value must be a JSON object with string header values, such as '{\"x-sandbox-id\":\"sandbox-1\"}'.".to_string(),
            });
        };

        let mut headers = HeaderMap::new();
        for (name, value) in headers_object {
            let header_name = HeaderName::try_from(name.as_str()).map_err(|e| {
                Error::FilterRejected {
                    message: format!(
                        "The 'request_headers' object contains invalid HTTP header name '{name}': {e}"
                    ),
                }
            })?;

            if !self
                .request_filter_options
                .allowed_headers
                .contains(&header_name)
            {
                return Err(Error::FilterRejected {
                    message: format!(
                        "The 'request_headers' object contains header '{name}', which is not in request_header_allowlist. Add '{name}' to request_header_allowlist or remove it from the filter."
                    ),
                });
            }

            if self
                .auth
                .as_ref()
                .is_some_and(|auth| auth.header_name() == header_name)
            {
                return Err(Error::FilterRejected {
                    message: format!(
                        "The 'request_headers' object cannot set '{name}' when HTTP authentication is configured; that header carries the auth token. Remove '{name}' from request_headers or disable HTTP authentication.",
                        name = header_name.as_str(),
                    ),
                });
            }

            let Some(header_value) = value.as_str() else {
                return Err(Error::FilterRejected {
                    message: format!(
                        "The 'request_headers' value for header '{name}' must be a string."
                    ),
                });
            };

            let header_value = HeaderValue::from_str(header_value).map_err(|_| {
                Error::FilterRejected {
                    message: format!(
                        "The 'request_headers' value for header '{name}' is not a valid HTTP header value."
                    ),
                }
            })?;
            headers.insert(header_name, header_value);
        }

        Ok(headers)
    }

    fn ensure_request_partition_count(
        &self,
        path_count: usize,
        query_count: usize,
        body_count: usize,
        header_count: usize,
    ) -> Result<()> {
        let max = self.max_request_partitions;
        let partition_count = path_count
            .checked_mul(query_count)
            .and_then(|count| count.checked_mul(body_count))
            .and_then(|count| count.checked_mul(header_count));
        let (needed, fix) = match partition_count {
            Some(count) if count <= max => return Ok(()),
            Some(count) => (
                format!("{} requests", thousands(count)),
                format!("set `max_request_partitions: {count}` on the dataset"),
            ),
            None => (
                "more requests than can be counted".to_string(),
                "set `max_request_partitions` on the dataset".to_string(),
            ),
        };
        TooManyRequestsSnafu {
            message: format!(
                "Failed to plan the query on {} (https): its request filters combine into {needed}, more than the {} allowed. Use fewer request_path, request_query, request_body or request_headers values, or {fix}. See: https://spiceai.org/docs/components/data-connectors/https",
                self.dataset_subject(),
                thousands(max),
            ),
        }
        .fail()
    }
}

/// A pool with no limit, for tests whose responses are not about memory.
#[cfg(test)]
pub(crate) fn test_memory_pool() -> Arc<dyn MemoryPool> {
    Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default())
}

#[cfg(test)]
mod response_cache_tests {
    use super::{
        CacheKey, CachedResponse, HttpTableProvider, ResponseCache, build_response_cache,
        entry_weight,
    };
    use reqwest::Client;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};
    use url::Url;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// A provider pointed at `origin`, with acceleration off so the response
    /// cache is the thing under test.
    fn provider_for(origin: &MockServer) -> HttpTableProvider {
        HttpTableProvider::new(
            Url::parse(&origin.uri()).expect("the mock server's URI is a valid URL"),
            Client::new(),
            "json".to_string(),
            false,
        )
    }

    fn entry(body_bytes: usize, retain_for: Duration) -> CachedResponse {
        CachedResponse {
            content: Arc::new("x".repeat(body_bytes)),
            max_age: retain_for,
            detected_format: Some("json".to_string()),
            response_date: None,
            response_status: 200,
            response_headers: Arc::new(Vec::new()),
        }
    }

    fn key(id: usize) -> CacheKey {
        CacheKey {
            path: "/v1/messages".to_string(),
            query: Some(format!("id={id}")),
            body: None,
            request_headers: None,
        }
    }

    /// Settles the cache's deferred bookkeeping, which its size and count are
    /// reported from.
    async fn settle(cache: &ResponseCache) {
        cache.run_pending_tasks().await;
    }

    /// The budget is what makes this cache safe on a request-keyed workload,
    /// where the number of distinct keys is unbounded by construction.
    #[tokio::test]
    async fn insertion_past_the_budget_evicts_rather_than_growing() {
        let body = 4096;
        // Room for roughly four entries.
        let cache = build_response_cache(body * 4);

        for id in 0..200 {
            cache
                .insert(key(id), entry(body, Duration::from_mins(5)))
                .await;
        }
        settle(&cache).await;

        let budget = (body * 4) as u64;
        assert!(
            cache.weighted_size() <= budget,
            "the cache must stay inside its byte budget, but holds {} of {budget}",
            cache.weighted_size()
        );
        assert!(
            cache.entry_count() < 200,
            "200 distinct keys must not all be retained under a four-entry budget"
        );
    }

    /// Retention follows the window resolved at admission. Declining to *serve* a
    /// stale entry while keeping it is what let this cache hold every response a
    /// process ever fetched.
    #[tokio::test]
    async fn an_entry_past_its_window_is_not_served() {
        let cache = build_response_cache(1024 * 1024);
        // A zero window cannot contain any elapsed time, so this is already past
        // it — which is also how a `no-store` response is handed to its caller
        // without being kept.
        cache.insert(key(1), entry(4096, Duration::ZERO)).await;
        settle(&cache).await;

        assert!(
            cache.get(&key(1)).await.is_none(),
            "an entry past its retention window must not be served"
        );
    }

    /// The positive control for `an_entry_past_its_window_is_not_served`: inside
    /// its window an entry is served, and it is the entry stored under that key.
    #[tokio::test]
    async fn a_fresh_entry_is_served() {
        let cache = build_response_cache(1024 * 1024);
        cache
            .insert(key(1), entry(4096, Duration::from_mins(5)))
            .await;
        cache
            .insert(key(2), entry(1024, Duration::from_mins(5)))
            .await;
        settle(&cache).await;

        let served = cache
            .get(&key(1))
            .await
            .expect("an entry inside its retention window must be served");
        assert_eq!(
            *served.content,
            "x".repeat(4096),
            "the body stored under the key"
        );
        assert_eq!(served.response_status, 200);
        assert_eq!(served.max_age, Duration::from_mins(5));
        assert_eq!(served.detected_format.as_deref(), Some("json"));

        let other = cache
            .get(&key(2))
            .await
            .expect("a second fresh entry must be served too");
        assert_eq!(
            *other.content,
            "x".repeat(1024),
            "each key serves its own entry"
        );
    }

    /// Text can need more room than the body it is decoded from: windows-1252 0x80 is
    /// U+20AC, three bytes of UTF-8 for each byte received. The body and its text are
    /// held together while it is decoded, so a response needs room for both, and the
    /// pool is never held past its limit.
    #[tokio::test]
    async fn a_response_whose_text_outgrows_its_body_is_held_to_the_pool() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

        const BODY: usize = 1024 * 1024;
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/legacy"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "application/json; charset=windows-1252")
                    .insert_header("cache-control", "no-store")
                    .set_body_bytes(vec![0x80_u8; BODY]),
            )
            .mount(&origin)
            .await;
        let provider = provider_for(&origin);

        for limit in [3 * BODY - 1, 4 * BODY - 1] {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
            match provider
                .get_response("/legacy", None, None, None, None, &pool)
                .await
            {
                Ok(served) => panic!(
                    "a {BODY}-byte body decoding to {} bytes of text was held under a \
                     {limit}-byte limit; the pool holds {} bytes",
                    served.content.len(),
                    pool.reserved()
                ),
                Err(error) => {
                    let message = error.to_string();
                    assert!(
                        message
                            .contains("holding the decoded data would pass the query memory limit"),
                        "{message}"
                    );
                }
            }
            assert_eq!(pool.reserved(), 0, "a refused response holds nothing");
        }

        let limit = 4 * BODY;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let served = provider
            .get_response("/legacy", None, None, None, None, &pool)
            .await
            .expect("a pool with room for the body and its text holds the response");
        assert_eq!(served.content, "\u{20AC}".repeat(BODY));
        assert_eq!(pool.reserved(), served.content.len());
    }

    /// The invariant the admission path exists to hold: a response the origin
    /// refused to have stored is served to its caller and kept by nobody.
    ///
    /// Driven through `get_response` rather than asserted on
    /// `effective_retention`, because the claim is about *admission*. Deciding
    /// correctly and storing anyway is precisely the failure this guards.
    #[tokio::test]
    async fn a_no_store_response_is_served_but_never_admitted() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/report"))
            .respond_with(
                ResponseTemplate::new(200)
                    // A `max-age` beside `no-store` is the case that used to be
                    // cached in defiance of the directive.
                    .insert_header("cache-control", "no-store, max-age=600")
                    .set_body_string(r#"{"rows":1}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        let served = provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is still served to its caller");
        assert_eq!(served.content, r#"{"rows":1}"#);

        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "a no-store response must not be retained"
        );
        assert_eq!(
            provider.cache.weighted_size(),
            0,
            "and must not occupy the byte budget"
        );
    }

    /// The regression this admission path was rebuilt for.
    ///
    /// Storing a refused response and expiring it immediately is not the same as
    /// not storing it: an entry admitted with a zero window stays resident and
    /// billed until something evicts it. A workload of nothing but `no-store`
    /// responses — an API proxy, the shape this cache exists for — would fill
    /// the whole budget with responses it was forbidden to keep, evicting the
    /// ones it was allowed to.
    #[tokio::test]
    async fn a_no_store_workload_accumulates_nothing() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "no-store")
                    .set_body_string("x".repeat(4096)),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        for id in 0..200 {
            provider
                .get_response(
                    &format!("/report/{id}"),
                    None,
                    None,
                    None,
                    None,
                    &crate::http::provider::test_memory_pool(),
                )
                .await
                .expect("each response is served");
        }

        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "200 refused responses must leave nothing behind"
        );
        assert_eq!(provider.cache.weighted_size(), 0);
    }

    /// A response can be stale before it lands. `max-age` is spent from when the
    /// origin generated the response, so a round trip longer than the window
    /// leaves nothing to retain — admitting it would serve data the origin
    /// already considered expired.
    ///
    /// This is the one place a fixed delay is the subject rather than a
    /// readiness wait: the elapsed round trip is exactly what is under test.
    #[tokio::test]
    async fn a_response_slower_than_its_freshness_window_is_not_admitted() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=1")
                    .set_body_string(r#"{"rows":6}"#)
                    .set_delay(Duration::from_millis(1500)),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        let served = provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is still served to its caller");
        assert_eq!(served.content, r#"{"rows":6}"#);

        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "a response whose freshness elapsed in transit must not be retained"
        );
    }

    /// An `Age` that cannot be read leaves the remaining freshness unknown.
    /// Treating it as zero would hand a full window back to a response that may
    /// have almost none left, so it refuses retention as an unreadable
    /// `Cache-Control` does.
    #[tokio::test]
    async fn an_unreadable_age_refuses_retention() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header("age", "not-a-number")
                    .set_body_string(r#"{"rows":7}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is still served");
        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "an unreadable Age must not yield a fresh full window"
        );
    }

    /// `Age` is untrusted response data. A value near `u64::MAX` overflows the
    /// addition of the elapsed round trip and panics, taking down the query
    /// rather than declining to cache.
    ///
    /// The delay is load-bearing, not a readiness wait: `Duration` carries into
    /// its seconds field only once the elapsed time reaches a second, so without
    /// it the addition stays inside the nanosecond field and cannot overflow —
    /// the test would then pass whether or not the addition saturates.
    #[tokio::test]
    async fn an_absurd_age_neither_panics_nor_is_retained() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header("age", "18446744073709551615")
                    .set_body_string(r#"{"rows":8}"#)
                    .set_delay(Duration::from_millis(1100)),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        let served = provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is served rather than panicking the query");
        assert_eq!(served.content, r#"{"rows":8}"#);

        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "a response older than any window has no freshness left to retain"
        );
    }

    /// Replacing an entry replaces its window. `moka`'s default keeps the
    /// existing expiry on an update, so without an `expire_after_update` a key
    /// re-admitted with a shorter window keeps the longer one it had — and two
    /// concurrent misses that both fetch and both insert are exactly that.
    #[tokio::test]
    async fn re_admitting_a_key_takes_the_new_window_not_the_old() {
        let cache = build_response_cache(1024 * 1024);
        cache
            .insert(key(1), entry(64, Duration::from_mins(10)))
            .await;
        cache.run_pending_tasks().await;
        cache
            .insert(key(1), entry(64, Duration::from_millis(200)))
            .await;
        cache.run_pending_tasks().await;

        // Long enough for the *new* window to have elapsed, far short of the old
        // one. Time is the subject here, so the wait is the test.
        tokio::time::sleep(Duration::from_millis(500)).await;
        cache.run_pending_tasks().await;

        assert!(
            cache.get(&key(1)).await.is_none(),
            "the replacement's window must govern, or a short-lived response is served for its predecessor's window"
        );
    }

    /// This cache is shared: entries are keyed by request shape and served to
    /// whichever query asks next. `private` is the origin forbidding exactly
    /// that reuse.
    #[test]
    fn private_forbids_retention_in_a_shared_cache() {
        let directives = HttpTableProvider::parse_cache_control(Some("private, max-age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None,
            "a private response must not be retained by a cache that serves other queries"
        );
    }

    /// `s-maxage` is addressed to shared caches and outranks `max-age`, so
    /// `s-maxage=0` refuses this cache while still allowing a private one the
    /// ten minutes `max-age` grants.
    #[test]
    fn s_maxage_outranks_max_age() {
        let refused = HttpTableProvider::parse_cache_control(Some("s-maxage=0, max-age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(&refused, None, None),
            None
        );

        let shortened = HttpTableProvider::parse_cache_control(Some("s-maxage=60, max-age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(&shortened, None, None),
            Some(Duration::from_mins(1)),
            "the shared window governs where both were sent"
        );
    }

    /// The weigher charges for the containers, not only the text they hold. A
    /// response of many short headers is dominated by the tuples themselves, so
    /// charging only the text understates it badly.
    #[test]
    fn many_short_headers_are_charged_for_their_containers() {
        let headers: Vec<(String, String)> = (0..64)
            .map(|i| (format!("x-h{i}"), "v".to_string()))
            .collect();
        let text: usize = headers
            .iter()
            .map(|(name, value)| name.len() + value.len())
            .sum();
        let with_headers = CachedResponse {
            content: Arc::new(String::new()),
            max_age: Duration::from_mins(5),
            detected_format: None,
            response_date: None,
            response_status: 200,
            response_headers: Arc::new(headers),
        };
        assert!(
            with_headers.retained_bytes() > text * 2,
            "64 header tuples cost far more than their {text} bytes of text, but were charged {}",
            with_headers.retained_bytes()
        );
    }

    /// A body larger than the whole budget can never fit, so it is turned away
    /// before it is copied — admitting it would clone the response only to evict
    /// it again, pushing out every entry that did fit on the way.
    #[tokio::test]
    async fn a_body_larger_than_the_budget_evicts_nothing() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/small"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .set_body_string("small"),
            )
            .mount(&origin)
            .await;
        Mock::given(method("GET"))
            .and(path("/huge"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .set_body_string("x".repeat(8192)),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin).with_cache_limits(4096, None);
        provider
            .get_response(
                "/small",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&provider.cache).await;
        assert_eq!(provider.cache.entry_count(), 1, "the small entry is held");

        provider
            .get_response(
                "/huge",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the oversized response is still served to its caller");
        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            1,
            "the oversized response must neither be retained nor displace what fit"
        );
    }

    /// An intermediary that relays a response without adding `Age` still leaves
    /// the origin's `Date` behind. Reading only `Age` there would hand back a
    /// full window to a response whose freshness is already spent.
    #[tokio::test]
    async fn an_old_date_without_an_age_header_is_not_retained() {
        let origin = MockServer::start().await;
        let an_hour_ago = httpdate::fmt_http_date(SystemTime::now() - Duration::from_hours(1));
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header("date", an_hour_ago.as_str())
                    .set_body_string(r#"{"rows":9}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is still served");
        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "a response dated an hour ago has none of its ten-minute window left"
        );
    }

    /// An origin clock running ahead of ours must read as "brand new" rather
    /// than as a negative age, or a skewed clock would silently disable caching.
    #[tokio::test]
    async fn a_future_date_does_not_prevent_caching() {
        let origin = MockServer::start().await;
        let an_hour_ahead = httpdate::fmt_http_date(SystemTime::now() + Duration::from_hours(1));
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header("date", an_hour_ahead.as_str())
                    .set_body_string(r#"{"rows":10}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            1,
            "a clock ahead of ours must not read as negative age"
        );
    }

    /// Directive *names* are case-insensitive. Matching them exactly let
    /// `S-MaxAge=0` slip past the shared-cache refusal and keep the response for
    /// the ten minutes `max-age` granted.
    #[test]
    fn directive_names_are_matched_case_insensitively() {
        let shouted = HttpTableProvider::parse_cache_control(Some("S-MaxAge=0, max-age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(&shouted, None, None),
            None,
            "a shared-cache refusal binds however it is spelled"
        );

        for spelling in ["NO-STORE", "No-Cache", "PRIVATE"] {
            let directives = HttpTableProvider::parse_cache_control(Some(spelling));
            assert_eq!(
                HttpTableProvider::effective_retention(
                    &directives,
                    Some(Duration::from_mins(1)),
                    None
                ),
                None,
                "{spelling} must refuse retention"
            );
        }

        let mixed = HttpTableProvider::parse_cache_control(Some("Max-Age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(&mixed, None, None),
            Some(Duration::from_mins(10)),
            "a freshness directive is honoured however it is spelled"
        );
    }

    /// A `max-age` sent with no value at all is not a usable freshness, and must
    /// not fall through to a configured fallback as though the origin had said
    /// nothing.
    #[test]
    fn a_valueless_max_age_refuses_retention() {
        let directives = HttpTableProvider::parse_cache_control(Some("max-age"));
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None
        );
    }

    /// The wait for a response counts against an `Age` the origin declared, but
    /// not against the age its `Date` already implies — that one is measured on
    /// arrival and contains the wait already. Charging both turns away
    /// short-lived responses that are still fresh.
    ///
    /// Asserted on the arithmetic rather than against a live server: the window
    /// that distinguishes the right answer from the double-counted one is only
    /// as wide as the wait itself, so a wall-clock test of it is inherently
    /// marginal and flakes under load. This is where the bug lived.
    #[test]
    fn the_wait_is_charged_to_age_but_not_to_the_date() {
        let three_seconds = Duration::from_secs(3);
        let two_seconds = Duration::from_secs(2);

        // `Date` says three seconds; the two-second wait is already inside that.
        assert_eq!(
            HttpTableProvider::age_on_arrival(None, three_seconds, two_seconds),
            three_seconds,
            "the wait must not be added to an age measured on arrival"
        );

        // `Age` says three seconds as of when the origin sent it, so the wait is.
        assert_eq!(
            HttpTableProvider::age_on_arrival(Some(three_seconds), Duration::ZERO, two_seconds),
            Duration::from_secs(5),
            "the wait must be added to an age declared at the origin"
        );

        // Both present: the greater wins, so an origin under-declaring `Age`
        // gains nothing by it.
        assert_eq!(
            HttpTableProvider::age_on_arrival(
                Some(Duration::from_secs(1)),
                Duration::from_hours(1),
                two_seconds
            ),
            Duration::from_hours(1)
        );
    }

    /// `Age` is untrusted, so the addition saturates rather than panicking.
    /// Saturation lands on `Duration::MAX`, which carries the sub-second part
    /// too — the point is that it neither panics nor wraps to something small.
    #[test]
    fn an_absurd_age_saturates_rather_than_overflowing() {
        let saturated = HttpTableProvider::age_on_arrival(
            Some(Duration::from_secs(u64::MAX)),
            Duration::ZERO,
            Duration::from_secs(1),
        );
        assert_eq!(saturated, Duration::MAX);
        assert!(
            saturated > Duration::from_secs(u64::MAX / 2),
            "an absurd age must stay absurd rather than wrapping to something servable"
        );
    }

    /// `Vary: *` says the response must never satisfy a later request. No
    /// freshness window makes it reusable, so it is refused outright — otherwise
    /// an endpoint returning changing data behind `max-age` would have its first
    /// body served to every query for the rest of the window.
    #[tokio::test]
    async fn vary_star_refuses_retention() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header("vary", "*")
                    .set_body_string(r#"{"rows":12}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is still served");
        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "a response that may never be reused must not be retained"
        );
    }

    /// A named `Vary` is not treated the same way, and that is the point of
    /// matching only `*`: what varies between requests here — path, query, body
    /// and the headers a query supplies — is already the cache key, so a named
    /// field cannot make one request's response answer a different request.
    #[tokio::test]
    async fn a_named_vary_field_still_caches() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header("vary", "accept-encoding, accept")
                    .set_body_string(r#"{"rows":13}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            1,
            "a named Vary must not be read as a blanket refusal"
        );
    }

    /// `Vary` naming the authenticator's header is refused, because that value
    /// is the one connector header that is *not* stable: an OAuth token is
    /// refreshed in the background, so a later request can carry a different
    /// credential than the stored representation was selected for.
    #[tokio::test]
    async fn vary_on_the_auth_header_refuses_retention() {
        #[derive(Debug)]
        struct RotatingAuth;
        impl super::super::auth::HttpAuthenticator for RotatingAuth {
            fn apply(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
                builder.header(reqwest::header::AUTHORIZATION, "Bearer whatever")
            }
            fn header_name(&self) -> &reqwest::header::HeaderName {
                &reqwest::header::AUTHORIZATION
            }
        }

        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header("vary", "authorization")
                    .set_body_string(r#"{"rows":14}"#),
            )
            .mount(&origin)
            .await;

        // Without the authenticator the same response is cacheable, which is
        // what makes this about the rotating credential rather than about
        // `Vary` naming anything at all.
        let unauthenticated = provider_for(&origin);
        unauthenticated
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&unauthenticated.cache).await;
        assert_eq!(unauthenticated.cache.entry_count(), 1);

        let authenticated = provider_for(&origin).with_auth(Arc::new(RotatingAuth));
        authenticated
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&authenticated.cache).await;
        assert_eq!(
            authenticated.cache.entry_count(),
            0,
            "a representation selected on a credential that rotates must not be retained"
        );
    }

    /// An unreadable `Vary` leaves the selection unknown, and unknown resolves
    /// against caching here as it does for `Cache-Control` and `Age`.
    #[tokio::test]
    async fn an_unreadable_vary_refuses_retention() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .insert_header(
                        "vary",
                        reqwest::header::HeaderValue::from_bytes(&[0xff, 0xfe])
                            .expect("bytes are a legal header value even though they are not text"),
                    )
                    .set_body_string(r#"{"rows":15}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is still served");
        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "a Vary we cannot read must not be treated as no Vary at all"
        );
    }

    /// The positive control: a response the origin *does* allow to be cached is
    /// admitted, and the next identical request is served without reaching the
    /// origin again. Without this, a cache that admitted nothing at all would
    /// pass every test above.
    #[tokio::test]
    async fn a_cacheable_response_is_admitted_and_then_served_without_the_origin() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/report"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .set_body_string(r#"{"rows":2}"#),
            )
            .expect(1)
            .mount(&origin)
            .await;

        let provider = provider_for(&origin);
        for _ in 0..3 {
            let served = provider
                .get_response(
                    "/report",
                    None,
                    None,
                    None,
                    None,
                    &crate::http::provider::test_memory_pool(),
                )
                .await
                .expect("the response is served");
            assert_eq!(served.content, r#"{"rows":2}"#);
        }

        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            1,
            "the cacheable response is retained"
        );
        // `expect(1)` on the mock is verified on drop: three calls, one origin
        // request.
        drop(origin);
    }

    /// An origin that says nothing is not cached unless a fallback was
    /// configured for exactly that case.
    #[tokio::test]
    async fn a_silent_origin_is_admitted_only_under_a_configured_fallback() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"rows":3}"#))
            .mount(&origin)
            .await;

        let without_fallback = provider_for(&origin);
        without_fallback
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&without_fallback.cache).await;
        assert_eq!(
            without_fallback.cache.entry_count(),
            0,
            "with no fallback configured, a silent origin is not retained"
        );

        let with_fallback =
            provider_for(&origin).with_cache_limits(1024 * 1024, Some(Duration::from_mins(5)));
        with_fallback
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&with_fallback.cache).await;
        assert_eq!(
            with_fallback.cache.entry_count(),
            1,
            "the fallback applies where the origin said nothing"
        );
    }

    /// A zero fallback is a configured refusal, not a window of no length —
    /// otherwise it would admit entries that are expired on arrival and still
    /// occupy the budget.
    #[tokio::test]
    async fn a_zero_fallback_retains_nothing() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"rows":4}"#))
            .mount(&origin)
            .await;

        let provider = provider_for(&origin).with_cache_limits(1024 * 1024, Some(Duration::ZERO));
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("served");
        settle(&provider.cache).await;
        assert_eq!(provider.cache.entry_count(), 0);
    }

    /// A zero budget disables the cache rather than admitting an entry and
    /// immediately evicting it.
    #[tokio::test]
    async fn a_zero_budget_retains_nothing() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("cache-control", "max-age=600")
                    .set_body_string(r#"{"rows":5}"#),
            )
            .mount(&origin)
            .await;

        let provider = provider_for(&origin).with_cache_limits(0, None);
        provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("the response is still served");
        settle(&provider.cache).await;
        assert_eq!(provider.cache.entry_count(), 0);
        assert_eq!(provider.cache.weighted_size(), 0);
    }

    /// An error body is not served back from the cache afterwards.
    ///
    /// What keeps an error body out of the cache is that the origin never marked it
    /// retainable — not that the fetch refused it. Worth pinning because retaining one
    /// would serve it for the whole of its window, long after the origin recovered.
    ///
    /// A 404 under `store` is the status that still reaches admission: it is content by
    /// the dataset's own choice, so the assertion below is about this cache rather than
    /// about the fetch path. A 500 would not do — it is refused before a body exists
    /// (see [`crate::http::provider::ErrorResponseAction`]), which would leave the cache
    /// empty however broken admission was.
    #[tokio::test]
    async fn an_unmarked_error_body_is_not_retained() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404).set_body_string("no such report"))
            .mount(&origin)
            .await;

        let provider = provider_for(&origin)
            .with_error_response_action(crate::http::provider::ErrorResponseAction::Store);
        let fetched = provider
            .get_response(
                "/report",
                None,
                None,
                None,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("`store` must answer a 404 with its body, or this asserts nothing");
        assert_eq!(
            fetched.response_status, 404,
            "the body under test has to be the error response itself"
        );

        settle(&provider.cache).await;
        assert_eq!(
            provider.cache.entry_count(),
            0,
            "an error response the origin did not mark retainable must leave nothing behind"
        );
    }

    /// A second `max-age` makes the response's freshness ambiguous. Letting the
    /// later value win would retain `max-age=0, max-age=600` for ten minutes
    /// when the origin also said not to reuse it at all.
    #[test]
    fn conflicting_max_age_directives_refuse_retention() {
        let directives = HttpTableProvider::parse_cache_control(Some("max-age=0, max-age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None,
            "an ambiguous freshness must not be resolved in favour of caching"
        );

        // Also across repeated fields, which is the same ambiguity.
        let split = HttpTableProvider::parse_cache_control_values(
            [Some("max-age=0"), Some("max-age=600")].into_iter(),
        );
        assert_eq!(
            HttpTableProvider::effective_retention(&split, None, None),
            None
        );
    }

    /// The byte budget only binds while every entry can be charged what it
    /// holds, and `moka` weighs in `u32`, so an entry of 4 GiB or more cannot
    /// be. Admission refuses those rather than storing them at a discount.
    ///
    /// Only the chargeable side is asserted here: the refusal branch needs a
    /// 4 GiB body to reach, which is not worth allocating in a unit test. What
    /// this does guard is the inversion that would actually bite — a guard that
    /// rejects ordinary responses and silently empties the cache. That an
    /// ordinary response is still admitted end to end is covered by
    /// `a_cacheable_response_is_admitted_and_then_served_without_the_origin`.
    #[test]
    fn an_ordinary_entry_is_chargeable() {
        let weigh = |body_bytes: usize| {
            entry_weight(&key(1), &entry(body_bytes, Duration::from_mins(5)))
                .expect("an ordinary response must be chargeable, or nothing would ever be cached")
        };
        // `"x".repeat(n)` allocates exactly `n` bytes of capacity, so two entries
        // that differ only in body size must be charged exactly that difference.
        // Undercharging the body is how a byte budget silently stops binding.
        assert_eq!(
            weigh(8192) - weigh(4096),
            4096,
            "every byte of the body must be billed"
        );
        assert_eq!(
            weigh(4096) - weigh(0),
            4096,
            "a body is charged its bytes on top of the entry's fixed overhead"
        );
    }

    /// A repeated `Cache-Control` field binds as much as a single combined one.
    /// Reading only the first would admit a response that put `max-age` there
    /// and `no-store` in the next field.
    #[test]
    fn a_refusal_in_a_later_cache_control_field_still_binds() {
        let directives = HttpTableProvider::parse_cache_control_values(
            [Some("max-age=600"), Some("no-store")].into_iter(),
        );
        assert!(directives.forbid_retention);
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None,
            "a no-store in any field refuses retention"
        );
    }

    /// A header we cannot read is the origin having spoken, not silence. Treating
    /// it as absent would let a configured fallback retain a response that may
    /// well have refused retention.
    #[test]
    fn an_unreadable_cache_control_refuses_retention() {
        let directives = HttpTableProvider::parse_cache_control_values([None].into_iter());
        assert!(directives.present, "the origin did send a header");
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None,
            "an unreadable directive must not fall through to the fallback"
        );
    }

    /// Likewise a `max-age` whose value will not parse.
    #[test]
    fn an_unreadable_max_age_refuses_retention() {
        let directives = HttpTableProvider::parse_cache_control("max-age=soon".into());
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None
        );
    }

    /// `max-age` runs from when the origin generated the response, so a response
    /// relayed by an intermediary arrives part-spent and may only be kept for
    /// what is left. Keeping it for the full window would serve it stale.
    #[test]
    fn an_aged_response_is_retained_only_for_what_is_left() {
        let directives = HttpTableProvider::parse_cache_control(Some("max-age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(
                &directives,
                None,
                Some(Duration::from_secs(599))
            ),
            Some(Duration::from_secs(1)),
            "600s of freshness minus 599s already spent leaves one second"
        );
    }

    #[test]
    fn a_response_whose_freshness_is_spent_is_not_retained() {
        let directives = HttpTableProvider::parse_cache_control(Some("max-age=600"));
        assert_eq!(
            HttpTableProvider::effective_retention(
                &directives,
                None,
                Some(Duration::from_mins(10))
            ),
            None,
            "a response that arrives already stale must not be admitted"
        );
    }

    /// The fallback is how long the operator asked us to keep a response the
    /// origin said nothing about, so an `Age` from an intermediary does not eat
    /// into it.
    #[test]
    fn age_does_not_shorten_the_configured_fallback() {
        let silent = HttpTableProvider::parse_cache_control(None);
        assert_eq!(
            HttpTableProvider::effective_retention(
                &silent,
                Some(Duration::from_mins(5)),
                Some(Duration::from_hours(1))
            ),
            Some(Duration::from_mins(5))
        );
    }

    /// `no-store` is the origin refusing retention, and it wins over a `max-age`
    /// sent beside it. Parsing only `max-age` meant such a response was cached in
    /// defiance of the directive.
    #[test]
    fn no_store_beats_a_max_age_sent_with_it() {
        let directives = HttpTableProvider::parse_cache_control(Some("no-store, max-age=600"));
        assert!(directives.forbid_retention);
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None,
            "an origin that says no-store must not be retained, fallback or not"
        );
    }

    #[test]
    fn no_cache_is_also_a_refusal() {
        let directives = HttpTableProvider::parse_cache_control(Some("no-cache"));
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None
        );
    }

    /// The origin's own window is honoured exactly when it sends one.
    #[test]
    fn the_origins_max_age_is_used_when_present() {
        let directives = HttpTableProvider::parse_cache_control(Some("max-age=300"));
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            Some(Duration::from_mins(5)),
            "the origin decides its own freshness, not the local fallback"
        );
    }

    /// The fallback applies only where the origin said nothing at all — and with
    /// none configured, such a response stays uncached, which is the behaviour
    /// before this option existed.
    #[test]
    fn the_fallback_applies_only_when_the_origin_was_silent() {
        let silent = HttpTableProvider::parse_cache_control(None);
        assert_eq!(
            HttpTableProvider::effective_retention(&silent, Some(Duration::from_mins(1)), None),
            Some(Duration::from_mins(1)),
            "a header-less origin may use the configured fallback"
        );
        assert_eq!(
            HttpTableProvider::effective_retention(&silent, None, None),
            None,
            "and with no fallback it is not cached, as before"
        );
    }

    /// A `Cache-Control` that carried no usable `max-age` is still the origin
    /// having spoken, so the local fallback must not override it.
    #[test]
    fn a_zero_max_age_is_not_overridden_by_the_fallback() {
        let directives = HttpTableProvider::parse_cache_control(Some("max-age=0"));
        assert_eq!(directives.max_age, Some(Duration::ZERO));
        assert_eq!(
            HttpTableProvider::effective_retention(&directives, Some(Duration::from_mins(1)), None),
            None,
            "max-age=0 means do not reuse this response"
        );
    }

    /// The key is weighed alongside the response: it owns copies of the
    /// request's path, query, body and headers, which is not negligible beside a
    /// small response on a request-keyed workload.
    #[tokio::test]
    async fn the_key_is_weighed_alongside_the_response() {
        // Two keys that differ only in a query 1000 bytes longer. `repeat`
        // allocates exactly the requested capacity, so the key accounts differ by
        // exactly those bytes and everything else about the entries is equal.
        let key_with_query = |query: String| CacheKey {
            path: "/v1/messages".to_string(),
            query: Some(query),
            body: None,
            request_headers: None,
        };

        let short = build_response_cache(1024 * 1024);
        short
            .insert(
                key_with_query("q".repeat(10)),
                entry(0, Duration::from_mins(5)),
            )
            .await;
        settle(&short).await;

        let long = build_response_cache(1024 * 1024);
        long.insert(
            key_with_query("q".repeat(1010)),
            entry(0, Duration::from_mins(5)),
        )
        .await;
        settle(&long).await;

        assert_eq!(short.entry_count(), 1, "the short-keyed entry is admitted");
        assert_eq!(long.entry_count(), 1, "the long-keyed entry is admitted");
        assert_eq!(
            long.weighted_size(),
            short.weighted_size() + 1000,
            "every byte the key holds must be charged against the budget"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Column;
    use datafusion::logical_expr::{BinaryExpr, Expr, Operator, expr::InList};
    use datafusion::scalar::ScalarValue;
    use reqwest::header::AUTHORIZATION;
    use runtime_rate_control::{RateControllerBuilder, RateControllerMetrics};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use url::Url;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[derive(Debug)]
    struct TestAuthenticator;

    impl super::super::auth::HttpAuthenticator for TestAuthenticator {
        fn apply(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
            builder.header(AUTHORIZATION, "Bearer token")
        }

        fn header_name(&self) -> &reqwest::header::HeaderName {
            &AUTHORIZATION
        }
    }

    /// Authenticator that writes a non-standard header, to exercise the
    /// configured-header-name conflict guards.
    #[derive(Debug)]
    struct CustomHeaderAuthenticator(reqwest::header::HeaderName);

    impl super::super::auth::HttpAuthenticator for CustomHeaderAuthenticator {
        fn apply(&self, builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
            builder.header(&self.0, "secret-token")
        }

        fn header_name(&self) -> &reqwest::header::HeaderName {
            &self.0
        }
    }

    /// Build a query string by adding or replacing a token parameter.
    fn build_query_with_token(existing_query: Option<&str>, param: &str, token: &str) -> String {
        merge_queries(None, existing_query, param, token)
    }

    /// Test helper: parse content and call `extract_next_page_info`
    fn extract_next_page_info(
        content: &str,
        headers: &[(String, String)],
        config: &PaginationConfig,
        base_url: &Url,
    ) -> super::Result<Option<NextPageInfo>> {
        extract_next_page_info_at_page(content, headers, config, base_url, 0)
    }

    fn extract_next_page_info_at_page(
        content: &str,
        headers: &[(String, String)],
        config: &PaginationConfig,
        base_url: &Url,
        current_page: usize,
    ) -> super::Result<Option<NextPageInfo>> {
        let parsed = if config.next_pointer.is_some() {
            Some(
                serde_json::from_str::<serde_json::Value>(content)
                    .expect("test content should be valid JSON"),
            )
        } else {
            None
        };
        super::extract_next_page_info(parsed.as_ref(), headers, config, base_url, current_page)
    }

    /// Test helper: parse content and call `extract_page_data`
    fn extract_page_data(
        content: &str,
        config: &PaginationConfig,
        limit: Option<usize>,
    ) -> datafusion::common::Result<Vec<String>> {
        let parsed = if config.data_pointer.is_some() {
            Some(
                serde_json::from_str::<serde_json::Value>(content)
                    .expect("test content should be valid JSON"),
            )
        } else {
            None
        };
        super::extract_page_data(content, parsed.as_ref(), config, limit)
    }

    fn base_provider() -> HttpTableProvider {
        HttpTableProvider::new(
            Url::parse("https://api.example.com").expect("valid URL"),
            Client::new(),
            "json".to_string(),
            false,
        )
    }

    async fn retry_test_server(
        replies: Vec<(u16, String)>,
        delay: Duration,
    ) -> (Url, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test origin");
        let url = Url::parse(&format!(
            "http://{}/lookup",
            listener.local_addr().expect("origin address")
        ))
        .expect("valid origin URL");
        let count = Arc::new(AtomicUsize::new(0));
        let requests = Arc::clone(&count);
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let ordinal = requests.fetch_add(1, Ordering::SeqCst);
                let (status, body) = &replies[ordinal.min(replies.len() - 1)];
                let mut buffer = [0; 4096];
                if stream.read(&mut buffer).await.is_err() {
                    continue;
                }
                tokio::time::sleep(delay).await;
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nX-Reply: {ordinal}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        (url, count, task)
    }

    fn retry_test_provider(
        url: Url,
        max_retries: usize,
        timeout: Duration,
    ) -> (HttpTableProvider, Arc<RateControllerMetrics>) {
        let metrics = Arc::new(RateControllerMetrics::default());
        let controller = RateControllerBuilder::new()
            .with_metrics(Arc::clone(&metrics))
            .with_max_concurrent_requests(4)
            .build();
        let client = Client::builder()
            .timeout(timeout)
            .build()
            .expect("HTTP test client");
        let mut provider = HttpTableProvider::new(url, client, "json".to_string(), false)
            .with_rate_controller(Some(controller))
            .with_max_retries(u32::try_from(max_retries).expect("small retry count"));
        provider.retry_strategy = RetryBackoffBuilder::new()
            .max_retries(Some(max_retries))
            .base_interval(Duration::from_millis(1))
            .method(BackoffMethod::Linear)
            .randomization_factor(0.0)
            .build();
        (provider, metrics)
    }

    #[tokio::test]
    async fn http_retry_budget_transport_failure_and_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind refusal socket");
        let url = Url::parse(&format!(
            "http://{}/lookup",
            listener.local_addr().expect("socket address")
        ))
        .expect("valid URL");
        drop(listener);
        for budget in [0, 2] {
            let (provider, permits) =
                retry_test_provider(url.clone(), budget, Duration::from_secs(2));
            let Err(error) = provider
                .perform_request_with_retry(
                    url.clone(),
                    None,
                    None,
                    None,
                    "/lookup",
                    &crate::http::provider::test_memory_pool(),
                )
                .await
            else {
                panic!("connection refusal should fail");
            };
            assert!(matches!(error, Error::HttpRequest { source, .. } if source.is_connect()));
            assert_eq!(permits.permits_acquired_total(), budget as u64 + 1);
        }

        let (url, requests, server) =
            retry_test_server(vec![(200, "{}".to_string())], Duration::from_millis(300)).await;
        let (provider, permits) = retry_test_provider(url.clone(), 0, Duration::from_millis(50));
        let Err(error) = provider
            .perform_request_with_retry(
                url,
                None,
                None,
                None,
                "/lookup",
                &crate::http::provider::test_memory_pool(),
            )
            .await
        else {
            panic!("timed out origin should fail");
        };
        assert!(matches!(error, Error::HttpRequest { source, .. } if source.is_timeout()));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(permits.permits_acquired_total(), 1);
        server.abort();
    }

    /// A transport failure names the endpoint's origin and nothing a URL can carry a
    /// secret in: userinfo, path or query (regression test for #13534).
    #[tokio::test]
    async fn http_transport_failure_does_not_render_request_url() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind refusal socket");
        let addr = listener.local_addr().expect("socket address");
        drop(listener);
        let url = Url::parse(&format!(
            "http://user:pass-secret@{addr}/path-secret?api_key=query-secret"
        ))
        .expect("valid URL");
        let origin = format!("http://{addr}");
        let (provider, _) = retry_test_provider(url.clone(), 0, Duration::from_secs(2));

        let Err(send_error) = provider
            .perform_request_with_retry(
                url,
                None,
                None,
                None,
                "/path-secret",
                &crate::http::provider::test_memory_pool(),
            )
            .await
        else {
            panic!("connection refusal should fail");
        };
        let validate_error = provider
            .validate_endpoint()
            .await
            .expect_err("connection refusal should fail validation");

        for error in [send_error, validate_error] {
            assert!(matches!(&error, Error::HttpRequest { source, .. } if source.is_connect()));
            let rendered = [error.to_string(), DataFusionError::from(error).to_string()];
            for message in rendered {
                assert_names_only_origin(&message, &origin);
            }
        }
    }

    /// A health probe that answers non-2xx names the endpoint's origin, not the configured
    /// URL with its userinfo and query (regression test for #13534).
    #[tokio::test]
    async fn http_health_probe_failure_does_not_render_configured_url() {
        let (mut url, _, server) =
            retry_test_server(vec![(404, String::new())], Duration::ZERO).await;
        let origin = endpoint_label(&url);
        url.set_username("user").expect("set username");
        url.set_password(Some("pass-secret")).expect("set password");
        url.set_path("/path-secret");
        url.set_query(Some("api_key=query-secret"));
        let (provider, _) = retry_test_provider(url, 0, Duration::from_secs(2));
        let provider = provider
            .with_health_probe(Some("/health".to_string()))
            .expect("valid health probe");

        let error = provider
            .validate_endpoint()
            .await
            .expect_err("a 404 health probe should fail validation");
        assert_names_only_origin(&error.to_string(), &origin);
        server.abort();
    }

    fn assert_names_only_origin(message: &str, origin: &str) {
        assert!(message.contains(origin), "names the origin: {message}");
        for secret in ["pass-secret", "path-secret", "query-secret", "user:"] {
            assert!(!message.contains(secret), "leaks {secret}: {message}");
        }
    }

    /// The ladder spends exactly the configured budget, and a retryable status that
    /// outlives it fails the request under every `on_error_response`: a 5xx or 429 is
    /// never recorded as a row, so its last body is not read either.
    #[tokio::test]
    async fn http_retry_budget_refuses_the_last_retryable_status() {
        for action in ErrorResponseAction::VARIANTS {
            for status in [429, 500, 503] {
                for budget in [0, 2] {
                    // One reply past the budget, so an extra attempt would be answered
                    // rather than hang, and would show in the request count.
                    let replies = (0..=budget + 1)
                        .map(|i| (status, format!("{{\"attempt\":{i}}}")))
                        .collect::<Vec<_>>();
                    let (url, requests, server) = retry_test_server(replies, Duration::ZERO).await;
                    let (provider, permits) =
                        retry_test_provider(url.clone(), budget, Duration::from_secs(3));
                    let provider = provider.with_error_response_action(action);
                    let Err(error) = provider
                        .perform_request_with_retry(
                            url,
                            None,
                            None,
                            None,
                            "/lookup",
                            &crate::http::provider::test_memory_pool(),
                        )
                        .await
                    else {
                        panic!("{status} under `{action}` must fail the request");
                    };
                    assert!(
                        matches!(error, Error::ErrorResponse { status: refused, .. } if refused == status),
                        "{status} under `{action}`: {error}"
                    );
                    assert_eq!(requests.load(Ordering::SeqCst), budget + 1);
                    assert_eq!(permits.permits_acquired_total(), (budget + 1) as u64);
                    server.abort();
                }
            }
        }
    }

    /// A body that is recorded as a row is read under the rate-control permit, so a
    /// response still streaming counts against the concurrency limit. A 404 under
    /// `store` is the non-2xx case whose body is read.
    #[tokio::test]
    async fn http_retry_budget_holds_permit_until_final_body_is_read() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind streaming origin");
        let url = Url::parse(&format!(
            "http://{}/lookup",
            listener.local_addr().expect("streaming origin address")
        ))
        .expect("valid URL");
        let (headers_sent, headers_received) = tokio::sync::oneshot::channel();
        let (release_body, mut body_ready) = tokio::sync::oneshot::channel();
        let (second_accepted, second_received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept request");
            let mut buffer = [0; 4096];
            let bytes_read = stream.read(&mut buffer).await.expect("read request");
            assert_ne!(bytes_read, 0, "request must contain bytes");
            let body = "{\"message\":\"final-response\"}";
            let headers = format!(
                "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(headers.as_bytes())
                .await
                .expect("write response headers");
            headers_sent.send(()).expect("signal response headers");
            tokio::select! {
                second = listener.accept() => {
                    second.expect("accept second request");
                    second_accepted.send(()).expect("signal second request");
                    body_ready.await.expect("body release signal");
                }
                result = &mut body_ready => {
                    result.expect("body release signal");
                }
            }
            stream
                .write_all(body.as_bytes())
                .await
                .expect("write response body");
        });
        let metrics = Arc::new(RateControllerMetrics::default());
        let controller = RateControllerBuilder::new()
            .with_metrics(Arc::clone(&metrics))
            .with_max_concurrent_requests(1)
            .build();
        let client = Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .expect("streaming test client");
        let provider = HttpTableProvider::new(url.clone(), client, "json".to_string(), false)
            .with_rate_controller(Some(controller))
            .with_max_retries(0)
            .with_error_response_action(ErrorResponseAction::Store);
        let second_provider = provider.clone();
        let second_url = url.clone();
        let request = tokio::spawn(async move {
            provider
                .perform_request_with_retry(
                    url,
                    None,
                    None,
                    None,
                    "/lookup",
                    &crate::http::provider::test_memory_pool(),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), headers_received)
            .await
            .expect("response headers arrived in time")
            .expect("headers signal sent");
        let second_request = tokio::spawn(async move {
            second_provider
                .perform_request_with_retry(
                    second_url,
                    None,
                    None,
                    None,
                    "/lookup",
                    &crate::http::provider::test_memory_pool(),
                )
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(250), second_received)
                .await
                .is_err(),
            "the next origin request must wait for the first response body"
        );
        assert_eq!(metrics.permits_acquired_total(), 1);
        assert_eq!(
            metrics.inflight_permits(),
            1,
            "response body still in flight"
        );
        second_request.abort();
        release_body.send(()).expect("release response body");
        let result = request
            .await
            .expect("request task completed")
            .expect("final HTTP response retained");
        assert_eq!(result.response_status, 404);
        assert_eq!(result.content, "{\"message\":\"final-response\"}");
        assert_eq!(metrics.inflight_permits(), 0);
        server.await.expect("streaming origin finished");
    }

    /// A refused retryable status is answered from its status line: the request fails
    /// without waiting for a body it will not record, and gives its permit back.
    #[tokio::test]
    async fn http_retry_budget_refuses_a_retryable_status_without_reading_its_body() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind streaming origin");
        let url = Url::parse(&format!(
            "http://{}/lookup",
            listener.local_addr().expect("streaming origin address")
        ))
        .expect("valid URL");
        let (release_body, body_ready) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept request");
            let mut buffer = [0; 4096];
            let bytes_read = stream.read(&mut buffer).await.expect("read request");
            assert_ne!(bytes_read, 0, "request must contain bytes");
            let body = "{\"error\":\"unavailable\"}";
            let headers = format!(
                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(headers.as_bytes())
                .await
                .expect("write response headers");
            // The body is withheld until the request has already answered.
            let _ = body_ready.await;
            let _ = stream.write_all(body.as_bytes()).await;
        });
        let metrics = Arc::new(RateControllerMetrics::default());
        let controller = RateControllerBuilder::new()
            .with_metrics(Arc::clone(&metrics))
            .with_max_concurrent_requests(1)
            .build();
        let client = Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .expect("streaming test client");
        let provider = HttpTableProvider::new(url.clone(), client, "json".to_string(), false)
            .with_rate_controller(Some(controller))
            .with_max_retries(0)
            .with_error_response_action(ErrorResponseAction::Store);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            provider.perform_request_with_retry(
                url,
                None,
                None,
                None,
                "/lookup",
                &crate::http::provider::test_memory_pool(),
            ),
        )
        .await
        .expect("the refusal must not wait for the withheld body");
        let Err(error) = result else {
            panic!("a 503 must fail the request even under `store`");
        };
        assert!(
            matches!(error, Error::ErrorResponse { status: 503, .. }),
            "{error}"
        );
        assert_eq!(metrics.permits_acquired_total(), 1);
        assert_eq!(metrics.inflight_permits(), 0, "the permit is released");
        let _ = release_body.send(());
        server.await.expect("streaming origin finished");
    }

    #[tokio::test]
    async fn http_retry_budget_success_and_permanent_status() {
        for (replies, budget, expected_status, expected_body, expected_attempts) in [
            (
                vec![(503, "{\"attempt\":0}"), (200, "{\"attempt\":1}")],
                2,
                200,
                "{\"attempt\":1}",
                2,
            ),
            (vec![(200, "{\"ok\":true}")], 2, 200, "{\"ok\":true}", 1),
            (
                vec![(404, "{\"message\":\"missing\"}")],
                2,
                404,
                "{\"message\":\"missing\"}",
                1,
            ),
        ] {
            let replies = replies
                .into_iter()
                .map(|(status, body)| (status, body.to_string()))
                .collect();
            let (url, requests, server) = retry_test_server(replies, Duration::ZERO).await;
            let (provider, permits) =
                retry_test_provider(url.clone(), budget, Duration::from_secs(3));
            // `store`, so the 404 body is data and the case can assert what was read.
            let provider = provider.with_error_response_action(ErrorResponseAction::Store);
            let result = provider
                .perform_request_with_retry(
                    url,
                    None,
                    None,
                    None,
                    "/lookup",
                    &crate::http::provider::test_memory_pool(),
                )
                .await
                .expect("HTTP response should remain available");
            assert_eq!(result.response_status, expected_status);
            assert_eq!(result.content, expected_body);
            assert_eq!(requests.load(Ordering::SeqCst), expected_attempts);
            assert_eq!(permits.permits_acquired_total(), expected_attempts as u64);
            server.abort();
        }

        // Under the default `error` the same 404 fails the request, still after one
        // request: a status this connector does not retry is not asked again.
        let (url, requests, server) = retry_test_server(
            vec![(404, "{\"message\":\"missing\"}".to_string())],
            Duration::ZERO,
        )
        .await;
        let (provider, permits) = retry_test_provider(url.clone(), 2, Duration::from_secs(3));
        let Err(error) = provider
            .perform_request_with_retry(
                url,
                None,
                None,
                None,
                "/lookup",
                &crate::http::provider::test_memory_pool(),
            )
            .await
        else {
            panic!("a 404 under the default `on_error_response` must fail the request");
        };
        assert!(
            matches!(error, Error::ErrorResponse { status: 404, .. }),
            "{error}"
        );
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(permits.permits_acquired_total(), 1);
        server.abort();
    }

    /// Test helper: build the legacy all-Utf8 nesting schema that
    /// `with_json_nesting` produced before it became schema-driven.
    fn nesting_schema_utf8(nesting: &HttpJsonNesting) -> SchemaRef {
        let fields: Vec<Field> = nesting
            .column_order
            .iter()
            .map(|name| Field::new(name, DataType::Utf8, true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Test helper: build a nesting schema where HTTP metadata
    /// columns inherit base-schema types and other columns are `Utf8`.
    fn nesting_schema_with_metadata(nesting: &HttpJsonNesting) -> SchemaRef {
        let base = HttpTableProvider::base_table_schema();
        let fields: Vec<Field> = nesting
            .column_order
            .iter()
            .map(|name| {
                if nesting.metadata_fields.contains(name)
                    && let Ok(f) = base.field_with_name(name)
                {
                    return f.clone();
                }
                Field::new(name, DataType::Utf8, true)
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn header_provider() -> HttpTableProvider {
        base_provider()
            .enable_header_filters(DEFAULT_MAX_HEADERS_LENGTH, vec!["x-sandbox-id", "x-region"])
            .expect("header filters should enable")
    }

    #[test]
    fn test_extract_partitions_with_path_and_query_filters() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/singlesearch/shows".to_string()])
            .expect("allowed paths")
            .enable_query_filters(128);
        // Create filters: path = '/singlesearch/shows' AND query = 'q=South%20Park'
        let filters = vec![
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/singlesearch/shows".to_string())),
                    None,
                )),
            }),
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_query"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("q=South%20Park".to_string())),
                    None,
                )),
            }),
        ];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        // Path and query filters together produce one partition tuple containing both values.
        assert_eq!(partitions.len(), 1);
        assert_eq!(
            partitions[0],
            (
                Some("/singlesearch/shows".to_string()),
                Some("q=South%20Park".to_string()),
                None,
                None
            )
        );
    }

    #[test]
    fn test_extract_partitions_with_only_path_filter() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/data".to_string()])
            .expect("allowed paths");
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/data".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        assert_eq!(partitions.len(), 1);
        assert_eq!(
            partitions[0],
            (Some("/api/data".to_string()), None, None, None)
        );
    }

    #[test]
    fn test_extract_partitions_with_no_filters() {
        let filters = vec![];

        let partitions = base_provider()
            .extract_partitions(&filters)
            .expect("partitions");

        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0], (None, None, None, None));
    }

    #[test]
    fn test_extract_partitions_multiple_paths() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/path1".to_string(), "/path2".to_string()])
            .expect("allowed paths");
        let filters = vec![
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/path1".to_string())),
                    None,
                )),
            }),
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/path2".to_string())),
                    None,
                )),
            }),
        ];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        assert_eq!(partitions.len(), 2);
        assert!(partitions.contains(&(Some("/path1".to_string()), None, None, None)));
        assert!(partitions.contains(&(Some("/path2".to_string()), None, None, None)));
    }

    #[test]
    fn test_extract_partitions_with_in_list_path() {
        let provider = base_provider()
            .with_allowed_paths(vec![
                "/api/v1/users".to_string(),
                "/api/v1/posts".to_string(),
            ])
            .expect("allowed paths");
        // Create filter: path IN ('/api/v1/users', '/api/v1/posts')
        let filters = vec![Expr::InList(InList::new(
            Box::new(Expr::Column(Column::from_name("request_path"))),
            vec![
                Expr::Literal(ScalarValue::Utf8(Some("/api/v1/users".to_string())), None),
                Expr::Literal(ScalarValue::Utf8(Some("/api/v1/posts".to_string())), None),
            ],
            false,
        ))];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        assert_eq!(partitions.len(), 2);
        assert!(partitions.contains(&(Some("/api/v1/users".to_string()), None, None, None)));
        assert!(partitions.contains(&(Some("/api/v1/posts".to_string()), None, None, None)));
    }

    #[test]
    fn test_extract_partitions_with_in_list_query() {
        let provider = base_provider().enable_query_filters(64);
        // Create filter: query IN ('limit=10', 'limit=20')
        let filters = vec![Expr::InList(InList::new(
            Box::new(Expr::Column(Column::from_name("request_query"))),
            vec![
                Expr::Literal(ScalarValue::Utf8(Some("limit=10".to_string())), None),
                Expr::Literal(ScalarValue::Utf8(Some("limit=20".to_string())), None),
            ],
            false,
        ))];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        // Query filters in an IN list produce one extracted partition tuple per query value.
        // These partitions do not constrain the path, so `request_path` remains `None`.
        assert_eq!(partitions.len(), 2);
        assert_eq!(
            partitions[0],
            (None, Some("limit=10".to_string()), None, None)
        );
        assert_eq!(
            partitions[1],
            (None, Some("limit=20".to_string()), None, None)
        );
    }

    #[test]
    fn test_extract_partitions_with_or_expression() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/v1".to_string(), "/api/v2".to_string()])
            .expect("allowed paths");
        // Create filter: path = '/api/v1' OR path = '/api/v2'
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/api/v1".to_string())),
                    None,
                )),
            })),
            op: Operator::Or,
            right: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/api/v2".to_string())),
                    None,
                )),
            })),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        assert_eq!(partitions.len(), 2);
        assert!(partitions.contains(&(Some("/api/v1".to_string()), None, None, None)));
        assert!(partitions.contains(&(Some("/api/v2".to_string()), None, None, None)));
    }

    #[test]
    fn test_extract_partitions_with_or_across_columns_is_rejected() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/a".to_string()])
            .expect("allowed paths")
            .enable_query_filters(64);
        // request_path = '/a' OR request_query = 'b=1'
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/a".to_string())),
                    None,
                )),
            })),
            op: Operator::Or,
            right: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_query"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("b=1".to_string())),
                    None,
                )),
            })),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("OR across HTTP virtual columns must be rejected");
        let message = err.to_string();
        assert!(
            message.contains("OR across different HTTP filter columns"),
            "unexpected error message: {message}"
        );
        assert!(message.contains("request_path"));
        assert!(message.contains("request_query"));
    }

    #[test]
    fn test_extract_partitions_with_or_across_columns_nested_is_rejected() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/a".to_string()])
            .expect("allowed paths")
            .enable_header_filters(DEFAULT_MAX_HEADERS_LENGTH, vec!["x-sandbox-id".to_string()])
            .expect("enable header filters");
        // request_path = '/a' OR request_headers IN ('{"x-sandbox-id":"a"}')
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/a".to_string())),
                    None,
                )),
            })),
            op: Operator::Or,
            right: Box::new(Expr::InList(InList {
                expr: Box::new(Expr::Column(Column::from_name("request_headers"))),
                list: vec![Expr::Literal(
                    ScalarValue::Utf8(Some(r#"{"x-sandbox-id":"a"}"#.to_string())),
                    None,
                )],
                negated: false,
            })),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("OR across HTTP virtual columns must be rejected");
        assert!(
            err.to_string()
                .contains("OR across different HTTP filter columns")
        );
    }

    #[test]
    fn test_extract_partitions_with_combined_filters() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/users".to_string()])
            .expect("allowed paths")
            .enable_query_filters(64);
        // Create filters: path = '/api/users' AND query IN ('limit=10', 'limit=20')
        let filters = vec![
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Column(Column::from_name("request_path"))),
                op: Operator::Eq,
                right: Box::new(Expr::Literal(
                    ScalarValue::Utf8(Some("/api/users".to_string())),
                    None,
                )),
            }),
            Expr::InList(InList::new(
                Box::new(Expr::Column(Column::from_name("request_query"))),
                vec![
                    Expr::Literal(ScalarValue::Utf8(Some("limit=10".to_string())), None),
                    Expr::Literal(ScalarValue::Utf8(Some("limit=20".to_string())), None),
                ],
                false,
            )),
        ];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        // The path filter is crossed with each query value to produce separate partitions.
        assert_eq!(partitions.len(), 2);
        assert_eq!(
            partitions[0],
            (
                Some("/api/users".to_string()),
                Some("limit=10".to_string()),
                None,
                None
            )
        );
        assert_eq!(
            partitions[1],
            (
                Some("/api/users".to_string()),
                Some("limit=20".to_string()),
                None,
                None
            )
        );
    }

    #[test]
    fn test_request_path_filter_rejected_without_allowlist() {
        let provider = base_provider();
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/blocked".to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("allowed_request_paths"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_request_query_filter_needs_enable() {
        let provider = base_provider();
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_query"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("limit=1".to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("request_query_filters"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    /// `request_filter_values` names exactly the bodies and queries the scan
    /// sends: the distinct values `extract_partitions` produces, or none when
    /// the request goes without one.
    #[test]
    fn request_filter_values_matches_extracted_partitions() {
        use datafusion::prelude::{col, lit};
        let provider = base_provider()
            .with_allowed_paths(["/items"])
            .expect("allowed path")
            .enable_body_filters(1024)
            .enable_query_filters(1024);
        let body = || col("request_body");
        let cases: Vec<(&str, Vec<Expr>, Vec<&str>)> = vec![
            ("eq", vec![body().eq(lit("x"))], vec!["x"]),
            ("eq empty", vec![body().eq(lit(""))], vec![""]),
            (
                "in list",
                vec![body().in_list(vec![lit("a"), lit("")], false)],
                vec!["a", ""],
            ),
            (
                "or",
                vec![body().eq(lit("a")).or(body().eq(lit("b")))],
                vec!["a", "b"],
            ),
            (
                "and with path",
                vec![
                    col("request_path")
                        .eq(lit("/items"))
                        .and(body().eq(lit("x"))),
                ],
                vec!["x"],
            ),
            ("not eq", vec![body().not_eq(lit("x"))], vec![]),
            ("like", vec![body().like(lit("%x%"))], vec![]),
            ("literal on the left", vec![lit("x").eq(body())], vec![]),
            (
                "path only",
                vec![col("request_path").eq(lit("/items"))],
                vec![],
            ),
            ("no filters", vec![], vec![]),
        ];
        for (name, filters, expected) in cases {
            assert_eq!(
                HttpTableProvider::request_filter_values(&filters, "request_body"),
                expected,
                "{name}"
            );
            let mut sent: Vec<Option<String>> = provider
                .extract_partitions(&filters)
                .expect("extract partitions")
                .into_iter()
                .map(|partition| partition.2)
                .collect();
            sent.dedup();
            let expected_sent: Vec<Option<String>> = if expected.is_empty() {
                vec![None]
            } else {
                expected
                    .iter()
                    .map(|value| Some((*value).to_string()))
                    .collect()
            };
            assert_eq!(sent, expected_sent, "{name}: bodies the scan sends");
        }

        let query = || col("request_query");
        let query_cases: Vec<(&str, Vec<Expr>, Vec<&str>)> = vec![
            ("eq", vec![query().eq(lit("q=a"))], vec!["q=a"]),
            (
                "in list",
                vec![query().in_list(vec![lit("q=a"), lit("q=b")], false)],
                vec!["q=a", "q=b"],
            ),
            ("not eq", vec![query().not_eq(lit("q=a"))], vec![]),
            (
                "path only",
                vec![col("request_path").eq(lit("/items"))],
                vec![],
            ),
        ];
        for (name, filters, expected) in query_cases {
            assert_eq!(
                HttpTableProvider::request_filter_values(&filters, "request_query"),
                expected,
                "query {name}"
            );
            let mut sent: Vec<Option<String>> = provider
                .extract_partitions(&filters)
                .expect("extract partitions")
                .into_iter()
                .map(|partition| partition.1)
                .collect();
            sent.dedup();
            let expected_sent: Vec<Option<String>> = if expected.is_empty() {
                vec![None]
            } else {
                expected
                    .iter()
                    .map(|value| Some((*value).to_string()))
                    .collect()
            };
            assert_eq!(sent, expected_sent, "query {name}: queries the scan sends");
        }
    }

    #[test]
    fn test_request_body_filter_needs_enable() {
        let provider = base_provider();
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_body"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("{".to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("request_body_filters"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_request_query_length_limit() {
        let provider = base_provider().enable_query_filters(4);
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_query"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("long-value".to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("too long"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_request_body_size_limit() {
        let provider = base_provider().enable_body_filters(2);
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_body"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("more".to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("too large"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_extract_partitions_with_request_headers_in_list() {
        let provider = header_provider();
        let headers_1 = r#"{"x-sandbox-id":"sandbox-1"}"#.to_string();
        let headers_2 = r#"{"x-sandbox-id":"sandbox-2","x-region":"us-west"}"#.to_string();
        let filters = vec![Expr::InList(InList::new(
            Box::new(Expr::Column(Column::from_name("request_headers"))),
            vec![
                Expr::Literal(ScalarValue::Utf8(Some(headers_1.clone())), None),
                Expr::Literal(ScalarValue::Utf8(Some(headers_2.clone())), None),
            ],
            false,
        ))];

        let partitions = provider.extract_partitions(&filters).expect("partitions");

        assert_eq!(partitions.len(), 2);
        assert_eq!(partitions[0], (None, None, None, Some(headers_1)));
        assert_eq!(partitions[1], (None, None, None, Some(headers_2)));
    }

    #[test]
    fn test_request_headers_filter_needs_enable() {
        let provider = base_provider();
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_headers"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some(r#"{"x-sandbox-id":"sandbox-1"}"#.to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("request_header_filters"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_request_headers_filter_rejects_unallowlisted_header() {
        let provider = header_provider();
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_headers"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some(r#"{"authorization":"secret"}"#.to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("request_header_allowlist"));
                assert!(message.contains("authorization"));
                assert!(!message.contains("secret"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_request_headers_filter_rejects_authorization_with_auth() {
        let provider = base_provider()
            .enable_header_filters(DEFAULT_MAX_HEADERS_LENGTH, vec!["authorization"])
            .expect("authorization should be allowlisted before auth is configured")
            .with_auth(Arc::new(TestAuthenticator));
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_headers"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some(r#"{"authorization":"secret"}"#.to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("authorization"));
                assert!(message.contains("HTTP authentication"));
                assert!(!message.contains("secret"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn enable_header_filters_guards_configured_auth_header_name() {
        let auth = Arc::new(CustomHeaderAuthenticator(HeaderName::from_static(
            "x-shopify-access-token",
        )));

        // Allowlisting the exact header the auth token occupies is rejected.
        let err = base_provider()
            .with_auth(Arc::clone(&auth) as Arc<dyn super::super::auth::HttpAuthenticator>)
            .enable_header_filters(DEFAULT_MAX_HEADERS_LENGTH, vec!["x-shopify-access-token"])
            .expect_err("allowlisting the configured auth header must be rejected");
        match err {
            Error::Configuration { message } => {
                assert!(
                    message.contains("x-shopify-access-token"),
                    "message: {message}"
                );
                assert!(
                    message.contains("HTTP authentication"),
                    "message: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }

        // A different header name is unaffected — the guard is keyed on the
        // configured name, not hard-coded to `authorization`.
        base_provider()
            .with_auth(auth as Arc<dyn super::super::auth::HttpAuthenticator>)
            .enable_header_filters(DEFAULT_MAX_HEADERS_LENGTH, vec!["x-region"])
            .expect("a non-auth header name should be allowlisted fine");
    }

    #[test]
    fn request_headers_filter_rejects_configured_auth_header_name() {
        // Allowlist the custom header before auth is configured, then attach an
        // authenticator that uses it — a query-time filter must not be able to
        // overwrite the auth token's header.
        let provider = base_provider()
            .enable_header_filters(DEFAULT_MAX_HEADERS_LENGTH, vec!["x-shopify-access-token"])
            .expect("allowlisted before auth configured")
            .with_auth(Arc::new(CustomHeaderAuthenticator(HeaderName::from_static(
                "x-shopify-access-token",
            )))
                as Arc<dyn super::super::auth::HttpAuthenticator>);
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_headers"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some(r#"{"x-shopify-access-token":"secret"}"#.to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection of the configured auth header");
        match err {
            DataFusionError::Plan(message) => {
                assert!(
                    message.contains("x-shopify-access-token"),
                    "message: {message}"
                );
                assert!(
                    message.contains("HTTP authentication"),
                    "message: {message}"
                );
                assert!(
                    !message.contains("secret"),
                    "must not leak the value: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_request_headers_filter_rejects_invalid_json() {
        let provider = header_provider();
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_headers"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("not json".to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("JSON object"));
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_max_request_partitions_rejects_large_cross_product() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/users".to_string(), "/api/posts".to_string()])
            .expect("allowed paths")
            .enable_query_filters(64)
            .with_max_request_partitions(3);
        let filters = vec![
            Expr::InList(InList::new(
                Box::new(Expr::Column(Column::from_name("request_path"))),
                vec![
                    Expr::Literal(ScalarValue::Utf8(Some("/api/users".to_string())), None),
                    Expr::Literal(ScalarValue::Utf8(Some("/api/posts".to_string())), None),
                ],
                false,
            )),
            Expr::InList(InList::new(
                Box::new(Expr::Column(Column::from_name("request_query"))),
                vec![
                    Expr::Literal(ScalarValue::Utf8(Some("status=active".to_string())), None),
                    Expr::Literal(ScalarValue::Utf8(Some("status=inactive".to_string())), None),
                ],
                false,
            )),
        ];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected partition cap rejection");
        assert!(
            crate::refusal::is_request_bound_refusal(&err),
            "the refusal keeps its type: {err:?}"
        );
        let DataFusionError::External(refused) = err else {
            panic!("Unexpected error: {err:?}");
        };
        assert_eq!(
            refused.to_string(),
            "Failed to plan the query on this dataset (https): its request filters combine into 4 requests, more than the 3 allowed. Use fewer request_path, request_query, request_body or request_headers values, or set `max_request_partitions: 4` on the dataset. See: https://spiceai.org/docs/components/data-connectors/https"
        );
    }

    #[test]
    fn test_url_construction_with_base_path() {
        // Test that path from filter is appended to base URL path
        let base_url = Url::parse("https://api.example.com/v1").expect("valid URL");
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false);

        // Simulate what fetch_and_cache does
        let mut url = provider.base_url.clone();
        let filter_path = "/users";

        let base_path = provider.base_url.path();
        let full_path = if base_path == "/" || base_path.is_empty() {
            filter_path.to_string()
        } else if filter_path.starts_with('/') {
            format!("{}{}", base_path.trim_end_matches('/'), filter_path)
        } else {
            format!("{}/{}", base_path.trim_end_matches('/'), filter_path)
        };
        url.set_path(&full_path);

        assert_eq!(url.path(), "/v1/users");
        assert_eq!(url.as_str(), "https://api.example.com/v1/users");
    }

    /// Every rejected value here matches `/shows/**` as written, yet `Url::set_path` would
    /// send it somewhere else — outside `/shows/`, or outside the `/api/v1` base path.
    #[test]
    fn test_request_path_rewritten_by_url_parsing_is_rejected() {
        let base_url = Url::parse("https://api.example.com/api/v1").expect("valid URL");
        // The messages are asserted in full so a reword cannot reintroduce the path, which
        // may carry identifiers or tokens, or a raw newline from it.
        let dot_segment = "The 'request_path' value contains a '.' or '..' segment, including a percent-encoded one such as '%2e%2e', which is not allowed for security reasons. Remove the segment from the path.";
        let rewritten = "The 'request_path' value would be changed before the request is sent, because URLs cannot contain tabs or newlines and treat '\\' as '/'. Remove those characters, using '/' to separate path segments.";

        let cases = [
            ("/shows/%2e%2e/people/1", dot_segment),
            ("/shows/%2E%2E/people/1", dot_segment),
            ("/shows/%2E%2e/people/1", dot_segment),
            ("/shows/.%2e/people/1", dot_segment),
            ("/shows/%2e./people/1", dot_segment),
            ("/shows/%2e/people/1", dot_segment),
            ("/shows/./people/1", dot_segment),
            ("/shows/%2e%2e/%2e%2e/%2e%2e/admin", dot_segment),
            ("/shows/%2e%2e%2fadmin", dot_segment),
            ("/shows/%2e%2e%5cadmin", dot_segment),
            ("/shows/.\t./people/1", rewritten),
            ("/shows/.\n./people/1", rewritten),
            ("/shows/a\\b", rewritten),
        ];
        for (raw, expected) in cases {
            match ensure_request_path_is_sent_as_written(raw, &base_url) {
                Err(Error::FilterRejected { message }) => {
                    assert_eq!(message, expected, "request_path {raw:?}");
                }
                other => panic!("request_path {raw:?} must be rejected, got {other:?}"),
            }
        }

        // Percent-encoding the URL parser applies or leaves alone does not change the path
        // the origin sees, and an encoded slash inside a segment is an ordinary value.
        for raw in [
            "/shows/1",
            "/shows/a b",
            "/shows/caf\u{e9}",
            "/shows/%2e%2e-not-a-dot-segment",
            "/shows/group%2Fproject",
            "/shows/%252e%252e",
            "/shows/a..b",
        ] {
            if let Err(err) = ensure_request_path_is_sent_as_written(raw, &base_url) {
                panic!("request_path {raw:?} must be accepted, got {err:?}");
            }
        }
    }

    /// The rejections a `request_path` can get before the allowlist is consulted, asserted
    /// in full so a reword cannot bring the path back into a message that reaches logs.
    #[test]
    fn test_request_path_rejections_do_not_repeat_the_path() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/hooks/*".to_string()])
            .expect("allowed paths");
        let too_long = format!("/hooks/{}", "s".repeat(MAX_REQUEST_PATH_LENGTH));
        let cases = [
            (
                "hooks/PATH-SECRET",
                "The 'request_path' value must start with '/', such as '/api/endpoint'.".to_string(),
            ),
            (
                "/hooks/..PATH-SECRET",
                "The 'request_path' value contains '..', which is not allowed for security reasons. Remove it from the path.".to_string(),
            ),
            (
                too_long.as_str(),
                format!(
                    "The 'request_path' value is too long ({} characters). Maximum allowed length is {MAX_REQUEST_PATH_LENGTH} characters.",
                    too_long.len()
                ),
            ),
            (
                "/admin/PATH-SECRET",
                "The 'request_path' value does not match any allowed path patterns. Allowed patterns are: ['/hooks/*']. Update the 'allowed_request_paths' parameter in your dataset configuration to include a matching pattern.".to_string(),
            ),
        ];
        for (raw, expected) in cases {
            match provider.ensure_allowed_path(raw) {
                Err(Error::FilterRejected { message }) => {
                    assert_eq!(message, expected, "request_path {raw:?}");
                }
                other => panic!("request_path {raw:?} must be rejected, got {other:?}"),
            }
        }
    }

    /// What a log line says about a request value: its size and a digest, never the
    /// value, and nothing a value can shape — a body's line break or escape sequence
    /// included.
    #[test]
    fn test_request_value_label_carries_size_and_digest_only() {
        let forged =
            "{\"token\":\"BODY-SECRET\"}\n2026-01-01T00:00:00Z ERROR runtime: forged\u{1b}[2K";
        let label = request_value_label(forged);
        let digest = label
            .strip_prefix(&format!("<redacted {} bytes, digest ", forged.len()))
            .and_then(|rest| rest.strip_suffix('>'))
            .unwrap_or_else(|| panic!("unexpected label shape: {label:?}"));
        assert_eq!(digest.len(), 16, "a 64-bit hex digest: {label:?}");
        assert!(
            digest.chars().all(|c| c.is_ascii_hexdigit()),
            "a hex digest: {label:?}"
        );

        // Repeats of one value can be followed through a log; different values differ.
        assert_eq!(request_value_label(forged), label);
        assert_ne!(
            request_value_label("/hooks/a"),
            request_value_label("/hooks/b")
        );
        assert_eq!(optional_request_value_label(None), "<none>");
        assert_eq!(optional_request_value_label(Some(forged)), label);
    }

    #[test]
    fn test_url_construction_without_base_path() {
        let base_url = Url::parse("https://api.example.com/").expect("valid URL");
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false);

        let mut url = provider.base_url.clone();
        let filter_path = "/singlesearch/shows";

        let base_path = provider.base_url.path();
        let full_path = if base_path == "/" || base_path.is_empty() {
            filter_path.to_string()
        } else if filter_path.starts_with('/') {
            format!("{}{}", base_path.trim_end_matches('/'), filter_path)
        } else {
            format!("{}/{}", base_path.trim_end_matches('/'), filter_path)
        };
        url.set_path(&full_path);

        assert_eq!(url.path(), "/singlesearch/shows");
        assert_eq!(url.as_str(), "https://api.example.com/singlesearch/shows");
    }

    #[test]
    fn test_url_construction_with_query() {
        let base_url = Url::parse("https://api.example.com/").expect("valid URL");
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false);

        let mut url = provider.base_url.clone();
        let filter_path = "/singlesearch/shows";
        let filter_query = "q=South%20Park";

        let base_path = provider.base_url.path();
        let full_path = if base_path == "/" || base_path.is_empty() {
            filter_path.to_string()
        } else if filter_path.starts_with('/') {
            format!("{}{}", base_path.trim_end_matches('/'), filter_path)
        } else {
            format!("{}/{}", base_path.trim_end_matches('/'), filter_path)
        };
        url.set_path(&full_path);
        url.set_query(Some(filter_query));

        assert_eq!(
            url.as_str(),
            "https://api.example.com/singlesearch/shows?q=South%20Park"
        );
    }

    #[test]
    fn test_cache_key_generation() {
        let key1 = HttpTableProvider::get_cache_key("/path", Some("query"), None, None);
        let key2 = HttpTableProvider::get_cache_key("/path", None, None, None);
        let key3 = HttpTableProvider::get_cache_key("/other", Some("query"), None, None);
        let key4 = HttpTableProvider::get_cache_key("/path", Some("query"), Some("body"), None);
        let key5 = HttpTableProvider::get_cache_key(
            "/path",
            Some("query"),
            Some("body"),
            Some(r#"{"x-sandbox-id":"sandbox-1"}"#),
        );
        let collision_candidate_1 =
            HttpTableProvider::get_cache_key("/path", Some("q&body=b"), Some(""), None);
        let collision_candidate_2 =
            HttpTableProvider::get_cache_key("/path", Some("q"), Some("b&body="), None);

        assert!(key1 == CacheKey::new("/path", Some("query"), None, None));
        assert!(key1 != key2);
        assert!(key1 != key3);
        assert!(key1 != key4);
        assert!(key4 != key5);
        assert!(collision_candidate_1 != collision_candidate_2);

        let redacted_label = key5.redacted_label();
        assert!(redacted_label.starts_with("http-cache-key:"));
        assert!(!redacted_label.contains("/path"));
        assert!(!redacted_label.contains("body"));
        assert!(!redacted_label.contains("sandbox-1"));
    }

    #[test]
    fn test_parse_content_empty_body() {
        // Empty body should return single row with empty content
        let rows = HttpExec::parse_content("", None);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0], "");

        // Whitespace-only should also return single row
        let rows = HttpExec::parse_content("   ", None);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0], "   ");
    }

    #[test]
    fn test_parse_content_json_object() {
        let content = r#"{"id": 1, "name": "test"}"#;
        let rows = HttpExec::parse_content(content, None);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].contains("\"id\""));
    }

    #[test]
    fn test_parse_content_json_array() {
        let content = r#"[{"id": 1}, {"id": 2}, {"id": 3}]"#;
        let rows = HttpExec::parse_content(content, None);
        assert_eq!(rows.len(), 3);

        // With limit
        let rows = HttpExec::parse_content(content, Some(2));
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_parse_content_ndjson() {
        let content = "{\"id\": 1}\n{\"id\": 2}\n{\"id\": 3}";
        let rows = HttpExec::parse_content(content, None);
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn test_parse_content_plain_text() {
        let content = "This is plain text content";
        let rows = HttpExec::parse_content(content, None);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0], content);
    }

    #[test]
    fn test_base_table_schema() {
        let schema = HttpTableProvider::base_table_schema();

        assert_eq!(schema.fields().len(), 8);
        assert_eq!(schema.field(0).name(), "request_path");
        assert_eq!(schema.field(1).name(), "request_query");
        assert_eq!(schema.field(2).name(), "request_body");
        assert_eq!(schema.field(3).name(), "request_headers");
        assert_eq!(schema.field(4).name(), "content");
        assert_eq!(schema.field(5).name(), "response_status");
        assert_eq!(schema.field(6).name(), "response_headers");
        assert_eq!(schema.field(7).name(), "_fetched_at");
        assert_eq!(*schema.field(0).data_type(), DataType::Utf8);
        assert_eq!(*schema.field(1).data_type(), DataType::Utf8);
        assert_eq!(*schema.field(2).data_type(), DataType::Utf8);
        assert_eq!(*schema.field(3).data_type(), DataType::Utf8);
        assert_eq!(*schema.field(4).data_type(), DataType::Utf8);
        assert_eq!(*schema.field(5).data_type(), DataType::UInt16);
        assert!(matches!(
            schema.field(6).data_type(),
            DataType::Map(_, false)
        ));
        assert_eq!(
            *schema.field(7).data_type(),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None)
        );
        assert!(!schema.field(0).is_nullable()); // request_path is not nullable
        assert!(schema.field(1).is_nullable()); // request_query is nullable
        assert!(schema.field(2).is_nullable()); // request_body is nullable
        assert!(schema.field(3).is_nullable()); // request_headers is nullable
        assert!(!schema.field(4).is_nullable()); // content is not nullable
        assert!(!schema.field(5).is_nullable()); // response_status is not nullable
        assert!(schema.field(6).is_nullable()); // response_headers is nullable
        assert!(schema.field(7).is_nullable()); // _fetched_at is nullable
    }

    #[tokio::test]
    async fn test_fetch_and_create_batch_includes_response_headers() {
        let provider = Arc::new(base_provider());
        let request_headers = r#"{"x-sandbox-id":"sandbox-1"}"#.to_string();
        let fetch_result = HttpFetchResult {
            content: r#"[{"id":1},{"id":2}]"#.to_string(),
            _reservation: datafusion::execution::memory_pool::MemoryConsumer::new("test")
                .register(&crate::http::provider::test_memory_pool()),
            directives: CacheDirectives {
                present: true,
                max_age: Some(Duration::from_mins(1)),
                forbid_retention: false,
                shared_max_age: None,
            },
            response_age: None,
            age_measured_at: Instant::now(),
            detected_format: "json".to_string(),
            response_date: None,
            response_status: 200,
            response_headers: vec![
                ("content-type".to_string(), "application/json".to_string()),
                ("x-request-id".to_string(), "req-123".to_string()),
            ],
        };
        // Seeded directly, because admission is part of `get_response` rather
        // than a write path a test can call on its own.
        provider
            .cache
            .insert(
                HttpTableProvider::get_cache_key("/posts", None, None, Some(&request_headers)),
                CachedResponse {
                    content: Arc::new(fetch_result.content.clone()),
                    max_age: Duration::from_mins(1),
                    detected_format: Some(fetch_result.detected_format.clone()),
                    response_date: fetch_result.response_date,
                    response_status: fetch_result.response_status,
                    response_headers: Arc::new(fetch_result.response_headers.clone()),
                },
            )
            .await;

        let exec = HttpExec::new(
            HttpTableProvider::base_table_schema().into(),
            Arc::clone(&provider),
            vec![(
                Some("/posts".to_string()),
                None,
                None,
                Some(request_headers.clone()),
            )],
            None,
        );

        let batch = exec
            .fetch_and_create_batch(
                provider.as_ref(),
                0,
                None,
                &crate::http::provider::test_memory_pool(),
            )
            .await
            .expect("batch should be created from cached response");

        assert_eq!(
            batch.num_rows(),
            2,
            "JSON array content should yield two rows"
        );

        let request_headers_col = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("request_headers should be a StringArray");
        assert_eq!(request_headers_col.value(0), request_headers);
        assert_eq!(request_headers_col.value(1), request_headers);

        let headers_col = batch
            .column(6)
            .as_any()
            .downcast_ref::<arrow::array::MapArray>()
            .expect("response_headers should be a MapArray");
        assert_eq!(headers_col.len(), 2);

        let keys = headers_col
            .keys()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("header keys should be a StringArray");
        let values = headers_col
            .values()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("header values should be a StringArray");

        assert_eq!(keys.len(), 4);
        assert_eq!(values.len(), 4);
        assert_eq!(keys.value(0), "content-type");
        assert_eq!(values.value(0), "application/json");
        assert_eq!(keys.value(1), "x-request-id");
        assert_eq!(values.value(1), "req-123");
        assert_eq!(keys.value(2), "content-type");
        assert_eq!(values.value(2), "application/json");
        assert_eq!(keys.value(3), "x-request-id");
        assert_eq!(values.value(3), "req-123");
    }

    #[test]
    fn test_get_projected_schema() {
        // Create a base schema as would be returned by base_table_schema
        let schema = Arc::new(Schema::new(vec![
            Field::new("request_path", DataType::Utf8, false),
            Field::new("request_query", DataType::Utf8, true),
            Field::new("request_body", DataType::Utf8, true),
            Field::new("content", DataType::Utf8, false),
        ]));

        // Projection includes all
        let all_fields = vec![0, 1, 2, 3];
        let projected_schema =
            HttpTableProvider::get_projected_schema(&schema, Some(&all_fields)).expect("schema");
        let projected_field_names: Vec<_> =
            projected_schema.fields().iter().map(|f| f.name()).collect();
        assert_eq!(
            projected_field_names,
            &["request_path", "request_query", "request_body", "content"]
        );

        // Projection with some fields
        let some_fields = vec![0, 3];
        let projected_schema =
            HttpTableProvider::get_projected_schema(&schema, Some(&some_fields)).expect("schema");
        let projected_field_names: Vec<_> =
            projected_schema.fields().iter().map(|f| f.name()).collect();
        assert_eq!(projected_field_names, &["request_path", "content"]);

        // Empty projection triggers fallback to "content"
        let empty_fields: Vec<usize> = vec![];
        let projected_schema =
            HttpTableProvider::get_projected_schema(&schema, Some(&empty_fields)).expect("schema");
        let projected_field_names: Vec<_> =
            projected_schema.fields().iter().map(|f| f.name()).collect();
        assert_eq!(projected_field_names, &["content"]);

        // None projection defaults to all fields
        let projected_schema =
            HttpTableProvider::get_projected_schema(&schema, None).expect("schema");
        let projected_field_names: Vec<_> =
            projected_schema.fields().iter().map(|f| f.name()).collect();
        assert_eq!(
            projected_field_names,
            &["request_path", "request_query", "request_body", "content"]
        );
    }

    #[test]
    fn test_supports_filters_pushdown_returns_inexact() {
        use datafusion::logical_expr::TableProviderFilterPushDown;

        let provider = base_provider()
            .with_allowed_paths(vec!["/allowed/path".to_string()])
            .expect("allowed paths");

        // All request_path/query/body filters return Inexact
        // Actual validation happens during scan/extract_partitions
        let filter = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/allowed/path".to_string())),
                None,
            )),
        });

        let result = provider
            .supports_filters_pushdown(&[&filter])
            .expect("should support");
        assert_eq!(result, vec![TableProviderFilterPushDown::Inexact]);

        // Even disallowed paths return Inexact (rejection happens in extract_partitions)
        let disallowed_filter = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/not/allowed".to_string())),
                None,
            )),
        });

        let result = provider
            .supports_filters_pushdown(&[&disallowed_filter])
            .expect("should support");
        assert_eq!(result, vec![TableProviderFilterPushDown::Inexact]);
    }

    #[test]
    fn test_supports_filters_pushdown_always_inexact() {
        use datafusion::logical_expr::TableProviderFilterPushDown;

        // Provider without query filters enabled
        let provider = base_provider();

        let filter = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_query"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("q=test".to_string())),
                None,
            )),
        });

        // Returns Inexact even though query filters are disabled
        // Rejection happens during extract_partitions
        let result = provider
            .supports_filters_pushdown(&[&filter])
            .expect("should support");
        assert_eq!(result, vec![TableProviderFilterPushDown::Inexact]);
    }

    // The SQL-level tests below stand a local `wiremock` origin in for the public
    // JSON APIs whose shapes they model, serving fixed fixtures, so every row they
    // assert is known exactly and they run deterministically without a network.

    // Response fixtures as compact JSON with every object's keys in sorted order.
    // The connector stores each JSON row compactly serialized, and sorted keys
    // serialize identically whether or not `serde_json`'s `preserve_order`
    // feature is unified into the build.
    const POST_1: &str = r#"{"body":"quia et suscipit","id":1,"title":"sunt aut facere repellat provident","userId":1}"#;
    const POST_2: &str =
        r#"{"body":"est rerum tempore vitae","id":2,"title":"qui est esse","userId":1}"#;
    const POST_3: &str = r#"{"body":"et iusto sed quo iure","id":3,"title":"ea molestias quasi exercitationem","userId":1}"#;
    const SHOW_1: &str = r#"{"genres":["Drama","Science-Fiction","Thriller"],"id":1,"name":"Under the Dome","type":"Scripted"}"#;
    const SHOW_2: &str = r#"{"genres":["Action","Crime","Science-Fiction"],"id":2,"name":"Person of Interest","type":"Scripted"}"#;
    const SHOW_82: &str = r#"{"genres":["Adventure","Drama","Fantasy"],"id":82,"name":"Game of Thrones","type":"Scripted"}"#;

    /// `compact` re-indented across lines, the way public JSON APIs commonly
    /// serve it. Serving this and expecting `compact` back in `content` also
    /// pins that each row is stored compactly serialized.
    fn pretty_json(compact: &str) -> String {
        let value: serde_json::Value =
            serde_json::from_str(compact).expect("the fixture is valid JSON");
        serde_json::to_string_pretty(&value).expect("the fixture re-serializes")
    }

    /// A reply carrying `body` with an `application/json` content type.
    fn json_response(status: u16, body: String) -> ResponseTemplate {
        ResponseTemplate::new(status).set_body_raw(body, "application/json")
    }

    /// An unaccelerated provider whose base URL is the mock origin's root.
    fn origin_provider(origin: &MockServer) -> HttpTableProvider {
        HttpTableProvider::new(
            Url::parse(&origin.uri()).expect("the mock server's URI is a valid URL"),
            Client::new(),
            "json".to_string(),
            false,
        )
    }

    /// A session with `provider` registered as `table`.
    fn http_session(
        table: &str,
        provider: HttpTableProvider,
    ) -> datafusion::prelude::SessionContext {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table(table, Arc::new(provider))
            .expect("the HTTP table registers");
        ctx
    }

    /// Runs `sql` and returns every row, each column rendered as text, in the
    /// order the query returned them.
    async fn sql_rows(ctx: &datafusion::prelude::SessionContext, sql: &str) -> Vec<Vec<String>> {
        let batches = ctx
            .sql(sql)
            .await
            .expect("the query plans")
            .collect()
            .await
            .expect("the query executes");
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                rows.push(
                    batch
                        .columns()
                        .iter()
                        .map(|column| {
                            arrow::util::display::array_value_to_string(column, row)
                                .expect("the column renders as text")
                        })
                        .collect::<Vec<_>>(),
                );
            }
        }
        rows
    }

    fn row(values: &[&str]) -> Vec<String> {
        values.iter().copied().map(String::from).collect()
    }

    const CALLER_TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    /// A session whose queries run as a request that arrived with `traceparent`,
    /// the way the runtime installs the caller's `RequestContext` on a query.
    fn traced_session(
        table: &str,
        provider: HttpTableProvider,
        traceparent: &str,
    ) -> datafusion::prelude::SessionContext {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "traceparent",
            http::HeaderValue::from_str(traceparent).expect("the traceparent is a valid header"),
        );
        let request_context = runtime_request_context::RequestContextBuilder::new(
            runtime_request_context::Protocol::Http,
        )
        .from_headers(&headers)
        .build();
        let config =
            datafusion::prelude::SessionConfig::new().with_extension(Arc::new(request_context));
        let ctx = datafusion::prelude::SessionContext::new_with_config(config);
        ctx.register_table(table, Arc::new(provider))
            .expect("the HTTP table registers");
        ctx
    }

    /// Every `traceparent` value of each request the origin received, in order.
    async fn received_traceparents(origin: &MockServer) -> Vec<Vec<String>> {
        origin
            .received_requests()
            .await
            .expect("the mock origin records requests")
            .iter()
            .map(|request| {
                request
                    .headers
                    .get_all("traceparent")
                    .iter()
                    .map(|value| value.to_str().expect("ASCII header").to_string())
                    .collect()
            })
            .collect()
    }

    /// The origin call joins the caller's trace: it carries the `traceparent`
    /// of the query that caused it.
    #[tokio::test]
    async fn test_origin_request_carries_the_callers_traceparent() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(json_response(200, format!("[{POST_1}]")))
            .mount(&origin)
            .await;

        let ctx = traced_session("posts", origin_provider(&origin), CALLER_TRACEPARENT);
        assert_eq!(
            sql_rows(&ctx, "SELECT content FROM posts").await,
            vec![row(&[POST_1])]
        );

        assert_eq!(
            received_traceparents(&origin).await,
            vec![vec![CALLER_TRACEPARENT.to_string()]]
        );
    }

    /// On a cluster executor, the request context arrives as the serialized
    /// `SpiceRequestContextConfig`, not as a typed extension. The origin call
    /// still carries the caller's `traceparent`, with its sampling decision.
    #[tokio::test]
    async fn test_executor_origin_request_carries_the_callers_unsampled_traceparent() {
        const UNSAMPLED: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(json_response(200, format!("[{POST_1}]")))
            .mount(&origin)
            .await;

        let mut headers = http::HeaderMap::new();
        headers.insert("traceparent", http::HeaderValue::from_static(UNSAMPLED));
        let scheduler_context = runtime_request_context::RequestContextBuilder::new(
            runtime_request_context::Protocol::Http,
        )
        .from_headers(&headers)
        .build();
        let config = datafusion::prelude::SessionConfig::new().with_option_extension(
            runtime_request_context::SpiceRequestContextConfig::from_request_context(
                &scheduler_context,
            ),
        );
        let ctx = datafusion::prelude::SessionContext::new_with_config(config);
        ctx.register_table("posts", Arc::new(origin_provider(&origin)))
            .expect("the HTTP table registers");

        assert_eq!(
            sql_rows(&ctx, "SELECT content FROM posts").await,
            vec![row(&[POST_1])]
        );
        assert_eq!(
            received_traceparents(&origin).await,
            vec![vec![UNSAMPLED.to_string()]]
        );
    }

    /// Each page after the first is fetched outside the response cache path,
    /// and still carries the caller's `traceparent`.
    #[tokio::test]
    async fn test_every_page_carries_the_callers_traceparent() {
        let origin = MockServer::start().await;
        for (offset, body) in [
            ("0", format!("[{POST_1},{POST_2}]")),
            ("2", format!("[{POST_3}]")),
        ] {
            Mock::given(method("GET"))
                .and(path("/posts"))
                .and(query_param("offset", offset))
                .respond_with(json_response(200, body))
                .expect(1)
                .mount(&origin)
                .await;
        }

        let base_url = Url::parse(&format!("{}/posts", origin.uri()))
            .expect("the mock server's URI is a valid URL");
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            .with_pagination(PaginationConfig {
                query_params: Some("offset={offset}&limit={limit}".to_string()),
                page_size: Some(2),
                use_link_header: false,
                ..Default::default()
            })
            .expect("pagination config");
        let ctx = traced_session("posts", provider, CALLER_TRACEPARENT);
        assert_eq!(
            sql_rows(&ctx, "SELECT content FROM posts ORDER BY content")
                .await
                .len(),
            3
        );

        origin.verify().await;
        assert_eq!(
            received_traceparents(&origin).await,
            vec![
                vec![CALLER_TRACEPARENT.to_string()],
                vec![CALLER_TRACEPARENT.to_string()],
            ]
        );
    }

    /// A query with no trace context sends no `traceparent`.
    #[tokio::test]
    async fn test_untraced_query_sends_no_traceparent() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(json_response(200, format!("[{POST_1}]")))
            .mount(&origin)
            .await;

        let ctx = http_session("posts", origin_provider(&origin));
        sql_rows(&ctx, "SELECT content FROM posts").await;

        assert_eq!(
            received_traceparents(&origin).await,
            vec![Vec::<String>::new()]
        );
    }

    /// A `traceparent` the dataset sets in its own headers is sent as written:
    /// the caller's trace context does not replace it or add a second value.
    #[tokio::test]
    async fn test_configured_traceparent_header_is_not_replaced() {
        const CONFIGURED: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(json_response(200, format!("[{POST_1}]")))
            .mount(&origin)
            .await;

        let mut headers = HeaderMap::new();
        headers.insert("traceparent", HeaderValue::from_static(CONFIGURED));
        let ctx = traced_session(
            "posts",
            origin_provider(&origin).with_headers(headers),
            CALLER_TRACEPARENT,
        );
        sql_rows(&ctx, "SELECT content FROM posts").await;

        assert_eq!(
            received_traceparents(&origin).await,
            vec![vec![CONFIGURED.to_string()]]
        );
    }

    /// A `request_query` filter is sent to the origin exactly as written, in
    /// whichever order its parameters appear. Re-ordering it (say, sorting) would
    /// still fetch the right body but stamp every row's `request_query` with a
    /// value the query's own filter no longer matches, so every row would be
    /// filtered out above the scan.
    #[tokio::test]
    async fn test_query_params_any_order_works() {
        const LAUREN_1: &str = r#"{"person":{"id":1,"name":"Lauren Ambrose"},"score":9}"#;
        const LAUREN_2: &str = r#"{"person":{"id":2,"name":"Lauren Graham"},"score":8}"#;
        const MICHAEL: &str = r#"{"person":{"id":3,"name":"Michael Emerson"},"score":7}"#;

        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/search/people"))
            .and(query_param("q", "lauren"))
            .and(query_param("page", "1"))
            .respond_with(json_response(
                200,
                pretty_json(&format!("[{LAUREN_1},{LAUREN_2}]")),
            ))
            .expect(1)
            .mount(&origin)
            .await;
        Mock::given(method("GET"))
            .and(path("/search/people"))
            .and(query_param("q", "michael"))
            .and(query_param("page", "1"))
            .respond_with(json_response(200, pretty_json(&format!("[{MICHAEL}]"))))
            .expect(1)
            .mount(&origin)
            .await;

        let provider = origin_provider(&origin)
            .with_allowed_paths(["/search/people"])
            .expect("allowed paths")
            .enable_query_filters(128);
        let ctx = http_session("tvmaze", provider);

        // Parameters in the order the user wrote them (q first, page second).
        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_query, content FROM tvmaze WHERE request_path = '/search/people' AND request_query = 'q=lauren&page=1' ORDER BY content"
            )
            .await,
            vec![
                row(&["q=lauren&page=1", LAUREN_1]),
                row(&["q=lauren&page=1", LAUREN_2]),
            ]
        );

        // And alphabetically (page first, q second).
        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_query, content FROM tvmaze WHERE request_path = '/search/people' AND request_query = 'page=1&q=michael' ORDER BY content"
            )
            .await,
            vec![row(&["page=1&q=michael", MICHAEL])]
        );

        origin.verify().await;
    }

    #[test]
    fn is_retryable_status_covers_5xx_and_429_only() {
        // 5xx server errors are transient and must be retried.
        for status in [500_u16, 502, 503, 504, 599] {
            assert!(
                HttpTableProvider::is_retryable_status(status),
                "{status} (5xx) should be retryable"
            );
        }
        // 429 Too Many Requests is retryable (rate limiting).
        assert!(
            HttpTableProvider::is_retryable_status(429),
            "429 should be retryable"
        );
        // 2xx, 3xx and 4xx (other than 429) are NOT retried — asking again would get
        // the same answer, unlike a transient fault.
        for status in [200_u16, 204, 301, 400, 401, 403, 404, 410, 422, 600] {
            assert!(
                !HttpTableProvider::is_retryable_status(status),
                "{status} should not be retryable"
            );
        }
    }

    // Tests for globset pattern matching
    #[test]
    fn test_glob_pattern_wildcard() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/*".to_string()])
            .expect("allowed paths");

        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/users".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 1);
        assert_eq!(
            partitions[0],
            (Some("/api/users".to_string()), None, None, None)
        );
    }

    #[test]
    fn test_glob_pattern_double_wildcard() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/**".to_string()])
            .expect("allowed paths");

        // Should match nested paths
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/v1/users/123".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 1);
        assert_eq!(
            partitions[0],
            (Some("/api/v1/users/123".to_string()), None, None, None)
        );
    }

    #[test]
    fn test_glob_pattern_character_class() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/v[0-9]/*".to_string()])
            .expect("allowed paths");

        // Should match v1, v2, etc.
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/v1/users".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 1);
        assert_eq!(
            partitions[0],
            (Some("/api/v1/users".to_string()), None, None, None)
        );
    }

    #[test]
    fn test_glob_pattern_rejection() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/*".to_string()])
            .expect("allowed paths");

        // Should reject paths that don't match the pattern
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/admin/users".to_string())),
                None,
            )),
        })];

        let err = provider
            .extract_partitions(&filters)
            .expect_err("expected rejection");
        match err {
            DataFusionError::Plan(message) => {
                assert!(message.contains("does not match any allowed path patterns"));
                assert!(message.contains("'/api/*'"), "names the allowed patterns");
                assert!(
                    !message.contains("/admin/users"),
                    "repeats the rejected path: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_glob_pattern_multiple_patterns() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/*".to_string(), "/search/**".to_string()])
            .expect("allowed paths");

        // Test first pattern matches
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/posts".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 1);

        // Test second pattern matches
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/search/deep/nested/path".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 1);
    }

    #[test]
    fn test_glob_pattern_exact_match() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/users".to_string()])
            .expect("allowed paths");

        // Exact string (no glob chars) should still work
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/users".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 1);
    }

    #[test]
    fn test_glob_pattern_question_mark() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/user?".to_string()])
            .expect("allowed paths");

        // ? matches single character
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/users".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 1);
    }

    #[test]
    fn test_glob_pattern_invalid_pattern() {
        // Invalid glob pattern should fail gracefully
        let result = base_provider().with_allowed_paths(vec!["/[invalid".to_string()]);

        assert!(result.is_err());
        let err = result.expect_err("should fail");
        match &err {
            Error::Configuration { message } => {
                // globset error message contains pattern syntax errors
                assert!(
                    message.contains("Invalid glob pattern")
                        || message.contains("unclosed")
                        || message.contains("regex")
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_glob_pattern_with_in_list() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/*".to_string(), "/v[0-9]/search".to_string()])
            .expect("allowed paths");

        // Test IN list with multiple values matching different patterns
        let filters = vec![Expr::InList(InList::new(
            Box::new(Expr::Column(Column::from_name("request_path"))),
            vec![
                Expr::Literal(ScalarValue::Utf8(Some("/api/users".to_string())), None),
                Expr::Literal(ScalarValue::Utf8(Some("/v1/search".to_string())), None),
            ],
            false,
        ))];

        let partitions = provider.extract_partitions(&filters).expect("partitions");
        assert_eq!(partitions.len(), 2);
        assert!(partitions.contains(&(Some("/api/users".to_string()), None, None, None)));
        assert!(partitions.contains(&(Some("/v1/search".to_string()), None, None, None)));
    }

    #[test]
    fn test_glob_pattern_wildcard_matches_single_level() {
        let provider = base_provider()
            .with_allowed_paths(vec!["/api/*".to_string()])
            .expect("allowed paths");

        // Single * matches one path segment (no slash in the matched part)
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/users".to_string())),
                None,
            )),
        })];

        let partitions = provider.extract_partitions(&filters).expect("should match");
        assert_eq!(partitions.len(), 1);
        assert_eq!(
            partitions[0],
            (Some("/api/users".to_string()), None, None, None)
        );
    }

    #[test]
    fn test_glob_pattern_mixed_exact_and_patterns() {
        let provider = base_provider()
            .with_allowed_paths(vec![
                "/exact/path".to_string(),
                "/api/*".to_string(),
                "/search/**".to_string(),
            ])
            .expect("allowed paths");

        // Test exact match
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/exact/path".to_string())),
                None,
            )),
        })];
        provider.extract_partitions(&filters).expect("should match");

        // Test * pattern
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/api/posts".to_string())),
                None,
            )),
        })];
        provider.extract_partitions(&filters).expect("should match");

        // Test ** pattern
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/search/a/b/c".to_string())),
                None,
            )),
        })];
        provider.extract_partitions(&filters).expect("should match");

        // Test non-matching path
        let filters = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name("request_path"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("/other/path".to_string())),
                None,
            )),
        })];
        provider
            .extract_partitions(&filters)
            .expect_err("should not match");
    }

    /// One path filter is one request, and its JSON object body is one row.
    #[tokio::test]
    async fn test_integration_jsonplaceholder_single_post() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/posts/1"))
            .respond_with(json_response(200, pretty_json(POST_1)))
            .expect(1)
            .mount(&origin)
            .await;

        let provider = origin_provider(&origin)
            .with_allowed_paths(["/posts/1"])
            .expect("allowed paths");
        let ctx = http_session("posts", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_path, content, response_status FROM posts WHERE request_path = '/posts/1'"
            )
            .await,
            vec![row(&["/posts/1", POST_1, "200"])]
        );

        origin.verify().await;
    }

    /// An `IN` list over `request_path` fans out to one request per path, and
    /// every row carries the path it was fetched from.
    #[tokio::test]
    async fn test_integration_jsonplaceholder_multiple_posts() {
        let origin = MockServer::start().await;
        for (route, post) in [
            ("/posts/1", POST_1),
            ("/posts/2", POST_2),
            ("/posts/3", POST_3),
        ] {
            Mock::given(method("GET"))
                .and(path(route))
                .respond_with(json_response(200, pretty_json(post)))
                .expect(1)
                .mount(&origin)
                .await;
        }

        let provider = origin_provider(&origin)
            .with_allowed_paths(["/posts/1", "/posts/2", "/posts/3"])
            .expect("allowed paths");
        let ctx = http_session("posts", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_path, content, response_status FROM posts WHERE request_path IN ('/posts/1', '/posts/2', '/posts/3') ORDER BY request_path"
            )
            .await,
            vec![
                row(&["/posts/1", POST_1, "200"]),
                row(&["/posts/2", POST_2, "200"]),
                row(&["/posts/3", POST_3, "200"]),
            ]
        );

        origin.verify().await;
    }

    /// A JSON array body is split into one row per element.
    #[tokio::test]
    async fn test_integration_jsonplaceholder_all_posts() {
        let posts: Vec<String> = (1..=5)
            .map(|id| format!(r#"{{"id":{id},"title":"post {id}","userId":1}}"#))
            .collect();

        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/posts"))
            .respond_with(json_response(
                200,
                pretty_json(&format!("[{}]", posts.join(","))),
            ))
            .expect(1)
            .mount(&origin)
            .await;

        let provider = origin_provider(&origin)
            .with_allowed_paths(["/posts"])
            .expect("allowed paths");
        let ctx = http_session("posts", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_path, content FROM posts WHERE request_path = '/posts' ORDER BY content"
            )
            .await,
            vec![
                row(&["/posts", posts[0].as_str()]),
                row(&["/posts", posts[1].as_str()]),
                row(&["/posts", posts[2].as_str()]),
                row(&["/posts", posts[3].as_str()]),
                row(&["/posts", posts[4].as_str()]),
            ]
        );

        origin.verify().await;
    }

    /// A request path is joined onto the base URL's own path, while the row's
    /// `request_path` stays the path the query filtered on.
    #[tokio::test]
    async fn test_integration_tvmaze_single_show() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v1/shows/1"))
            .respond_with(json_response(200, pretty_json(SHOW_1)))
            .expect(1)
            .mount(&origin)
            .await;

        let base_url = Url::parse(&format!("{}/api/v1", origin.uri()))
            .expect("the mock server's URI is a valid URL");
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            .with_allowed_paths(["/shows/1"])
            .expect("allowed paths");
        let ctx = http_session("shows", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_path, content FROM shows WHERE request_path = '/shows/1'"
            )
            .await,
            vec![row(&["/shows/1", SHOW_1])]
        );

        origin.verify().await;
    }

    /// A 4xx is the origin's answer rather than a transient failure: it is not
    /// retried, and it comes back as one row carrying the status and the error
    /// body, not as a query error.
    #[tokio::test]
    async fn test_integration_tvmaze_404_not_found() {
        const NOT_FOUND: &str =
            r#"{"code":0,"message":"Page not found.","name":"Not Found","status":404}"#;

        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/search/invalid_404"))
            .respond_with(json_response(404, pretty_json(NOT_FOUND)))
            .expect(1)
            .mount(&origin)
            .await;

        // What this asserts is that the connector can record a client-error
        // response as a row, which is `store` rather than the default.
        let provider = origin_provider(&origin)
            .with_error_response_action(ErrorResponseAction::Store)
            .with_allowed_paths(["/search/invalid_404"])
            .expect("allowed paths");
        let ctx = http_session("tvmaze", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_path, content, response_status FROM tvmaze WHERE request_path = '/search/invalid_404'"
            )
            .await,
            vec![row(&["/search/invalid_404", NOT_FOUND, "404"])]
        );

        origin.verify().await;
    }

    /// A 5xx is refused under every action — including `store`, which exists to
    /// keep a 404 working — so an outage cannot replace the dataset's rows.
    /// See [`ErrorResponseAction`].
    #[tokio::test]
    async fn test_integration_httpbin_500_server_error_is_refused_under_every_action() {
        // The SQL counterpart of the unit coverage: a server error is refused by
        // its status class, so even `store` does not record one.
        for action in [ErrorResponseAction::Store, ErrorResponseAction::Warn] {
            let origin = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/status/500"))
                .respond_with(ResponseTemplate::new(500))
                .expect(1)
                .mount(&origin)
                .await;

            let provider = origin_provider(&origin)
                .with_max_retries(0)
                .with_error_response_action(action)
                .with_allowed_paths(["/status/500"])
                .expect("allowed paths");
            let ctx = http_session("httpbin", provider);

            let error = ctx
                .sql("SELECT request_path, content, response_status FROM httpbin WHERE request_path = '/status/500'")
                .await
                .expect("query should plan")
                .collect()
                .await
                .expect_err("a server error must not be answered with rows");

            assert!(
                is_transient_origin_failure(&error),
                "{action}: a 500 is an origin that is down, not a row: {error}"
            );
            assert!(
                error.to_string().contains("500"),
                "{action}: the failure must name the status the origin gave: {error}"
            );

            origin.verify().await;
        }
    }

    /// An `OR` of equalities on `request_path` fans out to one request per path,
    /// like an `IN` list.
    #[tokio::test]
    async fn test_integration_tvmaze_multiple_shows() {
        let origin = MockServer::start().await;
        for (route, show) in [
            ("/shows/1", SHOW_1),
            ("/shows/2", SHOW_2),
            ("/shows/82", SHOW_82),
        ] {
            Mock::given(method("GET"))
                .and(path(route))
                .respond_with(json_response(200, pretty_json(show)))
                .expect(1)
                .mount(&origin)
                .await;
        }

        let provider = origin_provider(&origin)
            .with_allowed_paths(["/shows/1", "/shows/2", "/shows/82"])
            .expect("allowed paths");
        let ctx = http_session("shows", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_path, content FROM shows WHERE request_path = '/shows/1' OR request_path = '/shows/2' OR request_path = '/shows/82' ORDER BY request_path"
            )
            .await,
            vec![
                row(&["/shows/1", SHOW_1]),
                row(&["/shows/2", SHOW_2]),
                row(&["/shows/82", SHOW_82]),
            ]
        );

        origin.verify().await;
    }

    /// Selecting only `content` while filtering on `request_path` returns just
    /// that one column, with the filter still applied.
    #[tokio::test]
    async fn test_integration_tvmaze_projection() {
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/shows/1"))
            .respond_with(json_response(200, pretty_json(SHOW_1)))
            .expect(1)
            .mount(&origin)
            .await;

        let provider = origin_provider(&origin)
            .with_allowed_paths(["/shows/1"])
            .expect("allowed paths");
        let ctx = http_session("shows", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT content FROM shows WHERE request_path = '/shows/1'"
            )
            .await,
            vec![row(&[SHOW_1])]
        );

        origin.verify().await;
    }

    /// Aggregates count one row per fetched response.
    #[tokio::test]
    async fn test_integration_tvmaze_aggregation() {
        let origin = MockServer::start().await;
        for (route, show) in [("/shows/1", SHOW_1), ("/shows/2", SHOW_2)] {
            Mock::given(method("GET"))
                .and(path(route))
                .respond_with(json_response(200, pretty_json(show)))
                // Once per query: the origin sends no `Cache-Control`, so no
                // response is retained between the two queries below.
                .expect(2)
                .mount(&origin)
                .await;
        }

        let provider = origin_provider(&origin)
            .with_allowed_paths(["/shows/1", "/shows/2"])
            .expect("allowed paths");
        let ctx = http_session("shows", provider);

        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT content FROM shows WHERE request_path IN ('/shows/1', '/shows/2') ORDER BY content"
            )
            .await,
            vec![row(&[SHOW_2]), row(&[SHOW_1])]
        );
        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT COUNT(*) AS total FROM shows WHERE request_path IN ('/shows/1', '/shows/2')"
            )
            .await,
            vec![row(&["2"])]
        );

        origin.verify().await;
    }

    /// Query-parameter pagination in the shape of a search API: an
    /// `offset={offset}&limit={limit}` template merged into the base URL's own
    /// query, a page size of 3, rows taken from `/docs`, and at most two pages.
    /// The origin has a third page, which `max_pages` must keep the connector
    /// from fetching.
    #[tokio::test]
    async fn test_integration_openlibrary_query_param_pagination() {
        let docs: Vec<String> = (1..=7)
            .map(|n| format!(r#"{{"key":"/works/OL{n}W","title":"Book {n}"}}"#))
            .collect();

        let origin = MockServer::start().await;
        for (offset, page, expected_requests) in [
            ("0", &docs[0..3], 1_u64),
            ("3", &docs[3..6], 1),
            ("6", &docs[6..7], 0),
        ] {
            Mock::given(method("GET"))
                .and(path("/search.json"))
                .and(query_param("q", "tolkien"))
                .and(query_param("offset", offset))
                .and(query_param("limit", "3"))
                .respond_with(json_response(
                    200,
                    pretty_json(&format!(r#"{{"docs":[{}],"numFound":7}}"#, page.join(","))),
                ))
                .expect(expected_requests)
                .mount(&origin)
                .await;
        }

        let base_url = Url::parse(&format!("{}/search.json?q=tolkien", origin.uri()))
            .expect("the mock server's URI is a valid URL");
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            .with_pagination(PaginationConfig {
                query_params: Some("offset={offset}&limit={limit}".to_string()),
                page_size: Some(3),
                data_pointer: Some("/docs".to_string()),
                max_pages: Some(2),
                use_link_header: false,
                ..Default::default()
            })
            .expect("pagination config");
        let ctx = http_session("books", provider);

        // Exactly two full pages, each row stamped with the query that fetched it.
        let first_page = "q=tolkien&offset=0&limit=3";
        let second_page = "q=tolkien&offset=3&limit=3";
        assert_eq!(
            sql_rows(
                &ctx,
                "SELECT request_query, content FROM books ORDER BY content"
            )
            .await,
            vec![
                row(&[first_page, docs[0].as_str()]),
                row(&[first_page, docs[1].as_str()]),
                row(&[first_page, docs[2].as_str()]),
                row(&[second_page, docs[3].as_str()]),
                row(&[second_page, docs[4].as_str()]),
                row(&[second_page, docs[5].as_str()]),
            ]
        );

        origin.verify().await;
    }

    // --- Pagination tests ---

    #[test]
    fn test_parse_link_header_next() {
        assert_eq!(
            parse_link_header_next(
                r#"<https://api.example.com/items?page=2>; rel="next", <https://api.example.com/items?page=1>; rel="prev""#
            ),
            Some("https://api.example.com/items?page=2".to_string())
        );

        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/items?page=3>; rel="next""#),
            Some("https://api.example.com/items?page=3".to_string())
        );

        // No rel="next"
        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/items?page=1>; rel="prev""#),
            None
        );

        // Empty header
        assert_eq!(parse_link_header_next(""), None);
    }

    #[test]
    fn test_extract_next_page_info_json_pointer_url() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1, 2], "next": "https://api.example.com/items?page=2"}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Url(url)) => {
                assert_eq!(url.as_str(), "https://api.example.com/items?page=2");
            }
            other => panic!("Expected Url, got: {other:?}"),
        }
    }

    #[test]
    fn test_extract_next_page_info_json_pointer_token() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/cursor".to_string()),
            token_param: Some("cursor".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1, 2], "cursor": "abc123"}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Token(token)) => {
                assert_eq!(token, "abc123");
            }
            other => panic!("Expected Token, got: {other:?}"),
        }
    }

    #[test]
    fn test_extract_next_page_info_null_means_no_more_pages() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1, 2], "next": null}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        assert!(result.is_none(), "null next should mean no more pages");
    }

    #[test]
    fn test_extract_next_page_info_missing_pointer_means_no_more_pages() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next_url".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1, 2]}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        assert!(
            result.is_none(),
            "missing pointer should mean no more pages"
        );
    }

    #[test]
    fn test_extract_next_page_info_ssrf_protection() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1], "next": "https://evil.com/steal-data"}"#;
        let headers = vec![];

        let result = extract_next_page_info(content, &headers, &config, &base_url);
        assert!(result.is_err(), "should reject cross-origin next page URLs");
        let err_msg = result.expect_err("expected error").to_string();
        assert!(
            err_msg.contains("does not match"),
            "error should mention origin mismatch: {err_msg}"
        );
    }

    #[test]
    fn test_extract_next_page_info_link_header() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            use_link_header: true,
            ..Default::default()
        };
        let content = r"[1, 2, 3]";
        let headers = vec![(
            "link".to_string(),
            r#"<https://api.example.com/items?page=2>; rel="next""#.to_string(),
        )];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Url(url)) => {
                assert_eq!(url.as_str(), "https://api.example.com/items?page=2");
            }
            other => panic!("Expected Url from Link header, got: {other:?}"),
        }
    }

    #[test]
    fn test_extract_page_data_with_data_pointer() {
        let config = PaginationConfig {
            data_pointer: Some("/results".to_string()),
            ..Default::default()
        };
        let content = r#"{"results": [{"id": 1}, {"id": 2}], "next": "url"}"#;
        let rows = extract_page_data(content, &config, None).expect("should extract page data");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], r#"{"id":1}"#);
        assert_eq!(rows[1], r#"{"id":2}"#);
    }

    #[test]
    fn test_extract_page_data_with_limit() {
        let config = PaginationConfig {
            data_pointer: Some("/items".to_string()),
            ..Default::default()
        };
        let content = r#"{"items": [{"id": 1}, {"id": 2}, {"id": 3}]}"#;
        let rows = extract_page_data(content, &config, Some(2)).expect("should extract page data");
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_extract_page_data_without_data_pointer() {
        let config = PaginationConfig::default();
        let content = r#"[{"id": 1}, {"id": 2}]"#;
        let rows = extract_page_data(content, &config, None).expect("should extract page data");
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_extract_page_data_missing_pointer() {
        let config = PaginationConfig {
            data_pointer: Some("/nonexistent".to_string()),
            ..Default::default()
        };
        let content = r#"{"results": [1, 2, 3]}"#;
        // A mistyped pointer must fail and name the pointer, rather than quietly
        // yield zero rows from a page that has data.
        match extract_page_data(content, &config, None) {
            Err(DataFusionError::Execution(message)) => assert_eq!(
                message,
                "Failed to extract paginated HTTP response data: configured data pointer '/nonexistent' was not found in the response"
            ),
            other => panic!(
                "a missing data pointer must be an execution error that names it, got: {other:?}"
            ),
        }
    }

    #[test]
    fn test_build_query_with_token_no_existing() {
        let result = build_query_with_token(None, "cursor", "abc123");
        assert_eq!(result, "cursor=abc123");
    }

    #[test]
    fn test_build_query_with_token_append() {
        let result = build_query_with_token(Some("sort=date&limit=10"), "cursor", "abc123");
        assert_eq!(result, "sort=date&limit=10&cursor=abc123");
    }

    #[test]
    fn test_build_query_with_token_replace() {
        let result =
            build_query_with_token(Some("sort=date&cursor=old_token"), "cursor", "new_token");
        assert_eq!(result, "sort=date&cursor=new_token");
    }

    #[test]
    fn test_pagination_config_validation_requires_next_source() {
        let provider = base_provider();
        let result = provider.with_pagination(PaginationConfig {
            use_link_header: false,
            ..Default::default()
        });
        assert!(
            result.is_err(),
            "should require next_pointer or link_header"
        );
    }

    #[test]
    fn test_pagination_default_enables_link_header() {
        let provider = base_provider();
        let result = provider.with_pagination(PaginationConfig::default());
        assert!(
            result.is_ok(),
            "default config with link_header=true should be valid"
        );
    }

    #[test]
    fn test_pagination_config_validation_token_needs_pointer() {
        let provider = base_provider();
        let result = provider.with_pagination(PaginationConfig {
            use_link_header: true,
            token_param: Some("cursor".to_string()),
            ..Default::default()
        });
        assert!(
            result.is_err(),
            "token_param without next_pointer should fail"
        );
    }

    #[test]
    fn test_pagination_config_valid_with_next_pointer() {
        let provider = base_provider();
        let result = provider.with_pagination(PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        });
        assert!(result.is_ok(), "should accept valid pagination config");
        assert!(
            result.expect("valid config").is_paginated(),
            "should report as paginated"
        );
    }

    #[test]
    fn test_pagination_config_valid_with_link_header() {
        let provider = base_provider();
        let result = provider.with_pagination(PaginationConfig {
            use_link_header: true,
            ..Default::default()
        });
        assert!(result.is_ok(), "should accept link_header pagination");
    }

    #[test]
    fn test_pagination_config_valid_with_no_max_pages_limit() {
        let provider = base_provider();
        let result = provider.with_pagination(PaginationConfig {
            next_pointer: Some("/next".to_string()),
            use_link_header: false,
            max_pages: None,
            ..Default::default()
        });
        assert!(result.is_ok(), "should accept no max-pages limit");
    }

    #[test]
    fn test_pagination_config_rejects_zero_max_pages() {
        let provider = base_provider();
        let error = provider
            .with_pagination(PaginationConfig {
                next_pointer: Some("/next".to_string()),
                use_link_header: false,
                max_pages: Some(0),
                ..Default::default()
            })
            .expect_err("zero max_pages should fail");
        match error {
            Error::Configuration { message } => {
                assert!(
                    message.contains("pagination_max_pages"),
                    "error should mention pagination_max_pages: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_pagination_rejects_repeated_request_url() {
        let mut state = PaginationState {
            page: 1,
            next_info: None,
            rows_fetched: 0,
            path: None,
            query: None,
            body: None,
            request_headers: None,
            limit: None,
            done: false,
            last_page_path: None,
            last_page_query: None,
            recent_page_urls: VecDeque::new(),
        };
        let url =
            Url::parse("https://api.example.com/items?page=2").expect("test URL should be valid");

        record_pagination_request_url(&mut state, &url).expect("first request should be accepted");
        let error = record_pagination_request_url(&mut state, &url)
            .expect_err("repeated request should fail");

        match error {
            Error::Pagination { message } => {
                assert!(
                    message.contains("repeated next page request"),
                    "error should mention repeated pagination request: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_pagination_repeated_request_tracking_is_bounded() {
        let mut state = PaginationState {
            page: 1,
            next_info: None,
            rows_fetched: 0,
            path: None,
            query: None,
            body: None,
            request_headers: None,
            limit: None,
            done: false,
            last_page_path: None,
            last_page_query: None,
            recent_page_urls: VecDeque::new(),
        };

        for page in 0..=PAGINATION_REPEAT_DETECTION_WINDOW {
            let url = Url::parse(&format!("https://api.example.com/items?page={page}"))
                .expect("test URL should be valid");
            record_pagination_request_url(&mut state, &url)
                .expect("unique request should be accepted");
        }

        assert_eq!(
            state.recent_page_urls.len(),
            PAGINATION_REPEAT_DETECTION_WINDOW,
            "recent URL tracking should be capped"
        );

        let evicted_url =
            Url::parse("https://api.example.com/items?page=0").expect("test URL should be valid");
        record_pagination_request_url(&mut state, &evicted_url)
            .expect("evicted URL should not be retained forever");
    }

    async fn start_query_param_pagination_server(stop_offset: usize) -> (Url, Arc<AtomicUsize>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server should bind");
        let address = listener.local_addr().expect("mock server should have addr");
        let request_count = Arc::new(AtomicUsize::new(0));
        let request_count_for_server = Arc::clone(&request_count);

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let request_count = Arc::clone(&request_count_for_server);

                tokio::spawn(async move {
                    let mut buffer = [0_u8; 1024];
                    let bytes_read = stream.read(&mut buffer).await.unwrap_or(0);
                    request_count.fetch_add(1, Ordering::SeqCst);

                    let request = String::from_utf8_lossy(&buffer[..bytes_read]);
                    let request_target = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let request_url = Url::parse(&format!("http://localhost{request_target}"))
                        .expect("request target should form a valid URL");
                    let offset = request_url
                        .query_pairs()
                        .find_map(|(key, value)| {
                            (key == "offset")
                                .then(|| value.parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);

                    let body = if offset < stop_offset {
                        format!(r#"{{"docs":[{{"id":{offset}}}]}}"#)
                    } else {
                        r#"{"docs":[]}"#.to_string()
                    };
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });

        (
            Url::parse(&format!("http://{address}/items")).expect("mock URL should be valid"),
            request_count,
        )
    }

    /// Like [`start_query_param_pagination_server`], but the final "page" is a
    /// retryable origin failure (`503` with an empty body) rather than a
    /// legitimate empty page.
    async fn start_query_param_pagination_server_with_failing_final_page(
        stop_offset: usize,
    ) -> Url {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server should bind");
        let address = listener.local_addr().expect("mock server should have addr");

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };

                tokio::spawn(async move {
                    let mut buffer = [0_u8; 1024];
                    let bytes_read = stream.read(&mut buffer).await.unwrap_or(0);

                    let request = String::from_utf8_lossy(&buffer[..bytes_read]);
                    let request_target = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let request_url = Url::parse(&format!("http://localhost{request_target}"))
                        .expect("request target should form a valid URL");
                    let offset = request_url
                        .query_pairs()
                        .find_map(|(key, value)| {
                            (key == "offset")
                                .then(|| value.parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);

                    let response = if offset < stop_offset {
                        let body = format!(r#"{{"docs":[{{"id":{offset}}}]}}"#);
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    } else {
                        let body = r#"{"docs":[]}"#;
                        format!(
                            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    };
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });

        Url::parse(&format!("http://{address}/items")).expect("mock URL should be valid")
    }

    /// Regression test: a paginated fetch that ends on a retryable-status,
    /// empty-body page (e.g. the origin starts answering `503` mid-pagination)
    /// must surface that as an error rather than the "no more pages" case at
    /// provider.rs's pagination loop, which returns `Ok(None)` before
    /// `create_batch_from_rows`'s own retryable-status check ever runs.
    #[tokio::test]
    async fn test_pagination_surfaces_a_retryable_empty_final_page_as_an_error() {
        use datafusion::prelude::SessionContext;

        let base_url = start_query_param_pagination_server_with_failing_final_page(2).await;
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            .with_max_retries(0)
            .with_pagination(PaginationConfig {
                query_params: Some("offset={offset}&limit={limit}".to_string()),
                page_size: Some(1),
                data_pointer: Some("/docs".to_string()),
                max_pages: None,
                use_link_header: false,
                ..Default::default()
            })
            .expect("pagination config should be valid");

        let ctx = SessionContext::new();
        ctx.register_table("items", Arc::new(provider))
            .expect("table should register");

        let result = ctx
            .sql("SELECT content FROM items")
            .await
            .expect("query should plan")
            .collect()
            .await;

        assert!(
            result.is_err(),
            "a 503 on the final page must surface as an error, not a silently truncated \
            successful result"
        );
    }

    #[tokio::test]
    async fn test_pagination_without_max_pages_fetches_past_default_limit() {
        use datafusion::prelude::SessionContext;
        use std::sync::atomic::Ordering;

        let rows_to_return = DEFAULT_PAGINATION_MAX_PAGES + 5;
        let (base_url, request_count) = start_query_param_pagination_server(rows_to_return).await;
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            .with_pagination(PaginationConfig {
                query_params: Some("offset={offset}&limit={limit}".to_string()),
                page_size: Some(1),
                data_pointer: Some("/docs".to_string()),
                max_pages: None,
                use_link_header: false,
                ..Default::default()
            })
            .expect("pagination config should be valid");

        let ctx = SessionContext::new();
        ctx.register_table("items", Arc::new(provider))
            .expect("table should register");

        let results = ctx
            .sql("SELECT content FROM items")
            .await
            .expect("query should plan")
            .collect()
            .await
            .expect("query should execute");

        let total_rows: usize = results.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total_rows, rows_to_return,
            "unlimited pagination should fetch beyond the default safety limit"
        );
        assert!(
            request_count.load(Ordering::SeqCst) > DEFAULT_PAGINATION_MAX_PAGES,
            "execution should request pages beyond the old safety limit"
        );
    }

    /// With `pagination_query_params`, every page's rows carry the `request_query` the
    /// query filtered on, not the page's own query string, so the filter `DataFusion`
    /// applies again keeps them.
    #[tokio::test]
    async fn test_query_param_pagination_rows_keep_the_request_query_filter_value() {
        use datafusion::arrow::array::AsArray;
        use datafusion::prelude::SessionContext;

        let (base_url, _) = start_query_param_pagination_server(3).await;
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            .enable_query_filters(1024)
            .with_pagination(PaginationConfig {
                query_params: Some("offset={offset}&limit={limit}".to_string()),
                page_size: Some(1),
                data_pointer: Some("/docs".to_string()),
                max_pages: None,
                use_link_header: false,
                ..Default::default()
            })
            .expect("pagination config should be valid");

        let ctx = SessionContext::new();
        ctx.register_table("items", Arc::new(provider))
            .expect("table should register");

        let results = ctx
            .sql("SELECT request_query FROM items WHERE request_query = 'region=west'")
            .await
            .expect("query should plan")
            .collect()
            .await
            .expect("query should execute");

        let request_queries: Vec<Option<&str>> = results
            .iter()
            .flat_map(|batch| batch.column(0).as_string::<i32>().iter())
            .collect();
        assert_eq!(request_queries, vec![Some("region=west"); 3]);
    }

    /// With `pagination_query_params`, a `request_query` filter that names a page's own
    /// pagination parameters returns only that page's rows.
    #[tokio::test]
    async fn test_query_param_pagination_filter_on_a_page_query_returns_only_that_page() {
        use datafusion::arrow::array::AsArray;
        use datafusion::prelude::SessionContext;

        let (base_url, _) = start_query_param_pagination_server(3).await;
        let provider = HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            .enable_query_filters(1024)
            .with_pagination(PaginationConfig {
                query_params: Some("offset={offset}&limit={limit}".to_string()),
                page_size: Some(1),
                data_pointer: Some("/docs".to_string()),
                max_pages: None,
                use_link_header: false,
                ..Default::default()
            })
            .expect("pagination config should be valid");

        let ctx = SessionContext::new();
        ctx.register_table("items", Arc::new(provider))
            .expect("table should register");

        let results = ctx
            .sql(
                "SELECT request_query, content FROM items WHERE request_query = 'offset=1&limit=1'",
            )
            .await
            .expect("query should plan")
            .collect()
            .await
            .expect("query should execute");

        let rows: Vec<(Option<&str>, Option<&str>)> = results
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_string::<i32>()
                    .iter()
                    .zip(batch.column(1).as_string::<i32>().iter())
            })
            .collect();
        assert_eq!(rows, vec![(Some("offset=1&limit=1"), Some(r#"{"id":1}"#))]);
    }

    /// Serve `status` with `body` on every request, counting them, and return the URL to
    /// point a provider at. Kept off `wiremock` so the request count is observed the same
    /// way the sibling pagination server does it.
    async fn start_status_server(status: u16, body: &'static str) -> (Url, Arc<AtomicUsize>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server should bind");
        let address = listener.local_addr().expect("mock server should have addr");
        let request_count = Arc::new(AtomicUsize::new(0));
        let request_count_for_server = Arc::clone(&request_count);

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let request_count = Arc::clone(&request_count_for_server);

                tokio::spawn(async move {
                    let mut buffer = [0_u8; 1024];
                    let _ = stream.read(&mut buffer).await;
                    request_count.fetch_add(1, Ordering::SeqCst);

                    let response = format!(
                        "HTTP/1.1 {status} STATUS\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });

        (
            Url::parse(&format!("http://{address}/items")).expect("mock URL should be valid"),
            request_count,
        )
    }

    const TEST_DATASET: &str = "http_items";

    fn status_provider(base_url: Url, action: ErrorResponseAction) -> HttpTableProvider {
        HttpTableProvider::new(base_url, Client::new(), "json".to_string(), false)
            // The ladder is not what these assert, and every retry is a real sleep.
            .with_max_retries(0)
            .with_error_response_action(action)
            .with_dataset_name(TEST_DATASET)
    }

    /// Run `SELECT content, response_status` against a provider serving one status.
    async fn scan_status_dataset(
        base_url: Url,
        action: ErrorResponseAction,
    ) -> std::result::Result<Vec<RecordBatch>, DataFusionError> {
        scan_provider(status_provider(base_url, action)).await
    }

    /// Run `SELECT content, response_status` against `provider`.
    async fn scan_provider(
        provider: HttpTableProvider,
    ) -> std::result::Result<Vec<RecordBatch>, DataFusionError> {
        use datafusion::prelude::SessionContext;

        let ctx = SessionContext::new();
        ctx.register_table("items", Arc::new(provider))
            .expect("table should register");
        ctx.sql("SELECT content, response_status FROM items")
            .await?
            .collect()
            .await
    }

    #[test]
    fn refusing_a_permanent_status_is_not_a_retriable_refresh_failure() {
        use datafusion_table_providers::util::retriable_error::is_retriable_error;

        // What this pins is not the DataFusionError variant but what the refresh layer
        // does with it: `check_and_mark_retriable_error` treats everything except
        // Plan/SQL/SchemaError as retriable, so an over-broad mapping has one refresh
        // invocation re-asking an origin that will keep answering 404.
        for status in [400, 401, 403, 404, 410, 451] {
            let df: DataFusionError = Error::ErrorResponse {
                status,
                endpoint: "https://api.example.com/items".to_string(),
                dataset: "dataset 'items'".to_string(),
            }
            .into();
            assert!(
                !is_retriable_error(&check_retriable(df)),
                "{status} will not change on a retry, so a refresh must not re-ask for it"
            );
        }

        // The statuses the request ladder itself retries are the ones a later refresh may
        // usefully retry too; the two read the same predicate so they cannot drift.
        for status in [429, 500, 502, 503, 504] {
            let df: DataFusionError = Error::ErrorResponse {
                status,
                endpoint: "https://api.example.com/items".to_string(),
                dataset: "dataset 'items'".to_string(),
            }
            .into();
            assert!(
                is_retriable_error(&check_retriable(df)),
                "{status} is transient, so a later refresh should retry it"
            );
        }
    }

    /// Put a `DataFusionError` through the same wrapping the refresh path applies before
    /// it asks whether the error is retriable.
    fn check_retriable(err: DataFusionError) -> DataFusionError {
        datafusion_table_providers::util::retriable_error::check_and_mark_retriable_error(err)
    }

    #[test]
    fn a_refused_transient_status_is_recognisable_through_any_wrapping() {
        let refused = |status| -> DataFusionError {
            Error::ErrorResponse {
                status,
                endpoint: "https://api.example.com".to_string(),
                dataset: "dataset 'items'".to_string(),
            }
            .into()
        };
        for status in [429, 500, 503] {
            assert!(is_transient_origin_failure(&refused(status)), "{status}");
            // The shapes an execution error takes on its way out of a plan.
            let wrapped = DataFusionError::Context(
                "scan".to_string(),
                Box::new(DataFusionError::Shared(Arc::new(refused(status)))),
            );
            assert!(is_transient_origin_failure(&wrapped), "{status} wrapped");
        }
        for status in [400, 404] {
            assert!(
                !is_transient_origin_failure(&refused(status)),
                "{status} is an answer about the resource, not an origin that is down"
            );
        }
        assert!(!is_transient_origin_failure(&DataFusionError::Execution(
            "connection reset".to_string()
        )));
    }

    #[test]
    fn an_error_never_prints_the_part_of_a_url_that_carries_secrets() {
        let url = Url::parse(
            "https://tenant:hunter2@api.example.com:8443/v1/items?api_key=SECRET&cursor=TOKEN#frag",
        )
        .expect("valid URL");

        let label = endpoint_label(&url);
        for secret in ["hunter2", "tenant", "SECRET", "TOKEN", "api_key", "frag"] {
            assert!(
                !label.contains(secret),
                "the label must not carry '{secret}': {label}"
            );
        }

        // Still has to say which host was fetched, or the error is not worth reading.
        assert!(
            label.contains("api.example.com"),
            "the label must still name the host: {label}"
        );
        assert!(
            label.contains("8443"),
            "a non-default port is part of the endpoint: {label}"
        );
        // The path goes too. An operator keeps credentials there — a webhook's secret is
        // the path — and the reader of this message is whoever ran the query, not
        // necessarily someone entitled to see the spicepod. The dataset named alongside it
        // is what identifies the endpoint.
        assert!(
            !label.contains("/v1/items"),
            "the configured path is not the reader's to see: {label}"
        );

        // And the message built from it inherits that, on both the error and the row-keeping
        // path — the warning interpolates the same label.
        let message = Error::ErrorResponse {
            status: 503,
            endpoint: label,
            dataset: "dataset 'items'".to_string(),
        }
        .to_string();
        assert!(
            !message.contains("SECRET") && !message.contains("hunter2"),
            "the rendered error must not carry the query or userinfo: {message}"
        );
    }

    /// The secret-in-the-path shape specifically: a webhook endpoint keeps its whole
    /// credential in the path the operator configured, so a label that renders the path
    /// hands it to anyone who can provoke a non-2xx.
    #[test]
    fn an_error_never_prints_a_secret_the_configured_path_carries() {
        let url = Url::parse("https://hooks.example.com/services/T0000/B0000/tOkEnSeCrEt")
            .expect("valid URL");

        let label = endpoint_label(&url);
        for secret in ["tOkEnSeCrEt", "B0000", "T0000", "services"] {
            assert!(
                !label.contains(secret),
                "the label must not carry '{secret}' from the path: {label}"
            );
        }
        assert_eq!(label, "https://hooks.example.com");

        let message = Error::ErrorResponse {
            status: 401,
            endpoint: label,
            dataset: "dataset 'alerts'".to_string(),
        }
        .to_string();
        assert!(
            !message.contains("tOkEnSeCrEt"),
            "the rendered error must not carry the path secret: {message}"
        );
        // The message is still actionable: it names the dataset to look up.
        assert!(
            message.contains("dataset 'alerts'"),
            "the error must still name the dataset: {message}"
        );
    }

    #[tokio::test]
    async fn an_error_never_prints_a_path_the_query_chose() {
        // `allowed_request_paths` admits paths by glob, so a wildcard allowlist lets a
        // SQL filter name any path under the endpoint — and `build_request_url` appends
        // it. A path segment can therefore be a webhook secret or an embedded token, so
        // the label has to come from the configured endpoint rather than the request.
        let (base_url, _) = start_status_server(404, r#"{"error":"not found"}"#).await;

        let provider = status_provider(base_url, ErrorResponseAction::Error)
            .with_allowed_paths(vec!["/*".to_string()])
            .expect("a wildcard allowlist is valid");

        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("items", Arc::new(provider))
            .expect("table should register");

        let error = ctx
            .sql("SELECT content FROM items WHERE request_path = '/webhook/PATH-TOKEN'")
            .await
            .expect("query should plan")
            .collect()
            .await
            .expect_err("a 404 must not be answered with rows");

        let message = error.to_string();
        assert!(
            !message.contains("PATH-TOKEN"),
            "a path the query chose must not reach the failure: {message}"
        );
        assert!(
            message.contains("404"),
            "the failure must still name the status: {message}"
        );
    }

    #[test]
    fn error_response_action_reads_every_documented_value() {
        for action in ErrorResponseAction::VARIANTS {
            let spelling = action.as_str();
            let parsed: ErrorResponseAction = spelling
                .parse()
                .unwrap_or_else(|()| panic!("'{spelling}' is documented and must parse"));
            assert_eq!(
                parsed, action,
                "'{spelling}' must round-trip through as_str"
            );
            assert!(
                ErrorResponseAction::accepted_values().contains(spelling),
                "'{spelling}' must be listed to the user"
            );
        }

        // Case and surrounding whitespace are the operator's, not the parser's.
        assert_eq!(
            "  ERROR ".parse::<ErrorResponseAction>(),
            Ok(ErrorResponseAction::Error)
        );

        // A value that is not one of them must not fall back to a policy: the connector
        // reports it, and the operator learns their setting did not take.
        for rejected in ["", "fail", "retain", "eror", "true"] {
            assert!(
                rejected.parse::<ErrorResponseAction>().is_err(),
                "'{rejected}' is not a documented action and must be rejected"
            );
        }
    }

    #[test]
    fn error_response_action_defaults_to_refusing() {
        // The default decides whether an origin failure can replace an accelerated
        // table's contents with error bodies (#13515), so it is asserted rather than
        // left to the derive.
        assert_eq!(ErrorResponseAction::default(), ErrorResponseAction::Error);
    }

    #[tokio::test]
    async fn a_server_error_response_does_not_become_a_row() {
        use std::sync::atomic::Ordering;

        let (base_url, request_count) =
            start_status_server(503, r#"{"error":"unavailable"}"#).await;

        let error = scan_status_dataset(base_url, ErrorResponseAction::Error)
            .await
            .expect_err("a 503 must not be answered with rows");

        let message = error.to_string();
        assert!(
            message.contains("503"),
            "the failure must name the status the origin gave: {message}"
        );
        assert!(
            message.contains("spiceai.org/docs/components/data-connectors/https"),
            "the failure must link the connector's docs: {message}"
        );
        // A 503 is refused by its status class, not by the action, so the remedy must not
        // name a setting that would not change it. Offering `warn` here would send the
        // operator to a value that leaves the refusal exactly where it was.
        assert!(
            !message.contains("`on_error_response: warn`")
                && !message.contains("`on_error_response: store`"),
            "no action records a server error, so neither may be offered as the remedy: {message}"
        );
        assert!(
            message.contains("max_retries"),
            "the remedy for an origin that stayed down is the retry budget: {message}"
        );
        // Several datasets can share one endpoint with different request filters, so the
        // endpoint alone does not say which one failed.
        assert!(
            message.contains(TEST_DATASET),
            "the failure must name the dataset: {message}"
        );

        // The extra request that existed only to turn an exhausted retry into a row is
        // not worth spending on an origin that has already failed.
        assert_eq!(
            request_count.load(Ordering::SeqCst),
            1,
            "refusing must not cost a second request"
        );
    }

    /// Hang up on the first `hangups` connections without answering, then answer
    /// `status`: a ladder that meets a network failure before the status it ends on.
    async fn start_hangup_then_status_server(
        hangups: usize,
        status: u16,
        body: &'static str,
    ) -> (Url, Arc<AtomicUsize>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server should bind");
        let address = listener.local_addr().expect("mock server should have addr");
        let request_count = Arc::new(AtomicUsize::new(0));
        let request_count_for_server = Arc::clone(&request_count);

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let request_count = Arc::clone(&request_count_for_server);
                tokio::spawn(async move {
                    let mut buffer = [0_u8; 1024];
                    let _ = stream.read(&mut buffer).await;
                    let seen = request_count.fetch_add(1, Ordering::SeqCst);
                    if seen < hangups {
                        drop(stream);
                        return;
                    }
                    let response = format!(
                        "HTTP/1.1 {status} STATUS\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });

        (
            Url::parse(&format!("http://{address}/items")).expect("mock URL should be valid"),
            request_count,
        )
    }

    #[tokio::test]
    async fn a_transient_status_after_a_network_failure_is_still_refused() {
        use std::sync::atomic::Ordering;

        // A ladder whose earlier attempt failed on the network and whose last allowed
        // attempt is answered with a 5xx: the status is refused rather than recorded
        // under every action, and nothing is asked past the budget.
        for action in [ErrorResponseAction::Store, ErrorResponseAction::Warn] {
            let (base_url, requests) =
                start_hangup_then_status_server(1, 503, r#"{"error":"upstream is down"}"#).await;

            let error = scan_provider(status_provider(base_url, action).with_max_retries(1))
                .await
                .expect_err("the last allowed attempt must not record a 503 either");

            assert!(
                error.to_string().contains("503"),
                "{action}: the failure must name the status the origin gave: {error}"
            );
            assert_eq!(
                requests.load(Ordering::SeqCst),
                2,
                "{action}: one hung-up attempt, then the one retry the budget allows"
            );
        }
    }

    /// Serve `status` with a `Content-Length` that overstates the body, then hang up — the
    /// read fails after a valid status line, which `extract_response` treats as transient.
    async fn start_truncated_body_server(status: u16) -> (Url, Arc<AtomicUsize>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server should bind");
        let address = listener.local_addr().expect("mock server should have addr");
        let request_count = Arc::new(AtomicUsize::new(0));
        let request_count_for_server = Arc::clone(&request_count);

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let request_count = Arc::clone(&request_count_for_server);
                tokio::spawn(async move {
                    let mut buffer = [0_u8; 1024];
                    let _ = stream.read(&mut buffer).await;
                    request_count.fetch_add(1, Ordering::SeqCst);
                    let head = format!(
                        "HTTP/1.1 {status} STATUS\r\nContent-Type: application/json\r\nContent-Length: 400\r\n\r\n"
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(b"{\"partial\":").await;
                    let _ = stream.flush().await;
                    drop(stream);
                });
            }
        });

        (
            Url::parse(&format!("http://{address}/items")).expect("mock URL should be valid"),
            request_count,
        )
    }

    /// Collect the `warn`-level lines emitted while `body` runs.
    async fn warnings_emitted_during<F>(body: F) -> Vec<String>
    where
        F: std::future::Future<Output = ()>,
    {
        use std::sync::Mutex;
        use tracing_subscriber::fmt::MakeWriter;

        #[derive(Clone)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> MakeWriter<'a> for Buffer {
            type Writer = Self;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }

        let sink = Buffer(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(sink.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();

        // `set_default` rather than `with_default`: the latter takes a closure, which would
        // force a `block_on` inside the test's own current-thread runtime and deadlock
        // against the mock server's spawned tasks. The guard covers the provider's
        // emissions because `#[tokio::test]` keeps this future on one thread.
        let guard = tracing::subscriber::set_default(subscriber);
        body.await;
        drop(guard);

        let captured = sink
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        String::from_utf8_lossy(&captured)
            .lines()
            .filter(|line| line.contains("WARN"))
            .map(ToString::to_string)
            .collect()
    }

    #[tokio::test]
    async fn warn_speaks_only_for_a_body_it_actually_has() {
        use std::sync::atomic::Ordering;

        // The warning claims a row is being recorded. `extract_response` treats a broken
        // read as transient and the request is retried, so a warning emitted before it
        // would make that claim on every attempt while producing no row at all. A 404,
        // because `warn` reaches the body read only for a status it may record: a 5xx is
        // refused before that, which would leave this test passing whatever the
        // warning's placement.
        let (base_url, request_count) = start_truncated_body_server(404).await;
        let url = base_url.clone();

        let warnings = warnings_emitted_during(async move {
            let _ = scan_status_dataset(url, ErrorResponseAction::Warn).await;
        })
        .await;

        assert!(
            request_count.load(Ordering::SeqCst) >= 1,
            "the server must have been asked at least once"
        );
        assert!(
            warnings.is_empty(),
            "no row was produced, so nothing should have claimed one: {warnings:#?}"
        );
    }

    #[tokio::test]
    async fn warn_speaks_once_for_the_row_it_records() {
        let (base_url, _) = start_status_server(404, r#"{"error":"not found"}"#).await;
        let url = base_url.clone();

        let warnings = warnings_emitted_during(async move {
            let _ = scan_status_dataset(url, ErrorResponseAction::Warn).await;
        })
        .await;

        assert_eq!(
            warnings.len(),
            1,
            "one recorded row is one warning: {warnings:#?}"
        );
        assert!(
            warnings[0].contains("404") && warnings[0].contains("on_error_response"),
            "the warning must name the status and the parameter: {warnings:#?}"
        );
    }

    #[tokio::test]
    async fn a_client_error_response_does_not_become_a_row() {
        // 404 is never retried, so it reaches the decision on the first response rather
        // than through the exhausted ladder — a separate route to the same substitution.
        let (base_url, _) = start_status_server(404, r#"{"error":"not found"}"#).await;

        let error = scan_status_dataset(base_url, ErrorResponseAction::Error)
            .await
            .expect_err("a 404 must not be answered with rows");

        let message = error.to_string();
        assert!(
            message.contains("404"),
            "the failure must name the status the origin gave: {message}"
        );
        // A client error *is* selectable, so this is the message that must carry the
        // remedy — and it has to be `warn`, which records the body and says so, not the
        // silent `store` this parameter exists to stop being the accident.
        assert!(
            message.contains("`on_error_response: warn`"),
            "a selectable status must offer `warn` as the remedy: {message}"
        );
        assert!(
            !message.contains("`on_error_response: store`"),
            "the failure must not offer the silent form as the remedy: {message}"
        );
    }

    /// `warn` and `store` record client errors only, as the parameter documents. A
    /// `304` answers a conditional request header, and a `300` or a `302` without a
    /// `Location` is a redirect the client did not follow: none carries content to
    /// record, so none becomes a row under any action, asking again would get the same
    /// answer, and the failure does not offer `warn` as the remedy.
    #[tokio::test]
    async fn a_status_outside_the_client_error_class_is_never_recorded() {
        use std::sync::atomic::Ordering;

        for status in [300, 302, 304] {
            for action in ErrorResponseAction::VARIANTS {
                let (base_url, requests) = start_status_server(status, "").await;

                let error = scan_provider(status_provider(base_url, action).with_max_retries(2))
                    .await
                    .expect_err("a status outside the client-error class must not become a row");
                assert_eq!(
                    requests.load(Ordering::SeqCst),
                    1,
                    "{action}/{status}: a status that is not retried is asked once"
                );

                let message = error.to_string();
                assert!(
                    message.contains(&status.to_string()),
                    "{action}/{status}: the failure must name the status: {message}"
                );
                assert!(
                    !message.contains("`on_error_response: warn`"),
                    "{action}/{status}: `warn` cannot record this status, so it must not be offered: {message}"
                );
            }
        }
    }

    /// The redirect wording belongs to `3xx` only. Any other status outside the
    /// recordable class still names the remedy that applies, without `warn`.
    #[test]
    fn the_remedy_names_redirects_only_for_a_redirect() {
        for status in [100, 600, 999] {
            let remedy = error_response_remedy(status);
            assert!(
                !remedy.contains("304") && !remedy.contains("redirect"),
                "{status}: {remedy}"
            );
            assert!(
                !remedy.contains("`on_error_response: warn`"),
                "{status}: {remedy}"
            );
        }
        assert!(error_response_remedy(304).contains("If-None-Match"));
    }

    #[tokio::test]
    async fn store_keeps_recording_an_error_response_as_a_row() {
        // The 404-as-a-business-fact dataset this connector already serves: `store` is
        // the setting that keeps it working, so it is what makes the default a choice
        // rather than a removal.
        for action in [ErrorResponseAction::Store, ErrorResponseAction::Warn] {
            let (base_url, _) = start_status_server(404, r#"{"error":"not found"}"#).await;

            let batches = scan_status_dataset(base_url, action)
                .await
                .unwrap_or_else(|e| panic!("{action} must answer with the response body: {e}"));

            let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(total_rows, 1, "{action} must record the response as a row");

            let statuses = batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("response_status should be UInt16Array");
            assert_eq!(
                statuses.value(0),
                404,
                "{action} must record the status the origin gave"
            );
        }
    }

    #[tokio::test]
    async fn an_exhausted_transient_status_is_never_recorded_as_a_row() {
        use std::sync::atomic::Ordering;

        // `store`/`warn` exist for the dataset that reads a 404 body as a business fact;
        // a 5xx or 429 is never that (see [`ErrorResponseAction`]). Admitting one here
        // would let an outage replace an accelerated table's contents under the very
        // setting chosen to keep a 404 working — the gap spiceai/spiceai#13578 reports.
        for status in [500, 502, 503, 504, 429] {
            for action in [ErrorResponseAction::Store, ErrorResponseAction::Warn] {
                let (base_url, requests) =
                    start_status_server(status, r#"{"error":"upstream is down"}"#).await;

                let error = scan_status_dataset(base_url, action)
                    .await
                    .expect_err("a transient status must not be answered with rows");

                assert!(
                    error.to_string().contains(&status.to_string()),
                    "the failure must name the status the origin gave: {error}"
                );
                assert_eq!(
                    requests.load(Ordering::SeqCst),
                    1,
                    "{action}/{status}: one request, the whole of a zero-retry budget"
                );
            }
        }
    }

    #[tokio::test]
    async fn refusing_an_error_response_leaves_a_successful_one_alone() {
        // The control for the two refusal tests: the guard must decide on the status,
        // not on every response reaching it.
        let (base_url, _) = start_status_server(200, r#"{"id":1}"#).await;

        let batches = scan_status_dataset(base_url, ErrorResponseAction::Error)
            .await
            .expect("a 200 must still be answered with rows");

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 1, "a successful response is still data");
    }

    #[test]
    fn test_extract_next_page_info_nested_pointer() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/pagination/next_url".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [], "pagination": {"next_url": "https://api.example.com/items?offset=20"}}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Url(url)) => {
                assert_eq!(url.as_str(), "https://api.example.com/items?offset=20");
            }
            other => panic!("Expected Url from nested pointer, got: {other:?}"),
        }
    }

    #[test]
    fn test_extract_next_page_info_empty_string_means_no_more_pages() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1], "next": ""}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        assert!(
            result.is_none(),
            "empty string next should mean no more pages"
        );
    }

    #[test]
    fn test_extract_next_page_info_relative_url() {
        let base_url = Url::parse("https://api.example.com/v1").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1], "next": "/v1/items?page=2"}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Url(url)) => {
                assert_eq!(url.as_str(), "https://api.example.com/v1/items?page=2");
            }
            other => panic!("Expected Url from relative path, got: {other:?}"),
        }
    }

    #[test]
    fn test_extract_next_page_info_relative_link_header() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            use_link_header: true,
            ..Default::default()
        };
        let content = r"[1, 2]";
        let headers = vec![(
            "link".to_string(),
            r#"</items?page=3>; rel="next""#.to_string(),
        )];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Url(url)) => {
                assert_eq!(url.as_str(), "https://api.example.com/items?page=3");
            }
            other => panic!("Expected Url from relative Link header, got: {other:?}"),
        }
    }

    #[test]
    fn test_extract_next_page_info_pointer_missing_falls_through_to_link_header() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/pagination/next_url".to_string()),
            use_link_header: true,
            ..Default::default()
        };
        // Response has no /pagination/next_url field, but does have a Link header
        let content = r#"{"data": [1, 2]}"#;
        let headers = vec![(
            "link".to_string(),
            r#"<https://api.example.com/items?page=2>; rel="next""#.to_string(),
        )];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Url(url)) => {
                assert_eq!(
                    url.as_str(),
                    "https://api.example.com/items?page=2",
                    "should fall through to Link header when pointer is missing"
                );
            }
            other => panic!("Expected Url from Link header fallthrough, got: {other:?}"),
        }
    }

    #[test]
    fn test_build_query_with_token_special_chars() {
        // Tokens with special characters should be properly percent-encoded
        let result = build_query_with_token(None, "cursor", "abc 123&foo=bar");
        // url::form_urlencoded encodes spaces as + and & as %26
        assert!(
            result.contains("cursor="),
            "should contain cursor param: {result}"
        );
        assert!(
            !result.contains("&foo="),
            "special chars in token should be encoded, not treated as params: {result}"
        );
    }

    #[test]
    fn test_extract_next_page_info_json_parse_error() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        };
        // When next_pointer is set but parsed_json is None, it should error
        let headers = vec![];

        match super::extract_next_page_info(None, &headers, &config, &base_url, 0) {
            Err(Error::Pagination { message }) => assert_eq!(
                message,
                "JSON not parsed but next_pointer '/next' is configured"
            ),
            other => panic!(
                "missing parsed JSON with a next_pointer configured must be a pagination error, got: {other:?}"
            ),
        }
    }

    #[test]
    fn test_extract_next_page_info_numeric_pointer_as_token() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/page".to_string()),
            token_param: Some("page".to_string()),
            ..Default::default()
        };
        let content = r#"{"data": [1, 2], "page": 3}"#;
        let headers = vec![];

        let result =
            extract_next_page_info(content, &headers, &config, &base_url).expect("should succeed");
        match result {
            Some(NextPageInfo::Token(token)) => {
                assert_eq!(token, "3");
            }
            other => panic!("Expected Token with numeric value, got: {other:?}"),
        }
    }

    #[test]
    fn test_extract_next_page_info_numeric_pointer_without_token_param_errors() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/page".to_string()),
            // No token_param — numeric values should error in URL mode
            ..Default::default()
        };
        let content = r#"{"data": [1, 2], "page": 3}"#;
        let headers = vec![];

        match extract_next_page_info(content, &headers, &config, &base_url) {
            Err(Error::Pagination { message }) => assert_eq!(
                message,
                "Failed to extract pagination value from JSON pointer '/page': numeric values require 'pagination_token_param' to be configured",
                "the error must name the setting that fixes it"
            ),
            other => panic!(
                "a numeric pointer value without token_param must be a pagination error, got: {other:?}"
            ),
        }
    }

    #[test]
    fn test_extract_next_page_info_non_string_non_number_pointer_value_errors() {
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let config = PaginationConfig {
            next_pointer: Some("/next".to_string()),
            ..Default::default()
        };
        // A boolean, array or object is not a valid pagination value. Unlike null
        // or an empty string (`test_extract_next_page_info_null_means_no_more_pages`),
        // it must not end pagination quietly.
        let headers = vec![];

        for value in ["true", "[1, 2]", r#"{"page": 2}"#] {
            let content = format!(r#"{{"next": {value}}}"#);
            match extract_next_page_info(&content, &headers, &config, &base_url) {
                Err(Error::Pagination { message }) => assert_eq!(
                    message,
                    "Failed to extract pagination value from JSON pointer '/next': expected a string, number, or null",
                    "next = {value}"
                ),
                other => {
                    panic!("next = {value} must be rejected as a pagination error, got: {other:?}")
                }
            }
        }
    }

    #[test]
    fn test_extract_page_data_missing_json() {
        let config = PaginationConfig {
            data_pointer: Some("/results".to_string()),
            ..Default::default()
        };
        // When data_pointer is set but parsed_json is None, it should error
        match super::extract_page_data("", None, &config, None) {
            Err(DataFusionError::Execution(message)) => assert_eq!(
                message,
                "JSON not parsed but data_pointer '/results' is configured"
            ),
            other => panic!(
                "missing parsed JSON with a data_pointer configured must be an execution error, got: {other:?}"
            ),
        }
    }

    #[test]
    fn test_with_pagination_invalid_next_pointer() {
        let provider = HttpTableProvider::new(
            Url::parse("https://example.com").expect("valid URL"),
            Client::new(),
            "json".to_string(),
            false,
        );
        let result = provider.with_pagination(PaginationConfig {
            next_pointer: Some("next".to_string()),
            use_link_header: false,
            ..Default::default()
        });
        assert!(
            result.is_err(),
            "next_pointer without leading '/' should fail"
        );
    }

    #[test]
    fn test_with_pagination_invalid_data_pointer() {
        let provider = HttpTableProvider::new(
            Url::parse("https://example.com").expect("valid URL"),
            Client::new(),
            "json".to_string(),
            false,
        );
        let result = provider.with_pagination(PaginationConfig {
            next_pointer: Some("/next".to_string()),
            data_pointer: Some("results".to_string()),
            use_link_header: false,
            ..Default::default()
        });
        assert!(
            result.is_err(),
            "data_pointer without leading '/' should fail"
        );
    }

    #[test]
    fn test_parse_link_header_unquoted_rel() {
        assert_eq!(
            parse_link_header_next("<https://api.example.com/items?page=2>; rel=next"),
            Some("https://api.example.com/items?page=2".to_string())
        );
    }

    #[test]
    fn test_parse_link_header_multi_rel() {
        // rel with multiple values: "next prev"
        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/items?page=2>; rel="next prev""#),
            Some("https://api.example.com/items?page=2".to_string())
        );
    }

    #[test]
    fn test_parse_link_header_uri_with_comma() {
        // URI containing a comma inside <...> must not be split
        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/items?a=1,2&page=2>; rel="next""#),
            Some("https://api.example.com/items?a=1,2&page=2".to_string())
        );

        // Multiple links where the first URI contains a comma
        assert_eq!(
            parse_link_header_next(
                r#"<https://api.example.com/items?x=a,b>; rel="prev", <https://api.example.com/items?page=3>; rel="next""#
            ),
            Some("https://api.example.com/items?page=3".to_string())
        );
    }

    #[test]
    fn test_split_link_header_top_level_basic() {
        // Comma outside angle brackets splits normally
        let result = split_link_header_top_level("<a>; rel=prev, <b>; rel=next", ',');
        assert_eq!(result, vec!["<a>; rel=prev", "<b>; rel=next"]);

        // Comma inside angle brackets is preserved
        let result = split_link_header_top_level("<a?x=1,2>; rel=next", ',');
        assert_eq!(result, vec!["<a?x=1,2>; rel=next"]);

        // Semicolons inside quoted strings are not split
        let result = split_link_header_top_level(r#"<a>; title="a;b"; rel=next"#, ';');
        assert_eq!(result, vec!["<a>", r#"title="a;b""#, "rel=next"]);
    }

    #[test]
    fn test_split_link_header_top_level_escaped_quotes() {
        // Escaped quote inside a quoted string should not close the string
        let result =
            split_link_header_top_level(r#"<a>; title="has \"escaped\" quotes"; rel=next"#, ';');
        assert_eq!(
            result,
            vec!["<a>", r#"title="has \"escaped\" quotes""#, "rel=next"]
        );
    }

    #[test]
    fn test_split_link_header_top_level_empty_and_single() {
        assert_eq!(split_link_header_top_level("", ','), vec![""]);
        assert_eq!(
            split_link_header_top_level("<a>; rel=next", ','),
            vec!["<a>; rel=next"]
        );
    }

    #[test]
    fn test_parse_link_header_case_insensitive_rel() {
        // REL and NEXT should be matched case-insensitively
        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/page2>; REL="NEXT""#),
            Some("https://api.example.com/page2".to_string())
        );

        assert_eq!(
            parse_link_header_next("<https://api.example.com/page2>; Rel=Next"),
            Some("https://api.example.com/page2".to_string())
        );
    }

    #[test]
    fn test_parse_link_header_extra_params() {
        // Link with additional params like type and title
        assert_eq!(
            parse_link_header_next(
                r#"<https://api.example.com/page2>; rel="next"; type="application/json"; title="Next Page""#
            ),
            Some("https://api.example.com/page2".to_string())
        );
    }

    #[test]
    fn test_parse_link_header_whitespace_variations() {
        // No spaces around semicolons
        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/page2>;rel="next""#),
            Some("https://api.example.com/page2".to_string())
        );

        // Extra whitespace
        assert_eq!(
            parse_link_header_next(r#"  <https://api.example.com/page2> ;  rel="next"  "#),
            Some("https://api.example.com/page2".to_string())
        );
    }

    #[test]
    fn test_parse_link_header_malformed() {
        // Missing angle brackets
        assert_eq!(
            parse_link_header_next(r#"https://api.example.com/page2; rel="next""#),
            None
        );

        // No rel param at all
        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/page2>; type="text/html""#),
            None
        );

        // rel="last" only
        assert_eq!(
            parse_link_header_next(r#"<https://api.example.com/page2>; rel="last""#),
            None
        );
    }

    #[test]
    fn test_parse_link_header_next_is_second_link() {
        // rel="next" is on the second link, not the first
        assert_eq!(
            parse_link_header_next(
                r#"<https://api.example.com/page1>; rel="first", <https://api.example.com/page2>; rel="next", <https://api.example.com/page99>; rel="last""#
            ),
            Some("https://api.example.com/page2".to_string())
        );
    }

    #[test]
    fn test_parse_link_header_semicolon_in_quoted_title() {
        // Semicolons inside quoted title param must not break parsing
        assert_eq!(
            parse_link_header_next(
                r#"<https://api.example.com/page2>; title="Page; 2"; rel="next""#
            ),
            Some("https://api.example.com/page2".to_string())
        );
    }

    #[test]
    fn test_merge_queries_all_sources() {
        let result = merge_queries(
            Some("api_key=secret"),
            Some("filter=active"),
            "cursor",
            "abc123",
        );
        assert!(
            result.contains("api_key=secret"),
            "should include base URL params: {result}"
        );
        assert!(
            result.contains("filter=active"),
            "should include partition params: {result}"
        );
        assert!(
            result.contains("cursor=abc123"),
            "should include token: {result}"
        );
    }

    #[test]
    fn test_merge_queries_partition_overrides_base() {
        let result = merge_queries(
            Some("page=1&api_key=secret"),
            Some("page=5"),
            "cursor",
            "abc",
        );
        // "page" from partition should override base
        let page_count = result.matches("page=").count();
        assert_eq!(
            page_count, 1,
            "partition should override base param, got: {result}"
        );
        assert!(
            result.contains("page=5"),
            "partition value should win: {result}"
        );
    }

    #[test]
    fn test_merge_queries_no_base() {
        let result = merge_queries(None, Some("filter=active"), "cursor", "abc123");
        assert!(
            result.contains("filter=active"),
            "should include partition params: {result}"
        );
        assert!(
            result.contains("cursor=abc123"),
            "should include token: {result}"
        );
    }

    #[test]
    fn test_merge_queries_no_partition() {
        let result = merge_queries(Some("api_key=secret"), None, "cursor", "abc123");
        assert!(
            result.contains("api_key=secret"),
            "should include base params: {result}"
        );
        assert!(
            result.contains("cursor=abc123"),
            "should include token: {result}"
        );
    }

    #[test]
    fn test_merge_base_and_partition_queries() {
        // Both present — partition overrides base
        let result =
            merge_base_and_partition_queries(Some("api_key=secret&page=1"), Some("page=2"));
        let result = result.expect("should return Some");
        assert!(result.contains("api_key=secret"), "base param: {result}");
        assert!(result.contains("page=2"), "partition override: {result}");
        assert_eq!(
            result.matches("page=").count(),
            1,
            "no duplicates: {result}"
        );

        // Only base
        let result = merge_base_and_partition_queries(Some("api_key=secret"), None);
        let result = result.expect("should return Some");
        assert!(result.contains("api_key=secret"), "base only: {result}");

        // Only partition
        let result = merge_base_and_partition_queries(None, Some("filter=active"));
        let result = result.expect("should return Some");
        assert!(result.contains("filter=active"), "partition only: {result}");

        // Neither
        assert!(
            merge_base_and_partition_queries(None, None).is_none(),
            "both None should return None"
        );
    }

    // --- Tests for data_map_to_array ---

    #[test]
    fn test_extract_page_data_map_to_array() {
        let content = r#"{"data": {"1": {"id": "1", "name": "a"}, "2": {"id": "2", "name": "b"}}}"#;
        let config = PaginationConfig {
            data_pointer: Some("/data".to_string()),
            data_map_to_array: true,
            ..Default::default()
        };
        let rows = extract_page_data(content, &config, None).expect("should extract");
        assert_eq!(rows.len(), 2);
        // Values should be the inner objects
        for row in &rows {
            assert!(row.contains("\"id\""), "row should contain id: {row}");
        }
    }

    #[test]
    fn test_extract_page_data_map_to_array_disabled() {
        let content = r#"{"data": {"1": {"id": "1"}, "2": {"id": "2"}}}"#;
        let config = PaginationConfig {
            data_pointer: Some("/data".to_string()),
            data_map_to_array: false,
            ..Default::default()
        };
        let rows = extract_page_data(content, &config, None).expect("should extract");
        // Without map_to_array, the object is returned as a single row
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn test_parse_content_map_to_array() {
        let content = r#"{"1": {"id": "1"}, "2": {"id": "2"}, "3": {"id": "3"}}"#;
        let rows = parse_content_with_map_to_array(content, None, true);
        assert_eq!(rows.len(), 3);
        for row in &rows {
            assert!(row.contains("\"id\""), "row should contain id: {row}");
        }

        // With limit
        let rows = parse_content_with_map_to_array(content, Some(2), true);
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_parse_content_map_to_array_disabled_is_single_row() {
        let content = r#"{"1": {"id": "1"}, "2": {"id": "2"}}"#;
        let rows = parse_content_with_map_to_array(content, None, false);
        assert_eq!(rows.len(), 1, "without flag, object is a single row");
    }

    #[test]
    fn test_parse_content_map_to_array_array_still_works() {
        let content = r#"[{"id": 1}, {"id": 2}]"#;
        let rows = parse_content_with_map_to_array(content, None, true);
        assert_eq!(rows.len(), 2, "array input still works with flag enabled");
    }

    // --- Tests for query_params pagination ---

    #[test]
    fn test_expand_query_params_template() {
        let result = expand_query_params_template("offset={offset}&limit={limit}", 0, 100)
            .expect("page 0 should not overflow");
        assert_eq!(result, "offset=0&limit=100");

        let result = expand_query_params_template("offset={offset}&limit={limit}", 3, 50)
            .expect("page 3 should not overflow");
        assert_eq!(result, "offset=150&limit=50");

        let result = expand_query_params_template("page={page}&size={limit}", 2, 25)
            .expect("page 2 should not overflow");
        assert_eq!(result, "page=2&size=25");

        // Overflow should return an error
        expand_query_params_template("offset={offset}", usize::MAX, 2)
            .expect_err("usize::MAX * 2 should overflow");
    }

    #[test]
    fn test_pagination_config_query_params_requires_page_size() {
        let config = PaginationConfig {
            query_params: Some("offset={offset}&limit={limit}".to_string()),
            page_size: None,
            use_link_header: false,
            ..Default::default()
        };
        let err = base_provider()
            .with_pagination(config)
            .expect_err("should fail without page_size");
        match err {
            Error::Configuration { message } => {
                assert!(
                    message.contains("pagination_page_size"),
                    "error should mention page_size: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_pagination_config_query_params_mutually_exclusive_with_token() {
        let config = PaginationConfig {
            query_params: Some("offset={offset}&limit={limit}".to_string()),
            page_size: Some(100),
            token_param: Some("cursor".to_string()),
            next_pointer: Some("/next".to_string()),
            use_link_header: false,
            ..Default::default()
        };
        let err = base_provider()
            .with_pagination(config)
            .expect_err("should fail with both query_params and token_param");
        match err {
            Error::Configuration { message } => {
                assert!(
                    message.contains("mutually exclusive"),
                    "error should mention mutual exclusion: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_pagination_config_query_params_valid() {
        let config = PaginationConfig {
            query_params: Some("offset={offset}&limit={limit}".to_string()),
            page_size: Some(100),
            use_link_header: false,
            ..Default::default()
        };
        base_provider()
            .with_pagination(config)
            .expect("should succeed with query_params and page_size");
    }

    #[test]
    fn test_pagination_config_page_size_requires_query_params() {
        let config = PaginationConfig {
            page_size: Some(100),
            ..Default::default()
        };
        let err = base_provider()
            .with_pagination(config)
            .expect_err("should fail with page_size but no query_params");
        match err {
            Error::Configuration { message } => {
                assert!(
                    message.contains("pagination_query_params"),
                    "error should mention query_params: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_pagination_config_query_params_requires_pagination_variable() {
        let config = PaginationConfig {
            query_params: Some("limit=100".to_string()),
            page_size: Some(100),
            use_link_header: false,
            ..Default::default()
        };
        let err = base_provider()
            .with_pagination(config)
            .expect_err("should fail without pagination variable");
        match err {
            Error::Configuration { message } => {
                assert!(
                    message.contains("{offset}") || message.contains("{page}"),
                    "error should mention pagination variables: {message}"
                );
            }
            other => panic!("Unexpected error: {other:?}"),
        }
    }

    #[test]
    fn test_extract_next_page_info_query_params_mode() {
        let config = PaginationConfig {
            query_params: Some("offset={offset}&limit={limit}".to_string()),
            page_size: Some(100),
            use_link_header: false,
            ..Default::default()
        };
        let base_url = Url::parse("https://api.example.com").expect("valid URL");
        let result =
            extract_next_page_info_at_page("{}", &[], &config, &base_url, 2).expect("should work");
        match result {
            Some(NextPageInfo::QueryParams { page }) => {
                assert_eq!(page, 3);
            }
            other => panic!("Expected QueryParams, got: {other:?}"),
        }
    }

    #[test]
    fn test_merge_base_and_partition_queries_with_override() {
        // Override replaces existing keys
        let result = merge_base_and_partition_queries_with_override(
            Some("api_key=secret&offset=0"),
            None,
            "offset=100&limit=50",
        );
        assert!(
            result.contains("api_key=secret"),
            "base param kept: {result}"
        );
        assert!(result.contains("offset=100"), "offset overridden: {result}");
        assert!(result.contains("limit=50"), "limit added: {result}");
        assert_eq!(
            result.matches("offset=").count(),
            1,
            "no duplicates: {result}"
        );
    }

    fn nested_exec(column_order: &[&str], json_field: &str) -> (HttpExec, HttpJsonNesting) {
        let nesting = HttpJsonNesting::new(
            column_order.iter().map(|s| (*s).to_string()).collect(),
            json_field.to_string(),
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        );
        let provider = Arc::new(
            base_provider().with_json_nesting(nesting.clone(), nesting_schema_utf8(&nesting)),
        );
        let schema = provider.schema();
        let exec = HttpExec::new(schema, provider, vec![(None, None, None, None)], None);
        (exec, nesting)
    }

    fn empty_fetch_result() -> HttpFetchResult {
        HttpFetchResult {
            content: String::new(),
            _reservation: datafusion::execution::memory_pool::MemoryConsumer::new("test")
                .register(&crate::http::provider::test_memory_pool()),
            directives: CacheDirectives::default(),
            response_age: None,
            age_measured_at: Instant::now(),
            detected_format: "application/json".to_string(),
            response_date: None,
            response_status: 200,
            response_headers: Vec::new(),
        }
    }

    /// Regression coverage for #14157's empty-result shape: a retryable
    /// status (5xx) whose body decomposes to zero content rows has nothing
    /// to carry `response_status` on, so a successful empty batch here would
    /// be indistinguishable from a real empty result to every caller
    /// (`cache::batches_cacheable`, the independent SQL results cache, and a
    /// plain unaccelerated query) regardless of refresh mode. Must surface as
    /// an error instead.
    #[test]
    fn create_batch_from_rows_errors_on_a_retryable_zero_row_5xx_response() {
        let provider = Arc::new(base_provider());
        let schema = provider.schema();
        let exec = HttpExec::new(schema, provider, vec![(None, None, None, None)], None);
        let fetch_result = HttpFetchResult {
            response_status: 503,
            ..empty_fetch_result()
        };

        let err = exec
            .create_batch_from_rows(None, None, None, None, &[], &fetch_result)
            .expect_err("a zero-row 503 must be an error, not a successful empty batch");
        assert!(
            err.to_string().contains("503"),
            "error should name the status code, got: {err}"
        );
    }

    /// Same as above for a zero-row 429 (rate limited), which uses a
    /// different error variant than a 5xx.
    #[test]
    fn create_batch_from_rows_errors_on_a_retryable_zero_row_429_response() {
        let provider = Arc::new(base_provider());
        let schema = provider.schema();
        let exec = HttpExec::new(schema, provider, vec![(None, None, None, None)], None);
        let fetch_result = HttpFetchResult {
            response_status: 429,
            ..empty_fetch_result()
        };

        let err = exec
            .create_batch_from_rows(None, None, None, None, &[], &fetch_result)
            .expect_err("a zero-row 429 must be an error, not a successful empty batch");
        // A rate limit, not a server failure: the message names the 429 the
        // origin actually answered.
        let DataFusionError::External(source) = &err else {
            panic!("a zero-row 429 must surface as an external (origin) error, got: {err:?}");
        };
        assert_eq!(
            source.to_string(),
            "HTTP request was rate limited: the origin answered 429 Too Many Requests with an empty body"
        );
    }

    /// A genuinely empty 2xx result (the origin really has no rows to
    /// return) must stay a successful empty batch.
    #[test]
    fn create_batch_from_rows_stays_empty_for_a_genuine_2xx_empty_result() {
        let provider = Arc::new(base_provider());
        let schema = provider.schema();
        let exec = HttpExec::new(schema, provider, vec![(None, None, None, None)], None);

        let batch = exec
            .create_batch_from_rows(None, None, None, None, &[], &empty_fetch_result())
            .expect("a genuine empty 2xx result must not error");

        assert_eq!(batch.num_rows(), 0);
    }

    /// A non-retryable zero-row status (e.g. a 4xx with an empty body) is not
    /// this connector's problem to second-guess: stays a successful empty
    /// batch, matching a 2xx.
    #[test]
    fn create_batch_from_rows_stays_empty_for_a_zero_row_4xx_response() {
        let provider = Arc::new(base_provider());
        let schema = provider.schema();
        let exec = HttpExec::new(schema, provider, vec![(None, None, None, None)], None);
        let fetch_result = HttpFetchResult {
            response_status: 404,
            ..empty_fetch_result()
        };

        let batch = exec
            .create_batch_from_rows(None, None, None, None, &[], &fetch_result)
            .expect("a zero-row 4xx must not error");

        assert_eq!(batch.num_rows(), 0);
    }

    /// Like `nested_exec`, but accepts an explicit Arrow schema so a
    /// caller can mix typed and Utf8 fields. Used to verify that
    /// `create_batch_from_rows_nested` casts decomposed JSON values to
    /// the declared field types.
    fn nested_exec_with_schema(nesting: HttpJsonNesting, schema: SchemaRef) -> HttpExec {
        let provider = Arc::new(base_provider().with_json_nesting(nesting, schema));
        let schema = provider.schema();
        HttpExec::new(schema, provider, vec![(None, None, None, None)], None)
    }

    fn string_col(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let idx = batch
            .schema()
            .index_of(name)
            .expect("column should exist in batch");
        let arr = batch
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("column should be StringArray");
        (0..arr.len())
            .map(|i| {
                if arr.is_null(i) {
                    None
                } else {
                    Some(arr.value(i).to_string())
                }
            })
            .collect()
    }

    #[test]
    fn create_batch_from_rows_nested_casts_typed_columns() {
        // Mixed schema: id is Int64 (was Utf8 before typed-json_nest
        // support), name is Utf8 (default), completed is Boolean,
        // details is the catch-all Utf8 JSON column.
        let nesting = HttpJsonNesting::new(
            vec![
                "id".to_string(),
                "name".to_string(),
                "completed".to_string(),
                "details".to_string(),
            ],
            "details".to_string(),
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        );
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("completed", DataType::Boolean, true),
            Field::new("details", DataType::Utf8, true),
        ]));
        let exec = nested_exec_with_schema(nesting.clone(), schema);
        let rows = vec![
            r#"{"id":1,"name":"alpha","completed":true,"extra":"x"}"#.to_string(),
            r#"{"id":2,"name":"beta","completed":false,"k":42}"#.to_string(),
        ];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created with cast columns");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 4);
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(batch.schema().field(2).data_type(), &DataType::Boolean);

        let id = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .expect("id should be Int64");
        assert_eq!(id.value(0), 1);
        assert_eq!(id.value(1), 2);

        let completed = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .expect("completed should be Boolean");
        assert!(completed.value(0));
        assert!(!completed.value(1));

        // Catch-all stays Utf8 with the residual JSON.
        let details = string_col(&batch, "details");
        assert_eq!(details[0].as_deref(), Some(r#"{"extra":"x"}"#));
        assert_eq!(details[1].as_deref(), Some(r#"{"k":42}"#));
    }

    #[test]
    fn create_batch_from_rows_nested_decomposes_object_rows() {
        let (exec, nesting) = nested_exec(&["id", "name", "details"], "details");
        let rows = vec![
            r#"{"id":"1","name":"alpha","extra":"x"}"#.to_string(),
            r#"{"id":"2","name":"beta","k":42}"#.to_string(),
        ];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 3);
        assert_eq!(
            string_col(&batch, "id"),
            vec![Some("1".to_string()), Some("2".to_string())]
        );
        assert_eq!(
            string_col(&batch, "name"),
            vec![Some("alpha".to_string()), Some("beta".to_string())]
        );
        let details = string_col(&batch, "details");
        assert_eq!(details[0].as_deref(), Some(r#"{"extra":"x"}"#));
        assert_eq!(details[1].as_deref(), Some(r#"{"k":42}"#));
    }

    #[test]
    fn create_batch_from_rows_nested_missing_key_is_null() {
        let (exec, nesting) = nested_exec(&["id", "name", "details"], "details");
        let rows = vec![r#"{"id":"1"}"#.to_string()];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created");
        assert_eq!(string_col(&batch, "id"), vec![Some("1".to_string())]);
        assert_eq!(string_col(&batch, "name"), vec![None]);
        assert_eq!(string_col(&batch, "details"), vec![None]);
    }

    #[test]
    fn create_batch_from_rows_nested_missing_keys_become_null() {
        let (exec, nesting) = nested_exec(&["id", "name", "details"], "details");
        let rows = vec![
            r#"{"id":"1","extra":"x"}"#.to_string(),
            r#"{"name":"beta"}"#.to_string(),
        ];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created");
        assert_eq!(batch.num_rows(), 2);

        assert_eq!(string_col(&batch, "id"), vec![Some("1".to_string()), None]);
        assert_eq!(
            string_col(&batch, "name"),
            vec![None, Some("beta".to_string())]
        );
        let details = string_col(&batch, "details");
        assert_eq!(details[0].as_deref(), Some(r#"{"extra":"x"}"#));
        assert!(details[1].is_none());
    }

    #[test]
    fn create_batch_from_rows_nested_non_object_rows_go_to_catchall() {
        let (exec, nesting) = nested_exec(&["id", "details"], "details");
        let rows = vec![
            "[1,2,3]".to_string(),
            "\"scalar\"".to_string(),
            "42".to_string(),
        ];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created");
        assert_eq!(batch.num_rows(), 3);
        for v in string_col(&batch, "id") {
            assert!(
                v.is_none(),
                "non-object rows should have NULL for static fields"
            );
        }
        let details = string_col(&batch, "details");
        assert_eq!(details[0].as_deref(), Some("[1,2,3]"));
        assert_eq!(details[1].as_deref(), Some("\"scalar\""));
        assert_eq!(details[2].as_deref(), Some("42"));
    }

    #[test]
    fn create_batch_from_rows_nested_non_json_rows_are_preserved() {
        // Regression for https://github.com/spiceai/spiceai/issues/11155.
        // A `SELECT *` against an HTTP dataset that declares `columns:`
        // used to crash with "Internal Error" when the endpoint returned a
        // non-JSON body (e.g. fetching the base URL with no path). The
        // batch builder must instead preserve the raw row and produce
        // NULL static fields.
        let (exec, nesting) = nested_exec(&["id", "details"], "details");
        let rows = vec![
            "<!DOCTYPE html><html>not json</html>".to_string(),
            String::new(),                   // empty body (e.g. 5xx)
            r#"{"id": "abc", "#.to_string(), // truncated/malformed JSON
        ];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("non-JSON rows must not crash batch construction");
        assert_eq!(batch.num_rows(), 3);
        for v in string_col(&batch, "id") {
            assert!(v.is_none(), "non-JSON rows must have NULL static fields");
        }
        let details = string_col(&batch, "details");
        // Raw HTML preserved as a JSON string in the catch-all column.
        assert_eq!(
            details[0].as_deref(),
            Some(r#""<!DOCTYPE html><html>not json</html>""#)
        );
        // Empty body => catch-all NULL.
        assert!(details[1].is_none(), "empty body => catch-all NULL");
        // Malformed JSON preserved verbatim as a JSON string.
        assert_eq!(details[2].as_deref(), Some(r#""{\"id\": \"abc\", ""#));
    }

    #[test]
    fn create_batch_from_rows_nested_empty_catchall_is_null_when_all_keys_declared() {
        let (exec, nesting) = nested_exec(&["id", "name", "details"], "details");
        let rows = vec![r#"{"id":"1","name":"alpha"}"#.to_string()];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(string_col(&batch, "id")[0].as_deref(), Some("1"));
        assert_eq!(string_col(&batch, "name")[0].as_deref(), Some("alpha"));
        assert!(
            string_col(&batch, "details")[0].is_none(),
            "catch-all should be NULL when no non-declared keys are present"
        );
    }

    #[test]
    fn create_batch_from_rows_nested_fast_path_when_catchall_not_projected() {
        // Projection keeps only a static column; the catch-all column
        // should never be built.
        let nesting = HttpJsonNesting::new(
            vec!["id".to_string(), "name".to_string(), "details".to_string()],
            "details".to_string(),
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        );
        let provider = Arc::new(
            base_provider().with_json_nesting(nesting.clone(), nesting_schema_utf8(&nesting)),
        );
        // Project only static columns, not "details".
        let full_schema = provider.schema();
        let projected = Arc::new(
            full_schema
                .project(&[
                    full_schema.index_of("id").expect("id in schema"),
                    full_schema.index_of("name").expect("name in schema"),
                ])
                .expect("projection should succeed"),
        );
        let exec = HttpExec::new(projected, provider, vec![(None, None, None, None)], None);
        let rows = vec![r#"{"id":"42","name":"fast","extra":"ignored"}"#.to_string()];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("fast-path batch should be created");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(string_col(&batch, "id"), vec![Some("42".to_string())]);
        assert_eq!(string_col(&batch, "name"), vec![Some("fast".to_string())]);
    }

    #[test]
    fn create_batch_from_rows_nested_fast_path_falls_through_on_non_object_rows() {
        // When catch-all isn't projected but a row isn't a JSON object,
        // the fast path must not apply blindly — decompose_json_row still
        // runs and yields NULL for static fields.
        let nesting = HttpJsonNesting::new(
            vec!["id".to_string(), "details".to_string()],
            "details".to_string(),
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        );
        let provider = Arc::new(
            base_provider().with_json_nesting(nesting.clone(), nesting_schema_utf8(&nesting)),
        );
        let full_schema = provider.schema();
        let id_idx = full_schema.index_of("id").expect("id in schema");
        let projected = datafusion::common::project_schema(&full_schema, Some(&vec![id_idx]))
            .expect("project schema");
        let exec = HttpExec::new(projected, provider, vec![(None, None, None, None)], None);
        let rows = vec!["[1,2,3]".to_string(), r#"{"id":"x"}"#.to_string()];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 1);
        let id = string_col(&batch, "id");
        assert!(id[0].is_none(), "non-object row: id should be NULL");
        assert_eq!(id[1].as_deref(), Some("x"));
    }

    #[test]
    fn create_batch_from_rows_empty_projection_nested_falls_back_to_first_column() {
        let nesting = HttpJsonNesting::new(
            vec!["id".to_string(), "details".to_string()],
            "details".to_string(),
            std::collections::HashSet::new(),
            std::collections::HashSet::new(),
        );
        let provider = Arc::new(
            base_provider().with_json_nesting(nesting.clone(), nesting_schema_utf8(&nesting)),
        );
        let full_schema = provider.schema();
        let projected =
            HttpTableProvider::get_projected_schema(&full_schema, Some(&vec![])).expect("schema");
        assert_eq!(
            projected.fields().len(),
            1,
            "empty projection should fall back to a single field"
        );
        let exec = HttpExec::new(projected, provider, vec![(None, None, None, None)], None);
        let rows = vec![
            r#"{"id":"1","extra":"x"}"#.to_string(),
            r#"{"id":"2"}"#.to_string(),
        ];
        let batch = exec
            .create_batch_from_rows_nested(
                None,
                None,
                None,
                None,
                &rows,
                &empty_fetch_result(),
                &nesting,
            )
            .expect("batch should be created");
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 1);
    }

    #[test]
    fn create_batch_from_rows_nested_passes_through_metadata_columns() {
        // Mix decomposed body columns with HTTP metadata columns. The
        // metadata columns should keep their base-schema types and be
        // populated from the per-batch HTTP request/response values,
        // not from the JSON body.
        let nesting = HttpJsonNesting::new(
            vec![
                "request_path".to_string(),
                "response_status".to_string(),
                "id".to_string(),
                "details".to_string(),
            ],
            "details".to_string(),
            ["request_path".to_string(), "response_status".to_string()]
                .into_iter()
                .collect(),
            // Both are user-declared in `column_order` above, so both
            // legitimately take a same-named body key away from the
            // catch-all — this test is exercising exactly that case.
            ["request_path".to_string(), "response_status".to_string()]
                .into_iter()
                .collect(),
        );
        let provider = Arc::new(
            base_provider()
                .with_json_nesting(nesting.clone(), nesting_schema_with_metadata(&nesting)),
        );
        let schema = provider.schema();

        // Schema should keep base-table types for metadata columns.
        assert_eq!(
            schema
                .field_with_name("request_path")
                .expect("request_path field")
                .data_type(),
            &arrow::datatypes::DataType::Utf8
        );
        assert_eq!(
            schema
                .field_with_name("response_status")
                .expect("response_status field")
                .data_type(),
            &arrow::datatypes::DataType::UInt16
        );

        let exec = HttpExec::new(
            Arc::clone(&schema),
            provider,
            vec![(Some("/shows/1".to_string()), None, None, None)],
            None,
        );
        let fetch_result = HttpFetchResult {
            content: String::new(),
            _reservation: datafusion::execution::memory_pool::MemoryConsumer::new("test")
                .register(&crate::http::provider::test_memory_pool()),
            directives: CacheDirectives::default(),
            response_age: None,
            age_measured_at: Instant::now(),
            detected_format: "json".to_string(),
            response_date: None,
            response_status: 201,
            response_headers: Vec::new(),
        };
        // Body has a key colliding with a metadata name; it must be
        // ignored in favor of the actual HTTP value.
        let rows = vec![
            r#"{"id":"1","request_path":"/from-body","extra":"x"}"#.to_string(),
            r#"{"id":"2"}"#.to_string(),
        ];
        let batch = exec
            .create_batch_from_rows_nested(
                Some("/shows/1"),
                None,
                None,
                None,
                &rows,
                &fetch_result,
                &nesting,
            )
            .expect("batch should be created");

        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 4);

        // request_path: from HTTP metadata, repeated per row.
        assert_eq!(
            string_col(&batch, "request_path"),
            vec![Some("/shows/1".to_string()), Some("/shows/1".to_string())]
        );

        // response_status: typed UInt16 from fetch_result.
        let status = batch
            .column(
                batch
                    .schema()
                    .index_of("response_status")
                    .expect("response_status column index"),
            )
            .as_any()
            .downcast_ref::<UInt16Array>()
            .expect("response_status should be UInt16");
        assert_eq!(status.value(0), 201);
        assert_eq!(status.value(1), 201);

        // id: decomposed from body.
        assert_eq!(
            string_col(&batch, "id"),
            vec![Some("1".to_string()), Some("2".to_string())]
        );

        // catch-all: must NOT contain `request_path` (it was a metadata
        // collision), but must contain `extra` for row 0.
        let details = string_col(&batch, "details");
        let parsed: serde_json::Value =
            serde_json::from_str(details[0].as_deref().expect("row 0 details"))
                .expect("row 0 details parses as JSON");
        assert!(parsed.get("request_path").is_none());
        assert_eq!(parsed["extra"], "x");
        assert!(details[1].is_none());
    }

    #[test]
    fn create_batch_from_rows_dispatches_to_nested_when_configured() {
        let (exec, _nesting) = nested_exec(&["id", "name", "details"], "details");
        let rows = vec![
            r#"{"id":"1","name":"alpha","extra":"x"}"#.to_string(),
            r#"{"id":"2","name":"beta"}"#.to_string(),
        ];
        let fetch_result = HttpFetchResult {
            content: String::new(),
            _reservation: datafusion::execution::memory_pool::MemoryConsumer::new("test")
                .register(&crate::http::provider::test_memory_pool()),
            directives: CacheDirectives::default(),
            response_age: None,
            age_measured_at: Instant::now(),
            detected_format: "json".to_string(),
            response_date: None,
            response_status: 200,
            response_headers: Vec::new(),
        };
        let batch = exec
            .create_batch_from_rows(None, None, None, None, &rows, &fetch_result)
            .expect("batch should be created");
        assert_eq!(batch.num_rows(), 2);
        let schema = batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(field_names, vec!["id", "name", "details"]);
    }

    // -----------------------------------------------------------------------
    // with_expanded_params unit tests
    // -----------------------------------------------------------------------

    /// Helper: build an `HttpExec` with the given partitions and optional max.
    ///
    /// Enables all filter types (path, query, body, headers) so that
    /// `with_expanded_params` validation passes for any column.
    fn make_exec(partitions: Vec<PartitionSpec>, max_request_partitions: usize) -> HttpExec {
        let provider = base_provider()
            .with_allowed_paths(["/*"])
            .expect("valid path glob")
            .enable_query_filters(DEFAULT_MAX_QUERY_LENGTH)
            .enable_body_filters(DEFAULT_MAX_BODY_BYTES)
            .enable_header_filters(DEFAULT_MAX_HEADERS_LENGTH, vec!["x-test"])
            .expect("header filters should enable")
            .with_max_request_partitions(max_request_partitions);
        HttpExec::new(
            HttpTableProvider::base_table_schema().into(),
            Arc::new(provider),
            partitions,
            None,
        )
    }

    #[test]
    fn content_builder_preserves_utf8_empty_nul_and_duplicate_values() {
        let plain = make_exec(
            vec![(None, None, None, None)],
            DEFAULT_MAX_REQUEST_PARTITIONS,
        );
        let (cached, _) = plain.for_cache_fetch();
        let rows: Vec<String> = ["", "雪🌶", "before\0after", "same", "same"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let bytes = rows.iter().map(String::len).sum::<usize>();
        assert_eq!(
            HttpExec::content_byte_capacity(rows.iter().map(String::len)).expect("valid bytes"),
            bytes
        );
        for exec in [plain, cached] {
            let batch = exec
                .create_batch_from_rows(None, None, None, None, &rows, &empty_fetch_result())
                .expect("content batch");
            assert_eq!(
                string_col(&batch, "content"),
                rows.iter().cloned().map(Some).collect::<Vec<_>>()
            );
            let content = batch.column_by_name("content").expect("content column");
            assert_eq!(content.data_type(), &DataType::Utf8);
            assert_eq!(content.null_count(), 0);
            let content = content
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Utf8 content");
            assert_eq!(content.value_data().len(), bytes);
        }
    }

    #[test]
    fn content_byte_capacity_checks_sum_and_utf8_offsets_without_allocating() {
        let max = usize::try_from(i32::MAX).expect("Utf8 offset fits usize");
        assert_eq!(
            HttpExec::content_byte_capacity(std::iter::empty()).expect("empty"),
            0
        );
        assert_eq!(
            HttpExec::content_byte_capacity([max].into_iter()).expect("maximum offset"),
            max
        );
        HttpExec::content_byte_capacity([max, 1].into_iter())
            .expect_err("capacity past the largest Utf8 offset");
        HttpExec::content_byte_capacity([usize::MAX, 1].into_iter())
            .expect_err("capacity overflows usize");
    }

    #[test]
    fn cache_fetch_metadata_matches_plain_http() {
        let plain = make_exec(
            vec![(None, None, None, None)],
            DEFAULT_MAX_REQUEST_PARTITIONS,
        );
        let (cached, completion) = plain.for_cache_fetch();
        let rows = vec!["same".to_string(), "same".to_string()];
        for query in [None, Some("")] {
            for body in [None, Some("")] {
                let batch = cached
                    .create_batch_from_rows(None, query, body, None, &rows, &empty_fetch_result())
                    .expect("cache metadata batch");
                assert_eq!(
                    string_col(&batch, "request_query"),
                    vec![Some(query.unwrap_or("").to_string()); 2]
                );
                assert_eq!(
                    string_col(&batch, "request_body"),
                    vec![Some(body.unwrap_or("").to_string()); 2]
                );
                assert_eq!(
                    string_col(&batch, "content"),
                    vec![Some("same".to_string()); 2]
                );
                let ordinary = plain
                    .create_batch_from_rows(None, query, body, None, &rows, &empty_fetch_result())
                    .expect("ordinary metadata batch");
                assert_eq!(
                    string_col(&ordinary, "request_query"),
                    vec![Some(String::new()); 2]
                );
                assert_eq!(
                    string_col(&ordinary, "request_body"),
                    vec![Some(String::new()); 2]
                );
                assert_eq!(batch.schema(), ordinary.schema());
            }
        }
        assert!(
            !completion.is_complete(),
            "metadata construction is not exhaustion proof"
        );
    }

    #[test]
    fn cache_fetch_preserves_base_query_and_empty_override_behavior() {
        let mut provider = base_provider();
        provider.base_url.set_query(Some("base=one"));
        let exec = HttpExec::new(
            provider.schema(),
            Arc::new(provider),
            vec![(None, None, None, None)],
            None,
        );
        let (cached, _) = exec.for_cache_fetch();
        assert_eq!(
            cached
                .provider
                .build_request_url("", None)
                .expect("default URL")
                .query(),
            Some("base=one")
        );
        assert_eq!(
            cached
                .provider
                .build_request_url("", Some(""))
                .expect("override URL")
                .query(),
            Some("")
        );
        assert_eq!(cached.partitions, exec.partitions);
    }

    #[test]
    fn cache_fetch_nested_metadata_matches_plain_http() {
        let metadata = ["request_query".to_string(), "request_body".to_string()]
            .into_iter()
            .collect::<HashSet<_>>();
        let nesting = HttpJsonNesting::new(
            vec![
                "request_query".into(),
                "request_body".into(),
                "payload".into(),
            ],
            "payload".into(),
            metadata.clone(),
            metadata,
        );
        let provider = Arc::new(
            base_provider()
                .with_json_nesting(nesting.clone(), nesting_schema_with_metadata(&nesting)),
        );
        let (cached, _) = HttpExec::new(
            provider.schema(),
            provider,
            vec![(None, None, None, None)],
            None,
        )
        .for_cache_fetch();
        let batch = cached
            .create_batch_from_rows(
                None,
                None,
                None,
                None,
                &["{\"value\":1}".into()],
                &empty_fetch_result(),
            )
            .expect("nested cache metadata");
        assert_eq!(
            string_col(&batch, "request_query"),
            vec![Some(String::new())]
        );
        assert_eq!(
            string_col(&batch, "request_body"),
            vec![Some(String::new())]
        );
    }

    #[test]
    fn test_with_expanded_params_request_path() {
        let exec = make_exec(
            vec![(None, None, None, None)],
            DEFAULT_MAX_REQUEST_PARTITIONS,
        );
        let result = exec
            .with_expanded_params("request_path", &["/a".to_string(), "/b".to_string()])
            .expect("expand should succeed");

        assert_eq!(result.partitions.len(), 2);
        assert_eq!(result.partitions[0].0, Some("/a".to_string()));
        assert_eq!(result.partitions[1].0, Some("/b".to_string()));
        // Other tuple positions remain None.
        assert_eq!(result.partitions[0].1, None);
        assert_eq!(result.partitions[0].2, None);
        assert_eq!(result.partitions[0].3, None);
    }

    #[test]
    fn test_with_expanded_params_cross_product() {
        let exec = make_exec(
            vec![
                (Some("/a".to_string()), None, None, None),
                (Some("/b".to_string()), None, None, None),
            ],
            DEFAULT_MAX_REQUEST_PARTITIONS,
        );
        let result = exec
            .with_expanded_params(
                "request_query",
                &["q1".to_string(), "q2".to_string(), "q3".to_string()],
            )
            .expect("expand should succeed");

        // 2 existing × 3 values = 6 partitions
        assert_eq!(result.partitions.len(), 6);

        // First existing partition (/a) crossed with all three values
        assert_eq!(result.partitions[0].0, Some("/a".to_string()));
        assert_eq!(result.partitions[0].1, Some("q1".to_string()));
        assert_eq!(result.partitions[1].0, Some("/a".to_string()));
        assert_eq!(result.partitions[1].1, Some("q2".to_string()));
        assert_eq!(result.partitions[2].0, Some("/a".to_string()));
        assert_eq!(result.partitions[2].1, Some("q3".to_string()));

        // Second existing partition (/b) crossed with all three values
        assert_eq!(result.partitions[3].0, Some("/b".to_string()));
        assert_eq!(result.partitions[3].1, Some("q1".to_string()));
        assert_eq!(result.partitions[4].0, Some("/b".to_string()));
        assert_eq!(result.partitions[4].1, Some("q2".to_string()));
        assert_eq!(result.partitions[5].0, Some("/b".to_string()));
        assert_eq!(result.partitions[5].1, Some("q3".to_string()));
    }

    /// `HttpWithDeferredParamsExec::execute` runs a fresh `HttpExec` built by
    /// `with_expanded_params` and discards it once the stream completes, while
    /// `cache::plan_saw_transient_http_failure` only ever walks the original,
    /// pre-expansion template captured in the plan tree — so the expanded
    /// exec must increment the *same* `HTTP_TRANSIENT_FAILURE_METRIC_NAME`
    /// counter as its template, not a fresh one, for that fallback to see it.
    #[test]
    fn test_with_expanded_params_shares_metrics_with_template() {
        let exec = make_exec(
            vec![(None, None, None, None)],
            DEFAULT_MAX_REQUEST_PARTITIONS,
        );
        let expanded = exec
            .with_expanded_params("request_path", &["/a".to_string(), "/b".to_string()])
            .expect("expand should succeed");

        MetricBuilder::new(&expanded.metrics)
            .counter(crate::HTTP_TRANSIENT_FAILURE_METRIC_NAME, 0)
            .add(1);

        let template_count = exec
            .metrics()
            .and_then(|m| m.sum_by_name(crate::HTTP_TRANSIENT_FAILURE_METRIC_NAME))
            .map(|v| v.as_usize());
        assert_eq!(
            template_count,
            Some(1),
            "a counter incremented on the expanded exec must be visible through the \
            original template's metrics(), since that template is what the plan tree \
            (and cache::plan_saw_transient_http_failure) still holds after expansion"
        );
    }

    #[test]
    fn test_with_expanded_params_exceeds_max() {
        // max=3, but 2 partitions × 2 query values = 4 → should fail
        let exec = make_exec(
            vec![
                (Some("/a".to_string()), None, None, None),
                (Some("/b".to_string()), None, None, None),
            ],
            3,
        );

        let error = exec
            .with_expanded_params("request_query", &["q=1".to_string(), "q=2".to_string()])
            .expect_err("should exceed max_request_partitions");
        assert!(
            crate::refusal::is_request_bound_refusal(&error),
            "the refusal keeps its type: {error:?}"
        );
        let DataFusionError::External(refused) = error else {
            panic!("expected a typed refusal, got {error:?}");
        };
        assert_eq!(
            refused.to_string(),
            "Failed to run the query on this dataset (https): the values a subquery supplied for request_query combine into 4 requests, more than the 3 allowed. Filter the subquery, or set `max_request_partitions` on the dataset. See: https://spiceai.org/docs/components/data-connectors/https"
        );
        assert_eq!(thousands(90_000), "90,000");
        assert_eq!(thousands(1_000), "1,000");
    }

    type PartitionAccessor = Box<dyn Fn(&PartitionSpec) -> &Option<String>>;

    #[test]
    fn test_with_expanded_params_all_columns() {
        // Values must satisfy each column's validation rules:
        // - request_path: must start with '/'
        // - request_query: plain query string
        // - request_body: plain body text
        // - request_headers: JSON with allowed header names
        let cases: Vec<(&str, &str, PartitionAccessor)> = vec![
            ("/val", "request_path", Box::new(|p: &PartitionSpec| &p.0)),
            ("val", "request_query", Box::new(|p: &PartitionSpec| &p.1)),
            ("val", "request_body", Box::new(|p: &PartitionSpec| &p.2)),
            (
                r#"{"x-test":"val"}"#,
                "request_headers",
                Box::new(|p: &PartitionSpec| &p.3),
            ),
        ];

        for (test_value, col_name, accessor) in &cases {
            let exec = make_exec(
                vec![(None, None, None, None)],
                DEFAULT_MAX_REQUEST_PARTITIONS,
            );
            let result = exec
                .with_expanded_params(col_name, &[test_value.to_string()])
                .unwrap_or_else(|e| panic!("expand for {col_name} should succeed: {e}"));

            assert_eq!(
                result.partitions.len(),
                1,
                "one partition expected for {col_name}"
            );
            assert_eq!(
                *accessor(&result.partitions[0]),
                Some(test_value.to_string()),
                "{col_name} should be set"
            );

            // Verify the OTHER positions are still None.
            let all_accessors: Vec<PartitionAccessor> = vec![
                Box::new(|p: &PartitionSpec| &p.0),
                Box::new(|p: &PartitionSpec| &p.1),
                Box::new(|p: &PartitionSpec| &p.2),
                Box::new(|p: &PartitionSpec| &p.3),
            ];
            let col_names = [
                "request_path",
                "request_query",
                "request_body",
                "request_headers",
            ];
            for (other_name, other_accessor) in col_names.iter().zip(all_accessors.iter()) {
                if *other_name != *col_name {
                    assert_eq!(
                        *other_accessor(&result.partitions[0]),
                        None,
                        "{other_name} should remain None when expanding {col_name}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_with_expanded_params_unknown_column_errors() {
        let exec = make_exec(
            vec![(Some("/orig".to_string()), None, None, None)],
            DEFAULT_MAX_REQUEST_PARTITIONS,
        );
        let _ = exec
            .with_expanded_params("nonexistent_column", &["x".to_string()])
            .expect_err("unknown column should error");
    }
}
