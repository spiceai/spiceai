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

use std::sync::Arc;
use std::time::Duration;

use arrow::error::ArrowError;
use client::GraphQLQuery;
use datafusion::{logical_expr::TableProviderFilterPushDown, prelude::Expr};
use http::{HeaderMap, HeaderValue};
use reqwest::StatusCode;
use serde_json::Value;
use snafu::Snafu;

pub mod builder;
pub mod client;
pub mod provider;
pub mod rate_limit;
pub mod response;

pub use response::ResponseBodyFormat;

/// Maximum number of retry attempts for a single page fetch during pagination.
pub const PAGE_RETRY_MAX_ATTEMPTS: u32 = 5;

/// The reasons reqwest's display of a redirect error leaves out, such as why a redirect was refused.
fn redirect_reasons(error: &reqwest::Error) -> String {
    if !error.is_redirect() {
        return String::new();
    }
    let mut reasons = String::new();
    let mut reason = std::error::Error::source(error);
    while let Some(next) = reason {
        reasons.push_str(": ");
        reasons.push_str(&next.to_string());
        reason = next.source();
    }
    reasons
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to send GraphQL HTTP request: {source}{}",
        redirect_reasons(source)
    ))]
    ReqwestInternal { source: reqwest::Error },

    #[snafu(display(
        "Failed to send the GraphQL request to {endpoint}: {source}. Point the dataset at the URL the server redirects to. See: https://spiceai.org/docs/components/data-connectors/graphql"
    ))]
    RedirectRefused {
        endpoint: String,
        source: http_egress::RedirectRefused,
    },

    /// The response body could not be read: refused as a compression bomb, or because the
    /// query memory pool could not hold it, or it could not be read as sent.
    #[snafu(display(
        "Failed to read the GraphQL response from {endpoint} for {dataset}: {source}{}",
        response_body_remedy(source, connector)
    ))]
    ResponseBody {
        endpoint: String,
        /// `dataset 'name'`, or `this dataset` when the client has no dataset name.
        dataset: String,
        /// The connector whose documentation page the error links.
        connector: &'static str,
        source: http_body_limit::Error,
    },

    #[snafu(display("HTTP {status}: {message}"))]
    InvalidReqwestStatus {
        status: reqwest::StatusCode,
        message: String,
        retry_after: Option<Duration>,
    },

    #[snafu(display(
        "The `json_pointer` parameter is missing, and Spice infers it only for a query that selects `pageInfo`. Set it to the path of the rows in the response, for example `/data/items`. See: https://spiceai.org/docs/components/data-connectors/graphql"
    ))]
    NoJsonPointerFound {},

    #[snafu(display(
        "The GraphQL response has no data at '{pointer}'. Set `json_pointer` to the path of the rows in the response, for example `/data/items`.{} See: https://spiceai.org/docs/components/data-connectors/graphql",
        following_sentence(found)
    ))]
    InvalidJsonPointer {
        pointer: String,
        /// Where the response stops matching the pointer, by structure and without its
        /// values. Empty when there is no response to describe.
        found: String,
    },

    /// The response has an `errors` entry and no data where the rows should be.
    #[snafu(display("The GraphQL API returned errors and no data: {errors}"))]
    ErrorsWithoutData { errors: String },

    #[snafu(display("Failed to process GraphQL response: {source}"))]
    ArrowInternal { source: ArrowError },

    /// The records in a response do not fit the table's schema. `message` names
    /// the field and the JSON and column types involved, never a record's values:
    /// Arrow's own decode error quotes the offending value, so it is not kept.
    #[snafu(display("Failed to process GraphQL response: {message}"))]
    RecordSchemaMismatch { message: String },

    /// A row holds a value that the type inferred from the first response cannot hold.
    /// `message` names the field and the types, as [`Error::RecordSchemaMismatch`] does.
    #[snafu(display(
        "Failed to read the GraphQL response for {dataset}: {message} Column types are set from the values returned when the dataset loads. If the field was null or a whole number then, declare its type in `columns[*].type`, for example `Float64`. See: https://spiceai.org/docs/components/data-connectors/graphql#types"
    ))]
    ValueDoesNotFitColumn {
        /// `dataset 'name'`, or `this dataset` when the client has no dataset name.
        dataset: String,
        message: String,
    },

    /// The endpoint says more rows follow the ones read, but gives no way to request them.
    #[snafu(display(
        "Failed to read every row of {dataset} ({connector}): after {rows} rows the endpoint reported that more follow, but {stall}. Check the `pageInfo` the endpoint returns for this query. See: https://spiceai.org/docs/components/data-connectors/{connector}"
    ))]
    IncompletePages {
        /// `dataset 'name'`, or `this dataset` when the client has no dataset name.
        dataset: String,
        /// The connector whose documentation page the error links.
        connector: &'static str,
        rows: usize,
        stall: client::PaginationStall,
    },

    #[snafu(display("Invalid GraphQL object access: {message}"))]
    InvalidObjectAccess { message: String },

    /// The API refused the request for a credential or permission reason.
    ///
    /// `kind` records how the refusal was reported. Only an explicit deny is
    /// permanent; see `is_retriable_error`.
    #[snafu(display("{message}"))]
    InvalidCredentialsOrPermissions { message: String, kind: RefusalKind },

    #[snafu(display("{message}"))]
    ResourceNotFound { message: String },

    #[snafu(display("{message}"))]
    RateLimited {
        message: String,
        retry_after: Option<Duration>,
    },

    #[snafu(display("GraphQL query failed: failed to transform response data: {source}"))]
    ResultTransformError {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("{}", response::json_decode_error_message(*status, detail)))]
    JsonDecodeError {
        status: reqwest::StatusCode,
        detail: String,
        response_preview: String,
        retry_after: Option<Duration>,
    },

    /// HTTP response was not GraphQL JSON. `message` names the status and the
    /// detected body format; it never says the client failed to decode JSON.
    #[snafu(display("{message}"))]
    UnexpectedResponse {
        status: reqwest::StatusCode,
        format: ResponseBodyFormat,
        preview: String,
        retry_after: Option<Duration>,
        message: String,
    },

    #[snafu(display(
        "Internal error: {message}. Report a bug at https://github.com/spiceai/spiceai/issues."
    ))]
    InternalError { message: String },

    #[snafu(display("Server returned an error: {message}"))]
    InvalidGraphQLQuery {
        message: String,
        line: usize,
        column: usize,
        query: String,
    },

    /// The server answered with a GraphQL `errors` body that does not point at
    /// the query: no source location and no validation-style `extensions.code`.
    /// Timeouts and upstream failures take this shape, so it is retriable.
    #[snafu(display("Server returned an error: {message}"))]
    ServerReportedError { message: String },

    #[snafu(display(
        "Failed to build a valid regex from pagination parameters due to the resource name {resource_name}. {source}"
    ))]
    InvalidPaginationRegex {
        source: regex::Error,
        resource_name: String,
    },
}

/// How a credential/permission refusal was reported by the API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalKind {
    /// The API named the refusal (HTTP 401/403, a `FORBIDDEN` GraphQL error type).
    Explicit,
    /// The connector inferred the refusal from an ambiguous message that a
    /// transient backend failure also produces.
    Inferred,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// `sentence` after a space, to follow another sentence of a message, or nothing when it is empty.
fn following_sentence(sentence: &str) -> String {
    if sentence.is_empty() {
        String::new()
    } else {
        format!(" {sentence}")
    }
}

/// Determines if a GraphQL error is retriable (transient).
///
/// Retriable errors include:
/// - All HTTP 5xx server errors (500, 502, 503, 504, etc.)
/// - HTTP 408 Request Timeout and HTTP 429 Too Many Requests
/// - Connection/timeout errors from reqwest
/// - Empty or incomplete HTTP 200 bodies (GitHub GraphQL does this intermittently)
/// - JSON decode errors on a JSON-classified body (truncated payloads)
/// - A GraphQL `errors` body that does not point at the query (`ServerReportedError`)
///
/// `Error::RateLimited` is retriable: GitHub's secondary/CPU cap is reported on
/// the response (`retry-after` + HTTP 403), after `check_rate_limit()` already
/// ran. The next attempt waits on those headers instead of failing the scan.
///
/// `Error::InvalidCredentialsOrPermissions` is retriable unless the API named
/// the refusal (`RefusalKind::Explicit`). An inferred refusal comes from a
/// message that a backend timeout also produces, so it must not make the
/// refresh permanent.
#[must_use]
pub fn is_retriable_error(error: &Error) -> bool {
    match error {
        Error::RateLimited { .. } | Error::ServerReportedError { .. } => true,
        Error::InvalidCredentialsOrPermissions { kind, .. } => *kind == RefusalKind::Inferred,
        Error::InvalidReqwestStatus { status, .. } => {
            status.is_server_error()
                || *status == StatusCode::REQUEST_TIMEOUT
                || *status == StatusCode::TOO_MANY_REQUESTS
        }
        Error::JsonDecodeError { status, .. } => {
            // Truncated JSON on HTTP 200, or a JSON-classified 5xx/408/429.
            // Other 4xx JSON errors (including 403) are client failures.
            // A GitHub secondary rate-limit 403 is `RateLimited`, not this arm.
            status.is_success()
                || status.is_server_error()
                || *status == StatusCode::REQUEST_TIMEOUT
                || *status == StatusCode::TOO_MANY_REQUESTS
        }
        Error::UnexpectedResponse { status, format, .. } => {
            response::is_retryable_unexpected_response(*status, *format)
        }
        // A body that could not be read may have been cut short in transit, as a failed
        // read is; one the query memory pool could not hold is not asked for again.
        Error::ResponseBody { source, .. } => matches!(
            source,
            http_body_limit::Error::Decode { .. } | http_body_limit::Error::Io { .. }
        ),
        Error::ReqwestInternal { source } => {
            // Check for transient network/connection errors:
            // - is_timeout(): Connection or request timeouts
            // - is_connect(): Failed to establish connection
            // - is_body(): Error reading response body
            // - is_decode(): Error decoding response body (e.g., gzip/brotli decompression
            //   failures, HTTP/2 stream errors - "error decoding response body")
            source.is_timeout()
                || source.is_connect()
                || source.is_body()
                || source.is_decode()
                // Also check if the underlying status code is a retriable server error
                || source.status().is_some_and(|s| {
                    s.is_server_error()
                        || s == StatusCode::REQUEST_TIMEOUT
                        || s == StatusCode::TOO_MANY_REQUESTS
                })
        }
        _ => false,
    }
}

/// What to do about a GraphQL response body that was refused, as the end of the
/// sentence that names it. A compression bomb's cause already names its fix.
fn response_body_remedy(source: &http_body_limit::Error, connector: &str) -> String {
    match source {
        http_body_limit::Error::MemoryLimit { .. } => {
            ". Raise `runtime.query.memory_limit`, or request fewer rows per page. \
             See: https://spiceai.org/docs/reference/memory"
                .to_string()
        }
        http_body_limit::Error::CompressionRatio { .. } => {
            format!(" See: https://spiceai.org/docs/components/data-connectors/{connector}")
        }
        _ => String::new(),
    }
}

/// `Retry-After` carried on a classified unexpected response, if the server sent one.
#[must_use]
pub fn error_retry_after(error: &Error) -> Option<Duration> {
    match error {
        Error::UnexpectedResponse { retry_after, .. }
        | Error::RateLimited { retry_after, .. }
        | Error::InvalidReqwestStatus { retry_after, .. }
        | Error::JsonDecodeError { retry_after, .. } => *retry_after,
        _ => None,
    }
}

/// Returns `true` if the error is a gateway error (502 Bad Gateway or 504 Gateway Timeout)
/// that may benefit from closing the current connection and establishing a fresh one.
#[must_use]
pub fn is_gateway_error(error: &Error) -> bool {
    let status = match error {
        Error::InvalidReqwestStatus { status, .. }
        | Error::JsonDecodeError { status, .. }
        | Error::UnexpectedResponse { status, .. } => Some(*status),
        Error::ReqwestInternal { source } => source.status(),
        _ => None,
    };
    status.is_some_and(|s| s == StatusCode::BAD_GATEWAY || s == StatusCode::GATEWAY_TIMEOUT)
}

/// Returns `true` if the error reports that the upstream backend did not
/// complete the query, so the next attempt must ask for a smaller page.
///
/// Two conditions carry this cause. A gateway error (HTTP 502/504) comes from
/// the proxy in front of the backend. An inferred credential refusal comes from
/// the backend itself: GitHub answers HTTP 200 with "Something went wrong while
/// executing your query" when its GraphQL backend runs out of time.
#[must_use]
pub fn should_shrink_page_size(error: &Error) -> bool {
    is_gateway_error(error)
        || matches!(
            error,
            Error::InvalidCredentialsOrPermissions {
                kind: RefusalKind::Inferred,
                ..
            }
        )
}

#[derive(Debug, Clone)]
pub struct FilterPushdownResult {
    pub filter_pushdown: TableProviderFilterPushDown,
    pub expr: Expr,
    pub context: Option<String>,
}

pub type ValuePreprocessor = Arc<dyn Fn(&mut Value) -> Result<()>>;
pub type ErrorChecker = Arc<dyn Fn(&HeaderMap<HeaderValue>, &Value) -> Result<()> + Send + Sync>;

/// A trait optionally provided to GraphQL ``TableProvider``s to alter the behavior of filter push down
pub trait GraphQLContext: Send + Sync + std::fmt::Debug {
    /// A function executed for each filter push down requested from the ``TableProvider``
    /// A custom implementation can override this function to implement custom filter pushdown logic
    fn filter_pushdown(
        &self,
        expr: &Expr,
    ) -> Result<FilterPushdownResult, datafusion::error::DataFusionError> {
        Ok(FilterPushdownResult {
            filter_pushdown: TableProviderFilterPushDown::Unsupported,
            expr: expr.clone(),
            context: None,
        })
    }

    /// This function receives the ``FilterPushdownResult``s from the ``filter_pushdown`` function, before execution of the GraphQL query
    /// A custom implementation can override this function to inject parameters for custom filter pushdown into the GraphQL query
    fn inject_parameters(
        &self,
        _filters: &[FilterPushdownResult],
        _query: &mut GraphQLQuery,
    ) -> Result<(), datafusion::error::DataFusionError> {
        Ok(())
    }

    /// Return a function that will receive the headers from the GraphQL response
    /// A custom implementation can override this function to process the headers and response, and return custom errors or warnings
    fn error_checker(&self) -> Option<ErrorChecker> {
        None
    }

    /// If the query has a cost associated with it, return it
    /// This value is only used when a rate controller with a weighted quota is configured.
    /// When query cost is None, only non-weighted quotas are checked.
    fn query_cost(&self) -> Option<u32> {
        None
    }

    /// Whether a SQL `LIMIT` may be pushed into the paginated connection.
    ///
    /// Pagination bounds the limit by the *page size of the paginated
    /// connection*, so pushing a limit down is only sound when one node of that
    /// connection produces exactly one row. A table that fans a nested
    /// connection out into many rows per node must return `false`: otherwise
    /// `LIMIT 20` asks for 20 nodes, and the scan stops after that page having
    /// emitted however many rows those nodes happened to carry — fewer than 20,
    /// with no indication that rows were left behind.
    ///
    /// Returning `false` costs nothing: the scan streams lazily, so `DataFusion`
    /// still stops pulling pages once its own `LIMIT` is satisfied.
    fn supports_limit_pushdown(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_all_server_errors_retriable_via_json_decode() {
        // All 5xx errors should be retriable when they cause JSON decode failures
        let server_error_codes = [
            StatusCode::INTERNAL_SERVER_ERROR,      // 500
            StatusCode::NOT_IMPLEMENTED,            // 501
            StatusCode::BAD_GATEWAY,                // 502
            StatusCode::SERVICE_UNAVAILABLE,        // 503
            StatusCode::GATEWAY_TIMEOUT,            // 504
            StatusCode::HTTP_VERSION_NOT_SUPPORTED, // 505
        ];

        for status in server_error_codes {
            let error = Error::JsonDecodeError {
                status,
                detail: "expected value at line 1 column 1".to_string(),
                response_preview: "<html>Server Error</html>".to_string(),
                retry_after: None,
            };
            assert!(
                is_retriable_error(&error),
                "JsonDecodeError with status {status} should be retriable"
            );
        }
    }

    #[test]
    fn test_all_server_errors_retriable_via_invalid_reqwest_status() {
        // All 5xx errors should be retriable via InvalidReqwestStatus
        let server_error_codes = [
            StatusCode::INTERNAL_SERVER_ERROR,           // 500
            StatusCode::NOT_IMPLEMENTED,                 // 501
            StatusCode::BAD_GATEWAY,                     // 502
            StatusCode::SERVICE_UNAVAILABLE,             // 503
            StatusCode::GATEWAY_TIMEOUT,                 // 504
            StatusCode::HTTP_VERSION_NOT_SUPPORTED,      // 505
            StatusCode::VARIANT_ALSO_NEGOTIATES,         // 506
            StatusCode::INSUFFICIENT_STORAGE,            // 507
            StatusCode::LOOP_DETECTED,                   // 508
            StatusCode::NOT_EXTENDED,                    // 510
            StatusCode::NETWORK_AUTHENTICATION_REQUIRED, // 511
        ];

        for status in server_error_codes {
            let error = Error::InvalidReqwestStatus {
                status,
                message: format!("Server error: {status}"),
                retry_after: None,
            };
            assert!(
                is_retriable_error(&error),
                "InvalidReqwestStatus with status {status} should be retriable"
            );
        }

        // 408 Request Timeout is also retriable (special case, not a 5xx)
        let timeout_error = Error::InvalidReqwestStatus {
            status: StatusCode::REQUEST_TIMEOUT,
            message: "Request Timeout".to_string(),
            retry_after: None,
        };
        assert!(
            is_retriable_error(&timeout_error),
            "408 Request Timeout should be retriable"
        );
    }

    #[test]
    fn test_json_decode_client_error_not_retriable() {
        // JSON decode errors with client status codes (4xx) are not retried.
        // 429 is the exception (`TOO_MANY_REQUESTS` below). 403 is permanent
        // unless `handle_http_error` already classified it as `RateLimited`.
        let client_error_codes = [
            StatusCode::BAD_REQUEST,          // 400
            StatusCode::UNAUTHORIZED,         // 401
            StatusCode::FORBIDDEN,            // 403
            StatusCode::NOT_FOUND,            // 404
            StatusCode::UNPROCESSABLE_ENTITY, // 422
        ];

        for status in client_error_codes {
            let error = Error::JsonDecodeError {
                status,
                detail: "expected value at line 1 column 1".to_string(),
                response_preview: "invalid response".to_string(),
                retry_after: None,
            };
            assert!(
                !is_retriable_error(&error),
                "JsonDecodeError with client status {status} should NOT be retriable"
            );
        }
    }

    #[test]
    fn rate_limited_is_retriable() {
        let error = Error::RateLimited {
            message: "GitHub API rate limit exceeded".to_string(),
            retry_after: None,
        };
        assert!(
            is_retriable_error(&error),
            "a 403 secondary rate limit must retry the same page after retry-after"
        );
    }

    #[test]
    fn json_rate_limited_and_status_errors_preserve_retry_after() {
        let cooldown = Duration::from_secs(120);
        let rate_limited = Error::RateLimited {
            message: "rate limited".to_string(),
            retry_after: Some(cooldown),
        };
        assert_eq!(error_retry_after(&rate_limited), Some(cooldown));

        let status = Error::InvalidReqwestStatus {
            status: StatusCode::BAD_GATEWAY,
            message: "Bad Gateway".to_string(),
            retry_after: Some(cooldown),
        };
        assert_eq!(error_retry_after(&status), Some(cooldown));

        let decode = Error::JsonDecodeError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            detail: "truncated".to_string(),
            response_preview: String::new(),
            retry_after: Some(cooldown),
        };
        assert_eq!(error_retry_after(&decode), Some(cooldown));
    }

    #[test]
    fn truncated_ok_json_is_retriable() {
        let error = Error::JsonDecodeError {
            status: StatusCode::OK,
            detail: "EOF while parsing a string at line 1 column 219264".to_string(),
            response_preview: "{\"data\":{\"repository\":".to_string(),
            retry_after: None,
        };
        assert!(
            is_retriable_error(&error),
            "a truncated HTTP 200 body must retry the same page, not restart the scan"
        );
    }

    #[test]
    fn test_json_decode_forbidden_is_permanent() {
        let error = Error::JsonDecodeError {
            status: StatusCode::FORBIDDEN,
            detail: "expected value at line 2 column 1".to_string(),
            response_preview: "Request forbidden by administrative rules.".to_string(),
            retry_after: None,
        };
        assert!(
            !is_retriable_error(&error),
            "an unclassified HTTP 403 is a permission denial, not a blip"
        );
    }

    /// GitHub sends the same ambiguous message for a backend timeout and for a
    /// missing permission. An inferred refusal must be retried and must shrink
    /// the page; only a named refusal is permanent (#14531).
    #[test]
    fn test_inferred_credentials_error_is_retriable_and_shrinks() {
        let inferred = Error::InvalidCredentialsOrPermissions {
            message: "GitHub returned an internal error".to_string(),
            kind: RefusalKind::Inferred,
        };
        assert!(
            is_retriable_error(&inferred),
            "an inferred refusal is an upstream failure and must be retried"
        );
        assert!(
            should_shrink_page_size(&inferred),
            "an inferred refusal means the query was too expensive; ask for less"
        );

        let named = Error::InvalidCredentialsOrPermissions {
            message: "HTTP 403".to_string(),
            kind: RefusalKind::Explicit,
        };
        assert!(
            !is_retriable_error(&named),
            "a named refusal is permanent; retrying cannot change the answer"
        );
        assert!(
            !should_shrink_page_size(&named),
            "a smaller page does not grant a permission"
        );
    }

    #[test]
    fn test_gateway_errors_shrink_the_page() {
        let gateway = Error::InvalidReqwestStatus {
            status: StatusCode::BAD_GATEWAY,
            message: "Bad Gateway".to_string(),
            retry_after: None,
        };
        assert!(should_shrink_page_size(&gateway));

        let not_found = Error::InvalidReqwestStatus {
            status: StatusCode::NOT_FOUND,
            message: "Not Found".to_string(),
            retry_after: None,
        };
        assert!(!should_shrink_page_size(&not_found));
    }

    #[test]
    fn test_non_status_errors_not_retriable() {
        // Test that non-HTTP-status error types are not retriable
        // (HTTP status errors are covered by the status-specific tests above)
        let non_retriable_errors = vec![
            Error::InvalidCredentialsOrPermissions {
                message: "Invalid credentials".to_string(),
                kind: RefusalKind::Explicit,
            },
            Error::ResourceNotFound {
                message: "Resource not found".to_string(),
            },
            Error::InvalidGraphQLQuery {
                message: "Syntax error".to_string(),
                line: 1,
                column: 1,
                query: "{ invalid }".to_string(),
            },
            Error::NoJsonPointerFound {},
            Error::InvalidJsonPointer {
                pointer: "/invalid".to_string(),
                found: String::new(),
            },
            Error::InvalidObjectAccess {
                message: "Invalid access".to_string(),
            },
            Error::InternalError {
                message: "Internal error".to_string(),
            },
        ];

        for error in &non_retriable_errors {
            assert!(
                !is_retriable_error(error),
                "Error should NOT be retriable: {error:?}"
            );
        }
    }

    #[test]
    fn test_fibonacci_backoff_with_retry_strategy() {
        use util::fibonacci_backoff::{Backoff, FibonacciBackoffBuilder};

        // Verify the FibonacciBackoff produces expected Fibonacci delays
        // This mirrors the configuration used in execute_with_retry
        // Fibonacci intervals array: [1000, 1000, 2000, 3000, 5000, 8000, ...] (indices 0, 1, 2, 3, ...)
        // next_backoff() increments num_retries first, then uses it as index:
        //   Call 1: num_retries=1, index 1 -> 1000ms
        //   Call 2: num_retries=2, index 2 -> 2000ms
        //   Call 3: num_retries=3, index 3 -> 3000ms
        //   Call 4: num_retries=4, index 4 -> 5000ms
        //   Call 5: num_retries=5, index 5 -> 8000ms
        let mut backoff = FibonacciBackoffBuilder::new()
            .max_retries(Some(PAGE_RETRY_MAX_ATTEMPTS as usize))
            .randomization_factor(0.0) // No randomization for predictable testing
            .build();

        // Call 1: num_retries=1, index 1 -> 1000ms (1s)
        let delay_1 = backoff.next_backoff().expect("should have delay");
        assert_eq!(delay_1, Duration::from_secs(1));

        // Call 2: num_retries=2, index 2 -> 2000ms (2s)
        let delay_2 = backoff.next_backoff().expect("should have delay");
        assert_eq!(delay_2, Duration::from_secs(2));

        // Call 3: num_retries=3, index 3 -> 3000ms (3s)
        let delay_3 = backoff.next_backoff().expect("should have delay");
        assert_eq!(delay_3, Duration::from_secs(3));

        // Call 4: num_retries=4, index 4 -> 5000ms (5s)
        let delay_4 = backoff.next_backoff().expect("should have delay");
        assert_eq!(delay_4, Duration::from_secs(5));

        // Call 5: num_retries=5, index 5 -> 8000ms (8s)
        let delay_5 = backoff.next_backoff().expect("should have delay");
        assert_eq!(delay_5, Duration::from_secs(8));

        // After max_retries (5), should return None
        assert!(
            backoff.next_backoff().is_none(),
            "Should return None after max retries"
        );
    }

    #[test]
    fn test_max_attempts_boundary() {
        use util::fibonacci_backoff::{Backoff, FibonacciBackoffBuilder};

        // Verify that PAGE_RETRY_MAX_ATTEMPTS is used correctly with FibonacciBackoff.
        // PAGE_RETRY_MAX_ATTEMPTS represents the maximum number of retry attempts,
        // excluding the initial attempt. With PAGE_RETRY_MAX_ATTEMPTS = 5:
        // - Attempt 1: initial try
        // - Attempt 2: first retry (after first failure) - backoff call 1
        // - Attempt 3: second retry (after second failure) - backoff call 2
        // - Attempt 4: third retry (after third failure) - backoff call 3
        // - Attempt 5: fourth retry (after fourth failure) - backoff call 4
        // - Attempt 6: fifth retry (after fifth failure) - backoff call 5
        // - After attempt 6 fails, backoff returns None, give up

        let mut backoff = FibonacciBackoffBuilder::new()
            .max_retries(Some(PAGE_RETRY_MAX_ATTEMPTS as usize))
            .build();

        // Should allow 5 retries (backoff returns Some 5 times)
        assert!(
            backoff.next_backoff().is_some(),
            "First retry should be allowed"
        );
        assert!(
            backoff.next_backoff().is_some(),
            "Second retry should be allowed"
        );
        assert!(
            backoff.next_backoff().is_some(),
            "Third retry should be allowed"
        );
        assert!(
            backoff.next_backoff().is_some(),
            "Fourth retry should be allowed"
        );
        assert!(
            backoff.next_backoff().is_some(),
            "Fifth retry should be allowed"
        );

        // Sixth call should return None (max retries exhausted)
        assert!(
            backoff.next_backoff().is_none(),
            "Sixth retry should NOT be allowed (max retries exhausted)"
        );
    }

    #[test]
    fn test_gateway_errors_detected() {
        // 502 Bad Gateway and 504 Gateway Timeout should be detected as gateway errors
        let gateway_codes = [
            StatusCode::BAD_GATEWAY,     // 502
            StatusCode::GATEWAY_TIMEOUT, // 504
        ];

        for status in gateway_codes {
            let invalid_status_err = Error::InvalidReqwestStatus {
                status,
                message: format!("Gateway error: {status}"),
                retry_after: None,
            };
            assert!(
                is_gateway_error(&invalid_status_err),
                "InvalidReqwestStatus with {status} should be a gateway error"
            );

            let json_decode_err = Error::JsonDecodeError {
                status,
                detail: "unexpected EOF".to_string(),
                response_preview: "<html>Bad Gateway</html>".to_string(),
                retry_after: None,
            };
            assert!(
                is_gateway_error(&json_decode_err),
                "JsonDecodeError with {status} should be a gateway error"
            );

            let unexpected = Error::UnexpectedResponse {
                status,
                format: ResponseBodyFormat::Html,
                preview: "Bad Gateway".to_string(),
                retry_after: None,
                message: format!("The upstream server returned HTML (HTTP {status})."),
            };
            assert!(
                is_gateway_error(&unexpected),
                "UnexpectedResponse with {status} should be a gateway error"
            );
        }
    }

    #[test]
    fn incomplete_200_is_retriable() {
        let error = Error::UnexpectedResponse {
            status: StatusCode::OK,
            format: ResponseBodyFormat::Incomplete,
            preview: String::new(),
            retry_after: None,
            message: response::unexpected_response_message(
                StatusCode::OK,
                ResponseBodyFormat::Incomplete,
                "",
            ),
        };
        assert!(
            is_retriable_error(&error),
            "a Content-Length mismatch on HTTP 200 must retry the same page"
        );
        let displayed = error.to_string();
        assert!(displayed.contains("incomplete"));
        assert!(!displayed.contains("upstream server returned an error"));
    }

    #[test]
    fn empty_200_is_retriable_and_not_an_upstream_error() {
        let error = Error::UnexpectedResponse {
            status: StatusCode::OK,
            format: ResponseBodyFormat::Empty,
            preview: String::new(),
            retry_after: None,
            message: response::unexpected_response_message(
                StatusCode::OK,
                ResponseBodyFormat::Empty,
                "",
            ),
        };
        assert!(
            is_retriable_error(&error),
            "an empty HTTP 200 must retry the same page"
        );
        assert!(
            !is_gateway_error(&error),
            "an empty 200 is not a gateway status"
        );
        let displayed = error.to_string();
        assert_eq!(
            displayed,
            "upstream returned an empty response body (HTTP 200)"
        );
        assert!(!displayed.contains("upstream server returned an error"));
        assert!(!displayed.contains("Failed to decode response body as JSON"));
    }

    #[test]
    fn html_403_is_not_retriable() {
        let error = Error::UnexpectedResponse {
            status: StatusCode::FORBIDDEN,
            format: ResponseBodyFormat::Html,
            preview: "Request forbidden".to_string(),
            retry_after: None,
            message: response::unexpected_response_message(
                StatusCode::FORBIDDEN,
                ResponseBodyFormat::Html,
                "Request forbidden",
            ),
        };
        assert!(
            !is_retriable_error(&error),
            "HTML HTTP 403 is a permission denial; only RateLimited 403 is retried"
        );
    }

    #[test]
    fn html_200_is_not_retriable() {
        let error = Error::UnexpectedResponse {
            status: StatusCode::OK,
            format: ResponseBodyFormat::Html,
            preview: "Sign in".to_string(),
            retry_after: None,
            message: response::unexpected_response_message(
                StatusCode::OK,
                ResponseBodyFormat::Html,
                "Sign in",
            ),
        };
        assert!(
            !is_retriable_error(&error),
            "HTML on HTTP 200 is a wrong URL or redirect, not a blip"
        );
    }

    #[test]
    fn html_502_and_empty_503_and_429_are_retriable() {
        for (status, format) in [
            (StatusCode::BAD_GATEWAY, ResponseBodyFormat::Html),
            (StatusCode::SERVICE_UNAVAILABLE, ResponseBodyFormat::Empty),
            (StatusCode::GATEWAY_TIMEOUT, ResponseBodyFormat::Text),
            (StatusCode::TOO_MANY_REQUESTS, ResponseBodyFormat::Text),
        ] {
            let error = Error::UnexpectedResponse {
                status,
                format,
                preview: String::new(),
                retry_after: None,
                message: response::unexpected_response_message(status, format, ""),
            };
            assert!(
                is_retriable_error(&error),
                "{status} {format:?} should be retriable"
            );
        }
    }

    #[test]
    fn json_decode_2xx_display_is_not_an_upstream_error() {
        let error = Error::JsonDecodeError {
            status: StatusCode::OK,
            detail: "The response body could not be parsed as JSON.".to_string(),
            response_preview: String::new(),
            retry_after: None,
        };
        let displayed = error.to_string();
        assert!(displayed.contains("invalid JSON"));
        assert!(!displayed.contains("upstream server returned an error"));
    }

    #[test]
    fn test_non_gateway_server_errors_not_detected() {
        // Other 5xx errors should NOT be detected as gateway errors
        let non_gateway_codes = [
            StatusCode::INTERNAL_SERVER_ERROR,      // 500
            StatusCode::NOT_IMPLEMENTED,            // 501
            StatusCode::SERVICE_UNAVAILABLE,        // 503
            StatusCode::HTTP_VERSION_NOT_SUPPORTED, // 505
        ];

        for status in non_gateway_codes {
            let error = Error::InvalidReqwestStatus {
                status,
                message: format!("Server error: {status}"),
                retry_after: None,
            };
            assert!(
                !is_gateway_error(&error),
                "InvalidReqwestStatus with {status} should NOT be a gateway error"
            );
        }
    }

    #[test]
    fn test_client_and_non_status_errors_not_gateway() {
        // 4xx errors and non-status errors should NOT be gateway errors
        let client_error = Error::InvalidReqwestStatus {
            status: StatusCode::NOT_FOUND,
            message: "Not Found".to_string(),
            retry_after: None,
        };
        assert!(
            !is_gateway_error(&client_error),
            "404 should not be a gateway error"
        );

        let non_status_errors = vec![
            Error::InvalidCredentialsOrPermissions {
                message: "bad creds".to_string(),
                kind: RefusalKind::Explicit,
            },
            Error::InternalError {
                message: "internal".to_string(),
            },
            Error::NoJsonPointerFound {},
        ];

        for error in &non_status_errors {
            assert!(
                !is_gateway_error(error),
                "Non-status error should not be a gateway error: {error:?}"
            );
        }
    }
}
