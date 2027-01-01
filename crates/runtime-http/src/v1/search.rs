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
use axum::{
    Extension, Json,
    extract::rejection::JsonRejection,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use http::{HeaderMap, HeaderValue};
use runtime_datafusion::error::is_ingest_log_unreadable;
use runtime_request_context::{AsyncMarker, CacheNamespace, RequestContext};
use runtime_search::error::Error as VectorSearchError;
use runtime_search::request::{SearchRequest, SearchRequestHTTPJson};
use runtime_search::search_engine::SearchEngine;
use runtime_search::types::{Match, to_matches_sorted};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Instant};
use tracing::Instrument;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
struct SearchResponse {
    /// List of matches that were found in the datasets
    pub results: Vec<Match>,

    /// Total time taken to execute the search, in milliseconds
    pub duration_ms: u128,
}

/// A `400 Bad Request` with the JSON error body every `/v1/search` client error uses.
fn bad_request(message: impl std::fmt::Display) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({"error": message.to_string()})),
    )
        .into_response()
}

fn search_has_unreadable_ingest_log(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(cause) = current {
        if cause
            .downcast_ref::<datafusion::error::DataFusionError>()
            .is_some_and(is_ingest_log_unreadable)
        {
            return true;
        }
        current = cause.source();
    }
    false
}

/// Validates basic `/v1/search` request parameters, returning an error message
/// for a `400 Bad Request` if the request is invalid. The `limit` range is checked
/// with the other fields in `SearchRequest::try_from`.
fn validate_request(payload: &SearchRequestHTTPJson) -> Option<&'static str> {
    // For now, force the user to specify which data.
    if payload
        .base
        .datasets
        .as_ref()
        .is_some_and(std::vec::Vec::is_empty)
    {
        return Some("No data sources provided");
    }

    // Empty/whitespace `text` is rejected in `SearchRequest::try_from` so HTTP
    // and MCP share one enforcement path; that error maps to HTTP 400 below.
    None
}

/// Search
///
/// Perform a vector similarity search (VSS) operation on a dataset.
///
/// The search operation will return the most relevant matches based on cosine similarity with the input `text`.
/// The datasets queries should have an embedding column, and the appropriate embedding model loaded.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/search",
    operation_id = "post_search",
    tag = "Search",
    request_body(
        description = "Search request parameters",
        content((
            SearchRequestHTTPJson = "application/json",
                example = json!({
                    "datasets": ["app_messages"],
                    "text": "Tokyo plane tickets",
                    "where": "user=1234321",
                    "additional_columns": ["timestamp"],
                    "limit": 3,
                    "keywords": ["plane", "tickets"]
                })
            )
        )
    ),
    responses(
        (status = 200, description = "Search completed successfully", content((
            SearchResponse = "application/json",
                example = json!({
                    "results": [
                        {
                            "matches": {
                                "message": "I booked use some tickets"
                            },
                            "dataset": "app_messages",
                            "primary_key": { "id": "6fd5a215-0881-421d-ace0-b293b83452b5" },
                            "data": { "timestamp": 1_724_716_542 },
                            "_score": 0.914_321
                        },
                        {
                            "matches": {
                                "message": "direct to Narata"
                            },
                            "dataset": "app_messages",
                            "primary_key": { "id": "8a25595f-99fb-4404-8c82-e1046d8f4c4b" },
                            "data": { "timestamp": 1_724_715_881 },
                            "_score": 0.83221
                        },
                        {
                            "matches": {
                                "message": "Yes, we're sitting together"
                            },
                            "dataset": "app_messages",
                            "primary_key": { "id": "8421ed84-b86d-4b10-b4da-7a432e8912c0" },
                            "data": { "timestamp": 1_724_716_123 },
                            "_score": 0.787_654_321

                        }
                    ],
                    "duration_ms": 42
                })
            )
        )),
        (status = 400, description = "Invalid request parameters", content((
            serde_json::Value = "application/json", example = json!({
                    "error": "No data sources provided"
                })
            ))
        ),
        (status = 500, description = "Internal server error", content((
            serde_json::Value = "application/json", example = json!({
                    "error": "Unexpected internal server error occurred"
                })
            ))
        ),
        (status = 503, description = "An acknowledged ingest log record is unreadable")
    )
))]
pub(crate) async fn post(
    Extension(vs): Extension<
        Arc<SearchEngine<runtime::search::util::RuntimeTableProviderExplorer>>,
    >,
    payload: Result<Json<SearchRequestHTTPJson>, JsonRejection>,
) -> Response {
    let start_time = Instant::now();

    let payload = match payload {
        Ok(Json(payload)) => payload,
        Err(rejection) => {
            return (
                rejection.status(),
                Json(serde_json::json!({"error": rejection.body_text()})),
            )
                .into_response();
        }
    };

    if let Some(msg) = validate_request(&payload) {
        return bad_request(msg);
    }

    let span = tracing::span!(target: "task_history", tracing::Level::INFO, "search", input = %payload.base.text);
    let request_context = RequestContext::current(AsyncMarker::new().await);
    runtime::task_history::correlation::record_task_history_trace_id(&span, &request_context);

    let search_request = match SearchRequest::try_from(payload) {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(target: "task_history", parent: &span, "{e}");
            return bad_request(e);
        }
    };

    let cache_provider = vs.search_cache();
    match vs
        .search_with_cache(
            &search_request,
            cache_provider,
            Arc::clone(&request_context),
        )
        .instrument(span.clone())
        .await
    {
        Ok((resp, cache_status)) => match to_matches_sorted(resp, search_request.limit).await {
            Ok(m) => {
                let mut headers = HeaderMap::new();

                if let Some(val) = cache_status.to_header_string() {
                    headers.insert("Search-Results-Cache-Status", HeaderValue::from_static(val));
                }

                // Surface the cache scope so callers can tell whether a MISS
                // came from per-user isolation versus a true cold cache.
                let cache_namespace = request_context.cache_namespace();
                headers.insert(
                    "Search-Results-Cache-Scope",
                    HeaderValue::from_static(cache_namespace.as_header_value()),
                );

                // Tell CDN entry is unique per user cache key
                if request_context.client_supplied_cache_key().is_some() {
                    super::append_vary(&mut headers, "Spice-Cache-Key");
                }

                // For per-user scope, additionally vary on every header
                // that can identify a principal so an HTTP cache between
                // Spice and the client never collapses entries belonging
                // to different principals. See the matching block in
                // `http/v1/mod.rs::add_cache_response_headers` for the
                // rationale on each header.
                if matches!(cache_namespace, CacheNamespace::Principal(_)) {
                    super::append_vary(&mut headers, "Authorization");
                    super::append_vary(&mut headers, "X-API-Key");
                    super::append_vary(&mut headers, "Cookie");
                }

                (
                    StatusCode::OK,
                    headers,
                    Json(SearchResponse {
                        results: m,
                        duration_ms: start_time.elapsed().as_millis(),
                    }),
                )
                    .into_response()
            }
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        Err(e) => {
            let error_type = match &e {
                _ if search_has_unreadable_ingest_log(&e) => StatusCode::SERVICE_UNAVAILABLE,
                VectorSearchError::NoTablesWithSearchFound {}
                | VectorSearchError::CannotVectorSearchDataset { .. }
                | VectorSearchError::CannotSearchDataset { .. } => StatusCode::BAD_REQUEST,
                VectorSearchError::NotCached {} => StatusCode::GATEWAY_TIMEOUT,
                VectorSearchError::SearchPipelineError { source } if source.is_user_error() => {
                    StatusCode::BAD_REQUEST
                }
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };

            tracing::error!(target: "task_history", parent: &span, "{e}");
            if error_type == StatusCode::BAD_REQUEST {
                return bad_request(e);
            }
            (error_type, e.to_string()).into_response()
        }
    }
}

#[cfg(test)]
mod validate_tests {
    use super::*;

    fn req(json: serde_json::Value) -> SearchRequestHTTPJson {
        serde_json::from_value(json).expect("valid request json")
    }

    #[test]
    fn rejects_empty_datasets() {
        let r = req(serde_json::json!({"datasets": [], "text": "boots"}));
        assert_eq!(validate_request(&r), Some("No data sources provided"));
    }

    /// The `limit` range is checked once, in the conversion `/v1/search` and the `search` tool
    /// share, with the message both return.
    #[test]
    fn limit_must_be_between_1_and_10000() {
        for (limit, ok) in [
            (0, false),
            (1, true),
            (3, true),
            (10_000, true),
            (10_001, false),
        ] {
            let r =
                req(serde_json::json!({"datasets": ["products"], "text": "boots", "limit": limit}));
            assert_eq!(validate_request(&r), None);
            match SearchRequest::try_from(r) {
                Ok(request) => {
                    assert!(ok, "limit {limit} must be refused");
                    assert_eq!(request.limit, limit);
                }
                Err(e) => {
                    assert!(!ok, "limit {limit} must be accepted: {e}");
                    assert_eq!(
                        e,
                        format!(
                            "`limit` must be between 1 and 10000, but was {limit}. Request fewer results, or use /v1/sql to read every row. See https://spiceai.org/docs/api/http/search"
                        )
                    );
                }
            }
        }
        let r = req(serde_json::json!({"datasets": ["products"], "text": "boots"}));
        assert_eq!(SearchRequest::try_from(r).map(|r| r.limit), Ok(3));
    }

    #[test]
    fn empty_text_passes_http_only_checks_then_fails_try_from() {
        // HTTP-only validate_request no longer duplicates the shared text check;
        // TryFrom (used by both HTTP and MCP) is the enforcement point.
        for text in ["", "   ", "\t\n "] {
            let r = req(serde_json::json!({"datasets": ["products"], "text": text, "limit": 3}));
            assert_eq!(validate_request(&r), None, "text={text:?}");
            let err = SearchRequest::try_from(r).expect_err("empty text must fail try_from");
            assert_eq!(err, "Search text must not be empty", "text={text:?}");
        }
    }
}
