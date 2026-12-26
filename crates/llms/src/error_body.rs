/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Reads a provider's error response while its HTTP status is still known.
//!
//! `async-openai` drops the status of a failed response, and reads only the `OpenAI` error body,
//! `{"error": {"message": "...", "type": "...", "param": "...", "code": "..."}}`. A body in
//! another shape becomes a deserialization failure, which Spice returns as an empty HTTP 500.
//! [`ErrorBodyService`] reads the body first, with a reader for the provider's own shape, and
//! returns an [`ApiError`] whose `type` gives the same HTTP status back to the Spice client.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use async_openai::{
    Client,
    config::Config,
    error::{ApiError, OpenAIError, WrappedError},
    middleware::HttpRequestFactory,
};
use chat_api::ApiErrorKind;
use reqwest::{Response, StatusCode};

use crate::model_http::{BoundedService, Limits};

/// Reads the body of a response that failed with the given status, or returns `None` to leave
/// the response for `async-openai` to read.
pub(crate) type ErrorReader = fn(StatusCode, &[u8]) -> Option<ApiError>;

/// The client of [`crate::provider::client_without_retry`], whose failed responses `read` reads
/// before `async-openai` does.
pub(crate) fn client<C: Config>(config: C, read: ErrorReader) -> Client<C> {
    let inner = BoundedService::new(Limits::default());
    Client::build(inner.http_client().clone(), config)
        .with_http_service(ErrorBodyService { inner, read })
}

/// The `OpenAI` error `type` that `ApiErrorKind` maps back to `status`.
///
/// `ApiErrorKind` has no kind for a 408, 409 or 425, which clients retry as they do a server
/// error. Each gets the server error's type, because an invalid request is not retried.
pub(crate) fn error_type(status: StatusCode) -> &'static str {
    match status {
        StatusCode::UNAUTHORIZED => "authentication_error",
        StatusCode::PAYMENT_REQUIRED => "insufficient_quota",
        StatusCode::FORBIDDEN => "permission_error",
        StatusCode::NOT_FOUND => "not_found_error",
        StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
        StatusCode::REQUEST_TIMEOUT | StatusCode::CONFLICT | StatusCode::TOO_EARLY => "api_error",
        s if s.is_client_error() => "invalid_request_error",
        _ => "api_error",
    }
}

/// Reads a refusal (HTTP 4xx) of an endpoint with the `OpenAI` API, in any shape such an endpoint
/// sends:
///
/// ```text
/// OpenAI, and most gateways:      {"error": {"message": "...", "type": "...", ...}}
/// A Spice runtime, passing one on: {"message": "...", "type": "...", "param": "...", "code": "..."}
/// A proxy, or a Spice runtime:    Unauthorized
/// ```
///
/// A body in none of them is the message itself, so that no refusal loses its status. A server
/// error is left for `async-openai`, which also takes the body as the message.
pub(crate) fn read_refusal(status: StatusCode, body: &[u8]) -> Option<ApiError> {
    if !status.is_client_error() {
        return None;
    }

    let mut error = serde_json::from_slice::<WrappedError>(body)
        .map(|wrapped| wrapped.error)
        .or_else(|_| serde_json::from_slice::<ApiError>(body))
        .unwrap_or_else(|_| {
            let text = String::from_utf8_lossy(body);
            let text = text.trim();
            ApiError {
                message: if text.is_empty() {
                    format!("HTTP {status}")
                } else {
                    text.to_string()
                },
                r#type: None,
                param: None,
                code: None,
            }
        });

    // The endpoint's `code` and `type` are more specific than its status (OpenAI answers an
    // exhausted quota with 429), so the status decides only when they name no kind of error.
    if ApiErrorKind::of(&error).is_none() {
        error.r#type = Some(error_type(status).to_string());
    }
    Some(error)
}

/// Reads an error that an endpoint sends as an event of an answer it has begun to stream:
///
/// ```text
/// OpenAI, and most gateways: data: {"error": {"message": "...", "type": "...", ...}}
/// A Spice runtime:           data: {"type": "error", "error": {"message": "..."}}
/// ```
///
/// `async-openai` reads every event as a chunk of the answer, so such an event becomes a
/// deserialization failure that quotes it. Any other error is returned as it is.
pub(crate) fn read_stream_error(error: OpenAIError) -> OpenAIError {
    let OpenAIError::JSONDeserialize(_, event) = &error else {
        return error;
    };
    match serde_json::from_str::<WrappedError>(event) {
        Ok(wrapped) => OpenAIError::ApiError(wrapped.error),
        Err(_) => error,
    }
}

/// Wraps [`BoundedService`] and turns an error response that `read` understands into
/// [`OpenAIError::ApiError`].
#[derive(Clone, Debug)]
struct ErrorBodyService {
    inner: BoundedService,
    read: ErrorReader,
}

impl tower::Service<HttpRequestFactory> for ErrorBodyService {
    type Response = Response;
    type Error = OpenAIError;
    type Future = Pin<Box<dyn Future<Output = Result<Response, OpenAIError>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: HttpRequestFactory) -> Self::Future {
        let read = self.read;
        let response = self.inner.call(request);
        Box::pin(async move {
            let response = response.await?;
            let status = response.status();
            if status.is_success() {
                return Ok(response);
            }

            // Reading the body consumes the response, so rebuild it for `async-openai` when
            // `read` leaves it.
            let mut rebuilt = http::Response::builder()
                .status(status)
                .version(response.version());
            if let Some(headers) = rebuilt.headers_mut() {
                headers.extend(response.headers().clone());
            }
            let body = response.bytes().await.map_err(OpenAIError::Reqwest)?;

            match read(status, &body) {
                Some(error) => Err(OpenAIError::ApiError(error)),
                None => rebuilt
                    .body(body)
                    .map(Response::from)
                    .map_err(|e| OpenAIError::InvalidArgument(e.to_string())),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_sets_error_type() {
        for (status, expected) in [
            (StatusCode::BAD_REQUEST, "invalid_request_error"),
            (StatusCode::UNAUTHORIZED, "authentication_error"),
            (StatusCode::PAYMENT_REQUIRED, "insufficient_quota"),
            (StatusCode::FORBIDDEN, "permission_error"),
            (StatusCode::NOT_FOUND, "not_found_error"),
            (StatusCode::REQUEST_TIMEOUT, "api_error"),
            (StatusCode::CONFLICT, "api_error"),
            (StatusCode::TOO_EARLY, "api_error"),
            (StatusCode::UNPROCESSABLE_ENTITY, "invalid_request_error"),
            (StatusCode::TOO_MANY_REQUESTS, "rate_limit_error"),
            (StatusCode::INTERNAL_SERVER_ERROR, "api_error"),
            (StatusCode::SERVICE_UNAVAILABLE, "api_error"),
        ] {
            assert_eq!(error_type(status), expected, "{status}");
        }
    }
}
