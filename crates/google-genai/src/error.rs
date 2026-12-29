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

use reqwest::Response;
use serde::Deserialize;
use snafu::Snafu;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("HTTP request failed: {source}"))]
    HttpError { source: reqwest::Error },

    #[snafu(display("JSON serialization/deserialization failed: {source}"))]
    JsonError { source: serde_json::Error },

    #[snafu(display("{message}"))]
    ApiError { message: String, status_code: u16 },

    #[snafu(display("Model not found: {model}"))]
    ModelNotFound { model: String },

    #[snafu(display("Invalid request: {message}"))]
    InvalidRequest { message: String },

    #[snafu(display("Rate limit exceeded"))]
    RateLimitExceeded,

    #[snafu(display("Streaming error: {message}"))]
    StreamError { message: String },
}

pub type Result<T> = std::result::Result<T, Error>;

/// The body of a refusal, which a stream can also carry as an event:
/// `{"error": {"code": 429, "message": "...", "status": "RESOURCE_EXHAUSTED"}}`.
#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Deserialize)]
struct ErrorDetail {
    #[serde(default)]
    code: Option<u16>,
    message: String,
}

pub(super) async fn handle_unsuccessful_response(response: Response) -> Error {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    refusal(status.as_u16(), &body).unwrap_or_else(|| Error::ApiError {
        message: match body.trim() {
            "" => format!("HTTP {status}"),
            text => format!("HTTP {status}: {text}"),
        },
        status_code: status.as_u16(),
    })
}

/// The error in `body`, or `None` when it holds none in Google's shape. `status` is used when the
/// error does not name its own.
pub(super) fn refusal(status: u16, body: &str) -> Option<Error> {
    let ErrorBody { error } = serde_json::from_str(body)
        .or_else(|_| serde_json::from_str::<[ErrorBody; 1]>(body).map(|[error]| error))
        .ok()?;
    Some(Error::ApiError {
        message: error.message,
        status_code: error.code.unwrap_or(status),
    })
}
