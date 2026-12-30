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

//! Reads xAI error bodies, which do not have the `OpenAI` error shape.
//!
//! ```text
//! OpenAI: {"error": {"message": "...", "type": "...", "param": "...", "code": "..."}}
//! xAI:    {"code": "invalid-argument", "error": "Temperature must be less than 2 ..."}
//! ```
//!
//! [`crate::error_body`] calls [`read_error`] while the HTTP status is still known.

use async_openai::error::ApiError;
use reqwest::StatusCode;
use serde::Deserialize;

use crate::error_body::{error_type, read_refusal};

/// The error body that xAI returns for a refused request.
#[derive(Debug, Deserialize)]
struct XaiErrorBody {
    /// A gRPC status name, for example `invalid-argument` or `permission-denied`.
    code: String,
    error: String,
}

impl XaiErrorBody {
    fn into_api_error(self, status: StatusCode) -> ApiError {
        ApiError {
            message: self.error,
            r#type: Some(error_type(status).to_string()),
            param: None,
            // `OpenAI` codes are snake case. No gRPC status name is also an `OpenAI` code that
            // `ApiErrorKind` reads, so the HTTP status (through `type`) sets the error kind.
            code: Some(self.code.replace('-', "_")),
        }
    }
}

/// Reads an xAI error body, or a refusal in any other shape, such as a proxy's plain text, which
/// keeps its status too.
pub(super) fn read_error(status: StatusCode, body: &[u8]) -> Option<ApiError> {
    serde_json::from_slice::<XaiErrorBody>(body)
        .ok()
        .map(|xai| xai.into_api_error(status))
        .or_else(|| read_refusal(status, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api_error(status: StatusCode, body: &str) -> ApiError {
        serde_json::from_str::<XaiErrorBody>(body)
            .expect("xAI error body")
            .into_api_error(status)
    }

    #[test]
    fn xai_body_keeps_message_and_code() {
        let error = api_error(
            StatusCode::BAD_REQUEST,
            r#"{"code":"invalid-argument","error":"Temperature must be less than 2 but temperature = 9"}"#,
        );
        assert_eq!(
            error.message,
            "Temperature must be less than 2 but temperature = 9"
        );
        assert_eq!(error.r#type.as_deref(), Some("invalid_request_error"));
        assert_eq!(error.code.as_deref(), Some("invalid_argument"));
        assert_eq!(error.param, None);
    }

    #[test]
    fn openai_body_is_not_an_xai_body() {
        let openai =
            r#"{"error":{"message":"m","type":"invalid_request_error","param":null,"code":null}}"#;
        serde_json::from_str::<XaiErrorBody>(openai)
            .expect_err("an OpenAI error body must not parse as an xAI body");
    }
}
