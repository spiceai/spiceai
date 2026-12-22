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

//! Reads the error a Spice endpoint refuses a chat completion with.
//!
//! A Spice runtime answers a refusal in more than one shape:
//!
//! ```text
//! A provider's refusal, passed on: {"message": "...", "type": "...", "param": "...", "code": "..."}
//! Its own refusal:                 Unauthorized
//! The Spice.ai Cloud Platform, or a gateway before it, may use the `OpenAI` shape:
//!                                  {"error": {"message": "...", "type": "...", ...}}
//! ```
//!
//! [`crate::error_body`] calls [`read_error`] while the HTTP status is still known.

use async_openai::error::{ApiError, WrappedError};
use chat_api::ApiErrorKind;
use reqwest::StatusCode;

use crate::error_body::error_type;

/// Reads a refusal (HTTP 4xx) in any of the shapes above. A body in none of them is the message
/// itself, so that no refusal loses its status. A server error is left for `async-openai`, which
/// also takes the body as the message.
pub(super) fn read_error(status: StatusCode, body: &[u8]) -> Option<ApiError> {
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
