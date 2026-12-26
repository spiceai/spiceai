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
#![allow(clippy::missing_errors_doc)]

pub mod auth;
mod chat;
mod embed;
mod list_models;

pub use list_models::GoogleModelLister;

use std::sync::Arc;

use async_openai::{
    error::{ApiError, OpenAIError},
    types::chat::{CompletionTokensDetails, CompletionUsage, PromptTokensDetails},
};
use cache::{CacheProvider, result::embeddings::CachedEmbeddingResult};
use google_genai::types::UsageMetadata;

use reqwest::StatusCode;

use crate::error_body::error_type;
use crate::google::embed::EmbedGoogle;

#[derive(Debug)]
pub struct Google {
    client: google_genai::Client,
    model: String,
}

impl Google {
    /// Wraps an already-built Vertex AI [`google_genai::Client`] — see [`auth::build_client`] —
    /// for the given model.
    #[must_use]
    pub fn from_client(client: google_genai::Client, model: impl Into<String>) -> Self {
        Self {
            client,
            model: model.into(),
        }
    }

    /// Turns this chat client into an embeddings client for the same underlying connection.
    #[must_use]
    pub fn into_embeddings(
        self,
        dimensions: Option<u32>,
        embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
    ) -> EmbedGoogle {
        EmbedGoogle {
            g: self,
            dimensions,
            embeddings_cache,
        }
    }
}

#[must_use]
pub fn to_completion_usage(usage_metadata: &UsageMetadata) -> CompletionUsage {
    // Extract audio tokens
    let prompt_audio_tokens = usage_metadata
        .prompt_tokens_details
        .as_ref()
        .and_then(|details| {
            details
                .iter()
                .find(|d| d.modality.as_deref() == Some("AUDIO"))
                .and_then(|d| d.token_count)
        });
    let completion_audio_tokens =
        usage_metadata
            .candidates_tokens_details
            .as_ref()
            .and_then(|details| {
                details
                    .iter()
                    .find(|d| d.modality.as_deref() == Some("AUDIO"))
                    .and_then(|d| d.token_count)
            });

    let completion_tokens_details =
        if completion_audio_tokens.is_some() || usage_metadata.thoughts_token_count.is_some() {
            Some(CompletionTokensDetails {
                accepted_prediction_tokens: None,
                audio_tokens: completion_audio_tokens,
                reasoning_tokens: usage_metadata.thoughts_token_count,
                rejected_prediction_tokens: None,
            })
        } else {
            None
        };
    let prompt_tokens_details =
        if prompt_audio_tokens.is_some() || usage_metadata.cached_content_token_count.is_some() {
            Some(PromptTokensDetails {
                audio_tokens: prompt_audio_tokens,
                cached_tokens: usage_metadata.cached_content_token_count,
            })
        } else {
            None
        };

    // Google counts cached and audio tokens in `promptTokenCount` and `candidatesTokenCount`, and
    // the tokens of tool results and thoughts apart from both.
    CompletionUsage {
        prompt_tokens: usage_metadata.prompt_token_count.saturating_add(
            usage_metadata
                .tool_use_prompt_token_count
                .unwrap_or_default(),
        ),
        completion_tokens: usage_metadata
            .candidates_token_count
            .unwrap_or_default()
            .saturating_add(usage_metadata.thoughts_token_count.unwrap_or_default()),
        total_tokens: usage_metadata.total_token_count,
        prompt_tokens_details,
        completion_tokens_details,
    }
}

/// The error a caller gets for a request that Vertex AI refused or did not answer.
pub(super) fn openai_error(error: google_genai::Error) -> OpenAIError {
    match error {
        google_genai::Error::ApiError {
            message,
            status_code,
        } => OpenAIError::ApiError(ApiError {
            message,
            r#type: StatusCode::from_u16(status_code)
                .ok()
                .map(|status| error_type(status).to_string()),
            param: None,
            code: None,
        }),
        // The address holds the project's ID, which a client of this runtime may not know.
        google_genai::Error::HttpError { source } => OpenAIError::Reqwest(source.without_url()),
        google_genai::Error::JsonError { source } => {
            OpenAIError::JSONDeserialize(source, String::new())
        }
        other => openai_api_error(other.to_string()),
    }
}

pub(super) fn openai_api_error(msg: impl Into<String>) -> OpenAIError {
    OpenAIError::ApiError(ApiError {
        message: msg.into(),
        r#type: None,
        param: None,
        code: None,
    })
}
