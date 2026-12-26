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

#[cfg(feature = "openapi")]
use async_openai::types::embeddings::CreateEmbeddingResponse;
use async_openai::types::embeddings::{CreateEmbeddingRequest, EmbeddingInput};
use axum::{
    Extension, Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use runtime::model::EmbeddingModelStore;
use runtime_status::RuntimeStatus;
use tokio::sync::RwLock;

/// Create Embeddings
///
/// Creates an embedding vector representing the input text.
///
/// Get a vector representation of a given input that can be easily consumed by machine learning models and algorithms.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/embeddings",
    operation_id = "post_embeddings",
    tag = "AI",
    request_body(
        description = "Embedding creation request parameters",
        content((
            CreateEmbeddingRequest = "application/json",
            example = json!({
                "input": "The food was delicious and the waiter...",
                "model": "text-embedding-ada-002",
                "encoding_format": "float"
            })
        ))
    ),
    responses(
        (status = 200, description = "Embedding created successfully", content((
            CreateEmbeddingResponse = "application/json",
            example = json!({
                "object": "list",
                "data": [
                    {
                        "object": "embedding",
                        "embedding": [
                            0.002_306_425_5,
                            -0.009_327_292,
                            -0.002_884_222_2
                        ],
                        "index": 0
                    }
                ],
                "model": "text-embedding-ada-002",
                "usage": {
                    "prompt_tokens": 8,
                    "total_tokens": 8
                }
            })
        ))),
        (status = 400, description = "The request has more than 2048 inputs, or input that the model, or every target of a route, cannot take", content((
            String = "text/plain",
            example = json!("`input` has 2049 items, and a request may embed at most 2048. Split the input across requests.")
        ))),
        (status = 429, description = "The model's provider, or every target of a route, refused the request with a rate limit", content((
            String = "text/plain",
            example = json!("Embedding rate limit exceeded. All models in model router 'embed' failed: 'local' Embedding rate limit exceeded. Rate limit reached.")
        ))),
        (status = 404, description = "Model not found", content((
            String = "application/json",
            example = json!({
                "error": "model not found"
            })
        ))),
        (status = 500, description = "Internal server error", content((
            String = "application/json",
            example = json!({
                "error": "Unexpected internal server error occurred"
            })
        )))
    )
))]
pub(crate) async fn post(
    Extension(embeddings): Extension<Arc<RwLock<EmbeddingModelStore>>>,
    Extension(status): Extension<Arc<RuntimeStatus>>,
    Json(req): Json<CreateEmbeddingRequest>,
) -> Response {
    if let Err(message) = check_input_count(&req.input) {
        return (StatusCode::BAD_REQUEST, message).into_response();
    }
    let model_id = req.model.clone();
    let Some(model) = embeddings.read().await.get(&model_id).cloned() else {
        let message = status
            .unavailable_embedding_reason(&model_id)
            .unwrap_or_else(|| "model not found".to_string());
        return (StatusCode::NOT_FOUND, message).into_response();
    };

    match model.embed_request(req).await {
        Ok(response) => Json(response).into_response(),
        Err(e @ llms::embeddings::Error::RateLimited { .. }) => {
            (StatusCode::TOO_MANY_REQUESTS, e.to_string()).into_response()
        }
        Err(e @ llms::embeddings::Error::FailedToPrepareInput { .. }) => {
            (StatusCode::BAD_REQUEST, e.to_string()).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// The most inputs one request may embed, the same limit as the `OpenAI` embeddings API. The
/// embedding of every input is held in memory until the response is written.
const MAX_EMBEDDING_INPUTS: usize = 2048;

/// Refuse a request with more than [`MAX_EMBEDDING_INPUTS`] inputs.
fn check_input_count(input: &EmbeddingInput) -> Result<(), String> {
    let count = match input {
        EmbeddingInput::String(_) | EmbeddingInput::IntegerArray(_) => 1,
        EmbeddingInput::StringArray(items) => items.len(),
        EmbeddingInput::ArrayOfIntegerArray(items) => items.len(),
    };
    if count > MAX_EMBEDDING_INPUTS {
        return Err(format!(
            "`input` has {count} items, and a request may embed at most {MAX_EMBEDDING_INPUTS}. Split the input across requests."
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_openai::types::embeddings::CreateEmbeddingRequest;
    use axum::{Extension, Json, http::StatusCode};
    use runtime_status::RuntimeStatus;
    use serde_json::json;
    use tokio::sync::RwLock;

    use super::{EmbeddingInput, MAX_EMBEDDING_INPUTS, check_input_count, post};
    use runtime::model::EmbeddingModelStore;

    /// The limit is checked before the model is looked up, so no model runs.
    #[tokio::test]
    async fn the_endpoint_refuses_a_request_over_the_input_limit() {
        let store = Extension(Arc::new(RwLock::new(EmbeddingModelStore::new())));
        let status = Extension(RuntimeStatus::new());
        let request = |inputs: usize| {
            Json(
                serde_json::from_value::<CreateEmbeddingRequest>(
                    json!({"model": "absent", "input": vec!["a"; inputs]}),
                )
                .expect("embedding request"),
            )
        };

        let over = post(
            store.clone(),
            status.clone(),
            request(MAX_EMBEDDING_INPUTS + 1),
        )
        .await;
        assert_eq!(over.status(), StatusCode::BAD_REQUEST);

        let at_limit = post(store, status, request(MAX_EMBEDDING_INPUTS)).await;
        assert_eq!(
            at_limit.status(),
            StatusCode::NOT_FOUND,
            "a request at the limit passes the check and reaches the model lookup"
        );
    }

    #[test]
    fn a_request_may_embed_up_to_the_input_limit() {
        let at_limit = vec!["a".to_string(); MAX_EMBEDDING_INPUTS];
        assert_eq!(
            check_input_count(&EmbeddingInput::StringArray(at_limit)),
            Ok(())
        );
        assert_eq!(
            check_input_count(&EmbeddingInput::String("a".to_string())),
            Ok(())
        );
        assert_eq!(
            check_input_count(&EmbeddingInput::IntegerArray(vec![1; 10_000])),
            Ok(())
        );
    }

    #[test]
    fn a_request_over_the_input_limit_is_refused() {
        let over = vec!["a".to_string(); MAX_EMBEDDING_INPUTS + 1];
        let err = check_input_count(&EmbeddingInput::StringArray(over))
            .expect_err("one input over the limit");
        assert!(err.contains("2049 items"), "{err}");

        let over = vec![vec![1]; MAX_EMBEDDING_INPUTS + 1];
        assert!(check_input_count(&EmbeddingInput::ArrayOfIntegerArray(over)).is_err());
    }

    /// An embedding model that fails every request with the error `fails` makes.
    #[derive(Debug)]
    struct Failing {
        fails: fn() -> llms::embeddings::Error,
    }

    #[async_trait::async_trait]
    impl llms::embeddings::Embed for Failing {
        async fn embed(
            &self,
            _input: EmbeddingInput,
        ) -> llms::embeddings::Result<Arc<Vec<Vec<f32>>>> {
            Err((self.fails)())
        }

        fn size(&self) -> i32 {
            4
        }
    }

    /// Input that the model cannot take is the client's to fix, a rate limit is the client's to
    /// retry later, and any other failure is the server's.
    #[tokio::test]
    async fn each_failure_of_the_model_has_its_status() {
        use llms::embeddings::Error;
        let cases: [(fn() -> Error, StatusCode); 3] = [
            (
                || Error::FailedToPrepareInput {
                    source: "integer arrays are not supported".into(),
                },
                StatusCode::BAD_REQUEST,
            ),
            (
                || Error::RateLimited {
                    source: "Rate limit reached".into(),
                },
                StatusCode::TOO_MANY_REQUESTS,
            ),
            (
                || Error::FailedToCreateEmbedding {
                    source: "the server is down".into(),
                },
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (fails, status) in cases {
            let mut store = EmbeddingModelStore::new();
            store.insert(
                "embed".to_string(),
                Arc::new(Failing { fails }) as Arc<dyn llms::embeddings::Embed>,
            );
            let response = post(
                Extension(Arc::new(RwLock::new(store))),
                Extension(RuntimeStatus::new()),
                Json(
                    serde_json::from_value::<CreateEmbeddingRequest>(
                        json!({"model": "embed", "input": "hello"}),
                    )
                    .expect("embedding request"),
                ),
            )
            .await;
            assert_eq!(response.status(), status, "{:?}", fails());
        }
    }
}
