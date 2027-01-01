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

#![expect(
    clippy::expect_used,
    reason = "a failed set-up in a test should name itself and stop"
)]

//! What a caller of an `openai:` or `azure:` model gets when its endpoint refuses a request.
//!
//! The endpoint can be a gateway, a proxy or another server with the `OpenAI` API, which does not
//! always send the `OpenAI` error body. A local server stands in for it.

use std::sync::Arc;

use async_openai::config::Config;
use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
    CreateChatCompletionRequestArgs,
};
use async_openai::types::embeddings::EmbeddingInput;
use async_openai::types::responses::{CreateResponse, CreateResponseArgs};
use chat_api::{ApiErrorKind, Chat};
use llms::embeddings::Embed;
use llms::openai::{
    ChatBackend, Openai, embed::OpenaiEmbed, new_azure_client,
    new_azure_client_with_token_provider, new_openai_client, new_openai_client_with_token_provider,
};
use llms::responses::Responses;
use serde_json::json;
use token_provider::{StaticTokenProvider, TokenProvider};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

fn chat_request(stream: bool) -> CreateChatCompletionRequest {
    CreateChatCompletionRequestArgs::default()
        .model("m")
        .stream(stream)
        .messages([ChatCompletionRequestUserMessageArgs::default()
            .content("hi")
            .build()
            .expect("user message")
            .into()])
        .build()
        .expect("chat request")
}

fn response_request() -> CreateResponse {
    CreateResponseArgs::default()
        .model("m")
        .input("hi")
        .build()
        .expect("response request")
}

fn api_error(error: OpenAIError, request: &str) -> ApiError {
    match error {
        OpenAIError::ApiError(error) => error,
        other => panic!("{request}: expected an ApiError, got {other:?}"),
    }
}

/// The one error that a completion, a streamed completion and a response all get from `model`.
async fn refusal<C: Config + Clone + Send + Sync>(model: &Openai<C>) -> ApiError {
    let completion = api_error(
        model
            .chat_request(chat_request(false))
            .await
            .expect_err("the endpoint refused the completion"),
        "completion",
    );
    let Err(stream) = model.chat_stream(chat_request(true)).await else {
        panic!("the endpoint refused the request, but a stream was returned");
    };
    let response = model
        .responses_request(response_request())
        .await
        .expect_err("the endpoint refused the response");
    for (request, error) in [("stream", stream), ("response", response)] {
        assert_eq!(
            api_error(error, request).to_string(),
            completion.to_string(),
            "{request}"
        );
    }
    completion
}

/// The error every client of an `OpenAI` or Azure `OpenAI` model gets from an endpoint that
/// answers with `status` and `body`: with a key, and with a workload identity token.
async fn refusal_of_every_client(status: u16, body: &str) -> ApiError {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(status).set_body_string(body))
        .expect(12)
        .mount(&server)
        .await;
    let uri = server.uri();
    let token = || Arc::new(StaticTokenProvider::new("token".into())) as Arc<dyn TokenProvider>;
    let model = || "gpt-4o-mini".to_string();

    let error = refusal(
        &new_openai_client(model(), Some(&uri), Some("key"), None, None, None)
            .expect("OpenAI client"),
    )
    .await;
    let others = [
        refusal(
            &new_openai_client_with_token_provider(
                model(),
                &uri,
                token(),
                None,
                None,
                None,
                ChatBackend::ChatCompletions,
            )
            .expect("OpenAI client with a token"),
        )
        .await,
        refusal(
            &new_azure_client(
                model(),
                Some(&uri),
                Some("2024-10-21"),
                None,
                None,
                Some("key"),
            )
            .expect("Azure client"),
        )
        .await,
        refusal(
            &new_azure_client_with_token_provider(
                model(),
                &uri,
                Some("2024-10-21"),
                None,
                token(),
                ChatBackend::ChatCompletions,
            )
            .expect("Azure client with a token"),
        )
        .await,
    ];
    for other in others {
        assert_eq!(other.to_string(), error.to_string());
    }
    error
}

/// A refusal keeps its status and message in the `OpenAI` shape with an unfamiliar `type`, with
/// the error's fields at the top level, and in plain text.
#[tokio::test]
async fn a_refusal_keeps_its_status_and_message_in_every_shape() {
    for (status, kind) in [
        (401, ApiErrorKind::Authentication),
        (403, ApiErrorKind::PermissionDenied),
        (429, ApiErrorKind::RateLimited),
    ] {
        for body in [
            r#"{"error":{"message":"refused","type":"throttled","param":null,"code":null}}"#,
            r#"{"message":"refused","type":"throttled","param":null,"code":null}"#,
            "refused\n",
        ] {
            let error = refusal_of_every_client(status, body).await;
            assert_eq!(error.message, "refused", "{status} {body}");
            assert_eq!(ApiErrorKind::of(&error), Some(kind), "{status} {body}");
        }
    }
}

/// `OpenAI`'s own errors reach the client field for field. An exhausted quota is a 429 that must
/// not become a rate limit, and an unknown model keeps the `code` that names it.
#[tokio::test]
async fn an_openai_error_is_unchanged() {
    for (status, r#type, param, code) in [
        (429, "insufficient_quota", None, "insufficient_quota"),
        (
            404,
            "invalid_request_error",
            Some("model"),
            "model_not_found",
        ),
        (
            400,
            "invalid_request_error",
            Some("max_tokens"),
            "unsupported_parameter",
        ),
    ] {
        let body = json!({ "error": { "message": "refused", "type": r#type, "param": param, "code": code } });
        let error = refusal_of_every_client(status, &body.to_string()).await;
        assert_eq!(
            (
                error.message.as_str(),
                error.r#type.as_deref(),
                error.param.as_deref(),
                error.code.as_deref()
            ),
            ("refused", Some(r#type), param, Some(code)),
            "{status}"
        );
    }
}

fn embedding_model(server: &MockServer) -> impl Embed + use<> {
    let client = new_openai_client(
        "text-embedding-3-small".to_string(),
        Some(&server.uri()),
        Some("key"),
        None,
        None,
        None,
    )
    .expect("OpenAI client");
    OpenaiEmbed::new(client, None)
}

/// The embedding of one text by an endpoint that answers its first request with `status` and
/// `body`, and any later one with a vector. The endpoint must receive `requests` requests.
async fn embed_after(status: u16, body: &str, requests: u64) -> Result<Vec<Vec<f32>>, String> {
    let server = MockServer::start().await;
    let model = embedding_model(&server);
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(status).set_body_string(body))
        .up_to_n_times(1)
        .expect(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "object": "list",
            "model": "text-embedding-3-small",
            "data": [{ "object": "embedding", "index": 0, "embedding": [0.5, 0.25] }],
            "usage": { "prompt_tokens": 1, "total_tokens": 1 }
        })))
        .expect(requests - 1)
        .mount(&server)
        .await;
    model
        .embed(EmbeddingInput::String("hi".to_string()))
        .await
        .map(|vectors| vectors.to_vec())
        .map_err(|error| error.to_string())
}

/// An endpoint that refuses the texts themselves is asked once. The first body is how `OpenAI`
/// refuses a text over the model's context length, without a `code`.
#[tokio::test]
async fn an_embedding_does_not_retry_an_invalid_request() {
    for (status, body, message) in [
        (
            400,
            r#"{"error":{"message":"maximum context length is 8192 tokens","type":"invalid_request_error","param":null,"code":null}}"#,
            "maximum context length is 8192 tokens",
        ),
        (
            400,
            r#"{"error":{"message":"too long","type":"invalid_request_error","code":"context_length_exceeded"}}"#,
            "(code: context_length_exceeded)",
        ),
        (413, "<html>Request Entity Too Large</html>", "Too Large"),
        (422, "", "HTTP 422"),
        // How a Spice runtime refuses it.
        (
            400,
            "Failed to prepare input for embedding: too long",
            "embedding: too long",
        ),
    ] {
        let error = embed_after(status, body, 1)
            .await
            .expect_err("an invalid request");
        assert!(error.contains(message), "{status}: {error}");
    }
}

/// An endpoint that may accept the same texts later is asked again. That includes a key it does not
/// accept yet, which some servers answer with a 400, and a route it does not serve yet.
#[tokio::test]
async fn an_embedding_retries_a_refusal_that_can_clear() {
    for (status, body) in [
        (
            429,
            r#"{"message":"slow down","type":"requests","param":null,"code":"rate_limit_exceeded"}"#,
        ),
        (
            429,
            r#"{"error":{"message":"slow down","type":"invalid_request_error","code":null}}"#,
        ),
        (
            401,
            r#"{"error":{"message":"bad key","type":"invalid_request_error","code":null}}"#,
        ),
        (
            400,
            r#"{"error":{"code":400,"message":"Please pass a valid API key","status":"INVALID_ARGUMENT"}}"#,
        ),
        (400, r#"{"error":{"message":"bad key"}}"#),
        (401, "Unauthorized"),
        (403, "Forbidden"),
        (404, "<html>404 Not Found</html>"),
        (408, "timed out"),
        (
            500,
            r#"{"error":{"message":"oops","type":"server_error","code":null}}"#,
        ),
        (429, "Embedding rate limit exceeded. slow down."),
        (503, "loading"),
    ] {
        assert_eq!(
            embed_after(status, body, 2).await,
            Ok(vec![vec![0.5_f32, 0.25]]),
            "{status} {body}"
        );
    }
}

/// `/v1/embeddings` answers a client with HTTP 400 for `FailedToPrepareInput`, 429 for
/// `RateLimited` and 500 for the rest, so the kind of error is what the client can act on.
#[tokio::test]
async fn a_client_request_keeps_the_kind_of_its_refusal() {
    use llms::embeddings::Error;
    let wrapped = |r#type: &str, code: Option<&str>| {
        json!({ "error": { "message": "refused", "type": r#type, "param": null, "code": code } })
            .to_string()
    };
    for (status, body, kind) in [
        (400, wrapped("invalid_request_error", None), "input"),
        (400, "refused".to_string(), "input"),
        (413, "refused".to_string(), "input"),
        (
            429,
            wrapped("requests", Some("rate_limit_exceeded")),
            "rate limit",
        ),
        (429, "refused".to_string(), "rate limit"),
        (
            429,
            wrapped("insufficient_quota", Some("insufficient_quota")),
            "other",
        ),
        (401, "refused".to_string(), "other"),
        // The model's configuration, not the client's input.
        (
            404,
            wrapped("invalid_request_error", Some("model_not_found")),
            "other",
        ),
        (404, "refused".to_string(), "other"),
        (500, "refused".to_string(), "other"),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status).set_body_string(body.clone()))
            .expect(1)
            .mount(&server)
            .await;
        let request = serde_json::from_value(json!({ "model": "m", "input": "hi" }))
            .expect("an embedding request");
        let error = embedding_model(&server)
            .embed_request(request)
            .await
            .expect_err("a refusal");
        let actual = match &error {
            Error::FailedToPrepareInput { .. } => "input",
            Error::RateLimited { .. } => "rate limit",
            _ => "other",
        };
        assert_eq!(actual, kind, "{status} {body}: {error}");
        assert!(error.to_string().contains("refused"), "{status}: {error}");
    }
}
