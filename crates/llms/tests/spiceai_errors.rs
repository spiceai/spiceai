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

//! What a caller of a `spiceai:` model gets when its endpoint refuses a request.
//!
//! The bodies are served from a local server standing in for the endpoint. Each must come back
//! as an [`ApiError`] with the endpoint's message and a kind that keeps its HTTP status.

use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
    CreateChatCompletionRequestArgs,
};
use chat_api::{ApiErrorKind, Chat};
use futures::StreamExt;
use wiremock::matchers::{method, path};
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

/// The error a completion and a streamed completion both get from an endpoint that answers
/// with `status` and `body`.
async fn refusal(status: u16, body: &str) -> ApiError {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(status).set_body_string(body))
        .expect(2)
        .mount(&server)
        .await;
    let model =
        llms::spiceai::new_spiceai_chat_client("m".to_string(), Some(&server.uri()), Some("key"));

    let completion = model
        .chat_request(chat_request(false))
        .await
        .expect_err("the endpoint refused the request");
    let Err(stream) = model.chat_stream(chat_request(true)).await else {
        panic!("the endpoint refused the request, but a stream was returned");
    };
    match (completion, stream) {
        (OpenAIError::ApiError(completion), OpenAIError::ApiError(stream)) => {
            assert_eq!(completion.to_string(), stream.to_string());
            completion
        }
        other => panic!("expected two ApiErrors, got {other:?}"),
    }
}

/// A body that names no kind of error takes it from the HTTP status.
#[tokio::test]
async fn the_status_names_an_unnamed_kind() {
    for (status, kind) in [
        (400, ApiErrorKind::InvalidRequest),
        (401, ApiErrorKind::Authentication),
        (402, ApiErrorKind::InsufficientQuota),
        (403, ApiErrorKind::PermissionDenied),
        (404, ApiErrorKind::NotFound),
        (429, ApiErrorKind::RateLimited),
    ] {
        for body in [
            r#"{"error":{"message":"refused","type":"requests","param":null,"code":null}}"#,
            r#"{"message":"refused","type":null,"param":null,"code":"other"}"#,
            "refused\n",
        ] {
            let error = refusal(status, body).await;
            assert_eq!(error.message, "refused", "{status} {body}");
            assert_eq!(ApiErrorKind::of(&error), Some(kind), "{status} {body}");
        }
    }
}

/// The endpoint's own kind wins over the status: `OpenAI` answers an exhausted quota with 429,
/// and a client must not retry it as a rate limit.
#[tokio::test]
async fn a_named_kind_is_kept() {
    let fields = r#""message":"No quota left","type":"insufficient_quota","param":"model","code":"insufficient_quota""#;
    for body in [
        format!("{{{fields}}}"),
        format!("{{\"error\":{{{fields}}}}}"),
    ] {
        let error = refusal(429, &body).await;
        assert_eq!(error.message, "No quota left", "{body}");
        assert_eq!(
            error.r#type.as_deref(),
            Some("insufficient_quota"),
            "{body}"
        );
        assert_eq!(error.param.as_deref(), Some("model"), "{body}");
        assert_eq!(error.code.as_deref(), Some("insufficient_quota"), "{body}");
    }
}

/// JSON in none of the known shapes, and no body at all, still say what the endpoint said.
#[tokio::test]
async fn an_unknown_body_is_the_message() {
    let error = refusal(400, r#"{"detail":"bad field"}"#).await;
    assert_eq!(error.message, r#"{"detail":"bad field"}"#);
    assert_eq!(ApiErrorKind::of(&error), Some(ApiErrorKind::InvalidRequest));

    let error = refusal(429, "").await;
    assert_eq!(error.message, "HTTP 429 Too Many Requests");
    assert_eq!(ApiErrorKind::of(&error), Some(ApiErrorKind::RateLimited));
}

/// A refusal that clients retry is not reported as an invalid request, which they do not retry.
/// It names no kind, so the client gets a 500 with the endpoint's message.
#[tokio::test]
async fn a_retryable_refusal_is_not_an_invalid_request() {
    for status in [408, 409, 425] {
        let error = refusal(status, "try again").await;
        assert_eq!(error.message, "try again", "{status}");
        assert_eq!(ApiErrorKind::of(&error), None, "{status}");
    }
}

/// A server error carries its body as the message and no kind, so the client gets a 500.
#[tokio::test]
async fn a_server_error_is_unchanged() {
    let error = refusal(503, "overloaded").await;
    assert_eq!(error.message, "overloaded");
    assert_eq!(ApiErrorKind::of(&error), None);
}

/// What a streamed answer that begins with one chunk and goes on with `event` ends with.
async fn stream_error(event: &str) -> OpenAIError {
    let server = MockServer::start().await;
    let chunk = r#"{"id":"c","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"partial"},"finish_reason":null}]}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(format!("data: {chunk}\n\n{event}\n\n"), "text/event-stream"),
        )
        .expect(1)
        .mount(&server)
        .await;
    let model =
        llms::spiceai::new_spiceai_chat_client("m".to_string(), Some(&server.uri()), Some("key"));
    let mut stream = model
        .chat_stream(chat_request(true))
        .await
        .expect("the stream opens");
    let first = stream
        .next()
        .await
        .expect("the first chunk")
        .expect("the first chunk is read");
    assert_eq!(first.choices[0].delta.content.as_deref(), Some("partial"));
    stream
        .next()
        .await
        .expect("an item for the event")
        .expect_err("the event is an error")
}

/// An error sent as an event of the answer is the endpoint's error, not one of reading a chunk.
#[tokio::test]
async fn an_error_event_is_the_endpoints_error() {
    for (event, expected) in [
        (
            r#"data: {"error":{"message":"Overloaded","type":"server_error","param":null,"code":null}}"#,
            "server_error: Overloaded",
        ),
        // What a Spice runtime sends.
        (
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"Overloaded\"}}",
            "Overloaded",
        ),
    ] {
        let error = stream_error(event).await;
        assert!(
            matches!(&error, OpenAIError::ApiError(e) if e.message == "Overloaded"),
            "{event}: {error:?}"
        );
        assert_eq!(error.to_string(), expected, "{event}");
    }
}

/// An event that is neither a chunk nor an error still says that it could not be read.
#[tokio::test]
async fn an_unreadable_event_is_not_an_endpoint_error() {
    let error = stream_error(r#"data: {"unexpected":true}"#).await;
    assert!(
        matches!(&error, OpenAIError::JSONDeserialize(_, event) if event == r#"{"unexpected":true}"#),
        "{error:?}"
    );
}
