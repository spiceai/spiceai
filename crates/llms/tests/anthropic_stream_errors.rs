/*
Copyright 2024-2026 The Spice.ai OSS Authors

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

//! What a caller of `chat_stream` is told when Anthropic refuses the request, and that a stream
//! Anthropic completed is not reported as a failure.
//!
//! These drive the whole path a real failure takes — HTTP status, error body, the SSE client's
//! own error mapping, and the adapter's classification — against a local server standing in for
//! Anthropic, so no credentials are involved and the classification is exercised on the error
//! shape the client actually builds rather than one written by hand.

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::TcpListener;

use async_openai::error::{ApiError, OpenAIError};
use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, ChatCompletionResponseStream,
    CreateChatCompletionRequest, CreateChatCompletionRequestArgs,
    CreateChatCompletionStreamResponse, FinishReason,
};
use chat_api::Chat;
use futures::StreamExt;
use llms::anthropic::Anthropic;
use llms::config::GenericAuthMechanism;

/// Serves one request with `status` and `body`, then closes. Returns the base URL to configure the
/// adapter with.
fn serve_one_error(status: &'static str, body: &'static str) -> String {
    serve_one(status, "application/json", body)
}

fn serve_one(status: &'static str, content_type: &'static str, body: impl Into<String>) -> String {
    let body = body.into();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a local port");
    let port = listener
        .local_addr()
        .expect("read the bound address")
        .port();

    std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };

        // Read just enough to know the request headers ended; the body is not inspected.
        let mut seen = Vec::new();
        let mut byte = [0u8; 1];
        while stream.read(&mut byte).unwrap_or(0) == 1 {
            seen.push(byte[0]);
            if seen.ends_with(b"\r\n\r\n") {
                break;
            }
        }

        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.flush();
    });

    format!("http://127.0.0.1:{port}")
}

fn adapter_against(base: &str) -> Anthropic {
    Anthropic::new(
        GenericAuthMechanism::from_api_key("not-a-real-key"),
        Some("claude-sonnet-4-6"),
        Some(base),
        None,
    )
    .expect("the adapter is configured")
}

/// One user turn, with `temperature` set when `temperature` is given. One control per request:
/// Claude 4 and later reject `temperature` and `top_p` set together.
fn request_with(temperature: Option<f32>) -> CreateChatCompletionRequest {
    let mut request = CreateChatCompletionRequestArgs::default()
        .model("claude-sonnet-4-6")
        .messages(vec![
            ChatCompletionRequestUserMessageArgs::default()
                .content("hello")
                .build()
                .expect("build the user message")
                .into(),
        ])
        .build()
        .expect("build the request");
    request.temperature = temperature;
    request
}

/// Opens one streaming chat against `base`.
async fn chat_stream_against(base: &str) -> ChatCompletionResponseStream {
    adapter_against(base)
        .chat_stream(request_with(None))
        .await
        .expect("a refusal is delivered as a stream item, not as a failure to open the stream")
}

/// Runs one streaming chat against a server that answers `status`/`body`, and returns the error the
/// caller is given.
async fn stream_error(status: &'static str, body: &'static str) -> OpenAIError {
    let base = serve_one_error(status, body);
    let mut stream = chat_stream_against(&base).await;

    match stream.next().await {
        Some(Err(e)) => e,
        Some(Ok(item)) => panic!("expected an error, got a completion chunk: {item:?}"),
        None => panic!("the stream ended without delivering the error"),
    }
}

fn api_error(error: &OpenAIError) -> &ApiError {
    match error {
        OpenAIError::ApiError(api) => api,
        other => panic!("expected an ApiError, got {other:?}"),
    }
}

fn api_error_message(error: &OpenAIError) -> &str {
    &api_error(error).message
}

fn api_error_type(error: &OpenAIError) -> Option<&str> {
    api_error(error).r#type.as_deref()
}

/// Anthropic echoes request detail back in an `invalid_request_error`, so its message carries
/// whatever the caller sent. A tool name containing `429` must not turn a malformed request into a
/// rate-limit report — and the caller has to be told what was actually wrong with the request.
#[tokio::test]
async fn an_invalid_request_naming_429_is_not_reported_as_a_rate_limit() {
    let error = stream_error(
        "400 Bad Request",
        r#"{"type":"error","error":{"type":"invalid_request_error","message":"tools.0.name: `lookup_429` does not match ^[a-zA-Z0-9_-]{1,64}$"}}"#,
    )
    .await;

    let message = api_error_message(&error);
    assert!(
        !message.contains("rate limit"),
        "a malformed request is not a rate limit: {message}"
    );
    assert!(
        message.contains("lookup_429"),
        "the cause must survive so the caller can see which request was refused: {message}"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicStreamError"));
}

/// The same shape on the authentication arm: `403` in the echoed request detail must not send the
/// caller to rotate a key that is working.
#[tokio::test]
async fn an_invalid_request_naming_403_is_not_reported_as_an_auth_failure() {
    let error = stream_error(
        "400 Bad Request",
        r#"{"type":"error","error":{"type":"invalid_request_error","message":"messages.0.content.0.text: expected a string, got 403"}}"#,
    )
    .await;

    let message = api_error_message(&error);
    assert!(
        !message.contains("rejected the API key") && !message.contains("not permitted"),
        "a malformed request is not a credential problem: {message}"
    );
    assert!(
        message.contains("expected a string"),
        "the cause must survive: {message}"
    );
}

/// The other direction: a real rate limit whose message says neither `429` nor `too many requests`
/// still has to be reported as one, with its cause attached.
#[tokio::test]
async fn a_rate_limit_error_is_reported_as_a_rate_limit_whatever_its_message_says() {
    let error = stream_error(
        "429 Too Many Requests",
        r#"{"type":"error","error":{"type":"rate_limit_error","message":"Number of input tokens has exceeded your per-minute limit"}}"#,
    )
    .await;

    let message = api_error_message(&error);
    assert!(
        message.contains("rate limit exceeded"),
        "a rate_limit_error must be reported as one: {message}"
    );
    assert!(
        message.contains("per-minute limit"),
        "the cause must survive: {message}"
    );
    assert!(
        message.contains("https://console.anthropic.com/settings/limits"),
        "the remediation link must survive: {message}"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicRateLimitError"));
}

/// A real credential failure, likewise: reported as one, with Anthropic's own words kept as the
/// cause.
#[tokio::test]
async fn an_authentication_error_is_reported_as_one_and_keeps_its_cause() {
    let error = stream_error(
        "401 Unauthorized",
        r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#,
    )
    .await;

    let message = api_error_message(&error);
    assert!(
        message.contains("rejected the API key"),
        "an authentication_error must be reported as a rejected key: {message}"
    );
    assert!(
        message.contains("invalid x-api-key"),
        "the cause must survive: {message}"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicAuthenticationError"));
}

/// Anthropic's 403 is `permission_error` — a key that is valid and lacks access. Reporting it as a
/// rejected key sends the caller to rotate a key that is working, so the two stay apart.
#[tokio::test]
async fn a_permission_error_is_not_reported_as_a_rejected_key() {
    let error = stream_error(
        "403 Forbidden",
        r#"{"type":"error","error":{"type":"permission_error","message":"Your API key does not have permission to use the specified resource"}}"#,
    )
    .await;

    let message = api_error_message(&error);
    assert!(
        message.contains("not permitted"),
        "a permission_error must be reported as one: {message}"
    );
    assert!(
        !message.contains("rejected the API key"),
        "a key that is valid but lacks access is not a key to rotate: {message}"
    );
    assert!(
        message.contains("does not have permission"),
        "the cause must survive: {message}"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicPermissionError"));
}

/// A proxy in front of Anthropic may answer without a `type`. That is the one case the message
/// tests still serve, so it has to keep working.
#[tokio::test]
async fn an_untyped_error_is_still_classified_from_its_message() {
    let error = stream_error(
        "429 Too Many Requests",
        r#"{"type":"error","error":{"message":"429 Too Many Requests from the gateway"}}"#,
    )
    .await;

    let message = api_error_message(&error);
    assert!(
        message.contains("rate limit exceeded"),
        "an untyped error is all the message tests have to go on: {message}"
    );
}

/// A model the endpoint does not serve keeps the explanation `explain_model_not_found` built for
/// it, rather than being re-typed by the classifier.
#[tokio::test]
async fn a_model_not_found_keeps_its_explanation() {
    let error = stream_error(
        "404 Not Found",
        r#"{"type":"error","error":{"type":"not_found_error","message":"model: claude-sonnet-4-6"}}"#,
    )
    .await;

    let message = api_error_message(&error);
    assert!(
        message.contains("claude-sonnet-4-6"),
        "the model must be named: {message}"
    );
    assert_eq!(api_error_type(&error), Some("not_found_error"));
}

/// Anthropic's pre-stream overload answer is a 529. It is explained as the `overloaded_error` it
/// sends mid-stream is.
#[tokio::test]
async fn an_overload_before_the_stream_is_reported_as_one_mid_stream_is() {
    let error = stream_error(
        "529 ",
        r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
    )
    .await;

    assert_eq!(
        api_error_message(&error),
        "Anthropic is overloaded and shed the request (Overloaded). Retry with backoff — the model is temporarily unavailable rather than misconfigured."
    );
    assert_eq!(api_error_type(&error), Some("AnthropicOverloadedError"));
}

/// A server error without Anthropic's envelope, such as a gateway's, is the message itself.
#[tokio::test]
async fn a_server_error_without_an_envelope_keeps_its_body_as_the_cause() {
    let error = stream_error("502 Bad Gateway", "upstream is down").await;

    assert_eq!(
        api_error_message(&error),
        "Anthropic streaming error: upstream is down"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicStreamError"));
}

/// The same 529 to a request that is not streamed: Anthropic's message and type, not its JSON.
#[tokio::test]
async fn an_overload_of_a_request_is_reported_with_anthropics_message() {
    let base = serve_one_error(
        "529 ",
        r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
    );
    let error = adapter_against(&base)
        .chat_request(request_with(None))
        .await
        .expect_err("a 529 is an error");

    assert_eq!(api_error_message(&error), "Overloaded");
    assert_eq!(api_error_type(&error), Some("overloaded_error"));
}

/// Anthropic sheds load partway through a generation by sending an `error` event over an HTTP 200
/// stream, which is the only shape a mid-stream failure has. The caller must be told what
/// Anthropic reported — not that the adapter could not parse a packet.
#[tokio::test]
async fn a_mid_stream_error_event_is_reported_as_the_failure_anthropic_sent() {
    let base = serve_one(
        "200 OK",
        "text/event-stream",
        concat!(
            "event: message_start\n",
            r#"data: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-6","stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":1},"content":[],"stop_reason":null}}"#,
            "\n\nevent: error\n",
            r#"data: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
            "\n\n",
        ),
    );

    let mut stream = chat_stream_against(&base).await;

    let first = stream.next().await.expect("the message_start chunk");
    assert!(first.is_ok(), "the stream starts normally: {first:?}");

    let error = stream
        .next()
        .await
        .expect("the error event reaches the caller")
        .expect_err("an error event is an error");

    let message = api_error_message(&error);
    assert!(
        message.contains("Overloaded"),
        "the caller must be told what Anthropic reported: {message}"
    );
    assert!(
        !message.contains("unknown variant"),
        "a failure Anthropic reported is not a parse failure: {message}"
    );
    assert!(
        message.contains("Retry with backoff"),
        "an overload is the retryable failure, and the caller has to be told so: {message}"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicOverloadedError"));
}

/// A mid-stream rate limit is classified from its type like any other, so the caller gets the
/// remediation rather than a bare packet.
#[tokio::test]
async fn a_mid_stream_rate_limit_is_classified_and_keeps_its_cause() {
    let base = serve_one(
        "200 OK",
        "text/event-stream",
        concat!(
            "event: error\n",
            r#"data: {"type":"error","error":{"type":"rate_limit_error","message":"Number of output tokens has exceeded your per-minute limit"}}"#,
            "\n\n",
        ),
    );

    let error = chat_stream_against(&base)
        .await
        .next()
        .await
        .expect("the error event reaches the caller")
        .expect_err("an error event is an error");

    let message = api_error_message(&error);
    assert!(
        message.contains("rate limit exceeded"),
        "a mid-stream rate_limit_error must be reported as one: {message}"
    );
    assert!(
        message.contains("per-minute limit"),
        "the cause must survive: {message}"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicRateLimitError"));
}

/// One server-sent event per packet, named by the packet's own `type` as Anthropic names them.
fn sse(packets: &[&str]) -> String {
    let mut body = String::new();
    for data in packets {
        let packet: serde_json::Value = serde_json::from_str(data).expect("each packet is JSON");
        let event = packet["type"].as_str().expect("each packet names its type");
        write!(body, "event: {event}\ndata: {data}\n\n").expect("writing to a String cannot fail");
    }
    body
}

/// Every chunk of a stream that must complete; an error item fails the test with its cause.
async fn completed_stream(packets: &[&str]) -> Vec<CreateChatCompletionStreamResponse> {
    let base = serve_one("200 OK", "text/event-stream", sse(packets));
    let mut stream = chat_stream_against(&base).await;

    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await {
        chunks.push(item.unwrap_or_else(|e| panic!("the stream must not fail: {e}")));
    }
    chunks
}

fn streamed_content(chunks: &[CreateChatCompletionStreamResponse]) -> String {
    chunks
        .iter()
        .flat_map(|chunk| &chunk.choices)
        .filter_map(|choice| choice.delta.content.as_deref())
        .collect()
}

fn streamed_reasoning(chunks: &[CreateChatCompletionStreamResponse]) -> String {
    chunks
        .iter()
        .flat_map(|chunk| &chunk.choices)
        .filter_map(|choice| choice.delta.reasoning_content.as_deref())
        .collect()
}

fn finish_reasons(chunks: &[CreateChatCompletionStreamResponse]) -> Vec<FinishReason> {
    chunks
        .iter()
        .flat_map(|chunk| &chunk.choices)
        .filter_map(|choice| choice.finish_reason)
        .collect()
}

const MESSAGE_START: &str = r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-5","stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":1},"content":[],"stop_reason":null}}"#;

/// A thinking block as a model that thinks by default streams it, although the request never set
/// `thinking`: an empty `thinking_delta` (the default display omits the text), one carrying text (a
/// display that summarizes), and the closing `signature_delta`.
const THINKING_BLOCK: [&str; 5] = [
    r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}"#,
    r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":""}}"#,
    r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"The user wants a greeting."}}"#,
    r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"c2lnbmF0dXJl"}}"#,
    r#"{"type":"content_block_stop","index":0}"#,
];

/// Regression test for #14909. The thinking block opens the message, so a stream that cannot get
/// past it delivers no answer; the answer must arrive whole, without the thinking text in it. The
/// thinking text arrives apart from it, as `reasoning_content`.
#[tokio::test]
async fn an_answer_after_a_thinking_block_streams_whole() {
    let mut packets = vec![MESSAGE_START];
    packets.extend(THINKING_BLOCK);
    packets.extend([
        r#"{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}"#,
        r#"{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hello"}}"#,
        r#"{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":", world"}}"#,
        r#"{"type":"content_block_stop","index":1}"#,
        r#"{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":9}}"#,
        r#"{"type":"message_stop"}"#,
    ]);

    let chunks = completed_stream(&packets).await;

    assert_eq!(streamed_content(&chunks), "Hello, world");
    assert_eq!(streamed_reasoning(&chunks), "The user wants a greeting.");
    assert_eq!(finish_reasons(&chunks), vec![FinishReason::Stop]);
}

/// The same block ahead of a tool call: the call must reach the caller intact.
#[tokio::test]
async fn a_tool_call_after_a_thinking_block_streams_whole() {
    let mut packets = vec![MESSAGE_START];
    packets.extend(THINKING_BLOCK);
    packets.extend([
        r#"{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_1","name":"get_weather","input":{}}}"#,
        r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}"#,
        r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":" \"Paris\"}"}}"#,
        r#"{"type":"content_block_stop","index":1}"#,
        r#"{"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":9}}"#,
        r#"{"type":"message_stop"}"#,
    ]);

    let chunks = completed_stream(&packets).await;

    let calls: Vec<_> = chunks
        .iter()
        .flat_map(|chunk| &chunk.choices)
        .filter_map(|choice| choice.delta.tool_calls.as_ref())
        .flatten()
        .collect();
    assert!(
        calls
            .iter()
            .all(|call| call.id.as_deref() == Some("toolu_1")),
        "every chunk of the call must carry its id: {calls:?}"
    );
    let names: Vec<_> = calls
        .iter()
        .filter_map(|call| call.function.as_ref()?.name.as_deref())
        .collect();
    assert_eq!(names, vec!["get_weather"]);
    let arguments: String = calls
        .iter()
        .filter_map(|call| call.function.as_ref()?.arguments.as_deref())
        .collect();
    assert_eq!(arguments, r#"{"city": "Paris"}"#);
    assert_eq!(streamed_content(&chunks), "");
    assert_eq!(finish_reasons(&chunks), vec![FinishReason::ToolCalls]);
}

/// Anthropic's answer to a sampling control the model does not accept, exactly as its newest
/// generation returns it (measured in <https://github.com/spiceai/spiceai/issues/13564>).
const TEMPERATURE_REJECTED: &str = r#"{"type":"error","error":{"type":"invalid_request_error","message":"`temperature` is deprecated for this model."}}"#;

fn assert_names_the_rejected_control(message: &str) {
    assert!(
        message.contains("'claude-sonnet-4-6'"),
        "the model that refused the control must be named: {message}"
    );
    assert!(
        message.contains("Remove `temperature` from the request and from the model's `params` (as `temperature`, `anthropic_temperature` or `openai_temperature`)"),
        "the control and where to remove it must be named: {message}"
    );
    assert!(
        message.contains("`temperature` is deprecated for this model."),
        "Anthropic's own wording is the diagnostic and must survive as the cause: {message}"
    );
    assert!(
        !message.contains("Anthropic streaming error"),
        "an explained refusal must not be buried behind the generic stream prefix: {message}"
    );
}

/// A streaming request carrying `temperature` to a model that rejects it: the refusal arrives as a
/// stream item and is explained inside `transform_stream`'s own error formatting, ahead of the arm
/// that re-types every other `invalid_request_error` behind the generic stream prefix.
#[tokio::test]
async fn a_rejected_sampling_control_is_explained_on_the_streaming_path() {
    let base = serve_one_error("400 Bad Request", TEMPERATURE_REJECTED);

    let error = adapter_against(&base)
        .chat_stream(request_with(Some(0.2)))
        .await
        .expect("a refusal is delivered as a stream item, not as a failure to open the stream")
        .next()
        .await
        .expect("the refusal reaches the caller")
        .expect_err("a refusal is an error");

    assert_names_the_rejected_control(api_error_message(&error));
    assert_eq!(api_error_type(&error), Some("invalid_request_error"));
    assert_eq!(
        api_error(&error).code.as_deref(),
        Some("invalid_request_error"),
        "the caller's request was refused, so the HTTP layer must report a client error"
    );
}

/// The same refusal on the non-streaming path.
#[tokio::test]
async fn a_rejected_sampling_control_is_explained_on_the_request_path() {
    let base = serve_one_error("400 Bad Request", TEMPERATURE_REJECTED);

    let error = adapter_against(&base)
        .chat_request(request_with(Some(0.2)))
        .await
        .expect_err("a refusal is an error");

    assert_names_the_rejected_control(api_error_message(&error));
    assert_eq!(api_error_type(&error), Some("invalid_request_error"));
    assert_eq!(
        api_error(&error).code.as_deref(),
        Some("invalid_request_error"),
        "the caller's request was refused, so the HTTP layer must report a client error"
    );
}

/// The explanation keys on a control the request actually forwarded. The same body answering a
/// request that set no control is not a rejected control — it is whatever Anthropic says it is —
/// and takes the generic path.
#[tokio::test]
async fn the_same_answer_to_a_request_without_the_control_is_not_explained_as_one() {
    let error = stream_error("400 Bad Request", TEMPERATURE_REJECTED).await;

    let message = api_error_message(&error);
    assert!(
        !message.contains("Remove `temperature`"),
        "no control was forwarded, so none can be blamed: {message}"
    );
    assert!(
        message.contains("`temperature` is deprecated for this model."),
        "the cause must survive: {message}"
    );
    assert_eq!(api_error_type(&error), Some("AnthropicStreamError"));
}
