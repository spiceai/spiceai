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

use core::time;
use std::{
    convert::Infallible,
    sync::Arc,
    time::{Duration, SystemTime},
};

#[cfg(feature = "openapi")]
use async_openai::types::chat::CreateChatCompletionResponse;
use async_openai::{
    error::{OpenAIError, StreamError},
    types::chat::{
        ChatChoice, ChatChoiceStream, ChatCompletionResponseMessage, ChatCompletionResponseStream,
        ChatCompletionStreamResponseDelta, CreateChatCompletionRequest,
        CreateChatCompletionStreamResponse, Role,
    },
};
use async_stream::stream;
use axum::{
    Extension, Json,
    http::{HeaderMap, StatusCode},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
};
use event_stream::get_event_stream;
use futures::StreamExt;
use http::HeaderValue;
use llms::chat::{ApiErrorKind, Chat};
use model_capabilities::{Capability, CapabilityStore, Refusal, require};
use runtime::model::LLMChatCompletionsModelStore;
use runtime::status::RuntimeStatus;
use runtime_request_context::{AsyncMarker, RequestContext};
use serde::Serialize;
use tokio::{
    select,
    sync::{RwLock, mpsc::channel, oneshot},
};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{Instrument, Span};

static SPICE_COMPLETION_PROGRESS_HEADER: &str = "x-spiceai-completion-progress";
pub static KEEP_ALIVE_INTERVAL: u64 = 30;

/// Create Chat Completion
///
/// Creates a model response for the given chat conversation.
///
/// When a model writes text and calls a Spice tool in the same step, the message carries that
/// text, a blank line, then the answer the tool results produce, whether or not it is streamed.
/// There is no blank line when either side already has whitespace where they meet, or when the
/// request sets `logprobs`, so that `content` is exactly the text its log probabilities cover. A
/// response that is not streamed and has a `json_object` or `json_schema` `response_format`
/// carries only the answer.
#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/v1/chat/completions",
    operation_id = "post_chat_completions",
    tag = "AI",
    request_body(
        description = "Create a chat completion request using a language model.",
        content((
            CreateChatCompletionRequest = "application/json",
            example = json!({
                "model": "gpt-4o",
                "messages": [
                    { "role": "developer", "content": "You are a helpful assistant." },
                    { "role": "user", "content": "Hello!" }
                ],
                "stream": false
            })
        ))
    ),
    responses(
        (status = 200, description = "Chat completion generated successfully", content((
            CreateChatCompletionResponse = "application/json",
            example = json!({
                "id": "chatcmpl-123",
                "object": "chat.completion",
                "created": 1_677_652_288,
                "model": "gpt-4o-mini",
                "system_fingerprint": "fp_44709d6fcb",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "\n\nHello there, how may I assist you today?"
                    },
                    "logprobs": null,
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": 9,
                    "completion_tokens": 12,
                    "total_tokens": 21,
                    "completion_tokens_details": {
                        "reasoning_tokens": 0,
                        "accepted_prediction_tokens": 0,
                        "rejected_prediction_tokens": 0
                    }
                }
            })
        ))),
        (status = 400, description = "The specified model is a decision model; use POST /v1/decisions"),
        (status = 404, description = "The specified model was not found"),
        (status = 500, description = "An internal server error occurred while processing the chat completion", content((
            serde_json::Value = "application/json",
            example = json!({
                "error": "An internal server error occurred while processing the chat completion."
            })
        )))
    )
))]
pub(crate) async fn post(
    Extension(llms): Extension<Arc<RwLock<LLMChatCompletionsModelStore>>>,
    Extension(capabilities): Extension<Arc<RwLock<CapabilityStore>>>,
    Extension(status): Extension<Arc<RuntimeStatus>>,
    zero_data_retention: Option<Extension<spicepod::component::runtime::ZeroDataRetention>>,
    headers: HeaderMap,
    Json(req): Json<CreateChatCompletionRequest>,
) -> Response {
    let zero_data_retention = zero_data_retention.map_or_default(|Extension(mode)| mode);
    if super::refuses_store(zero_data_retention, req.store) {
        return openai_error_to_response(
            &req.model,
            OpenAIError::ApiError(async_openai::error::ApiError {
                message: super::ZERO_RETENTION_STORE_REFUSAL.to_string(),
                r#type: Some("invalid_request_error".to_string()),
                param: Some("store".to_string()),
                code: Some("invalid_value".to_string()),
            }),
        );
    }
    let context = RequestContext::current(AsyncMarker::new().await);

    let span = tracing::span!(
        target: "task_history",
        tracing::Level::INFO,
        "ai_chat",
        input = %serde_json::to_string(&req).unwrap_or_default()
    );
    runtime::task_history::correlation::record_task_history_trace_id(&span, &context);
    span.in_scope(|| tracing::info!(target: "task_history", model = %req.model, "labels"));

    let span_clone = span.clone();
    async move {
        let model_id = req.model.clone();
        let model = {
            let capabilities = capabilities.read().await;
            require(&capabilities, &*llms.read().await, &model_id, Capability::Chat)
        };
        match model {
            Ok(model) => {
                if req.stream.unwrap_or_default() {
                    let include_stream_events = headers.get(SPICE_COMPLETION_PROGRESS_HEADER)
                        .is_some_and(|v| v == HeaderValue::from_static("enabled"));
                    handle_streaming(&model, req, include_stream_events, zero_data_retention).instrument(span_clone).await
                } else {
                    let cancelled = scopeguard::guard(&span_clone, record_chat_cancellation);
                    let result = model.chat_request(req).await;
                    scopeguard::ScopeGuard::into_inner(cancelled);
                    match result {
                        Ok(response) => {
                            if let Some(ChatChoice{message: ChatCompletionResponseMessage{
                                content: Some(content),..
                            },..}) = response
                                .choices
                                .first() {
                                    tracing::info!(target: "task_history", parent: &span_clone, captured_output = %content);
                                }
                                tracing::info!(target: "task_history", parent: &span_clone,  id = %response.id, "labels");

                            match llms::chat::wire::chat_completion_json(&response) {
                                Ok(response) => Json(response).into_response(),
                                Err(e) => {
                                    tracing::error!(target: "runtime::http::v1::chat", "Failed to serialize chat completion: {e}");
                                    (
                                        StatusCode::INTERNAL_SERVER_ERROR,
                                        format!("Failed to serialize the chat completion: {e}"),
                                    )
                                        .into_response()
                                }
                            }
                        }
                        Err(e) => {
                            tracing::error!(target: "task_history", parent: &span_clone, "{e}");
                            tracing::error!(target: "runtime::http::v1::chat", "Error from v1/chat: {}", super::loggable_model_error(zero_data_retention, &e));

                            openai_error_to_response(&model_id, e)
                        }
                    }
                }
            }
            Err(Refusal::Unsupported(_)) => evaluate_only_chat_response(&model_id),
            Err(Refusal::NotFound | Refusal::Unavailable) => {
                let message = status
                    .unavailable_model_reason(&model_id)
                    .unwrap_or_else(|| format!("model '{model_id}' not found"));
                (StatusCode::NOT_FOUND, message).into_response()
            }
        }
    }
    .instrument(span)
    .await
}

fn record_chat_cancellation(span: &Span) {
    tracing::error!(target: "task_history", parent: span, "Chat request cancelled");
}

/// Handle the SSE logic for when `v1/chat/completion` endpoint sets `"stream": true`.
/// Expect the [`tracing::Span`] involved in the chat completion to be already [`Span::entered`].
async fn handle_streaming(
    model: &Arc<dyn Chat>,
    req: CreateChatCompletionRequest,
    include_stream_events: bool,
    zero_data_retention: spicepod::component::runtime::ZeroDataRetention,
) -> Response {
    let span = Span::current();
    // Spice always requests usage from the provider; only forward it if the client did.
    let include_usage = req
        .stream_options
        .as_ref()
        .and_then(|o| o.include_usage)
        .unwrap_or(false);
    let (tx, rx) = channel(100);
    let tx = Arc::new(tx);
    let (end_completion, mut completion_done) = oneshot::channel::<()>();

    // Get span event stream and setup background thread to read events and write to `tx`.
    if include_stream_events {
        let mut events = match get_event_stream() {
            Ok(o) => o,
            Err(e) => {
                return openai_error_to_response(
                    &req.model,
                    OpenAIError::StreamError(Box::new(StreamError::EventStream(format!(
                        "An error occurred in reading progress: {e}"
                    )))),
                );
            }
        };

        let tx_clone = Arc::clone(&tx);
        tokio::spawn(async move {
            loop {
                select! {
                    Some(evnt) = events.next() =>  {
                        if tx_clone.send(create_working_stream_payload(evnt)).await.is_err() { break; }
                    },
                    _ = &mut completion_done => {
                        break;
                    },
                };
            }
        });
    }

    let cancelled = scopeguard::guard(&span, record_chat_cancellation);
    let model_id = req.model.clone();
    let result = model.chat_stream(req).await;
    scopeguard::ScopeGuard::into_inner(cancelled);
    let mut stream = match result {
        Ok(stream) => stream,
        Err(e) => {
            tracing::error!(target: "task_history", parent: &span, "{e}");
            tracing::error!(target: "runtime::http::v1::chat", "Error from v1/chat: {}", super::loggable_model_error(zero_data_retention, &e));

            return openai_error_to_response(&model_id, e);
        }
    };

    let request_span = span.clone();
    tokio::spawn(async move {
        // Dropping the sender ends the progress stream on every exit path.
        let _end_completion = end_completion;
        let mut failed = false;
        loop {
            let pkt = select! {
                biased;
                () = tx.closed() => break,
                pkt = stream.next() => pkt,
            };
            let Some(pkt) = pkt else { return };
            failed |= pkt.is_err();
            if tx.send(pkt).await.is_err() {
                break;
            }
        }
        if !failed {
            record_chat_cancellation(&request_span);
        }
    });

    create_sse_response(
        Box::pin(ReceiverStream::new(rx)),
        time::Duration::from_secs(KEEP_ALIVE_INTERVAL),
        span,
        include_usage,
        zero_data_retention,
    )
}

#[expect(deprecated)]
pub(crate) fn create_working_stream_payload(
    content: String,
) -> Result<CreateChatCompletionStreamResponse, OpenAIError> {
    let created = u32::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?
            .as_secs(),
    )
    .map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?;

    Ok(CreateChatCompletionStreamResponse {
        created,
        service_tier: None,
        system_fingerprint: None,
        object: "chat.completion.chunk".to_string(),
        usage: None,
        model: String::new(),
        id: String::new(),
        choices: vec![ChatChoiceStream {
            index: 0,
            finish_reason: None,
            logprobs: None,
            delta: ChatCompletionStreamResponseDelta {
                reasoning_content: None,
                content: Some(content),
                function_call: None,
                tool_calls: None,
                role: Some(Role::Assistant),
                refusal: None,
            },
        }],
    })
}

/// Create a SSE [`axum::response::Response`] from a [`ChatCompletionResponseStream`].
///
/// A stream that completes ends with `data: [DONE]`, the Chat Completions API's
/// terminator; one that fails ends with the error event instead.
fn create_sse_response(
    mut strm: ChatCompletionResponseStream,
    keep_alive_interval: Duration,
    span: Span,
    include_usage: bool,
    zero_data_retention: spicepod::component::runtime::ZeroDataRetention,
) -> Response {
    Sse::new(Box::pin(stream! {
        let mut chat_output = String::new();
        let mut id: Option<String> = None;
        let mut errored = false;
        while let Some(msg) = strm.next().instrument(span.clone()).await {
            match msg {
                Ok(mut resp) => {
                    if !include_usage {
                        resp.usage = None;
                        if resp.choices.is_empty() {
                            continue;
                        }
                    }
                    if id.is_none() {
                        id = Some(resp.id.clone());
                    }
                    if let Some(choice) = resp.choices.first()
                        && let Some(intermediate_chat_output) = &choice.delta.content {
                            chat_output.push_str(intermediate_chat_output);
                        }

                    let event = match llms::chat::wire::stream_chunk_json(&resp) {
                        Ok(chunk) => Event::default().json_data(chunk).unwrap_or_else(|e| {
                            tracing::error!(target: "runtime::http::v1::chat", "Failed to serialize chat completion message: {e}");
                            to_openai_error_event(e.to_string())
                        }),
                        Err(e) => {
                            tracing::error!(target: "runtime::http::v1::chat", "Failed to serialize chat completion message: {e}");
                            to_openai_error_event(e.to_string())
                        }
                    };
                    yield Ok::<Event, Infallible>(event);
                },
                Err(e) => {
                    tracing::error!(target: "task_history", parent: &span, "{e}");
                    tracing::error!(target: "runtime::http::v1::chat", "Error encountered in chat completion stream: {}", super::loggable_model_error(zero_data_retention, &e));
                    yield Ok(to_openai_error_event(e.to_string()));
                    errored = true;
                    break;
                }
            }
        };
        if !errored {
            yield Ok(Event::default().data("[DONE]"));
        }
        tracing::info!(target: "task_history", parent: &span, captured_output = %chat_output);
        if let Some(id) = id {
            tracing::info!(target: "task_history", parent: &span, id = %id, "labels");
        }
        drop(span);
    }))
    .keep_alive(KeepAlive::new().interval(keep_alive_interval))
    .into_response()
}

/// Create an [`Event`] that corresponds to an `OpenAI` error event.
///
/// `https://platform.openai.com/docs/api-reference/realtime-server-events/error`
fn to_openai_error_event(err: impl Into<String>) -> Event {
    Event::default()
        .event("error")
        .json_data(OpenaiErrorEvent::new(err))
        .unwrap_or_default()
}

#[derive(Serialize)]
pub struct ApiError {
    message: String,
}

#[derive(Serialize)]
pub struct OpenaiErrorEvent {
    r#type: String,
    error: ApiError,
}

impl OpenaiErrorEvent {
    pub fn new(err: impl Into<String>) -> Self {
        Self {
            r#type: "error".to_string(),
            error: ApiError {
                message: err.into(),
            },
        }
    }
}

/// Chat rejection for a model without chat, in the same `OpenAI` JSON envelope as
/// `/v1/responses`.
fn evaluate_only_chat_response(model_id: &str) -> Response {
    let message = llms::chat::Error::EvaluateOnlyModel {
        model: model_id.to_string(),
    }
    .to_string();
    openai_error_to_response(
        model_id,
        OpenAIError::ApiError(async_openai::error::ApiError {
            message,
            r#type: Some("invalid_request_error".to_string()),
            param: Some("model".to_string()),
            code: Some("invalid_request_error".to_string()),
        }),
    )
}

/// The HTTP status an `OpenAI` API error answers with.
#[must_use]
pub(crate) fn api_error_status(api_error: &async_openai::error::ApiError) -> StatusCode {
    match ApiErrorKind::of(api_error) {
        Some(ApiErrorKind::InvalidRequest) => StatusCode::BAD_REQUEST,
        Some(ApiErrorKind::Authentication) => StatusCode::UNAUTHORIZED,
        Some(ApiErrorKind::PermissionDenied) => StatusCode::FORBIDDEN,
        Some(ApiErrorKind::NotFound) => StatusCode::NOT_FOUND,
        Some(ApiErrorKind::InsufficientQuota) => StatusCode::PAYMENT_REQUIRED,
        Some(ApiErrorKind::RateLimited) => StatusCode::TOO_MANY_REQUESTS,
        Some(ApiErrorKind::Unavailable) => StatusCode::SERVICE_UNAVAILABLE,
        None => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// Converts `OpenAI` errors to HTTP responses
/// Preserve the original `OpenAI` error structure to maintain compatibility with `OpenAI` documentation
///
/// An error that did not come from the model's endpoint has no such structure. Its body is the
/// one the API documents for a 500, `{"error": "..."}`.
#[must_use]
pub fn openai_error_to_response(model: &str, e: OpenAIError) -> Response {
    match e {
        OpenAIError::InvalidArgument(_) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
        OpenAIError::ApiError(api_error) => {
            let error_response = serde_json::json!({
                "message": api_error.message,
                "type": api_error.r#type,
                "param": api_error.param,
                "code": api_error.code
            });

            let status_code = api_error_status(&api_error);

            (status_code, Json(error_response)).into_response()
        }
        e => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": unanswered_message(model, &e) })),
        )
            .into_response(),
    }
}

/// What a client is told when a model's endpoint gave no answer to pass on.
///
/// The runtime log has the whole error. It can name the endpoint's address, which a client of
/// this runtime may not know, so the message leaves the error's own text out.
fn unanswered_message(model: &str, e: &OpenAIError) -> String {
    let cause = match e {
        OpenAIError::Reqwest(e) if e.is_timeout() => "the model's endpoint did not answer in time",
        OpenAIError::Reqwest(e) if e.is_connect() => "Spice could not reach the model's endpoint",
        OpenAIError::Reqwest(_) => {
            "the connection to the model's endpoint failed before its answer was complete"
        }
        OpenAIError::JSONDeserialize(..) => {
            "the model's endpoint sent a response that Spice could not read"
        }
        _ => {
            return "An internal server error occurred while processing the chat completion."
                .to_string();
        }
    };
    format!(
        "Failed to run model '{model}': {cause}. Check that the endpoint is running and that Spice can reach it, then try again. See: https://spiceai.org/docs/components/models"
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use runtime::{
        model::LLMChatCompletionsModelStore,
        status::{ComponentStatus, RuntimeStatus},
    };

    use crate::v1::chat::{SPICE_COMPLETION_PROGRESS_HEADER, post};
    use async_openai::{
        error::OpenAIError,
        types::chat::{
            ChatCompletionResponseStream, CreateChatCompletionRequest,
            CreateChatCompletionStreamResponse,
        },
    };
    use tracing::{Level, span};
    use tracing_futures::Instrument;

    use super::{StatusCode, create_working_stream_payload, openai_error_to_response};
    use async_trait::async_trait;
    use axum::{
        extract::{Extension, Json},
        http::{HeaderMap, HeaderValue},
    };
    use http_body_util::BodyExt;
    use llms::chat::{Chat, nsql::SqlGeneration};
    use serde_json::json;
    use tokio::sync::RwLock;
    use tracing_subscriber::layer::SubscriberExt;

    pub struct DummyChat;

    #[async_trait]
    impl Chat for DummyChat {
        fn as_sql(&self) -> Option<&dyn SqlGeneration> {
            None
        }

        async fn chat_stream(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, OpenAIError> {
            tracing::info!(
                target: "task_history",
                progress = "A nice little test",
            );
            tracing::info!(
                target: "task_history",
                progress = "Another nice little test",
            );
            Ok(Box::pin(futures::stream::once(async move {
                create_working_stream_payload("payload".to_string())
            })))
        }
    }

    async fn run_post(progress_header: Option<&'static str>) -> Vec<String> {
        let mut store = LLMChatCompletionsModelStore::new();
        store.insert("dummy".to_string(), Arc::new(DummyChat {}));
        let llms = Arc::new(RwLock::new(store));
        let capabilities = Arc::new(RwLock::new(HashMap::new()));

        let mut headers = HeaderMap::new();
        if let Some(v) = progress_header {
            headers.insert(
                SPICE_COMPLETION_PROGRESS_HEADER,
                HeaderValue::from_static(v),
            );
        }

        let req_payload: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": "dummy",
            "stream": true,
            "messages": [
                {"role": "user", "content": "hello"}
            ]
        }))
        .expect("Failed to make test request payload.");

        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(event_stream::EventStreamLayer::new("progress")),
        );
        let span = span!(Level::INFO, "test_span");

        let _enter = span.enter();

        let response = post(
            Extension(llms),
            Extension(capabilities),
            Extension(RuntimeStatus::new()),
            None,
            headers,
            Json(req_payload),
        )
        .instrument(span.clone())
        .await;

        let body_bytes = response
            .into_body()
            .collect()
            .await
            .expect("Failed to collect SSE response from 'post'.");

        let body_str = String::from_utf8(body_bytes.to_bytes().to_vec()).expect("Invalid utf8");
        let mut data: Vec<&str> = body_str
            .split("\n\n")
            .filter_map(|e| e.strip_prefix("data: "))
            .collect();
        assert_eq!(
            data.pop(),
            Some("[DONE]"),
            "a completed stream ends with the Chat Completions terminator: {body_str}"
        );
        data.into_iter()
            .filter_map(|e| {
                let resp: CreateChatCompletionStreamResponse =
                    serde_json::from_str(e).expect("Failed to deserialise SSE event");
                resp.choices
                    .first()
                    .expect("Expected a choice in SSE event")
                    .delta
                    .content
                    .clone()
            })
            .collect()
    }

    /// Models the decoder's event receiver while generation is waiting for its next token.
    struct PendingChat(tokio::sync::Mutex<Option<ChatCompletionResponseStream>>);

    #[async_trait]
    impl Chat for PendingChat {
        fn as_sql(&self) -> Option<&dyn SqlGeneration> {
            None
        }

        async fn chat_stream(
            &self,
            _: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, OpenAIError> {
            Ok(self.0.lock().await.take().expect("one request"))
        }
    }

    #[tokio::test]
    async fn dropping_sse_closes_the_model_receiver_between_tokens() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let stream = Box::pin(tokio_stream::wrappers::ReceiverStream::new(receiver));
        let pending = Arc::new(PendingChat(tokio::sync::Mutex::new(Some(stream))));
        let model: Arc<dyn Chat> =
            Arc::new(runtime::model::ToolUsingChat::new(pending, vec![], None));
        let req = serde_json::from_value(json!({
            "model": "pending", "stream": true, "messages": [{"role": "user", "content": "hello"}]
        }))
        .expect("request");
        let context = Arc::new(
            runtime_request_context::RequestContext::builder(
                runtime_request_context::Protocol::Http,
            )
            .build(),
        );
        let mut body = context
            .scope(super::handle_streaming(
                &model,
                req,
                false,
                spicepod::component::runtime::ZeroDataRetention::Disabled,
            ))
            .await
            .into_body();
        sender
            .send(create_working_stream_payload("first token".to_string()))
            .await
            .expect("send");
        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("first token arrives")
            .expect("first frame")
            .expect("response");
        let data = frame.into_data().expect("data frame");
        assert!(
            std::str::from_utf8(&data)
                .expect("utf8")
                .contains("first token")
        );
        drop(body);
        tokio::time::timeout(Duration::from_secs(2), sender.closed())
            .await
            .expect("model receiver dropped before another token arrives");
    }

    /// A chat model whose stream fails after its first chunk.
    pub struct FailingStreamChat;

    #[async_trait]
    impl Chat for FailingStreamChat {
        fn as_sql(&self) -> Option<&dyn SqlGeneration> {
            None
        }

        async fn chat_stream(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, OpenAIError> {
            Ok(Box::pin(futures::stream::iter([
                create_working_stream_payload("partial".to_string()),
                Err(OpenAIError::InvalidArgument("the stream broke".to_string())),
            ])))
        }
    }

    /// A stream that fails ends with its error event, not with `[DONE]`, which would tell
    /// the client the answer it has is complete.
    #[tokio::test]
    async fn a_failed_stream_ends_with_its_error_not_done() {
        let mut store = LLMChatCompletionsModelStore::new();
        store.insert("failing".to_string(), Arc::new(FailingStreamChat));
        let req_payload: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": "failing",
            "stream": true,
            "messages": [{"role": "user", "content": "hello"}]
        }))
        .expect("request payload");

        let response = post(
            Extension(Arc::new(RwLock::new(store))),
            Extension(Arc::new(RwLock::new(HashMap::new()))),
            Extension(RuntimeStatus::new()),
            None,
            HeaderMap::new(),
            Json(req_payload),
        )
        .await;
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let body = String::from_utf8(body.to_vec()).expect("utf8");
        let events: Vec<&str> = body.split("\n\n").filter(|e| !e.is_empty()).collect();

        assert_eq!(events.len(), 2, "{body}");
        assert!(events[0].contains("\"partial\""), "{body}");
        assert_eq!(
            events[1],
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"invalid args: the stream broke\"}}"
        );
    }

    fn api_error(r#type: Option<&str>, code: Option<&str>) -> OpenAIError {
        OpenAIError::ApiError(async_openai::error::ApiError {
            message: "upstream".to_string(),
            r#type: r#type.map(str::to_string),
            param: None,
            code: code.map(str::to_string),
        })
    }

    // regression test for #14910: `OpenAI` puts `invalid_request_error` in `type`, and its
    // 400 for a request it refused was returned as a 500.
    #[test]
    fn provider_errors_keep_their_status() {
        for (error, status) in [
            (
                api_error(
                    Some("invalid_request_error"),
                    Some("missing_required_parameter"),
                ),
                StatusCode::BAD_REQUEST,
            ),
            (
                api_error(Some("invalid_request_error"), None),
                StatusCode::BAD_REQUEST,
            ),
            (
                api_error(Some("invalid_request_error"), Some("invalid_api_key")),
                StatusCode::UNAUTHORIZED,
            ),
            (
                api_error(Some("authentication_error"), None),
                StatusCode::UNAUTHORIZED,
            ),
            (
                api_error(Some("service_unavailable"), None),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                api_error(Some("permission_error"), None),
                StatusCode::FORBIDDEN,
            ),
            (
                api_error(Some("not_found_error"), Some("not_found")),
                StatusCode::NOT_FOUND,
            ),
            (
                api_error(Some("insufficient_quota"), Some("insufficient_quota")),
                StatusCode::PAYMENT_REQUIRED,
            ),
            (
                api_error(Some("tokens"), Some("rate_limit_exceeded")),
                StatusCode::TOO_MANY_REQUESTS,
            ),
            (
                api_error(Some("rate_limit_error"), None),
                StatusCode::TOO_MANY_REQUESTS,
            ),
            (
                api_error(Some("server_error"), None),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (api_error(None, None), StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let described = format!("{error:?}");
            assert_eq!(
                openai_error_to_response("m", error).status(),
                status,
                "{described}"
            );
        }
    }

    async fn error_body(error: OpenAIError) -> (StatusCode, serde_json::Value) {
        let response = openai_error_to_response("m", error);
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("the body is read")
            .to_bytes();
        (status, serde_json::from_slice(&body).expect("a JSON body"))
    }

    /// The client is told which model failed and why, in the body the API documents for a 500,
    /// and not the address of the endpoint.
    #[tokio::test]
    async fn an_endpoint_without_an_answer_is_named_by_its_model() {
        // A port that was free a moment ago, so that nothing listens on it.
        let address = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free port");
        let refused = reqwest::Client::new()
            .get(format!("http://{address}/v1"))
            .send()
            .await
            .expect_err("nothing listens on the port");
        assert_eq!(
            error_body(OpenAIError::Reqwest(refused)).await,
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "Failed to run model 'm': Spice could not reach the model's endpoint. Check that the endpoint is running and that Spice can reach it, then try again. See: https://spiceai.org/docs/components/models"})
            )
        );

        let unreadable = serde_json::from_str::<serde_json::Value>("<html>").expect_err("not JSON");
        assert_eq!(
            error_body(OpenAIError::JSONDeserialize(
                unreadable,
                "<html>".to_string()
            ))
            .await,
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "Failed to run model 'm': the model's endpoint sent a response that Spice could not read. Check that the endpoint is running and that Spice can reach it, then try again. See: https://spiceai.org/docs/components/models"})
            )
        );

        assert_eq!(
            error_body(OpenAIError::FileReadError("/etc/private".to_string())).await,
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "An internal server error occurred while processing the chat completion."})
            )
        );
    }

    #[tokio::test]
    async fn test_post_streaming_enabled() {
        assert_eq!(
            run_post(Some("enabled")).await,
            vec![
                "A nice little test".to_string(),       // From the event stream
                "Another nice little test".to_string(), // From the event stream
                "payload".to_string()                   // From the LLM stream.
            ]
        );
    }

    #[tokio::test]
    async fn test_post_streaming_disabled() {
        assert_eq!(
            run_post(Some("disabled")).await,
            vec![
                "payload".to_string() // From the LLM stream.
            ]
        );
    }

    #[tokio::test]
    async fn test_post_streaming_none() {
        assert_eq!(
            run_post(None).await,
            vec![
                "payload".to_string() // From the LLM stream.
            ]
        );
    }

    /// A model without chat returns the `OpenAI` JSON error envelope, not plain text.
    #[tokio::test]
    async fn evaluate_only_model_returns_openai_json_400() {
        let llms = Arc::new(RwLock::new(LLMChatCompletionsModelStore::new()));
        let capabilities = Arc::new(RwLock::new(HashMap::from([(
            "jev".to_string(),
            model_capabilities::ModelCapabilities::of(&spicepod::component::model::Model::new(
                "typesafe:jev",
                "jev",
            ))
            .expect("a known provider"),
        )])));

        let req_payload: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": "jev",
            "messages": [
                {"role": "user", "content": "hello"}
            ]
        }))
        .expect("request payload");

        let response = post(
            Extension(llms),
            Extension(capabilities),
            Extension(RuntimeStatus::new()),
            None,
            HeaderMap::new(),
            Json(req_payload),
        )
        .await;

        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let body_json: serde_json::Value =
            serde_json::from_slice(&body).expect("OpenAI JSON envelope");
        assert_eq!(
            body_json["type"].as_str(),
            Some("invalid_request_error"),
            "{body_json}"
        );
        assert_eq!(body_json["param"].as_str(), Some("model"), "{body_json}");
        let message = body_json["message"].as_str().expect("message");
        assert!(
            message.contains("/v1/decisions"),
            "message should direct callers to /v1/decisions: {message}"
        );
    }

    /// Under zero retention a request that asks the provider to store it is refused before any
    /// model sees it.
    #[tokio::test]
    async fn zero_retention_refuses_store_true() {
        use spicepod::component::runtime::ZeroDataRetention;
        for (mode, store, expected) in [
            (
                ZeroDataRetention::Enabled,
                Some(true),
                StatusCode::BAD_REQUEST,
            ),
            (
                ZeroDataRetention::Enabled,
                Some(false),
                StatusCode::NOT_FOUND,
            ),
            (ZeroDataRetention::Enabled, None, StatusCode::NOT_FOUND),
            (
                ZeroDataRetention::Disabled,
                Some(true),
                StatusCode::NOT_FOUND,
            ),
        ] {
            let mut req: CreateChatCompletionRequest = serde_json::from_value(json!({
                "model": "absent",
                "messages": [{"role": "user", "content": "secret-value"}]
            }))
            .expect("request payload");
            req.store = store;
            let response = post(
                Extension(Arc::new(RwLock::new(LLMChatCompletionsModelStore::new()))),
                Extension(Arc::new(RwLock::new(HashMap::new()))),
                Extension(RuntimeStatus::new()),
                Some(Extension(mode)),
                HeaderMap::new(),
                Json(req),
            )
            .await;
            let code = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .expect("body")
                .to_bytes();
            let body = String::from_utf8(body.to_vec()).expect("utf-8 body");
            assert_eq!(code, expected, "{mode:?} store={store:?}: {body}");
            if expected == StatusCode::BAD_REQUEST {
                assert!(
                    body.contains(
                        "The runtime refuses store: true, because runtime.zero_data_retention is enabled."
                    ),
                    "{body}"
                );
                assert!(body.contains("\"param\":\"store\""), "{body}");
            }
        }
    }

    async fn post_to_absent_model(status: Arc<RuntimeStatus>) -> (axum::http::StatusCode, String) {
        let llms = Arc::new(RwLock::new(LLMChatCompletionsModelStore::new()));
        let capabilities = Arc::new(RwLock::new(HashMap::new()));
        let req: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": "deepseek",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .expect("request payload");

        let response = post(
            Extension(llms),
            Extension(capabilities),
            Extension(status),
            None,
            HeaderMap::new(),
            Json(req),
        )
        .await;
        let code = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        (code, String::from_utf8(body.to_vec()).expect("utf-8 body"))
    }

    // regression test for #13303
    #[tokio::test]
    async fn chat_names_the_load_failure_of_a_configured_model() {
        let status = RuntimeStatus::new();
        status.update_model(
            "deepseek",
            ComponentStatus::error_with_message(
                "Failed to load LLM: deepseek. An error occurred: unknown_error: Insufficient Balance",
            ),
        );

        let (code, body) = post_to_absent_model(status).await;

        assert_eq!(code, axum::http::StatusCode::NOT_FOUND);
        assert_eq!(
            body,
            "Model 'deepseek' failed to load, so it cannot serve requests. Cause: Failed to load LLM: deepseek. An error occurred: unknown_error: Insufficient Balance"
        );
    }

    #[tokio::test]
    async fn chat_reports_an_unconfigured_model_as_not_found() {
        let (code, body) = post_to_absent_model(RuntimeStatus::new()).await;

        assert_eq!(code, axum::http::StatusCode::NOT_FOUND);
        assert_eq!(body, "model 'deepseek' not found");
    }
}
