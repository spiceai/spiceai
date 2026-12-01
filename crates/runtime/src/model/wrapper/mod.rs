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

#![allow(clippy::implicit_hasher)]
use async_openai::{
    error::OpenAIError,
    types::chat::{
        ChatCompletionRequestMessage, ChatCompletionRequestSystemMessageArgs,
        ChatCompletionRequestUserMessage, ChatCompletionRequestUserMessageContent,
        ChatCompletionResponseStream, ChatCompletionStreamOptions, CompletionUsage,
        CreateChatCompletionRequest, CreateChatCompletionResponse,
        CreateChatCompletionStreamResponse,
    },
};
use async_trait::async_trait;
use futures::Stream;
use futures::TryStreamExt;
use llms::{
    accumulate::{empty_completion_response, fold_completion_stream},
    chat::{Chat, Result as ChatResult, nsql::SqlGeneration},
};
use opentelemetry::KeyValue;
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use tera::Tera;
use tokio::time::Instant;
use tracing_futures::Instrument;

use crate::model::metrics::{handle_metrics, handle_token_metrics};

use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};

use super::metrics::request_labels;

mod ast;
pub mod defaults;
pub mod responses;

pub(crate) static OPENAI_DEFAULT_PARAM_KEYS: LazyLock<HashSet<&'static str>> =
    LazyLock::new(|| {
        HashSet::from([
            "frequency_penalty",
            "logit_bias",
            "logprobs",
            "top_logprobs",
            "max_completion_tokens",
            "reasoning_effort",
            "store",
            "metadata",
            "n",
            "presence_penalty",
            "response_format",
            "seed",
            "stop",
            "stream",
            "stream_options",
            "temperature",
            "top_p",
            "tool_choice",
            "parallel_tool_calls",
            "prompt_cache_key",
            "user",
        ])
    });

/// Wraps [`Chat`] models with additional handling specifically for the spice runtime (e.g. telemetry, injecting system prompts).
///
/// It handles each request that Spice sends the provider, so each round of the Spice tool loop.
/// The Spicepod's request defaults are applied once, above the loop, by
/// [`defaults::RequestDefaults`].
pub struct ChatWrapper {
    pub public_name: String,
    pub chat: Arc<dyn Chat>,
    pub system_prompt: Option<String>,

    /// If true, the system prompt will be treated as a template and will be parameterized with the input prompt.
    pub attempt_to_template_system_prompt: bool,
}

impl ChatWrapper {
    #[must_use]
    pub fn new(chat: Arc<dyn Chat>, public_name: &str, system_prompt: Option<&str>) -> Self {
        Self {
            public_name: public_name.to_string(),
            chat,
            system_prompt: system_prompt.map(ToString::to_string),
            attempt_to_template_system_prompt: false,
        }
    }

    /// If it is allowed to parameterised, check if there is a system prompt, and the system prompt is a template.
    /// If its not a template, or there is no system prompt, no reason to attempt templating on each [`ChatWrapper::chat_request`] call.
    pub fn allowed_to_parameterise(mut self) -> Self {
        if self
            .system_prompt
            .as_ref()
            .is_some_and(|p| system_prompt_is_template_with_variables(p.as_str()))
        {
            self.attempt_to_template_system_prompt = true;
        }
        self
    }

    fn prepare_req(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionRequest, OpenAIError> {
        let prepared_req = self.with_system_prompt(req)?;
        Ok(Self::with_stream_usage(prepared_req))
    }

    /// Injects a system prompt as the first message in the request, if it exists.
    fn with_system_prompt(
        &self,
        mut req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionRequest, OpenAIError> {
        let prompt_opt = match (
            self.system_prompt.as_ref(),
            self.attempt_to_template_system_prompt,
        ) {
            // Template existing system prompt
            (Some(prompt), true) => {
                let ctx = match req
                    .metadata
                    .as_ref()
                    .and_then(|m| serde_json::to_value(m).ok())
                {
                    Some(serde_json::Value::Object(m)) => m
                        .into_iter()
                        .collect::<HashMap<String, serde_json::Value>>(),
                    Some(_) | None => HashMap::new(),
                };

                // If request `store` is not set, remove metadata.
                if !req.store.is_some_and(|s| s) {
                    req.metadata = None;
                }

                match template_system_prompt(prompt.as_str(), &ctx) {
                    Ok(templated_prompt) => Some(templated_prompt),
                    Err(e) => {
                        tracing::warn!(
                            "Failed to template system prompt for model='{}': {}. Using system_prompt as is.",
                            self.public_name,
                            e
                        );
                        Some(prompt.clone())
                    }
                }
            }
            // Don't template, just use system prompt as is.
            (Some(prompt), false) => Some(prompt.clone()),
            _ => None,
        };
        if let Some(prompt) = prompt_opt {
            let system_message = ChatCompletionRequestSystemMessageArgs::default()
                .content(prompt)
                .build()?;
            req.messages
                .insert(0, ChatCompletionRequestMessage::System(system_message));
        }
        Ok(req)
    }

    /// Ensure that streaming requests have `stream_options: {"include_usage": true}` internally.
    fn with_stream_usage(mut req: CreateChatCompletionRequest) -> CreateChatCompletionRequest {
        if req.stream.is_some_and(|s| s) {
            req.stream_options = match req.stream_options {
                Some(mut opts) => {
                    opts.include_usage = Some(true);
                    Some(opts)
                }
                None => Some(ChatCompletionStreamOptions {
                    include_obfuscation: None,
                    include_usage: Some(true),
                }),
            };
        }
        req
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl Chat for ChatWrapper {
    async fn token_limits(&self) -> llms::chat::TokenLimits {
        self.chat.token_limits().await
    }

    /// Expect `captured_output` to be instrumented by the underlying chat model (to not reopen/parse streams). i.e.
    /// ```rust
    /// tracing::info!(target: "task_history", captured_output = %chat_output)
    /// ```
    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        let start = Instant::now();
        let req = self.prepare_req(req)?;
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "ai_completion", stream=true, model = %req.model, input = %serde_json::to_string(&req).unwrap_or_default());

        if let Some(metadata) = &req.metadata {
            tracing::info!(target: "task_history", metadata = ?metadata);
        }

        let labels = request_labels(&req);
        match self.chat.chat_stream(req).instrument(span.clone()).await {
            Ok(resp) => {
                let public_name = self.public_name.clone();
                let logged_stream = resp.map_ok(move |mut r| {
                    r.model.clone_from(&public_name);
                    r
                });

                // Wrap the stream with our custom aggregator that logs when dropped.
                Ok(Box::pin(TracedChatCompletionStream::new(
                    logged_stream,
                    span.clone(),
                    self.public_name.clone(),
                    labels,
                )))
            }
            Err(e) => {
                tracing::error!(target: "task_history", parent: &span, "Failed to run chat model: {}", e);
                handle_metrics(start.elapsed(), true, &labels);
                Err(e)
            }
        }
    }

    async fn health(&self) -> ChatResult<()> {
        self.chat.health().await
    }

    /// Unlike [`ChatWrapper::chat_stream`], this method will instrument the `captured_output` for the model output.
    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        let start = Instant::now();

        let req = self.prepare_req(req)?;
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "ai_completion", stream=false, model = %req.model, input = %serde_json::to_string(&req).unwrap_or_default());

        let labels = request_labels(&req);
        if let Some(metadata) = &req.metadata {
            tracing::info!(target: "task_history", parent: &span, metadata = ?metadata, "labels");
        }

        let result = match self.chat.chat_request(req).instrument(span.clone()).await {
            Ok(mut resp) => {
                if let Some(usage) = resp.usage.clone() {
                    tracing::info!(target: "task_history", parent: &span, completion_tokens = %usage.completion_tokens, total_tokens = %usage.total_tokens, prompt_tokens = %usage.prompt_tokens, cached_tokens = %cached_tokens(&usage), id=resp.id, "labels");
                    handle_token_metrics(usage.prompt_tokens, usage.completion_tokens, &labels);
                }
                let captured_output: Vec<_> = resp.choices.iter().map(|c| &c.message).collect();
                match serde_json::to_string(&captured_output) {
                    Ok(output) => {
                        tracing::info!(target: "task_history", parent: &span, captured_output = %output);
                    }
                    Err(e) => tracing::error!("Failed to serialize truncated output: {e}"),
                }
                resp.model.clone_from(&self.public_name);
                Ok(resp)
            }
            Err(e) => {
                tracing::error!(target: "task_history", parent: &span, "Failed to run chat model: {}", e);
                Err(e)
            }
        };
        handle_metrics(start.elapsed(), result.is_err(), &labels);
        result
    }

    /// Through [`ChatWrapper::chat_request`], not the inner model's `run`, so that the
    /// call records the same metrics and task history as `/v1/chat/completions`.
    async fn run(&self, prompt: String) -> ChatResult<Option<String>> {
        let req = CreateChatCompletionRequest {
            model: self.public_name.clone(),
            messages: vec![ChatCompletionRequestMessage::User(
                ChatCompletionRequestUserMessage {
                    content: ChatCompletionRequestUserMessageContent::Text(prompt),
                    name: None,
                },
            )],
            ..Default::default()
        };
        let resp =
            self.chat_request(req)
                .await
                .map_err(|e| llms::chat::Error::FailedToRunModel {
                    source: Box::new(e),
                })?;
        Ok(resp
            .choices
            .into_iter()
            .next()
            .and_then(|choice| choice.message.content))
    }

    async fn stream<'a>(
        &self,
        prompt: String,
    ) -> ChatResult<Pin<Box<dyn Stream<Item = ChatResult<Option<String>>> + Send>>> {
        self.chat.stream(prompt).await
    }

    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        self.chat.as_sql()
    }
}

/// The prompt tokens of `usage` that the provider read from its prompt cache: 0 when it reports
/// none.
fn cached_tokens(usage: &CompletionUsage) -> u32 {
    usage
        .prompt_tokens_details
        .as_ref()
        .and_then(|details| details.cached_tokens)
        .unwrap_or_default()
}

/// [`TracedChatCompletionStream`] wraps a [`ChatCompletionResponseStream`]-like stream and provides metrics and `task_history` tracing. Importantly, when aggregrating the output, it does not need to block until the full stream is consumed.
struct TracedChatCompletionStream<S> {
    inner: S,
    accumulated_response: Arc<Mutex<CreateChatCompletionResponse>>,
    span: tracing::Span,
    model_public_name: String,
    started: Instant,
    labels: Vec<KeyValue>,
}

impl<S> TracedChatCompletionStream<S>
where
    S: Stream<Item = Result<CreateChatCompletionStreamResponse, OpenAIError>> + Unpin,
{
    pub fn new(
        inner: S,
        span: tracing::Span,
        model_public_name: String,
        labels: Vec<KeyValue>,
    ) -> Self {
        Self {
            inner,
            accumulated_response: Arc::new(Mutex::new(empty_completion_response())),
            span,
            model_public_name,
            started: Instant::now(),
            labels,
        }
    }
}

impl<S> Stream for TracedChatCompletionStream<S>
where
    S: Stream<Item = Result<CreateChatCompletionStreamResponse, OpenAIError>> + Unpin,
{
    type Item = Result<CreateChatCompletionStreamResponse, OpenAIError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(item))) => {
                // Aggregate the response.
                if let Ok(mut acc) = self.accumulated_response.lock() {
                    fold_completion_stream(&mut acc, &item);
                }

                // Record usage, if available, as labels of the completion's task.
                if let Some(usage) = item.usage.clone() {
                    tracing::info!(
                        target: "task_history",
                        parent: &self.span,
                        completion_tokens = %usage.completion_tokens,
                        total_tokens = %usage.total_tokens,
                        prompt_tokens = %usage.prompt_tokens,
                        cached_tokens = %cached_tokens(&usage),
                        "labels"
                    );

                    // Usage should be on last message, so we can add latency metrics here.
                    handle_metrics(self.started.elapsed(), false, &self.labels);
                    handle_token_metrics(
                        usage.prompt_tokens,
                        usage.completion_tokens,
                        &self.labels,
                    );
                }
                Poll::Ready(Some(Ok(item)))
            }
            Poll::Ready(Some(Err(e))) => {
                handle_metrics(self.started.elapsed(), true, &self.labels);
                Poll::Ready(Some(Err(e)))
            }
            other => other,
        }
    }
}

impl<S> Drop for TracedChatCompletionStream<S> {
    fn drop(&mut self) {
        if let Ok(output) = self.accumulated_response.lock() {
            let _guard = self.span.enter();
            if let Ok(resp_str) = serde_json::to_string(&*output) {
                tracing::info!(target: "task_history", captured_output = %*resp_str);
            }
        } else {
            tracing::warn!(
                "Failed to write output of ai_completion for '{}' model",
                self.model_public_name
            );
        }
    }
}

fn template_system_prompt(
    prompt: &str,
    inputs: &HashMap<String, serde_json::Value>,
) -> tera::Result<String> {
    let mut t = Tera::default();
    t.add_raw_template("system_prompt", prompt)?;
    let mut context = tera::Context::new();
    for (k, v) in inputs {
        context.insert(k, v);
    }
    t.render("system_prompt", &context)
}

/// Return true if the system prompt is a template that would have its variables replaced with the input values.
fn system_prompt_is_template_with_variables(prompt: &str) -> bool {
    let mut t = Tera::default();
    if t.add_raw_template("system_prompt", prompt).is_err() {
        return false;
    }

    let Ok(tt) = t.get_template("system_prompt") else {
        return false;
    };
    ast::has_variables_in_ast(&tt.ast)
}

/// Guards the null-suppression patch the `spiceai/async-openai` fork carries:
/// `ChatCompletionStreamOptions` skips `include_usage` and `include_obfuscation`
/// when they are `None`.
///
/// [`ChatWrapper::with_stream_usage`] sets `include_usage` on every streaming
/// request and leaves `include_obfuscation` unset, so this shape is what Spice puts
/// on the wire for *all* streamed chat completions. Without the patch each of them
/// carries `"include_obfuscation": null`, and the `OpenAI`-compatible servers that
/// reject fields they do not know — NVIDIA NIM is the one the fork names — refuse
/// the request outright rather than degrading.
///
/// The fork's own `ser_de.rs` test leaves with the branch at the next re-cut, which
/// is why the guard lives here. `docs/dev/fork_patches.md` is the ledger it is named
/// in.
#[cfg(test)]
mod stream_options_null_suppression {
    use async_openai::types::chat::{ChatCompletionStreamOptions, CreateChatCompletionRequestArgs};
    use serde_json::json;

    use super::ChatWrapper;

    /// The request Spice actually streams: `with_stream_usage` fills in
    /// `include_usage` and nothing else, so the serialized options must carry that
    /// one field and no null beside it.
    #[test]
    fn a_streamed_request_carries_no_null_stream_option() {
        let request = CreateChatCompletionRequestArgs::default()
            .model("test-model")
            .messages(Vec::new())
            .stream(true)
            .build()
            .expect("a streaming request with no stream options");
        assert!(
            request.stream_options.is_none(),
            "the fixture has to start with no stream options, or it is not the shape `with_stream_usage` fills in"
        );

        let request = ChatWrapper::with_stream_usage(request);
        let options = request
            .stream_options
            .expect("a streaming request gets stream options");

        assert_eq!(
            serde_json::to_value(options).expect("stream options serialize"),
            json!({ "include_usage": true }),
            "a field left unset must be absent, not null: a server that rejects fields it does not know refuses the whole request"
        );
    }

    /// The same property at the type, so the guard still holds if the wrapper stops
    /// being the only place stream options are built.
    #[test]
    fn unset_stream_options_serialize_to_an_empty_object() {
        let options = ChatCompletionStreamOptions {
            include_usage: None,
            include_obfuscation: None,
        };
        assert_eq!(
            serde_json::to_string(&options).expect("stream options serialize"),
            "{}"
        );
    }
}

#[cfg(test)]
mod run_goes_through_chat_request {
    use std::sync::{Arc, Mutex};

    use async_openai::{
        error::OpenAIError,
        types::chat::{
            ChatCompletionResponseStream, CreateChatCompletionRequest, CreateChatCompletionResponse,
        },
    };
    use async_trait::async_trait;
    use llms::chat::{Chat, Result as ChatResult, nsql::SqlGeneration};

    use super::ChatWrapper;

    /// Records each chat request and answers it with "ok". Its own `run` panics, so a
    /// wrapper that delegates `run` to it fails the test.
    #[derive(Default)]
    struct Inner {
        requests: Mutex<Vec<CreateChatCompletionRequest>>,
    }

    #[async_trait]
    impl Chat for Inner {
        fn as_sql(&self) -> Option<&dyn SqlGeneration> {
            None
        }

        async fn run(&self, _prompt: String) -> ChatResult<Option<String>> {
            panic!("ChatWrapper::run must call its own chat_request, which records metrics");
        }

        async fn chat_stream(
            &self,
            _req: CreateChatCompletionRequest,
        ) -> Result<ChatCompletionResponseStream, OpenAIError> {
            unimplemented!()
        }

        async fn chat_request(
            &self,
            req: CreateChatCompletionRequest,
        ) -> Result<CreateChatCompletionResponse, OpenAIError> {
            self.requests.lock().expect("lock").push(req);
            Ok(serde_json::from_value(serde_json::json!({
                "id": "chatcmpl-1",
                "object": "chat.completion",
                "created": 0,
                "model": "provider-model",
                "choices": [{
                    "index": 0,
                    "message": { "role": "assistant", "content": "ok" },
                    "finish_reason": "stop"
                }],
                "usage": { "prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4 }
            }))
            .expect("a valid chat completion response"))
        }
    }

    #[tokio::test]
    async fn run_sends_a_request_named_for_the_public_model() {
        let inner = Arc::new(Inner::default());
        let wrapper = ChatWrapper::new(Arc::clone(&inner) as Arc<dyn Chat>, "gpt5mini", None);

        let output = wrapper.run("hello".to_string()).await.expect("run");

        assert_eq!(output.as_deref(), Some("ok"));
        let requests = inner.requests.lock().expect("lock").clone();
        assert_eq!(requests.len(), 1);
        // The `model` metric label comes from the request.
        assert_eq!(requests[0].model, "gpt5mini");
    }
}
