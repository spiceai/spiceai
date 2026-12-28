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

//! Databricks LLM provider.

#![allow(clippy::missing_errors_doc)]

mod chat_response;
mod list_models;

pub use list_models::DatabricksModelLister;

use async_openai::{
    Client,
    error::OpenAIError,
    traits::RequestOptionsBuilder,
    types::chat::{
        ChatChoiceStream, ChatCompletionRequestMessage, ChatCompletionRequestUserMessage,
        ChatCompletionRequestUserMessageContent, ChatCompletionResponseStream, ChatCompletionTools,
        CompletionTokensDetails, CompletionUsage, CreateChatCompletionRequest,
        CreateChatCompletionResponse, CreateChatCompletionStreamResponse, PromptTokensDetails,
        ServiceTierResponse,
    },
    types::embeddings::{CreateEmbeddingRequest, CreateEmbeddingResponse, EmbeddingInput},
};
use async_trait::async_trait;
use cache::{CacheProvider, result::embeddings::CachedEmbeddingResult};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use snafu::ResultExt;
use std::sync::Arc;
use token_provider::TokenProvider;
use tracing::Instrument;

use crate::{
    HealthCheck,
    chat::{Chat, nsql::SqlGeneration},
    config::{GenericAuthMechanism, HostedModelConfig},
    embeddings::{Embed, FailedToCreateEmbeddingSnafu, HealthCheckSnafu, Result},
};

use chat_response::{FinalUsage, Flattened};

/// The path of a serving endpoint's invocations, relative to the client's base URL.
const INVOCATIONS_PATH: &str = "/invocations";

/// [`Databricks`] is provides both [`Chat`] and [`Embed`] capabilities for Databricks models.
pub struct Databricks {
    pub model: String,
    client: Client<HostedModelConfig>,
    health_check: HealthCheck,

    // Shared embeddings cache
    cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
}
impl Databricks {
    /// Changes to `req` to accomodate Databricks not being `OpenAI` compatible.
    fn alter_request(&self, mut req: CreateChatCompletionRequest) -> CreateChatCompletionRequest {
        req.model.clone_from(&self.model);
        req.stream_options = None; // Not supported by Databricks.
        crate::chat::drop_earlier_reasoning(&mut req.messages);
        // Databricks should set Option::None parameters to a schema with no inputs, but doesn't.
        // Must be done explicitly.
        if let Some(ref mut tools) = req.tools {
            for t in tools.iter_mut() {
                if let ChatCompletionTools::Function(func_tool) = t {
                    if func_tool.function.parameters.is_none() {
                        func_tool.function.parameters.replace(json!(
                            {
                                "$schema": "http://json-schema.org/draft-07/schema#",
                                "properties": {},
                                "required": [],
                                "title": "",
                                "type": "object"
                            }
                        ));
                    }

                    // For tools that want to have Uint as inputs, they will set `minimum=0`.
                    // This is valid JSON schema, but not supported in Databricks.
                    if let Some(Some(serde_json::Value::Object(properties))) = func_tool
                        .function
                        .parameters
                        .as_mut()
                        .map(|v| v.get_mut("properties"))
                    {
                        for (_field, value) in properties.iter_mut() {
                            if let Some(Value::String(value_type)) = value.get("type") {
                                if value_type != "integer" {
                                    continue;
                                }
                                if let Some(value_map) = value.as_object_mut() {
                                    value_map.remove("minimum");
                                }
                            }
                        }
                    }
                }
            }
        }
        req
    }

    fn alter_request_body(
        &self,
        req: CreateChatCompletionRequest,
        stream: bool,
    ) -> Result<Value, OpenAIError> {
        let mut req = self.alter_request(req);
        let prompt_cache_requested = req.prompt_cache_key.take().is_some();
        req.stream = Some(stream);

        let mut body =
            serde_json::to_value(req).map_err(|e| OpenAIError::InvalidArgument(e.to_string()))?;
        if prompt_cache_requested {
            Self::add_prompt_cache_control(&mut body);
        }
        Ok(body)
    }

    fn add_prompt_cache_control(body: &mut Value) {
        let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) else {
            return;
        };
        for message in messages.iter_mut().rev() {
            let Some(content) = message.get_mut("content") else {
                continue;
            };

            match content {
                Value::String(text) if !text.is_empty() => {
                    let text = std::mem::take(text);
                    *content = json!([{ "type": "text", "text": text, "cache_control": { "type": "ephemeral" } }]);
                    return;
                }
                Value::Array(parts) => {
                    if let Some(Value::Object(part)) = parts
                        .iter_mut()
                        .rev()
                        .find(|part| part.get("text").is_some())
                    {
                        part.insert("cache_control".to_string(), json!({ "type": "ephemeral" }));
                        return;
                    }
                }
                _ => {}
            }
        }
    }

    #[must_use]
    pub fn set_cache(
        mut self,
        cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
    ) -> Self {
        self.cache = cache;
        self
    }
}

/// A client that keeps the HTTP status and message of a refusal, whose body
/// (`{"error_code": "...", "message": "..."}`) `async-openai` does not read.
fn client(config: HostedModelConfig) -> Client<HostedModelConfig> {
    crate::error_body::client(config, crate::error_body::read_refusal)
}

/// A Databricks model served at `endpoint` that authenticates with a personal access token.
///
/// # Errors
///
/// None at present.
pub fn from_access_token(
    endpoint: &str,
    model: &str,
    access_token: &str,
    user_agent: Option<&'static str>,
) -> Result<Databricks, async_openai::error::OpenAIError> {
    let mut cfg = HostedModelConfig::from_url(
        format!("https://token:{access_token}@{endpoint}/serving-endpoints/{model}").as_str(),
    );

    if let Some(user_agent) = user_agent {
        cfg = cfg.with_header("user-agent", user_agent);
    }

    Ok(Databricks {
        model: model.to_string(),
        client: client(cfg),
        health_check: HealthCheck::Required,
        cache: None,
    })
}

/// A Databricks model served at `endpoint` that authenticates with the current token of
/// `token_provider`.
///
/// # Errors
///
/// None at present.
pub fn from_token_provider(
    endpoint: &str,
    model: &str,
    token_provider: Arc<dyn TokenProvider>,
    user_agent: Option<&'static str>,
    health_check: HealthCheck,
) -> Result<Databricks, async_openai::error::OpenAIError> {
    let mut cfg = HostedModelConfig::from_url(
        format!("https://{endpoint}/serving-endpoints/{model}").as_str(),
    )
    .with_auth(GenericAuthMechanism::from_bearer_token_provider(
        token_provider,
    ));

    if let Some(user_agent) = user_agent {
        cfg = cfg.with_header("user-agent", user_agent);
    }

    Ok(Databricks {
        model: model.to_string(),
        client: client(cfg),
        health_check,
        cache: None,
    })
}

#[derive(Debug, Deserialize, Clone, PartialEq, Serialize)]
pub struct DatabricksCreateChatCompletionStreamResponse {
    /// The same as [`CreateChatCompletionStreamResponse`]
    pub id: String,
    pub choices: Vec<ChatChoiceStream>,
    pub created: u32,
    pub model: String,
    pub service_tier: Option<ServiceTierResponse>,
    pub system_fingerprint: Option<String>,
    pub object: String,

    /// Usage is different in Databricks
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<DatabricksCompletionUsage>,
}

impl From<DatabricksCreateChatCompletionStreamResponse> for CreateChatCompletionStreamResponse {
    fn from(val: DatabricksCreateChatCompletionStreamResponse) -> Self {
        let DatabricksCreateChatCompletionStreamResponse {
            id,
            choices,
            created,
            model,
            service_tier,
            system_fingerprint,
            object,
            usage,
        } = val;
        #[expect(deprecated)]
        let resp = CreateChatCompletionStreamResponse {
            id,
            choices,
            created,
            model,
            service_tier,
            system_fingerprint,
            object,
            usage: usage.map(Into::into),
        };
        resp
    }
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct DatabricksCompletionUsage {
    pub prompt_tokens: Option<u32>,
    pub completion_tokens: Option<u32>,
    pub total_tokens: Option<u32>,
    pub prompt_tokens_details: Option<PromptTokensDetails>,
    pub completion_tokens_details: Option<CompletionTokensDetails>,
}

impl From<DatabricksCompletionUsage> for CompletionUsage {
    fn from(val: DatabricksCompletionUsage) -> Self {
        CompletionUsage {
            prompt_tokens: val.prompt_tokens.unwrap_or_default(),
            completion_tokens: val.completion_tokens.unwrap_or_default(),
            total_tokens: val.total_tokens.unwrap_or_default(),
            prompt_tokens_details: val.prompt_tokens_details,
            completion_tokens_details: val.completion_tokens_details,
        }
    }
}

#[async_trait]
impl Chat for Databricks {
    fn as_sql(&self) -> Option<&dyn SqlGeneration> {
        None
    }

    /// [`Databricks`] doesn't support `max_completion_tokens`. Must define own health function.
    #[expect(deprecated)]
    async fn health(&self) -> super::chat::Result<()> {
        if matches!(self.health_check, HealthCheck::Skip) {
            return Ok(());
        }

        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "health", input = "health");

        if let Err(e) = self
            .chat_request(CreateChatCompletionRequest {
                // Cannot be set too low. Some providers will error if it cannot complete in < `max_tokens`.
                max_tokens: Some(100),
                messages: vec![ChatCompletionRequestMessage::User(
                    ChatCompletionRequestUserMessage {
                        name: None,
                        content: ChatCompletionRequestUserMessageContent::Text("ping.".to_string()),
                    },
                )],
                ..Default::default()
            })
            .instrument(span.clone())
            .await
        {
            tracing::error!(target: "task_history", parent: &span, "{e}");
            return Err(super::chat::Error::HealthCheckError {
                source: Box::new(e),
            });
        }
        Ok(())
    }

    async fn chat_stream(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<ChatCompletionResponseStream, OpenAIError> {
        // Must use `create_stream_byot` with custom response type to handle Databricks-specific format.
        let altered_req = self.alter_request_body(req, true)?;
        let stream: std::pin::Pin<
            Box<
                dyn futures::Stream<
                        Item = Result<
                            Flattened<DatabricksCreateChatCompletionStreamResponse>,
                            OpenAIError,
                        >,
                    > + Send,
            >,
        > = self
            .client
            .chat()
            .path(INVOCATIONS_PATH)?
            .create_stream_byot(altered_req)
            .await?;
        Ok(Box::pin(FinalUsage::new(
            stream.map_ok(|Flattened(chunk)| chunk.into()),
        )))
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        // Must use `create_byot` with the invocations path to avoid concatenation of
        // `chat/completions`.
        let Flattened(response) = self
            .client
            .chat()
            .path(INVOCATIONS_PATH)?
            .create_byot(self.alter_request_body(req, false)?)
            .await?;
        Ok(response)
    }
}

#[async_trait]
impl Embed for Databricks {
    fn cache(&self) -> Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>> {
        self.cache.as_ref().map(Arc::clone)
    }

    fn model_name(&self) -> Option<&str> {
        Some(self.model.as_str())
    }

    async fn health(&self) -> super::embeddings::Result<()> {
        if matches!(self.health_check, HealthCheck::Skip) {
            return Ok(());
        }

        self.embed(EmbeddingInput::String("health".to_string()))
            .await
            .boxed()
            .context(HealthCheckSnafu)?;

        Ok(())
    }

    async fn embed_request(
        &self,
        req: CreateEmbeddingRequest,
    ) -> Result<Arc<CreateEmbeddingResponse>> {
        if let Some(cached) = self.get_cached_embed((&req).into()).await
            && let CachedEmbeddingResult::Response(response) = cached.as_ref()
        {
            return Ok(std::sync::Arc::clone(response));
        }

        // Must use `create_byot` with the invocations path to avoid concatenation of `/embeddings`.
        let response: CreateEmbeddingResponse = self
            .client
            .embeddings()
            .path(INVOCATIONS_PATH)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
            .context(FailedToCreateEmbeddingSnafu)?
            .create_byot(req.clone())
            .await
            .boxed()
            .context(FailedToCreateEmbeddingSnafu)?;

        let response = std::sync::Arc::new(response);
        self.put_cached_embed(
            (&req).into(),
            CachedEmbeddingResult::Response(std::sync::Arc::clone(&response)),
        )
        .await;

        Ok(response)
    }

    fn size(&self) -> i32 {
        -1
    }

    async fn embed(&self, input: EmbeddingInput) -> Result<Arc<Vec<Vec<f32>>>> {
        let cache_key = self.embedding_input_cache_key(&input);

        let cached_response = if let Some(key) = cache_key {
            self.get_cached_embed(key).await
        } else {
            None
        };

        if let Some(cached) = cached_response
            && let CachedEmbeddingResult::Vector(vectors) = cached.as_ref()
        {
            return Ok(std::sync::Arc::clone(vectors));
        }

        let resp = self
            .embed_request(CreateEmbeddingRequest {
                model: self.model.clone(),
                input: input.clone(),
                encoding_format: None,
                user: None,
                dimensions: None,
            })
            .await
            .boxed()
            .context(FailedToCreateEmbeddingSnafu)?;

        // Consume the response: nothing else reads it, so a uniquely owned one
        // moves its embeddings rather than copying every dimension.
        let vectors: Vec<Vec<f32>> = std::sync::Arc::unwrap_or_clone(resp)
            .data
            .into_iter()
            .map(|emb| emb.embedding.into())
            .collect();

        let vectors = std::sync::Arc::new(vectors);
        if let Some(key) = cache_key {
            self.put_cached_embed(
                key,
                CachedEmbeddingResult::Vector(std::sync::Arc::clone(&vectors)),
            )
            .await;
        }

        Ok(vectors)
    }
}

impl std::fmt::Debug for Databricks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabricksEmbed")
            .field("inner", &self.client)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// A model that sends requests to `server`, as a serving endpoint named `model`.
    fn model_at(server: &MockServer) -> Databricks {
        let config =
            HostedModelConfig::from_url(&format!("{}/serving-endpoints/model", server.uri()))
                .with_bearer_token(Some("token"));
        Databricks {
            model: "model".to_string(),
            client: client(config),
            health_check: HealthCheck::Required,
            cache: None,
        }
    }

    async fn serve(server: &MockServer, body: &Value) {
        Mock::given(method("POST"))
            .and(path("/serving-endpoints/model/invocations"))
            .and(header("authorization", "Bearer token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn a_chat_model_calls_the_invocations_path_of_its_serving_endpoint() {
        let server = MockServer::start().await;
        serve(
            &server,
            &json!({
                "id": "chatcmpl-1",
                "object": "chat.completion",
                "created": 1,
                "model": "model",
                "choices": [{
                    "index": 0,
                    "finish_reason": "stop",
                    "message": {"role": "assistant", "content": "pong"},
                }],
            }),
        )
        .await;

        Chat::health(&model_at(&server))
            .await
            .expect("the health check reaches the serving endpoint");
    }

    #[tokio::test]
    async fn an_embedding_model_calls_the_invocations_path_of_its_serving_endpoint() {
        let server = MockServer::start().await;
        serve(
            &server,
            &json!({
                "object": "list",
                "model": "model",
                "data": [{"object": "embedding", "index": 0, "embedding": [0.1]}],
                "usage": {"prompt_tokens": 1, "total_tokens": 1},
            }),
        )
        .await;

        Embed::health(&model_at(&server))
            .await
            .expect("the health check reaches the serving endpoint");
    }

    /// The reply of a reasoning model in the shape of the Databricks API reference:
    /// <https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/api-reference>.
    fn reasoning_reply(content: &Value) -> Value {
        json!({
            "id": "msg_1",
            "object": "chat.completion",
            "created": 1,
            "model": "model",
            "choices": [{
                "index": 0,
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": content},
            }],
            "usage": {"prompt_tokens": 5, "completion_tokens": 7, "total_tokens": 12},
        })
    }

    fn request() -> CreateChatCompletionRequest {
        serde_json::from_value(json!({
            "model": "model",
            "messages": [{"role": "user", "content": "What is 17 + 25?"}],
        }))
        .expect("a chat request")
    }

    #[tokio::test]
    async fn a_reply_of_content_parts_gives_its_text_and_its_reasoning() {
        for (content, text, reasoning) in [
            (json!("42"), Some("42"), None),
            (Value::Null, None, None),
            (json!([]), None, None),
            (json!([{"type": "text", "text": "42"}]), Some("42"), None),
            (
                json!([
                    {"type": "reasoning", "summary": [
                        {"type": "summary_text", "text": "Add the tens, ", "signature": "c2ln"},
                        {"type": "summary_text", "text": "then the units.", "signature": "c2ln"},
                    ]},
                    {"type": "text", "text": "The sum "},
                    {"type": "text", "text": "is 42."},
                ]),
                Some("The sum is 42."),
                Some("Add the tens, then the units."),
            ),
            (
                json!([
                    {"type": "reasoning", "summary": [
                        {"type": "summary_encrypted_text", "data": "ZW5j"},
                    ]},
                    {"type": "text", "text": "42"},
                ]),
                Some("42"),
                None,
            ),
        ] {
            let server = MockServer::start().await;
            serve(&server, &reasoning_reply(&content)).await;

            let reply = model_at(&server)
                .chat_request(request())
                .await
                .unwrap_or_else(|e| panic!("{content} must be read: {e}"));

            let message = &reply.choices[0].message;
            assert_eq!(message.content.as_deref(), text, "{content}");
            assert_eq!(message.reasoning_content.as_deref(), reasoning, "{content}");
            assert_eq!(reply.usage.map(|u| u.total_tokens), Some(12), "{content}");
        }
    }

    #[tokio::test]
    async fn a_model_that_replies_in_content_parts_passes_its_health_check() {
        let server = MockServer::start().await;
        serve(
            &server,
            &reasoning_reply(&json!([
                {"type": "reasoning", "summary": [{"type": "summary_text", "text": "A ping."}]},
                {"type": "text", "text": "pong"},
            ])),
        )
        .await;

        Chat::health(&model_at(&server))
            .await
            .expect("the model loads");
    }

    #[tokio::test]
    async fn a_content_part_spice_cannot_represent_is_an_error() {
        for part in [
            json!({"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}}),
            json!({"type": "text"}),
            json!({"type": "reasoning"}),
            json!({"type": "reasoning", "summary": [{"type": "summary_text"}]}),
        ] {
            let server = MockServer::start().await;
            serve(
                &server,
                &reasoning_reply(&json!([{"type": "text", "text": "Here:"}, part])),
            )
            .await;

            let error = model_at(&server)
                .chat_request(request())
                .await
                .expect_err("the reply would be missing a part");
            assert!(
                matches!(error, OpenAIError::JSONDeserialize(..)),
                "{part}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn streamed_content_parts_give_their_text_and_their_reasoning() {
        let chunk = |delta: Value| {
            format!(
                "data: {}\n\n",
                json!({
                    "id": "msg_1", "object": "chat.completion.chunk", "created": 1, "model": "model",
                    "choices": [{"index": 0, "delta": delta, "finish_reason": null}],
                })
            )
        };
        let events = [
            chunk(json!({"role": "assistant", "content": [
                {"type": "reasoning", "summary": [{"type": "summary_text", "text": "Add."}]},
            ]})),
            chunk(json!({"content": [{"type": "text", "text": "The sum "}]})),
            chunk(json!({"content": "is 42."})),
            "data: [DONE]\n\n".to_string(),
        ]
        .concat();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/serving-endpoints/model/invocations"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(events, "text/event-stream"))
            .expect(1)
            .mount(&server)
            .await;

        let chunks: Vec<_> = model_at(&server)
            .chat_stream(request())
            .await
            .expect("the stream starts")
            .try_collect()
            .await
            .expect("every chunk is read");

        let deltas: Vec<_> = chunks
            .iter()
            .map(|chunk| {
                let delta = &chunk.choices[0].delta;
                (delta.content.as_deref(), delta.reasoning_content.as_deref())
            })
            .collect();
        assert_eq!(
            deltas,
            [
                (None, Some("Add.")),
                (Some("The sum "), None),
                (Some("is 42."), None),
            ]
        );
    }

    /// The stream is the one recorded in Databricks' own client, whose last usage is the answer's:
    /// <https://github.com/databricks/databricks-ai-bridge/blob/af7ddb9216f31ff6dc6bed7e7d8ee43e989170ca/integrations/langchain/tests/utils/chat_models.py>.
    #[tokio::test]
    async fn a_stream_reports_its_running_usage_once() {
        let texts = ["36939", "x", "8922.4", " = ", "329,511,111.6", ""];
        let events: String = texts
            .iter()
            .zip([20, 22, 24, 28, 30, 36])
            .map(|(text, completion)| {
                format!(
                    "data: {}\n\n",
                    json!({
                        "id": "chatcmpl_1", "object": "chat.completion.chunk", "created": 1, "model": "model",
                        "choices": [{
                            "index": 0,
                            "delta": {"role": "assistant", "content": text},
                            "finish_reason": if text.is_empty() { json!("stop") } else { Value::Null },
                        }],
                        "usage": {
                            "prompt_tokens": 30,
                            "completion_tokens": completion,
                            "total_tokens": 30 + completion,
                        },
                    })
                )
            })
            .collect();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(format!("{events}data: [DONE]\n\n"), "text/event-stream"),
            )
            .mount(&server)
            .await;

        let chunks: Vec<_> = model_at(&server)
            .chat_stream(request())
            .await
            .expect("the stream starts")
            .try_collect()
            .await
            .expect("every chunk is read");

        let received: Vec<_> = chunks
            .iter()
            .flat_map(|chunk| &chunk.choices)
            .filter_map(|choice| choice.delta.content.as_deref())
            .collect();
        assert_eq!(received, texts);
        let usages: Vec<_> = chunks
            .iter()
            .filter_map(|chunk| chunk.usage.as_ref())
            .map(|u| (u.prompt_tokens, u.completion_tokens, u.total_tokens))
            .collect();
        assert_eq!(usages, [(30, 36, 66)]);
        assert!(chunks.last().is_some_and(|chunk| chunk.usage.is_some()));
    }

    /// The error body is the one Databricks documents:
    /// <https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/limits>.
    #[tokio::test]
    async fn a_refused_chat_request_keeps_its_status_and_message() {
        for (status, code, kind) in [
            (400, "BAD_REQUEST", "invalid_request_error"),
            (403, "PERMISSION_DENIED", "permission_error"),
            (404, "RESOURCE_DOES_NOT_EXIST", "not_found_error"),
            (429, "REQUEST_LIMIT_EXCEEDED", "rate_limit_error"),
        ] {
            let server = MockServer::start().await;
            let message = format!("{code}: from Databricks");
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(status)
                        .set_body_json(json!({"error_code": code, "message": message})),
                )
                .expect(2)
                .mount(&server)
                .await;

            let model = model_at(&server);
            let refused = model.chat_request(request()).await.expect_err("refused");
            let stream_refused = model
                .chat_stream(request())
                .await
                .err()
                .expect("a refused stream does not start");

            for error in [refused, stream_refused] {
                let OpenAIError::ApiError(error) = error else {
                    panic!("{status}: {error:?}");
                };
                assert_eq!(error.message, message);
                assert_eq!(error.r#type.as_deref(), Some(kind));
            }
        }
    }

    #[test]
    fn prompt_cache_control_is_added_to_last_text_message() {
        let mut body = json!({
            "messages": [
                {"role": "system", "content": "Static instructions"},
                {"role": "user", "content": "Reusable context"}
            ]
        });

        Databricks::add_prompt_cache_control(&mut body);

        assert_eq!(
            body["messages"][1]["content"][0]["cache_control"],
            json!({ "type": "ephemeral" })
        );
    }

    #[test]
    fn prompt_cache_control_skips_trailing_non_text_content() {
        let mut body = json!({
            "messages": [
                {"role": "user", "content": "Reusable context"},
                {"role": "assistant", "content": [{"type": "tool_use", "id": "call_123"}]}
            ]
        });

        Databricks::add_prompt_cache_control(&mut body);

        assert_eq!(
            body["messages"][0]["content"][0]["cache_control"],
            json!({ "type": "ephemeral" })
        );
        assert!(body["messages"][1]["content"][0]["cache_control"].is_null());
    }
}
