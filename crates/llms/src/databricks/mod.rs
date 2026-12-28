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
use runtime_rate_control::RateController;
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
    openai::embed::{default_retry_strategy, embed_in_batches, embedding_error},
};

/// The path of a serving endpoint's invocations, relative to the client's base URL.
const INVOCATIONS_PATH: &str = "/invocations";

/// The most texts Databricks accepts in one embedding request. It refuses more with
/// `Input embeddings size is too large, exceeding 150 limit for databricks-gte-large-en`.
const MAX_EMBEDDING_INPUTS: usize = 150;

/// The most embedding requests a model has in flight, the same as the default of a Databricks
/// chat model's `max_concurrency`.
const MAX_CONCURRENT_EMBEDDING_REQUESTS: usize = 10;

/// [`Databricks`] is provides both [`Chat`] and [`Embed`] capabilities for Databricks models.
pub struct Databricks {
    pub model: String,
    client: Client<HostedModelConfig>,
    /// Keeps the HTTP status and the message of a refusal, whose Databricks body
    /// (`{"error_code": "...", "message": "..."}`) `async-openai` does not read.
    embedding_client: Client<HostedModelConfig>,
    embedding_rate_controller: Arc<RateController>,
    health_check: HealthCheck,

    // Shared embeddings cache
    cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
}
impl Databricks {
    fn try_new(
        model: &str,
        config: HostedModelConfig,
        health_check: HealthCheck,
    ) -> Result<Self, OpenAIError> {
        Ok(Self {
            model: model.to_string(),
            embedding_client: crate::error_body::client(
                config.clone(),
                crate::error_body::read_refusal,
            ),
            embedding_rate_controller: RateController::builder()
                .with_max_concurrent_requests(MAX_CONCURRENT_EMBEDDING_REQUESTS)
                .build(),
            client: crate::provider::client_without_retry(config)?,
            health_check,
            cache: None,
        })
    }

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

/// A Databricks model served at `endpoint` that authenticates with a personal access token.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]).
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

    Databricks::try_new(model, cfg, HealthCheck::Required)
}

/// A Databricks model served at `endpoint` that authenticates with the current token of
/// `token_provider`.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]).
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

    Databricks::try_new(model, cfg, health_check)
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
                        Item = Result<DatabricksCreateChatCompletionStreamResponse, OpenAIError>,
                    > + Send,
            >,
        > = self
            .client
            .chat()
            .path(INVOCATIONS_PATH)?
            .create_stream_byot(altered_req)
            .await?;
        Ok(Box::pin(stream.map_ok(Into::into)))
    }

    async fn chat_request(
        &self,
        req: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse, OpenAIError> {
        // Must use `create_byot` with the invocations path to avoid concatenation of
        // `chat/completions`.
        self.client
            .chat()
            .path(INVOCATIONS_PATH)?
            .create_byot(self.alter_request_body(req, false)?)
            .await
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
            .embedding_client
            .embeddings()
            .path(INVOCATIONS_PATH)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
            .context(FailedToCreateEmbeddingSnafu)?
            .create_byot(req.clone())
            .await
            .map_err(embedding_error)?;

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
        let client = Arc::new(self.embedding_client.clone());
        embed_in_batches(
            self,
            &input,
            &self.model,
            MAX_EMBEDDING_INPUTS,
            &default_retry_strategy(),
            &self.embedding_rate_controller,
            |req| {
                let client = Arc::clone(&client);
                async move {
                    let response: CreateEmbeddingResponse = client
                        .embeddings()
                        .path(INVOCATIONS_PATH)?
                        .create_byot(req)
                        .await?;
                    Ok(response.data)
                }
            },
        )
        .await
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
        Databricks::try_new("model", config, HealthCheck::Required).expect("the client builds")
    }

    /// The refusal of a Foundation Model embedding endpoint for more than 150 inputs.
    const TOO_MANY_INPUTS: &str =
        "Input embeddings size is too large, exceeding 150 limit for databricks-gte-large-en";

    /// An endpoint that embeds up to 150 texts a request as `[the number each text holds]`, and
    /// refuses the first `throttled` requests with HTTP 429.
    async fn embedding_endpoint(throttled: u64) -> MockServer {
        let server = MockServer::start().await;
        if throttled > 0 {
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(429).set_body_json(json!({
                    "error_code": "REQUEST_LIMIT_EXCEEDED",
                    "message": "REQUEST_LIMIT_EXCEEDED: Exceeded workspace rate limit",
                })))
                .up_to_n_times(throttled)
                .with_priority(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .and(path("/serving-endpoints/model/invocations"))
            .respond_with(|request: &wiremock::Request| {
                let body: Value = request.body_json().expect("a JSON body");
                let texts = body["input"].as_array().expect("a list of texts");
                if texts.len() > 150 {
                    return ResponseTemplate::new(400).set_body_json(
                        json!({"error_code": "BAD_REQUEST", "message": TOO_MANY_INPUTS}),
                    );
                }
                // Last text first: `index` says which text a vector belongs to.
                let data: Vec<Value> = texts
                    .iter()
                    .enumerate()
                    .rev()
                    .map(|(index, text)| {
                        let number: f32 = text
                            .as_str()
                            .and_then(|t| t.parse().ok())
                            .expect("a number");
                        json!({"object": "embedding", "index": index, "embedding": [number]})
                    })
                    .collect();
                ResponseTemplate::new(200).set_body_json(json!({
                    "object": "list",
                    "model": "model",
                    "data": data,
                    "usage": {"prompt_tokens": 1, "total_tokens": 1},
                }))
            })
            .mount(&server)
            .await;
        server
    }

    fn numbers(count: u16) -> (EmbeddingInput, Vec<Vec<f32>>) {
        (
            EmbeddingInput::StringArray((0..count).map(|n| n.to_string()).collect()),
            (0..count).map(|n| vec![f32::from(n)]).collect(),
        )
    }

    async fn requests(server: &MockServer) -> usize {
        server.received_requests().await.expect("recorded").len()
    }

    #[tokio::test]
    async fn texts_are_sent_in_requests_the_endpoint_accepts() {
        for (count, expected_requests) in [(150, 1), (151, 2), (1000, 7)] {
            let server = embedding_endpoint(0).await;
            let (input, expected) = numbers(count);
            let vectors = model_at(&server)
                .embed(input)
                .await
                .unwrap_or_else(|e| panic!("{count} texts: {e}"));
            assert_eq!(*vectors, expected, "{count} texts");
            assert_eq!(requests(&server).await, expected_requests, "{count} texts");
        }
    }

    #[tokio::test]
    async fn a_rate_limited_request_is_sent_again() {
        let server = embedding_endpoint(1).await;
        let (input, expected) = numbers(3);
        let vectors = model_at(&server)
            .embed(input)
            .await
            .expect("the endpoint accepts the second request");
        assert_eq!(*vectors, expected);
        assert_eq!(requests(&server).await, 2);
    }

    /// One request answered with a vector too few and the next with one too many hold as many
    /// vectors as there are texts, but not each text's own.
    #[tokio::test]
    async fn a_request_answered_with_another_number_of_vectors_is_an_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(|request: &wiremock::Request| {
                let body: Value = request.body_json().expect("a JSON body");
                let texts = body["input"].as_array().expect("a list of texts").len();
                let vectors = if texts == 150 { 149 } else { 2 };
                let data: Vec<Value> = (0..vectors)
                    .map(|index| json!({"object": "embedding", "index": index, "embedding": [0.1]}))
                    .collect();
                ResponseTemplate::new(200).set_body_json(json!({
                    "object": "list",
                    "model": "model",
                    "data": data,
                    "usage": {"prompt_tokens": 1, "total_tokens": 1},
                }))
            })
            .mount(&server)
            .await;
        let (input, _) = numbers(151);
        let error = model_at(&server)
            .embed(input)
            .await
            .expect_err("the vectors cannot be matched to the texts")
            .to_string();
        assert!(
            error.contains("returned 149 vectors for 150 inputs"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_rate_limited_client_request_is_named_a_rate_limit() {
        let server = embedding_endpoint(1).await;
        let error = model_at(&server)
            .embed_request(CreateEmbeddingRequest {
                model: "model".to_string(),
                input: numbers(3).0,
                encoding_format: None,
                user: None,
                dimensions: None,
            })
            .await
            .expect_err("a client's own request is sent once");
        assert!(
            matches!(error, crate::embeddings::Error::RateLimited { .. }),
            "{error:?}"
        );
        assert_eq!(requests(&server).await, 1);
    }

    #[tokio::test]
    async fn a_refused_text_fails_once_with_the_message_of_the_endpoint() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(
                    json!({"error_code": "BAD_REQUEST", "message": TOO_MANY_INPUTS}),
                ),
            )
            .expect(1)
            .mount(&server)
            .await;
        let (input, _) = numbers(3);
        let error = model_at(&server)
            .embed(input)
            .await
            .expect_err("the endpoint refuses it")
            .to_string();
        assert!(error.contains(TOO_MANY_INPUTS), "{error}");
        assert!(!error.contains("deserialize"), "{error}");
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
