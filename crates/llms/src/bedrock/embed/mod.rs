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

use crate::bedrock::BedrockClient;
use crate::bedrock::embed::cohere::{
    CohereConfig, CohereEmbedRequest, CohereEmbedResponse, CohereEmbeddingInputType,
    CohereEmbeddingTruncate, CohereEmbeddingType,
};
use crate::bedrock::embed::nova::{
    NOVA_MULTIMODAL_EMBED_V2, NovaConfig, NovaEmbedRequest, NovaEmbedResponse,
    NovaEmbeddingPurpose, NovaTruncationMode,
};
use crate::bedrock::embed::titan::{
    TITAN_TEXT_EMBED_V2, TitanConfig, TitanEmbedRequest, TitanEmbedResponse,
};

use crate::embeddings::{
    Embed, Error as EmbedError, FailedToCreateEmbeddingSnafu, FailedToPrepareInputSnafu,
    Result as EmbedResult, encode_embedding,
};
use async_openai::types::embeddings::{
    CreateEmbeddingRequest, CreateEmbeddingResponse, Embedding, EmbeddingInput, EmbeddingUsage,
};
use async_trait::async_trait;
use aws_sdk_bedrockruntime::types::error::ThrottlingException as BedrockThrottlingException;
use cache::CacheProvider;
use cache::key::CacheKey;
use cache::result::embeddings::CachedEmbeddingResult;
use serde::Serialize;
use serde::de::DeserializeOwned;
use snafu::ResultExt;
use std::fmt::Debug;
use std::sync::Arc;
use tracing::warn;

pub mod cohere;
pub mod nova;
pub mod titan;

#[derive(Debug, Clone)]
pub struct BedrockEmbed<Rq, Rsp>
where
    Rq: Serialize + Sized,
    Rsp: DeserializeOwned,
{
    client: BedrockClient,
    config: Arc<dyn BedrockEmbeddingConfig<Rq, Rsp> + 'static>,

    // Shared embeddings cache
    cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
}

#[must_use]
pub fn new_titan_v2(
    client: BedrockClient,
    normalize: bool,
    dimensions: u32,
) -> BedrockEmbed<TitanEmbedRequest, TitanEmbedResponse> {
    tracing::debug!(
        "Initializing Titan v2 embedder: normalize={normalize}, dimensions={dimensions}, rate_limit={:?}",
        client.rate_controller
    );

    let config = Arc::new(TitanConfig {
        model_name: TITAN_TEXT_EMBED_V2.to_string(),
        normalize,
        dimensions,
    }) as Arc<dyn BedrockEmbeddingConfig<TitanEmbedRequest, TitanEmbedResponse>>;

    BedrockEmbed::<TitanEmbedRequest, TitanEmbedResponse> {
        client,
        config,
        cache: None,
    }
}

#[must_use]
pub fn new_cohere(
    client: BedrockClient,
    model_name: String,
    truncate: CohereEmbeddingTruncate,
    input_type: CohereEmbeddingInputType,
    embedding_type: CohereEmbeddingType,
) -> BedrockEmbed<CohereEmbedRequest, CohereEmbedResponse> {
    tracing::debug!(
        "Initializing Cohere embedder: model_name={model_name}, truncate={truncate:?}, input_type={input_type}, embedding_type={embedding_type}, rate_limit={:?}",
        client.rate_controller
    );

    let config = Arc::new(CohereConfig {
        model_name,
        truncate,
        input_type,
        embedding_type,
    }) as Arc<dyn BedrockEmbeddingConfig<CohereEmbedRequest, CohereEmbedResponse>>;

    BedrockEmbed::<CohereEmbedRequest, CohereEmbedResponse> {
        client,
        config,
        cache: None,
    }
}

#[must_use]
pub fn new_text_only_nova_multimodal(
    client: BedrockClient,
    dimensions: u32,
    embedding_purpose: NovaEmbeddingPurpose,
    truncation_mode: NovaTruncationMode,
) -> BedrockEmbed<NovaEmbedRequest, NovaEmbedResponse> {
    tracing::debug!(
        "Initializing Nova multimodal embedder: dimensions={dimensions}, embedding_purpose={embedding_purpose:?}, truncation_mode={truncation_mode:?}, rate_limit={:?}",
        client.rate_controller
    );
    let config = Arc::new(NovaConfig {
        model_name: NOVA_MULTIMODAL_EMBED_V2.to_string(),
        dimensions,
        embedding_purpose,
        truncation_mode,
    }) as Arc<dyn BedrockEmbeddingConfig<NovaEmbedRequest, NovaEmbedResponse>>;

    BedrockEmbed::<NovaEmbedRequest, NovaEmbedResponse> {
        client,
        config,
        cache: None,
    }
}

impl<Rq, Rsp> BedrockEmbed<Rq, Rsp>
where
    Rq: Serialize + Sized + Debug,
    Rsp: DeserializeOwned,
{
    async fn embed_texts(&self, texts: Vec<String>) -> EmbedResult<(Vec<Vec<f32>>, u32)> {
        let mut estimated_tokens: u32 = texts
            .iter()
            .map(|t| u32::try_from(t.len()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| EmbedError::FailedToExtractEmbeddings {
                message: format!("Too many embeddings ({}) in single request", texts.len()),
            })?
            .into_iter()
            .sum();
        estimated_tokens = estimated_tokens.div_ceil(4); // Rough estimate: 4 characters per token + buffer
        let request_payloads = self.config.to_request_blobs(texts)?;

        if request_payloads.is_empty() {
            return Ok((Vec::new(), 0));
        }

        tracing::debug!(
            "Embedding requests look like: {:?}",
            request_payloads.first()
        );

        // join all requests, as the inner rate limit will manage concurrency
        let results = futures::future::try_join_all(
            request_payloads
                .into_iter()
                .map(|req| self.process_single_request(req)),
        )
        .await?;

        let (vectors, input_tokens_opt) = results.into_iter().fold(
            (Vec::new(), Some(0)),
            |(mut acc_vectors, acc_tokens), (vectors, tokens)| {
                acc_vectors.extend(vectors);
                (
                    acc_vectors,
                    match (acc_tokens, tokens) {
                        (Some(a), Some(b)) => Some(a + b),
                        _ => None,
                    },
                )
            },
        );

        Ok((vectors, input_tokens_opt.unwrap_or(estimated_tokens)))
    }

    async fn process_single_request(&self, req: Rq) -> EmbedResult<(Vec<Vec<f32>>, Option<u32>)> {
        let body = serde_json::to_string(&req)
            .boxed()
            .context(FailedToPrepareInputSnafu)?;

        let response = self
            .client
            .do_invoke(self.config.model_id().clone(), body)
            .await
            .map_err(|err| match err.downcast::<BedrockThrottlingException>() {
                Ok(e) => EmbedError::RateLimited { source: e },
                Err(e) => EmbedError::FailedToCreateEmbedding { source: e },
            })?;

        let response_body = response.body().as_ref();
        let response_obj = serde_json::from_slice(response_body)
            .boxed()
            .context(FailedToCreateEmbeddingSnafu)?;

        self.config.extract_embeddings(response_obj)
    }

    fn convert_input_to_texts(input: &EmbeddingInput) -> Vec<String> {
        match input {
            EmbeddingInput::String(text) => vec![text.clone()],
            EmbeddingInput::StringArray(texts) => texts.clone(),
            EmbeddingInput::ArrayOfIntegerArray(arrays) => {
                // Convert token arrays to string representation
                warn!(
                    "Converting token arrays to text representation for Bedrock models. This may not accurately represent the original text."
                );
                arrays
                    .iter()
                    .map(|tokens| {
                        tokens
                            .iter()
                            .map(std::string::ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(" ")
                    })
                    .collect()
            }
            EmbeddingInput::IntegerArray(tokens) => {
                // Convert single token array to string representation
                warn!(
                    "Converting token array to text representation for Bedrock models. This may not accurately represent the original text."
                );
                vec![
                    tokens
                        .iter()
                        .map(std::string::ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(" "),
                ]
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

/// [`BedrockEmbeddingConfig`] handles the model-specific request and response payloads expected by AWS Bedrock.
///
/// AWS Bedrock does not have a standard API interface for its models. For each model, or model family, a different API is exposed.
pub trait BedrockEmbeddingConfig<Rq: Serialize + Sized + Debug, Rsp: DeserializeOwned>:
    Debug + Sync + Send
{
    fn model_id(&self) -> &String;
    fn dimensions(&self) -> i32;

    /// For given text to embed, construct a set of request payloads (i.e. [`Blob`]) to provider to Bedrock runtime and return an estimated number of model tokens produced
    ///
    /// The token estimate will be used if [`Self::extract_embeddings`] cannot provide a token count from the response.
    fn to_request_blobs(&self, input_text: Vec<String>) -> EmbedResult<Vec<Rq>>;

    /// For responses content from AWS Bedrock, extract the embedding vectors and the number of tokens embedded.
    fn extract_embeddings(&self, resp: Rsp) -> EmbedResult<(Vec<Vec<f32>>, Option<u32>)>;
}

#[async_trait]
impl<Rq, Rsp> Embed for BedrockEmbed<Rq, Rsp>
where
    Rq: Serialize + Sized + Send + Sync + Debug,
    Rsp: DeserializeOwned + Send + Sync + Debug,
{
    fn cache(&self) -> Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>> {
        self.cache.as_ref().map(Arc::clone)
    }

    fn model_name(&self) -> Option<&str> {
        Some(self.config.model_id())
    }

    async fn embed_request(
        &self,
        req: CreateEmbeddingRequest,
    ) -> EmbedResult<Arc<CreateEmbeddingResponse>> {
        if let Some(cached) = self.get_cached_embed((&req).into()).await
            && let CachedEmbeddingResult::Response(response) = cached.as_ref()
        {
            return Ok(std::sync::Arc::clone(response));
        }

        let texts = Self::convert_input_to_texts(&req.input);

        let (vectors, num_tokens) = self.embed_texts(texts).await?;

        let format = req.encoding_format.clone().unwrap_or_default();
        let resp = CreateEmbeddingResponse {
            object: "list".to_string(),
            model: req.model.clone(),
            data: vectors
                .into_iter()
                .enumerate()
                .map(|(i, emb)| Embedding {
                    #[expect(clippy::cast_possible_truncation)]
                    index: i as u32,
                    object: "embedding".to_string(),
                    embedding: encode_embedding(&format, emb),
                })
                .collect(),
            usage: EmbeddingUsage {
                prompt_tokens: num_tokens,
                total_tokens: num_tokens,
            },
        };

        let resp = std::sync::Arc::new(resp);
        self.put_cached_embed(
            (&req).into(),
            CachedEmbeddingResult::Response(std::sync::Arc::clone(&resp)),
        )
        .await;

        Ok(resp)
    }

    async fn embed(&self, input: EmbeddingInput) -> EmbedResult<Arc<Vec<Vec<f32>>>> {
        let cache_key: Option<CacheKey> = self.embedding_input_cache_key(&input);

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

        let texts = Self::convert_input_to_texts(&input);

        let num_items = texts.len();

        let start = std::time::Instant::now();

        if texts.is_empty() {
            tracing::debug!("Embedding input is empty, returning empty vector");
            return Ok(std::sync::Arc::new(vec![]));
        }

        let (vectors, _num_tokens) = self.embed_texts(texts).await.boxed().map_err(|err| {
            match err.downcast::<EmbedError>() {
                Ok(embed_err) => *embed_err,
                Err(err) => EmbedError::FailedToCreateEmbedding { source: err },
            }
        })?;

        let duration = start.elapsed();
        tracing::debug!(
            "Embedding completed in {duration:?} for {num_items} records using model {}",
            self.config.model_id()
        );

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

    fn size(&self) -> i32 {
        self.config.dimensions()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_bedrockruntime::config::{
        BehaviorVersion, Credentials, Region, retry::RetryConfig,
    };
    use governor::Quota;
    use runtime_rate_control::RateController;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use util::fibonacci_backoff::FibonacciBackoffBuilder;

    /// A client of a local server that gives every request `response`, and that never retries.
    async fn client(response: String, rate_controller: Arc<RateController>) -> BedrockClient {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let url = format!("http://{}", server.local_addr().expect("bound address"));
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = server.accept().await {
                let mut request = [0; 8192];
                let _ = socket.read(&mut request).await;
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        let config = aws_sdk_bedrockruntime::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("id", "secret", None, None, "test"))
            .retry_config(RetryConfig::disabled())
            .endpoint_url(url)
            .build();
        BedrockClient {
            client: Arc::new(aws_sdk_bedrockruntime::Client::from_conf(config)),
            retry_strategy: FibonacciBackoffBuilder::new().max_retries(Some(0)).build(),
            rate_controller,
        }
    }

    fn response(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    /// `/v1/embeddings` answers 429 for `RateLimited` and 500 for any error that wraps it.
    #[tokio::test]
    async fn a_request_bedrock_keeps_throttling_fails_as_rate_limited() {
        let throttled = response(
            "429 Too Many Requests\r\nx-amzn-errortype: ThrottlingException",
            r#"{"message":"Too many requests"}"#,
        );
        let client = client(throttled, crate::openai::default_rate_controller()).await;
        let error = new_titan_v2(client, true, 256)
            .embed_request(CreateEmbeddingRequest {
                input: EmbeddingInput::String("hello".to_string()),
                ..Default::default()
            })
            .await
            .expect_err("Bedrock throttles every request");
        assert!(matches!(error, EmbedError::RateLimited { .. }), "{error:?}");
    }

    /// Three texts are three Titan requests, which a limit of three an hour allows at once.
    #[tokio::test]
    async fn a_request_counts_once_against_the_rate_limit() {
        let rate_controller = RateController::builder()
            .add_quota(Quota::per_hour(
                std::num::NonZeroU32::new(3).expect("not zero"),
            ))
            .build();
        let embedded = response("200 OK", r#"{"embedding":[1.0],"inputTextTokenCount":1}"#);
        let model = new_titan_v2(client(embedded, rate_controller).await, true, 256);
        let texts = ["one", "two", "three"].map(String::from).to_vec();
        let vectors = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            model.embed(EmbeddingInput::StringArray(texts)),
        )
        .await
        .expect("no request waits for the limit")
        .expect("the server answers");
        assert_eq!(*vectors, vec![vec![1.0]; 3]);
    }
}
