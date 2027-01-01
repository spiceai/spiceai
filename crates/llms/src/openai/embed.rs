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
#![allow(clippy::missing_errors_doc)]
use async_openai::config::Config;
use async_openai::error::{ApiError, OpenAIError, WrappedError};
use bytes::Bytes;
use cache::CacheProvider;
use cache::result::embeddings::CachedEmbeddingResult;
use chat_api::ApiErrorKind;
use reqwest::StatusCode;
use runtime_rate_control::RateController;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Instant;
use util::fibonacci_backoff::{FibonacciBackoff, FibonacciBackoffBuilder};
use util::{RetryError, retry};

use chunking::{
    ArcSizer, ChunkSizer, Chunker, ChunkingConfig, RecursiveSplittingChunker, TokenizerWrapper,
};

use crate::embeddings::{
    Embed, Error as EmbedError, FailedToAcquireRateControllerPermitSnafu, Result as EmbedResult,
};
use async_openai::types::embeddings::{
    CreateEmbeddingRequest, CreateEmbeddingRequestArgs, CreateEmbeddingResponse, Embedding,
    EmbeddingInput,
};

use async_trait::async_trait;
use futures::future::try_join_all;
use snafu::ResultExt;
use tokenizers::Tokenizer;

use super::{Openai, default_rate_controller};

pub(crate) const TEXT_EMBED_3_SMALL: &str = "text-embedding-3-small";

pub const DEFAULT_EMBEDDING_MODEL: &str = TEXT_EMBED_3_SMALL;

fn default_retry_strategy() -> FibonacciBackoff {
    FibonacciBackoffBuilder::new().max_retries(Some(10)).build()
}

/// Embedding implementation for `OpenAI` compatible embedding models.
///
/// For non-OpenAI models, a [`Tokenizer`] can be provided to correctly size
/// chunks (instead of the default `OpenAI` BPE tokenizer).
pub struct OpenaiEmbed<C: Config + Clone> {
    pub inner: Openai<C>,
    pub chunk_sizer: Option<Arc<dyn ChunkSizer + Send + Sync>>,
    // Retry strategy for transient or throttling errors
    retry_strategy: FibonacciBackoff,

    // Rate limiter for requests
    rate_controller: Arc<RateController>,

    // Shared embeddings cache
    cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
}

impl<C: Config + Debug + Clone> std::fmt::Debug for OpenaiEmbed<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenaiEmbed")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<C: Config + Clone> OpenaiEmbed<C> {
    /// An embedding model that sends its requests as `inner` does.
    ///
    /// Classify an invalid input before `async-openai` discards the HTTP status.
    #[must_use]
    pub fn new(mut inner: Openai<C>, rate_controller: Option<Arc<RateController>>) -> Self {
        inner.client =
            crate::error_body::client(inner.client.config().clone(), read_embedding_error);
        Self {
            inner,
            chunk_sizer: None,
            retry_strategy: default_retry_strategy(),
            rate_controller: rate_controller.unwrap_or_else(default_rate_controller),
            cache: None,
        }
    }

    #[must_use]
    fn with_tokenizer(mut self, tokenizer: Arc<Tokenizer>) -> Self {
        self.chunk_sizer = Some(Arc::new(Into::<TokenizerWrapper>::into(tokenizer)));
        self
    }

    #[must_use]
    pub fn set_cache(
        mut self,
        cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
    ) -> Self {
        self.cache = cache;
        self
    }

    pub fn try_with_tokenizer_bytes(mut self, bytz: &Bytes) -> Result<Self, EmbedError> {
        let tokenizer = Tokenizer::from_bytes(bytz)
            .map_err(|e| EmbedError::FailedToCreateTokenizer { source: e })?;

        self = self.with_tokenizer(Arc::new(tokenizer));
        Ok(self)
    }
}

#[async_trait]
impl<C: Config + Sync + Send + Debug + Clone> Embed for OpenaiEmbed<C> {
    fn cache(&self) -> Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>> {
        self.cache.as_ref().map(Arc::clone)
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

        let outer_model = req.model.clone();
        let mut inner_req = req.clone();

        inner_req.model.clone_from(&self.inner.model);
        let permit = self
            .rate_controller
            .acquire()
            .await
            .context(FailedToAcquireRateControllerPermitSnafu)?;
        let mut resp = self
            .inner
            .client
            .embeddings()
            .create(inner_req)
            .await
            .map_err(|err| {
                if is_throttling_error(&err) {
                    EmbedError::RateLimited { source: err.into() }
                } else {
                    EmbedError::FailedToCreateEmbedding { source: err.into() }
                }
            })?;
        drop(permit);

        resp.model = outer_model;

        let resp = std::sync::Arc::new(resp);
        self.put_cached_embed(
            (&req).into(),
            CachedEmbeddingResult::Response(std::sync::Arc::clone(&resp)),
        )
        .await;

        Ok(resp)
    }

    async fn embed(&self, input: EmbeddingInput) -> EmbedResult<Arc<Vec<Vec<f32>>>> {
        // Batch requests to match OpenAI API limits: max_tokens_per_request and max array size.
        let embed_batches: Vec<EmbeddingInput> = chunk_embedding_input(&input);
        tracing::trace!(
            "OpenAI embedding input split into {} batches",
            embed_batches.len()
        );

        let request_batches_result: EmbedResult<Vec<CreateEmbeddingRequest>> = embed_batches
            .into_iter()
            .map(|batch| {
                CreateEmbeddingRequestArgs::default()
                    .model(self.inner.model.clone())
                    .input(batch)
                    .build()
                    .boxed()
                    .map_err(|source| EmbedError::FailedToPrepareInput { source })
            })
            .collect();

        let client_ref = Arc::new(self.inner.client.clone());

        let embed_futures: Vec<_> = request_batches_result?
            .into_iter()
            .map(|req| {
                let retry_strategy = self.retry_strategy.clone();
                let client = Arc::clone(&client_ref);
                let rate_controller = Arc::clone(&self.rate_controller);
                async move {
                    retry(retry_strategy, async || {
                        if let Some(cached) = self.get_cached_embed((&req).into()).await
                            && let CachedEmbeddingResult::Vector(vectors) = cached.as_ref() {
                                return Ok(std::sync::Arc::clone(vectors));
                            }

                        let permit = rate_controller.acquire().await.context(FailedToAcquireRateControllerPermitSnafu)?;
                        let start = Instant::now();

                        let data = client.embeddings().create_float(req.clone()).await
                            .map(|resp| {
                                let end = Instant::now();
                                drop(permit);
                                tracing::trace!("OpenAI embedding request completed in {:?}", end - start);
                                resp.data
                            })
                            .map_err(|err| {
                                if is_retriable_error(&err) {
                                    tracing::debug!(
                                        "OpenAI embedding model encountered a retriable server error: {err}. Backing off and retrying..."
                                    );

                                    if is_throttling_error(&err) {
                                        return RetryError::transient(EmbedError::RateLimited { source: err.into() });
                                    }

                                    return RetryError::transient(EmbedError::FailedToCreateEmbedding { source: err.into() });
                                }
                                tracing::debug!(
                                    "OpenAI embedding model encountered a non-retriable server error: {err}"
                                );
                                RetryError::permanent(EmbedError::FailedToCreateEmbedding { source: err.into() })
                            })?;

                        let embeddings = std::sync::Arc::new(vectors_in_input_order(data).map_err(RetryError::permanent)?);
                        self.put_cached_embed((&req).into(), CachedEmbeddingResult::Vector(std::sync::Arc::clone(&embeddings))).await;

                        Ok(embeddings)
                    })
                    .await
                }
            })
            .collect();

        let batches = try_join_all(embed_futures).await?;
        // A single batch is handed back as-is so the shared handle survives.
        // `try_from` gives the element back by value on the one-element case
        // and returns the vector otherwise, so no `expect` is needed.
        let batches = match <[_; 1]>::try_from(batches) {
            Ok([single]) => return Ok(single),
            Err(batches) => batches,
        };
        // Each batch that is not shared with the cache is moved out of its
        // `Arc` rather than copied vector by vector.
        let combined: Vec<Vec<f32>> = batches
            .into_iter()
            .flat_map(std::sync::Arc::unwrap_or_clone)
            .collect();
        Ok(std::sync::Arc::new(combined))
    }

    fn size(&self) -> i32 {
        match self.inner.model.as_str() {
            "text-embedding-3-large" => 3_072,
            "text-embedding-3-small" | "text-embedding-ada-002" => 1_536,
            _ => -1, // unreachable. If not a valid model, it won't create embeddings.
        }
    }

    fn chunker(&self, cfg: &ChunkingConfig<'_>) -> EmbedResult<Arc<dyn Chunker>> {
        match self.chunk_sizer {
            Some(ref sizer) => Ok(Arc::new(
                RecursiveSplittingChunker::try_new(cfg, Into::<ArcSizer>::into(Arc::clone(sizer)))
                    .boxed()
                    .map_err(|e| EmbedError::FailedToCreateChunker { source: e })?,
            )),
            None => Ok(Arc::new(
                RecursiveSplittingChunker::for_openai_model(&self.inner.model, cfg)
                    .map_err(|e| EmbedError::FailedToCreateChunker { source: e })?,
            )),
        }
    }
}

/// The vectors of one response, in the order of the texts they embed.
///
/// `index` is the position of a vector's text in the request, and an endpoint may answer in any
/// order. Some servers with the `OpenAI` API give every vector the same `index`, such as 0; that
/// says nothing about the order, so such a response is read in the order it arrived.
///
/// # Errors
///
/// Returns an error when the indexes do not give each vector a text of its own, because a vector
/// stored beside another row's text is a wrong result.
fn vectors_in_input_order(data: Vec<Embedding>) -> EmbedResult<Vec<Vec<f32>>> {
    if data.windows(2).all(|pair| pair[0].index == pair[1].index) {
        return Ok(data.into_iter().map(|d| d.embedding.into()).collect());
    }

    let count = data.len();
    let mut ordered: Vec<Option<Vec<f32>>> = vec![None; count];
    for Embedding {
        index, embedding, ..
    } in data
    {
        let slot = usize::try_from(index)
            .ok()
            .and_then(|i| ordered.get_mut(i))
            .filter(|slot| slot.is_none());
        let Some(slot) = slot else {
            return Err(EmbedError::FailedToCreateEmbedding {
                source: format!(
                    "the endpoint returned {count} vectors, and `index` {index} of one is repeated or out of range, so they cannot be matched to their texts. Verify that the model's endpoint numbers its vectors from 0 in the order of the inputs"
                )
                .into(),
            });
        };
        *slot = Some(embedding.into());
    }
    // `count` vectors each filled an empty slot of `count`, so none is left empty.
    Ok(ordered.into_iter().flatten().collect())
}

/// Some endpoints use `invalid_request_error` without a code for input errors,
/// key rotation and throttling alike, and Azure `OpenAI` names a rate limit
/// (`RateLimitReached`) or a timeout (`Timeout`) in a `code` of its own, without a
/// type. Only the HTTP status distinguishes them.
fn read_embedding_error(status: StatusCode, body: &[u8]) -> Option<ApiError> {
    let mut error = match status {
        StatusCode::PAYLOAD_TOO_LARGE | StatusCode::UNPROCESSABLE_ENTITY => {
            crate::error_body::read_refusal(status, body)?
        }
        StatusCode::REQUEST_TIMEOUT => {
            let mut error = crate::error_body::read_refusal(status, body)?;
            if ApiErrorKind::of(&error).is_none() {
                error.r#type = Some(ApiErrorKind::Unavailable.error_type().to_string());
            }
            error
        }
        StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED | StatusCode::TOO_MANY_REQUESTS => {
            let mut error = serde_json::from_slice::<WrappedError>(body).ok()?.error;
            match ApiErrorKind::of(&error) {
                Some(ApiErrorKind::InvalidRequest) if error.code.is_none() => {}
                // A `type` that names no kind can be permanent, as `billing_not_active` is.
                None if status == StatusCode::TOO_MANY_REQUESTS && error.r#type.is_none() => {}
                _ => return None,
            }
            error.r#type = Some(crate::error_body::error_type(status).to_string());
            error
        }
        _ => return None,
    };
    error
        .code
        .get_or_insert_with(|| status.as_str().to_string());
    Some(error)
}

fn is_retriable_error(err: &OpenAIError) -> bool {
    match err {
        OpenAIError::ApiError(api_err) => {
            // Supported error codes: https://platform.openai.com/docs/guides/error-codes/api-errors
            match ApiErrorKind::of(api_err) {
                // A key can become valid during rotation.
                Some(ApiErrorKind::Authentication) => api_err.code.as_deref() == Some("401"),
                Some(kind) => {
                    matches!(kind, ApiErrorKind::RateLimited | ApiErrorKind::Unavailable)
                }
                None => matches!(api_err.code.as_deref(), None | Some("429" | "500" | "503")),
            }
        }
        OpenAIError::JSONDeserialize(..) => true,
        OpenAIError::Reqwest(request) => {
            request.is_timeout()
                || request.is_connect()
                || request.is_request()
                || request.is_body()
                || matches!(
                    request.status(),
                    Some(
                        StatusCode::TOO_MANY_REQUESTS
                            | StatusCode::INTERNAL_SERVER_ERROR
                            | StatusCode::BAD_GATEWAY
                            | StatusCode::SERVICE_UNAVAILABLE
                            | StatusCode::GATEWAY_TIMEOUT
                    )
                )
        }
        _ => false,
    }
}

fn is_throttling_error(err: &OpenAIError) -> bool {
    match err {
        OpenAIError::ApiError(api_err) => {
            // Supported error codes: https://platform.openai.com/docs/guides/error-codes/api-errors
            match ApiErrorKind::of(api_err) {
                Some(kind) => kind == ApiErrorKind::RateLimited,
                None => matches!(api_err.code.as_deref(), Some("429")),
            }
        }
        OpenAIError::Reqwest(request) => {
            matches!(request.status(), Some(StatusCode::TOO_MANY_REQUESTS))
        }
        _ => false,
    }
}

// `OpenAPI` estimator counts utf-8 bytes as 0.25 tokens so max allowed string size is 1,200,000 bytes.
const MAX_BATCH_STR_BYTES: usize = 512 * 1024; // 512 KiB
const MAX_BATCH_SIZE: usize = 256; // set from https://github.com/spiceai/spiceai/issues/6743

/// Chunks embedding input to batches to be `OpenAI` API compliant: `<https://platform.openai.com/docs/api-reference/embeddings/create>`
///  - "any array must be 2048 dimensions or less"
///  - "maximum of 300,000 tokens summed across all inputs in a single request"
fn chunk_embedding_input(input: &EmbeddingInput) -> Vec<EmbeddingInput> {
    match input {
        EmbeddingInput::StringArray(items) => {
            let mut batches = Vec::new();
            let mut curr_batch = Vec::new();
            let mut curr_str_bytes = 0;

            for str in items {
                let str_bytes = str.len(); // `len` returns the length in bytes
                if (!curr_batch.is_empty())
                    && (curr_batch.len() >= MAX_BATCH_SIZE
                        || curr_str_bytes + str_bytes > MAX_BATCH_STR_BYTES)
                {
                    batches.push(EmbeddingInput::StringArray(curr_batch));
                    curr_batch = Vec::new();
                    curr_str_bytes = 0;
                }
                curr_batch.push(str.clone());
                curr_str_bytes += str_bytes;
            }

            if !curr_batch.is_empty() {
                batches.push(EmbeddingInput::StringArray(curr_batch));
            }

            batches
        }
        EmbeddingInput::ArrayOfIntegerArray(arr) => arr
            .chunks(MAX_BATCH_SIZE)
            .map(|chunk| EmbeddingInput::ArrayOfIntegerArray(chunk.to_vec()))
            .collect(),
        _ => vec![input.clone()],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_openai::types::embeddings::EmbeddingVector;

    /// Vectors with the given indexes, each `[index, position it arrived in]`.
    fn response(indexes: &[u32]) -> Vec<Embedding> {
        indexes
            .iter()
            .enumerate()
            .map(|(position, &index)| Embedding {
                index,
                object: "embedding".to_string(),
                #[expect(clippy::cast_precision_loss)]
                embedding: EmbeddingVector::Float(vec![index as f32, position as f32]),
            })
            .collect()
    }

    #[test]
    fn vectors_follow_the_index_of_their_text() {
        let vectors = vectors_in_input_order(response(&[2, 0, 1])).expect("a permutation");
        assert_eq!(
            vectors,
            vec![vec![0.0, 1.0], vec![1.0, 2.0], vec![2.0, 0.0]]
        );
        assert_eq!(
            vectors_in_input_order(vec![]).expect("no vectors"),
            Vec::<Vec<f32>>::new()
        );
    }

    #[test]
    fn vectors_without_an_index_keep_the_order_they_arrived_in() {
        let vectors = vectors_in_input_order(response(&[0, 0, 0])).expect("no index given");
        assert_eq!(
            vectors,
            vec![vec![0.0, 0.0], vec![0.0, 1.0], vec![0.0, 2.0]]
        );
        let vectors = vectors_in_input_order(response(&[1])).expect("one vector has one place");
        assert_eq!(vectors, vec![vec![1.0, 0.0]]);
    }

    #[test]
    fn vectors_that_match_no_text_are_refused() {
        for (indexes, named) in [
            (&[0, 1, 1][..], "`index` 1 "),
            (&[1, 2, 3], "`index` 3 "),
            (&[0, u32::MAX], "`index` 4294967295 "),
        ] {
            let err = vectors_in_input_order(response(indexes))
                .expect_err("indexes that are not a permutation")
                .to_string();
            assert!(err.contains(named), "{indexes:?}: {err}");
        }
    }

    /// The codes are the ones <https://platform.openai.com/docs/guides/error-codes> gives for
    /// HTTP 429: a rate limit clears by itself, an exhausted quota does not.
    #[test]
    fn a_rate_limit_is_retried_and_an_exhausted_quota_is_not() {
        let refusal = |code: &str| {
            OpenAIError::ApiError(ApiError {
                message: "refused".to_string(),
                r#type: None,
                param: None,
                code: Some(code.to_string()),
            })
        };
        let rate_limit = refusal("rate_limit_exceeded");
        assert!(is_retriable_error(&rate_limit));
        assert!(is_throttling_error(&rate_limit));
        let quota = refusal("insufficient_quota");
        assert!(!is_retriable_error(&quota));
        assert!(!is_throttling_error(&quota));
    }

    #[test]
    fn a_codeless_invalid_request_depends_on_the_http_status() {
        let body = br#"{"error":{"message":"refused","type":"invalid_request_error","code":null}}"#;
        for (status, kind, retry, throttle) in [
            (
                StatusCode::BAD_REQUEST,
                ApiErrorKind::InvalidRequest,
                false,
                false,
            ),
            (
                StatusCode::UNAUTHORIZED,
                ApiErrorKind::Authentication,
                true,
                false,
            ),
            (
                StatusCode::TOO_MANY_REQUESTS,
                ApiErrorKind::RateLimited,
                true,
                true,
            ),
        ] {
            let error = read_embedding_error(status, body).expect("classified response");
            assert_eq!(error.message, "refused");
            assert_eq!(error.code.as_deref(), Some(status.as_str()));
            assert_eq!(ApiErrorKind::of(&error), Some(kind));
            let error = OpenAIError::ApiError(error);
            assert_eq!(is_retriable_error(&error), retry, "{status}");
            assert_eq!(is_throttling_error(&error), throttle, "{status}");
        }
    }

    /// Azure `OpenAI` names a rate limit and a timeout in `code`, without a `type`.
    #[test]
    fn a_rate_limit_or_timeout_with_a_named_code_is_retried() {
        for (status, code, throttle) in [
            (StatusCode::TOO_MANY_REQUESTS, "RateLimitReached", true),
            (StatusCode::TOO_MANY_REQUESTS, "too_many_requests", true),
            (StatusCode::REQUEST_TIMEOUT, "Timeout", false),
        ] {
            let body = format!(r#"{{"error":{{"code":"{code}","message":"refused"}}}}"#);
            let error = read_embedding_error(status, body.as_bytes()).expect("classified response");
            assert_eq!(error.message, "refused");
            assert_eq!(error.code.as_deref(), Some(code));
            let error = OpenAIError::ApiError(error);
            assert!(is_retriable_error(&error), "{status} {code}");
            assert_eq!(is_throttling_error(&error), throttle, "{status} {code}");
        }

        let body = br#"{"error":{"code":"DeploymentNotFound","message":"refused"}}"#;
        assert!(read_embedding_error(StatusCode::NOT_FOUND, body).is_none());
        let body = br#"{"error":{"code":"billing_not_active","type":"billing_not_active","message":"refused"}}"#;
        assert!(read_embedding_error(StatusCode::TOO_MANY_REQUESTS, body).is_none());
        let body = br#"{"error":{"code":"BadRequest","message":"refused"}}"#;
        assert!(read_embedding_error(StatusCode::BAD_REQUEST, body).is_none());
    }

    #[test]
    fn a_quota_error_is_left_to_the_provider_even_at_http_429() {
        let body = br#"{"error":{"message":"refused","type":"invalid_request_error","code":"insufficient_quota"}}"#;
        assert!(read_embedding_error(StatusCode::TOO_MANY_REQUESTS, body).is_none());
        let error = serde_json::from_slice::<WrappedError>(body)
            .expect("quota error")
            .error;
        let error = OpenAIError::ApiError(error);
        assert!(!is_retriable_error(&error));
        assert!(!is_throttling_error(&error));
    }

    #[test]
    fn provider_error_type_distinguishes_throttling_from_permanent_errors() {
        for code in [None, Some("429")] {
            for (kind, throttled) in [
                ("rate_limit_error", true),
                ("insufficient_quota", false),
                ("invalid_request_error", false),
                ("authentication_error", false),
                ("permission_error", false),
                ("not_found_error", false),
            ] {
                let error = OpenAIError::ApiError(ApiError {
                    message: "refused".to_string(),
                    r#type: Some(kind.to_string()),
                    param: None,
                    code: code.map(str::to_string),
                });
                assert_eq!(is_retriable_error(&error), throttled);
                assert_eq!(is_throttling_error(&error), throttled);
            }
        }
    }

    #[test]
    fn unclassified_provider_errors_keep_the_numeric_retry_policy() {
        for (code, retriable, throttled) in [
            (None, true, false),
            (Some("429"), true, true),
            (Some("500"), true, false),
            (Some("503"), true, false),
            (Some("400"), false, false),
        ] {
            let error = OpenAIError::ApiError(ApiError {
                message: "refused".to_string(),
                r#type: Some("unknown".to_string()),
                param: None,
                code: code.map(str::to_string),
            });
            assert_eq!(is_retriable_error(&error), retriable);
            assert_eq!(is_throttling_error(&error), throttled);
        }
    }

    /// The body `OpenAI` sends with HTTP 429 names the rate limit in `code`.
    #[test]
    fn a_rate_limit_is_throttling_and_is_retried() {
        let rate_limited = OpenAIError::ApiError(async_openai::error::ApiError {
            message: "Rate limit reached for text-embedding-3-small".to_string(),
            r#type: Some("requests".to_string()),
            param: None,
            code: Some("rate_limit_exceeded".to_string()),
        });
        assert!(is_throttling_error(&rate_limited));
        assert!(is_retriable_error(&rate_limited));

        let invalid = OpenAIError::ApiError(async_openai::error::ApiError {
            message: "This model's maximum context length is 8192 tokens".to_string(),
            r#type: Some("invalid_request_error".to_string()),
            param: None,
            code: Some("context_length_exceeded".to_string()),
        });
        assert!(!is_throttling_error(&invalid));
        assert!(!is_retriable_error(&invalid));
    }

    #[test]
    fn test_chunk_embedding_input_single_batch() {
        let input = EmbeddingInput::StringArray(vec!["short".to_string(); 10]);
        let batches = chunk_embedding_input(&input);

        assert_eq!(batches.len(), 1);
        if let EmbeddingInput::StringArray(strings) = &batches[0] {
            assert_eq!(strings.len(), 10);
        } else {
            panic!("Expected StringArray");
        }
    }

    #[test]
    fn test_chunk_embedding_input_breaks_max_batch_size() {
        let input = EmbeddingInput::StringArray(vec!["test".to_string(); 2048]);
        let batches = chunk_embedding_input(&input);

        // Should break into multiple batches due to MAX_BATCH_SIZE (256)
        assert_eq!(batches.len(), 8);

        let total_items: usize = batches
            .iter()
            .map(|batch| {
                if let EmbeddingInput::StringArray(strings) = batch {
                    strings.len()
                } else {
                    0
                }
            })
            .sum();

        assert_eq!(total_items, 2048);
    }

    #[test]
    fn test_chunk_embedding_input_breaks_300k_tokens_fits_estimator() {
        // 256 chunks each 1900 characters = 486,400 bytes
        // MAX_BATCH_STR_BYTES is 512 KiB, so this should fit in one batch
        let input = EmbeddingInput::StringArray(vec!["a".repeat(1900); 256]);
        let batches = chunk_embedding_input(&input);

        assert_eq!(batches.len(), 1);
        if let EmbeddingInput::StringArray(strings) = &batches[0] {
            assert_eq!(strings.len(), 256);
        } else {
            panic!("Expected StringArray");
        }
    }

    #[test]
    fn test_chunk_embedding_input_breaks_300k_tokens() {
        // 256 chunks each 5859 ASCII characters = 1,499,904 bytes
        // MAX_BATCH_STR_BYTES is 512 KiB, so this should break into multiple batches
        let input = EmbeddingInput::StringArray(vec!["a".repeat(5859); 256]);
        let batches = chunk_embedding_input(&input);

        // Should break into 3 batches due to exceeding MAX_BATCH_STR_BYTES
        assert_eq!(batches.len(), 3);

        let total_items: usize = batches
            .iter()
            .map(|batch| {
                if let EmbeddingInput::StringArray(strings) = batch {
                    strings.len()
                } else {
                    0
                }
            })
            .sum();

        assert_eq!(total_items, 256);
    }

    #[test]
    fn test_chunk_embedding_input_breaks_300k_tokens_unicode() {
        // 256 chunks each 1500 characters using multi-byte UTF-8 character (中)
        // 中 is 3 bytes * 1500 * 256 = 1,152,000 bytes (over MAX_BATCH_STR_BYTES, should split)
        let input = EmbeddingInput::StringArray(vec!["中".repeat(1500); 256]);
        let batches = chunk_embedding_input(&input);

        // Should break into 3 batches due to exceeding MAX_BATCH_STR_BYTES
        assert_eq!(batches.len(), 3);

        let total_items: usize = batches
            .iter()
            .map(|batch| {
                if let EmbeddingInput::StringArray(strings) = batch {
                    strings.len()
                } else {
                    0
                }
            })
            .sum();

        assert_eq!(total_items, 256);
    }

    #[test]
    fn test_chunk_embedding_input_integer_array() {
        let large_array = vec![vec![1, 2, 3]; 3000];
        let input = EmbeddingInput::ArrayOfIntegerArray(large_array);
        let batches = chunk_embedding_input(&input);

        // Should break into chunks of MAX_BATCH_SIZE (256)
        assert!(batches.len() > 1);

        let total_items: usize = batches
            .iter()
            .map(|batch| {
                if let EmbeddingInput::ArrayOfIntegerArray(arrays) = batch {
                    arrays.len()
                } else {
                    0
                }
            })
            .sum();

        assert_eq!(total_items, 3000);
    }

    #[test]
    fn test_chunk_embedding_input_single_string() {
        let input = EmbeddingInput::String("test".to_string());
        let batches = chunk_embedding_input(&input);

        // Single string should remain as-is
        assert_eq!(batches.len(), 1);
        assert!(matches!(batches[0], EmbeddingInput::String(_)));
    }
}
