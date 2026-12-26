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

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::embeddings::{
    Embed, Error, FailedToCreateEmbeddingSnafu, FailedToInstantiateEmbeddingModelSnafu, Result,
    candle::util::link_files_into_tmp_dir_blocking, encode_embedding,
};
use async_openai::types::embeddings::{
    CreateEmbeddingRequest, CreateEmbeddingResponse, Embedding, EmbeddingInput, EmbeddingUsage,
};
use async_trait::async_trait;
use cache::{CacheProvider, result::embeddings::CachedEmbeddingResult};
use chunking::{Chunker, ChunkingConfig, RecursiveSplittingChunker};
use futures::future::join_all;
use huggingface_hub::Requester;
use snafu::ResultExt;
use tei_backend::{Backend, DType, ModelType, Pool};
use tei_backend_core::BackendError;
use tei_core::{
    TextEmbeddingsError,
    infer::{Infer, PooledEmbeddingsInferResponse},
    queue::Queue,
    tokenization::EncodingInput,
};
use tokenizers::{Tokenizer, TruncationDirection};
use tokio::sync::Semaphore;

use super::util::{
    LoadedTokenization, MAX_BATCH_TOKENS, PoolConfig, check_input, download_hf_artifacts,
    inputs_from_openai, load_tokenization, needs_check, pool_from_str,
};
use crate::hf::HubParams;

const DOCS_URL: &str = "https://spiceai.org/docs/components/embeddings/huggingface";

#[derive(Debug)]
enum Encoder {
    Tei(Infer),
    Gemma(super::gemma2::Encoder),
}

#[derive(Debug)]
pub struct TeiEmbed {
    infer: Encoder,
    pub model_size: i32,     // Used for `size` method.
    pub tok: Arc<Tokenizer>, // Used for `chunker` method.

    // When `Some`, inputs longer than the model's maximum sequence length are
    // truncated in that direction instead of failing the embedding call.
    truncation: Option<TruncationDirection>,
    // The longest input, in tokens. Set for `Encoder::Tei`, whose inputs are checked against it.
    max_input_length: usize,
    // Allows one input check at a time, as each can hold a large text and its tokens.
    check_permit: Arc<Semaphore>,

    // Shared embeddings cache
    cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
    cache_model_id: Option<String>, // Used for unique key in `cache`.
}

impl TeiEmbed {
    const DEFAULT_POOLING_OPERATOR: Pool = Pool::Mean;

    pub async fn from_local(
        model_path: &Path,
        config_path: &Path,
        tokenizer_path: &Path,
        pooling_overwrite: Option<String>,
        max_seq_length_overwrite: Option<usize>,
        truncation: Option<TruncationDirection>,
    ) -> Result<Self> {
        let model_filename = model_path
            .file_name()
            .ok_or("model path must be a file".into())
            .context(FailedToCreateEmbeddingSnafu)?
            .to_string_lossy()
            .to_string();

        // `text-embeddings-inference` expects the model artifacts to to be in a single folder with specific filenames.
        let files: HashMap<String, PathBuf> = vec![
            (model_filename, model_path.to_path_buf()),
            ("config.json".to_string(), config_path.to_path_buf()),
            ("tokenizer.json".to_string(), tokenizer_path.to_path_buf()),
        ]
        .into_iter()
        .collect();

        // Holds the links until the model has loaded.
        let model_root = link_files_into_tmp_dir_blocking(files).await?;
        tracing::trace!(
            "Embedding model has files linked at location={:?}",
            model_root.path()
        );

        // Only error if the user-provided value is incorrect; `from_dir` picks the default.
        let pool = pooling_overwrite
            .map(|pooling| {
                pool_from_str(&pooling).ok_or_else(|| Error::FailedToCreateEmbedding {
                    source: format!("Invalid pooling mode: {pooling}").into(),
                })
            })
            .transpose()?;

        Self::from_dir(
            model_root.path(),
            pool,
            max_seq_length_overwrite,
            truncation,
        )
        .await
    }

    /// Downloads the model `model_id` (`org/name`) at `revision` from the Hugging Face Hub
    /// into the Hugging Face cache, for the embedding model `name`, and loads it.
    pub async fn from_hf(
        name: &str,
        model_id: &str,
        revision: Option<&str>,
        hub: HubParams<'_>,
        pooling_overwrite: Option<&str>,
        max_seq_length_overwrite: Option<usize>,
        truncation: Option<TruncationDirection>,
    ) -> Result<Self> {
        // Only error if user-provided value is incorrect.
        let pool = pooling_overwrite
            .map(|pp| {
                let p = pool_from_str(pp);
                if p.is_none() {
                    return Err(Error::InvalidPoolingMode {
                        value: pp.to_string(),
                    });
                }
                Ok(p)
            })
            .transpose()?
            .flatten();
        let requester = Requester {
            kind: "embedding model",
            name: name.to_string(),
            docs_url: DOCS_URL,
            retried: true,
        };
        let model_root = async {
            let snapshot = crate::hf::open_model(requester, model_id, revision, hub).await?;
            download_hf_artifacts(&snapshot).await
        }
        .await
        .map_err(|source| Error::FailedToDownloadModel {
            source: Box::new(source),
        })?;
        Self::from_dir(&model_root, pool, max_seq_length_overwrite, truncation).await
    }

    /// Instantiates a text-embedding-inference service with model, tokenizer, config, etc files in a single directory.
    pub async fn from_dir(
        root: &Path,
        pooling_overwrite: Option<Pool>,
        max_seq_length_overwrite: Option<usize>,
        truncation: Option<TruncationDirection>,
    ) -> Result<Self> {
        // Reads config.json / the sentence-transformers config and parses
        // tokenizer.json on a blocking thread (see `load_tokenization`).
        let (tokenizer, config, token, max_input_length) =
            match load_tokenization(root, max_seq_length_overwrite).await? {
                LoadedTokenization::Tei {
                    tokenizer,
                    config,
                    tokenization,
                    max_input_length,
                } => (tokenizer, config, tokenization, max_input_length),
                LoadedTokenization::Gemma {
                    tokenizer,
                    config,
                    max_tokens,
                } => {
                    let (encoder, model_size, tokenizer) = super::gemma2::Encoder::load(
                        root,
                        *config,
                        tokenizer,
                        max_tokens,
                        truncation,
                        pooling_overwrite,
                    )
                    .await?;
                    return Ok(Self {
                        infer: Encoder::Gemma(encoder),
                        model_size,
                        tok: Arc::new(tokenizer),
                        truncation,
                        max_input_length: max_tokens,
                        check_permit: Arc::new(Semaphore::new(1)),
                        cache: None,
                        cache_model_id: None,
                    });
                }
            };

        // Load [`Backend`]
        // `params.pooling` wins, then the model's `1_Pooling/config.json` (as
        // `text-embeddings-inference` does), then mean pooling.
        let pool = if let Some(pool) = pooling_overwrite {
            pool
        } else if let Some(pool) = PoolConfig::pool_from_dir(root) {
            tracing::debug!("Using {pool:?} pooling from `1_Pooling/config.json`.");
            pool
        } else {
            tracing::warn!(
                "`params.pooling` not provided and no `1_Pooling/config.json` found for embedding model. Defaulting to mean pooling."
            );
            Self::DEFAULT_POOLING_OPERATOR
        };
        let model_type = ModelType::Embedding(pool);

        // Last 3 parameters are not used (since we are using `candle` feature flag).
        let backend = Backend::new(
            root.into(),
            None,
            DType::Float32,
            model_type,
            None,          // Not Used
            String::new(), // Not used
            None,          // Not used
            String::new(), // Not used
        )
        .await
        .map_err(|e| Error::FailedToInstantiateEmbeddingModel {
            source: format!(
                "Cannot run the model's weights: they are damaged, or Spice does not support their architecture (`model_type` '{}'). Replace them with the published weights, or use a supported model. Cause: {e}.",
                config.model_type
            )
            .into(),
        })?;

        // TODO: handle user args
        // See https://github.com/huggingface/text-embeddings-inference/blob/main/router/src/main.rs#L65-L74
        let max_concurrent_requests = 512;

        let queue = Queue::new(
            backend.padded_model,
            MAX_BATCH_TOKENS,
            None,
            max_concurrent_requests,
        );

        let infer = Infer::new(token, queue, max_concurrent_requests, backend);

        Ok(Self {
            infer: Encoder::Tei(infer),
            model_size: config.hidden_size,
            tok: Arc::new(tokenizer),
            truncation,
            max_input_length,
            check_permit: Arc::new(Semaphore::new(1)),
            cache: None,
            cache_model_id: None,
        })
    }

    #[must_use]
    pub fn set_cache(
        mut self,
        cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
    ) -> Self {
        self.cache = cache;
        self
    }

    #[must_use]
    pub fn set_cache_model_id(mut self, id: impl Into<String>) -> Self {
        self.cache_model_id = Some(id.into());
        self
    }

    pub(crate) async fn embed_futures(
        &self,
        inputs: Vec<EncodingInput>,
    ) -> std::result::Result<Vec<PooledEmbeddingsInferResponse>, TextEmbeddingsError> {
        let infer = match &self.infer {
            Encoder::Tei(infer) => infer,
            Encoder::Gemma(encoder) => {
                let mut responses = Vec::with_capacity(inputs.len());
                for input in inputs {
                    responses.push(encoder.embed(input, self.truncation).await?);
                }
                return Ok(responses);
            }
        };
        let batch_size = inputs.len();
        tracing::trace!("Embedding {batch_size} batches");

        let (max_input_length, truncation) = (self.max_input_length, self.truncation);
        let mut checked = Vec::with_capacity(batch_size);
        for input in inputs {
            if !needs_check(&input, &self.tok, max_input_length) {
                checked.push(input);
                continue;
            }
            // Taken for each input, so that requests take turns, and one that is cancelled stops.
            let permit = Arc::clone(&self.check_permit)
                .acquire_owned()
                .await
                .map_err(|_| BackendError::Unhealthy)?;
            let tokenizer = Arc::clone(&self.tok);
            let input = tokio::task::spawn_blocking(move || {
                // Held to the end, as the check goes on when its request is cancelled.
                let _permit = permit;
                check_input(input, &tokenizer, max_input_length, truncation)
            })
            .await
            .map_err(|_| BackendError::Unhealthy)??;
            checked.push(input);
        }

        // `embed_pooled` wants `truncate: bool` and `truncation_direction` as separate
        // arguments; the direction is meaningless when not truncating, so default it.
        let truncate = self.truncation.is_some();
        let truncation_direction = self.truncation.unwrap_or_default();
        let mut futures = Vec::with_capacity(batch_size);
        for input in checked {
            let local_infer = infer.clone();
            futures.push(async move {
                let permit = local_infer.acquire_permit().await;
                local_infer
                    .embed_pooled(
                        input,
                        truncate,
                        truncation_direction,
                        None,
                        true,
                        None,
                        permit,
                    )
                    .await
            });
        }
        join_all(futures)
            .await
            .into_iter()
            .collect::<Result<Vec<PooledEmbeddingsInferResponse>, _>>()
    }
}

#[async_trait]
impl Embed for TeiEmbed {
    fn cache(&self) -> Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>> {
        self.cache.as_ref().map(Arc::clone)
    }

    fn model_name(&self) -> Option<&str> {
        self.cache_model_id.as_deref()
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

        let inputs = inputs_from_openai(&input);
        let resp =
            self.embed_futures(inputs)
                .await
                .map_err(|e| Error::FailedToCreateEmbedding {
                    source: Box::new(e),
                })?;

        let results: Vec<Vec<f32>> = resp.into_iter().map(|r| r.results).collect();

        let results = std::sync::Arc::new(results);
        if let Some(key) = cache_key {
            self.put_cached_embed(
                key,
                CachedEmbeddingResult::Vector(std::sync::Arc::clone(&results)),
            )
            .await;
        }

        Ok(results)
    }

    #[expect(clippy::cast_possible_truncation)]
    async fn embed_request(
        &self,
        req: CreateEmbeddingRequest,
    ) -> Result<Arc<CreateEmbeddingResponse>> {
        if let Some(cached) = self.get_cached_embed((&req).into()).await
            && let CachedEmbeddingResult::Response(response) = cached.as_ref()
        {
            return Ok(std::sync::Arc::clone(response));
        }

        let model_name = req.model.clone();
        let inputs = inputs_from_openai(&req.input);
        let format = req.encoding_format.clone().unwrap_or_default();

        let batch_size = inputs.len();
        let results = self
            .embed_futures(inputs)
            .await
            .boxed()
            .context(FailedToCreateEmbeddingSnafu)?;

        let mut embeddings = Vec::with_capacity(batch_size);
        let mut prompt_tokens: u32 = 0;
        for (i, r) in results.into_iter().enumerate() {
            embeddings.push(Embedding {
                object: "embedding".to_string(),
                embedding: encode_embedding(&format, r.results),
                index: i as u32,
            });
            prompt_tokens += r.metadata.prompt_tokens as u32;
        }

        let resp = CreateEmbeddingResponse {
            object: "list".to_string(),
            model: model_name,
            data: embeddings,
            usage: EmbeddingUsage {
                prompt_tokens,
                total_tokens: prompt_tokens,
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

    fn size(&self) -> i32 {
        self.model_size
    }

    fn chunker(&self, cfg: &ChunkingConfig) -> Result<Arc<dyn Chunker>> {
        Ok(Arc::new(
            RecursiveSplittingChunker::with_tokenizer_sizer(cfg, Arc::clone(&self.tok))
                .boxed()
                .map_err(|e| Error::FailedToCreateChunker { source: e })?,
        ))
    }
}
