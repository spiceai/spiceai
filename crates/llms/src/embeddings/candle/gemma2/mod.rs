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
//! Native text inference for the `EmbeddingGemma 2` safetensors checkpoint.
mod model;

use candle_core::{DType, Device};
use candle_nn::VarBuilder;
use serde::Deserialize;
use snafu::ResultExt;
use std::{path::Path, sync::Arc, time::Instant};
use tei_backend_core::BackendError;
use tei_core::{
    TextEmbeddingsError,
    infer::{InferMetadata, PooledEmbeddingsInferResponse},
    tokenization::{EncodingInput, Tokenization},
};
use tokenizers::TruncationDirection;
use tokio::sync::{Semaphore, oneshot};

use crate::embeddings::{FailedToInstantiateEmbeddingModelSnafu, Result};
use model::Model;

#[derive(Debug, Deserialize)]
pub(super) struct Config {
    text_config: model::Config,
}

impl Config {
    pub(super) fn max_tokens(&self) -> usize {
        self.text_config.max_tokens()
    }
}

pub(super) struct Encoder {
    model: Arc<Model>,
    tokenization: Tokenization,
    max_tokens: usize,
    permit: Arc<Semaphore>,
}

impl std::fmt::Debug for Encoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddingGemma2").finish_non_exhaustive()
    }
}

impl Encoder {
    pub(super) async fn load(
        root: &Path,
        config: Config,
        tokenization: Tokenization,
        max_tokens: usize,
    ) -> Result<(Self, i32)> {
        let path = root.join("model.safetensors");
        let (model, size) = tokio::task::spawn_blocking(move || -> candle_core::Result<_> {
            let device = if candle_core::utils::metal_is_available() {
                Device::new_metal(0)?
            } else {
                Device::cuda_if_available(0)?
            };
            let data = std::fs::read(path)?;
            let weights = candle_core::safetensors::SliceSafetensors::new(&data)?;
            let tensors = weights
                .tensors()
                .iter()
                .filter(|(name, _)| name.starts_with("language_model."))
                .count();
            let vb = VarBuilder::from_backend(Box::new(weights), DType::F32, device);
            // Require all expected names and shapes, then reject unconsumed
            // text weights (e.g. a bias). Vision and audio are independent.
            let model = Model::load(&config.text_config, &vb)?;
            if tensors != 5 + 17 * config.text_config.layer_count() {
                candle_core::bail!(
                    "Unexpected text weights. Use the original EmbeddingGemma 2 model.safetensors."
                )
            }
            let size = i32::try_from(config.text_config.embedding_dim)?;
            Ok((Arc::new(model), size))
        })
        .await
        .boxed()
        .context(FailedToInstantiateEmbeddingModelSnafu)?
        .boxed()
        .context(FailedToInstantiateEmbeddingModelSnafu)?;
        Ok((
            Self {
                model,
                tokenization,
                max_tokens,
                permit: Arc::new(Semaphore::new(1)),
            },
            size,
        ))
    }

    pub(super) async fn embed(
        &self,
        input: EncodingInput,
        truncation: Option<TruncationDirection>,
    ) -> std::result::Result<PooledEmbeddingsInferResponse, TextEmbeddingsError> {
        let start = Instant::now();
        // An ID sequence already includes any special tokens. Decoding and
        // re-tokenizing it can silently change those IDs or drop unknown ones.
        let ids = match input {
            EncodingInput::Ids(mut ids) => {
                if ids.is_empty() {
                    return Err(TextEmbeddingsError::Empty(
                        "Provide at least one token ID.".into(),
                    ));
                }
                if ids.len() > self.max_tokens {
                    match truncation {
                        Some(TruncationDirection::Left) => {
                            ids.drain(..ids.len() - self.max_tokens);
                        }
                        Some(TruncationDirection::Right) => ids.truncate(self.max_tokens),
                        None => {
                            return Err(TextEmbeddingsError::Validation(format!(
                                "Provide at most {} tokens or set `truncate`.",
                                self.max_tokens
                            )));
                        }
                    }
                }
                ids
            }
            text => {
                self.tokenization
                    .encode(
                        text,
                        truncation.is_some(),
                        truncation.unwrap_or_default(),
                        None,
                    )
                    .await?
                    .input_ids
            }
        };
        let tokenization = start.elapsed();
        let prompt_tokens = ids.len();
        let queued = Instant::now();
        // Serialize the scratch space per model. A cancelled HTTP request must
        // not release its permit while the device is still running the work.
        let permit = Arc::clone(&self.permit)
            .acquire_owned()
            .await
            .map_err(|_| BackendError::Unhealthy)?;
        let queue = queued.elapsed();
        let started = Instant::now();
        let (tx, rx) = oneshot::channel();
        let model = Arc::clone(&self.model);
        rayon::spawn(move || {
            let _permit = permit;
            // A panic escaping a detached Rayon job aborts the process.
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| model.encode(&ids)))
                    .unwrap_or_else(|_| {
                        Err(candle_core::Error::Msg(
                            "EmbeddingGemma 2 inference panicked".into(),
                        ))
                    });
            let _ = tx.send(result);
        });
        let results = rx
            .await
            .map_err(|_| BackendError::Unhealthy)?
            .map_err(|e| BackendError::Inference(e.to_string()))?;
        Ok(PooledEmbeddingsInferResponse {
            results,
            metadata: InferMetadata {
                prompt_tokens,
                tokenization,
                queue,
                inference: started.elapsed(),
            },
        })
    }
}
