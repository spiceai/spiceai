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
use tei_backend::Pool;
use tei_backend_core::BackendError;
use tei_core::{
    TextEmbeddingsError,
    infer::{InferMetadata, PooledEmbeddingsInferResponse},
    tokenization::EncodingInput,
};
use tokenizers::{Tokenizer, TruncationDirection, TruncationParams};
use tokio::sync::{Semaphore, oneshot};

use crate::embeddings::{FailedToInstantiateEmbeddingModelSnafu, Result};
use model::Model;

#[derive(Debug, Deserialize)]
pub(crate) struct Config {
    text_config: model::Config,
}

impl Config {
    pub(super) fn max_tokens(&self) -> usize {
        self.text_config.max_tokens()
    }
}

pub(super) struct Encoder {
    model: Arc<Model>,
    tokenizer: Arc<Tokenizer>,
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
        tokenizer: Tokenizer,
        max_tokens: usize,
        truncation: Option<TruncationDirection>,
        pooling: Option<Pool>,
    ) -> Result<(Self, i32, Tokenizer)> {
        let root = root.to_owned();
        tokio::task::spawn_blocking(move || -> candle_core::Result<_> {
            match pooling {
                Some(Pool::Mean) => {}
                Some(_) => candle_core::bail!(
                    "EmbeddingGemma 2 requires mean pooling. Remove `pooling` or set it to `mean`."
                ),
                None => validate_pooling(&root)?,
            }
            // Keep the chunker's tokenizer untruncated. Applying a character
            // limit before left truncation can silently discard the suffix.
            let mut inference_tokenizer = tokenizer.clone();
            if let Some(direction) = truncation {
                inference_tokenizer
                    .with_truncation(Some(TruncationParams {
                        max_length: max_tokens,
                        direction,
                        ..Default::default()
                    }))
                    .map_err(|e| candle_core::Error::Msg(e.to_string()))?;
            }
            let path = root.join("model.safetensors");
            let device = if candle_core::utils::metal_is_available() {
                Device::new_metal(0)?
            } else {
                Device::cuda_if_available(0)?
            };
            let data = std::fs::read(path)?;
            let weights = candle_core::safetensors::SliceSafetensors::new(&data)?;
            let mut tensors = 0;
            for (name, view) in weights.tensors() {
                if name.starts_with("language_model.") {
                    validate_weight(&name, DType::try_from(view.dtype())?, view.data())?;
                    tensors += 1;
                }
            }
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
            Ok((
                Self {
                    model: Arc::new(model),
                    tokenizer: Arc::new(inference_tokenizer),
                    max_tokens,
                    permit: Arc::new(Semaphore::new(1)),
                },
                size,
                tokenizer,
            ))
        })
        .await
        .boxed()
        .context(FailedToInstantiateEmbeddingModelSnafu)?
        .boxed()
        .context(FailedToInstantiateEmbeddingModelSnafu)
    }

    pub(super) async fn embed(
        &self,
        input: EncodingInput,
        truncation: Option<TruncationDirection>,
    ) -> std::result::Result<PooledEmbeddingsInferResponse, TextEmbeddingsError> {
        let queued = Instant::now();
        // Allow one set of attention buffers per model, even when a client
        // cancels its request while inference is still running.
        let permit = Arc::clone(&self.permit)
            .acquire_owned()
            .await
            .map_err(|_| BackendError::Unhealthy)?;
        let (tx, rx) = oneshot::channel();
        let model = Arc::clone(&self.model);
        let tokenizer = Arc::clone(&self.tokenizer);
        let max_tokens = self.max_tokens;
        rayon::spawn(move || {
            let _permit = permit;
            // A panic escaping a detached Rayon job aborts the process.
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let queue = queued.elapsed();
                let start = Instant::now();
                let ids = tokenize(&tokenizer, input, max_tokens, truncation)?;
                let tokenization = start.elapsed();
                let start = Instant::now();
                let results = model
                    .encode(&ids)
                    .map_err(|e| BackendError::Inference(e.to_string()))?;
                Ok(PooledEmbeddingsInferResponse {
                    results,
                    metadata: InferMetadata {
                        prompt_tokens: ids.len(),
                        tokenization,
                        queue,
                        inference: start.elapsed(),
                    },
                })
            }))
            .unwrap_or_else(|_| Err(BackendError::Unhealthy.into()));
            let _ = tx.send(result);
        });
        rx.await.map_err(|_| BackendError::Unhealthy)?
    }
}

fn tokenize(
    tokenizer: &Tokenizer,
    input: EncodingInput,
    limit: usize,
    truncation: Option<TruncationDirection>,
) -> std::result::Result<Vec<u32>, TextEmbeddingsError> {
    // IDs are already tokenized. Decoding and re-tokenizing them can
    // silently change special tokens or drop out-of-vocabulary IDs.
    let ids = match input {
        EncodingInput::Ids(mut ids) => {
            if ids.len() > limit {
                match truncation {
                    Some(TruncationDirection::Left) => {
                        ids.drain(..ids.len() - limit);
                    }
                    Some(TruncationDirection::Right) => ids.truncate(limit),
                    None => {}
                }
            }
            ids
        }
        EncodingInput::Single(s) if !s.is_empty() => {
            tokenizer.encode_fast(s, true)?.get_ids().to_vec()
        }
        EncodingInput::Single(_) => {
            return Err(TextEmbeddingsError::Empty("Provide nonempty text.".into()));
        }
        EncodingInput::Dual(_, _) => {
            return Err(TextEmbeddingsError::Validation(
                "Provide one text per embedding.".into(),
            ));
        }
    };
    if ids.is_empty() {
        return Err(TextEmbeddingsError::Empty(
            "Provide at least one token ID.".into(),
        ));
    }
    if ids.len() > limit {
        return Err(TextEmbeddingsError::Validation(format!(
            "Provide at most {limit} tokens or set `truncate`."
        )));
    }
    Ok(ids)
}

fn validate_pooling(root: &Path) -> candle_core::Result<()> {
    let data = match std::fs::read(root.join("1_Pooling/config.json")) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    // Sentence Transformers stores either a pooling_mode string or a
    // collection of pooling_mode_* flags, depending on its version.
    let config: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&data).map_err(candle_core::Error::wrap)?;
    let mean = config.get("pooling_mode").is_some_and(|v| v == "mean")
        || config
            .get("pooling_mode_mean_tokens")
            .is_some_and(|v| v == true);
    if !mean
        || config.iter().any(|(key, v)| match key.as_str() {
            "pooling_mode" => v != "mean",
            "pooling_mode_mean_tokens" => v != true,
            _ => key.starts_with("pooling_mode_") && v != false,
        })
    {
        candle_core::bail!(
            "EmbeddingGemma 2 requires mean pooling. Restore the original 1_Pooling/config.json."
        )
    }
    Ok(())
}

fn validate_weight(name: &str, dtype: DType, data: &[u8]) -> candle_core::Result<()> {
    // Safetensors uses little-endian IEEE floats. Check the exponent before
    // casting to F32 or copying weights to the device. An all-ones exponent
    // denotes infinity or NaN in each of the supported formats.
    let finite = match dtype {
        DType::F32 => data
            .as_chunks::<4>()
            .0
            .iter()
            .all(|v| f32::from_le_bytes(*v).is_finite()),
        DType::F16 => data
            .as_chunks::<2>()
            .0
            .iter()
            .all(|v| u16::from_le_bytes(*v) & 0x7c00 != 0x7c00),
        DType::BF16 => data
            .as_chunks::<2>()
            .0
            .iter()
            .all(|v| u16::from_le_bytes(*v) & 0x7f80 != 0x7f80),
        _ => candle_core::bail!("Expected floating-point text weights for {name}"),
    };
    if !finite {
        candle_core::bail!("Found a non-finite text weight in {name}")
    }
    Ok(())
}
