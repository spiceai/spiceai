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
//! Text path of the `EmbeddingGemma 2` encoder. The reference implementation is
//! `transformers/models/embedding_gemma2/modeling_embedding_gemma2.py`.
use candle_core::{D, DType, Device, Module, Result, Tensor};
use candle_nn::{
    Embedding, Linear, RmsNorm, VarBuilder, embedding, linear_no_bias as linear, rms_norm,
    rotary_emb::rope,
};
use serde::Deserialize;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, Deserialize, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
#[serde(rename_all = "snake_case")]
enum Attention {
    SlidingAttention,
    FullAttention,
}

#[derive(Debug, Deserialize)]
struct Rope {
    rope_type: String,
    rope_theta: f32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Heads {
    head_dim: usize,
    num_key_value_heads: usize,
}

#[derive(Debug, Deserialize)]
pub(super) struct Config {
    model_type: String,
    vocab_size: usize,
    hidden_size: usize,
    hidden_size_per_layer_input: usize,
    intermediate_size: usize,
    pub(super) embedding_dim: usize,
    num_hidden_layers: usize,
    num_attention_heads: usize,
    head_dim: usize,
    num_key_value_heads: usize,
    #[serde(rename = "per_layer_config")]
    overrides: BTreeMap<String, Heads>,
    layer_types: Vec<Attention>,
    rope_parameters: BTreeMap<Attention, Rope>,
    max_position_embeddings: usize,
    sliding_window: usize,
    rms_norm_eps: f64,
    hidden_activation: String,
    attention_bias: bool,
}

impl Config {
    pub(super) fn layer_count(&self) -> usize {
        self.layer_types.len()
    }

    pub(super) fn max_tokens(&self) -> usize {
        // The text model's position table is larger than the supported input.
        // https://huggingface.co/google/embeddinggemma-2
        self.max_position_embeddings.min(8192)
    }

    fn validate(&self) -> Result<()> {
        if self.model_type != "embedding_gemma2_text"
            || self.attention_bias
            || self.hidden_activation != "gelu_pytorch_tanh"
        {
            candle_core::bail!(
                "Expected an embedding_gemma2_text encoder with attention_bias=false and hidden_activation=gelu_pytorch_tanh"
            )
        }
        if self.rms_norm_eps < f64::from(f32::MIN_POSITIVE)
            || self.rms_norm_eps > f64::from(f32::MAX)
        {
            candle_core::bail!("Expected a positive rms_norm_eps")
        }
        if self.layer_types.len() != self.num_hidden_layers || self.num_hidden_layers == 0 {
            candle_core::bail!("Expected one layer_types entry per hidden layer")
        }
        // Transformers forces this layer to full attention. Reject a
        // conflicting layout so the checkpoint cannot change the result.
        if self.layer_types.last() != Some(&Attention::FullAttention) {
            candle_core::bail!("Expected full_attention in the final EmbeddingGemma 2 text layer")
        }
        for (name, value) in [
            ("sliding_window", self.sliding_window),
            ("num_attention_heads", self.num_attention_heads),
            ("hidden_size", self.hidden_size),
            (
                "hidden_size_per_layer_input",
                self.hidden_size_per_layer_input,
            ),
            ("intermediate_size", self.intermediate_size),
            ("embedding_dim", self.embedding_dim),
            ("vocab_size", self.vocab_size),
        ] {
            if value == 0 {
                candle_core::bail!("Expected a positive {name}")
            }
        }
        Ok(())
    }
}

struct Rotation {
    cos: Tensor,
    sin: Tensor,
}

impl Rotation {
    fn new(base: &Rope, dim: usize, len: usize, device: &Device) -> Result<Self> {
        if base.rope_type != "default" || !base.rope_theta.is_finite() || base.rope_theta <= 0. {
            candle_core::bail!("Expected default rotary embeddings with a positive rope_theta")
        }
        let width = f32::from(u16::try_from(dim)?);
        let inv = (0..u16::try_from(dim)?)
            .step_by(2)
            .map(|i| base.rope_theta.powf(-f32::from(i) / width))
            .collect::<Vec<_>>();
        let freq = Tensor::from_vec(inv, (1, dim / 2), device)?;
        let positions = Tensor::arange(0u32, u32::try_from(len)?, device)?
            .to_dtype(DType::F32)?
            .unsqueeze(1)?;
        let angles = positions.matmul(&freq)?;
        Ok(Self {
            cos: angles.cos()?,
            sin: angles.sin()?,
        })
    }

    fn apply(&self, value: &Tensor) -> Result<Tensor> {
        rope(&value.unsqueeze(0)?, &self.cos, &self.sin)?.squeeze(0)
    }
}

struct Layer {
    q: Linear,
    k: Linear,
    v: Linear,
    out: Linear,
    q_norm: RmsNorm,
    k_norm: RmsNorm,
    v_norm: RmsNorm,
    pre_attention: RmsNorm,
    post_attention: RmsNorm,
    pre_ff: RmsNorm,
    post_ff: RmsNorm,
    up: Linear,
    gate: Linear,
    down: Linear,
    input_gate: Linear,
    input_projection: Linear,
    input_norm: RmsNorm,
    scalar: Tensor,
    dim: usize,
    groups: usize,
    window: Option<usize>,
    rotation: Arc<Rotation>,
}

impl Layer {
    fn load(
        cfg: &Config,
        heads: &Heads,
        kind: Attention,
        rotation: Arc<Rotation>,
        vb: &VarBuilder<'_>,
    ) -> Result<Self> {
        let dim = heads.head_dim;
        let q = cfg
            .num_attention_heads
            .checked_mul(dim)
            .ok_or_else(|| candle_core::Error::Msg("Invalid query width".into()))?;
        // A nonzero KV head count divides the checked query head count.
        let groups = cfg.num_attention_heads / heads.num_key_value_heads;
        let kv = q / groups;
        let h = cfg.hidden_size;
        let p = cfg.hidden_size_per_layer_input;
        let m = cfg.intermediate_size;
        let eps = cfg.rms_norm_eps;
        let attn = vb.pp("self_attn");
        let mlp = vb.pp("mlp");
        let ple = vb.pp("ple_block");
        Ok(Self {
            q: linear(h, q, attn.pp("q_proj"))?,
            k: linear(h, kv, attn.pp("k_proj"))?,
            v: linear(h, kv, attn.pp("v_proj"))?,
            out: linear(q, h, attn.pp("o_proj"))?,
            q_norm: rms_norm(dim, eps, attn.pp("q_norm"))?,
            k_norm: rms_norm(dim, eps, attn.pp("k_norm"))?,
            v_norm: RmsNorm::new(Tensor::ones(dim, DType::F32, vb.device())?, eps),
            pre_attention: rms_norm(h, eps, vb.pp("input_layernorm"))?,
            post_attention: rms_norm(h, eps, vb.pp("post_attention_layernorm"))?,
            pre_ff: rms_norm(h, eps, vb.pp("pre_feedforward_layernorm"))?,
            post_ff: rms_norm(h, eps, vb.pp("post_feedforward_layernorm"))?,
            up: linear(h, m, mlp.pp("up_proj"))?,
            gate: linear(h, m, mlp.pp("gate_proj"))?,
            down: linear(m, h, mlp.pp("down_proj"))?,
            input_gate: linear(h, p, ple.pp("per_layer_input_gate"))?,
            input_projection: linear(p, h, ple.pp("per_layer_projection"))?,
            input_norm: rms_norm(h, eps, ple.pp("post_per_layer_input_norm"))?,
            scalar: vb.get(1, "layer_scalar")?,
            dim,
            groups,
            window: (kind == Attention::SlidingAttention).then_some(cfg.sliding_window),
            rotation,
        })
    }

    fn attention(&self, x: &Tensor) -> Result<Tensor> {
        const TILE: usize = 256;
        let len = x.dim(0)?;
        let project = |proj: &Linear, norm: &RmsNorm| {
            proj.forward(x)?
                .reshape((len, (), self.dim))?
                .apply(norm)?
                .transpose(0, 1)?
                .contiguous()
        };
        let repeat = |x: Tensor| {
            if self.groups == 1 {
                return Ok(x);
            }
            x.unsqueeze(1)?
                .expand((x.dim(0)?, self.groups, len, self.dim))?
                .contiguous()?
                .flatten(0, 1)
        };
        let q = self.rotation.apply(&project(&self.q, &self.q_norm)?)?;
        let k = repeat(self.rotation.apply(&project(&self.k, &self.k_norm)?)?)?;
        let v = repeat(project(&self.v, &self.v_norm)?)?;
        // Tile queries so the score matrix grows linearly with context. Each
        // tile sees all its keys, including both edges of a sliding window.
        let mut outputs = Vec::new();
        for start in (0..len).step_by(TILE) {
            let size = TILE.min(len - start);
            let window = self.window.unwrap_or(len).min(len);
            let first = start.saturating_sub(window);
            let end = (start + size + window).min(len);
            let keys = k.narrow(1, first, end - first)?.contiguous()?;
            let values = v.narrow(1, first, end - first)?.contiguous()?;
            // Gemma normalizes Q and K per head and uses a unit logit scale.
            let mut scores = q.narrow(1, start, size)?.contiguous()?.matmul(&keys.t()?)?;
            if window < len - 1 {
                let mask = (start..start + size)
                    .flat_map(|i| {
                        (first..end).map(move |j| {
                            if i.abs_diff(j) <= window {
                                0_f32
                            } else {
                                f32::NEG_INFINITY
                            }
                        })
                    })
                    .collect::<Vec<_>>();
                scores = scores.broadcast_add(&Tensor::from_vec(
                    mask,
                    (size, end - first),
                    x.device(),
                )?)?;
            }
            outputs.push(candle_nn::ops::softmax_last_dim(&scores)?.matmul(&values)?);
        }
        Tensor::cat(&outputs, 1)?
            .transpose(0, 1)?
            .contiguous()?
            .reshape((len, ()))?
            .apply(&self.out)
    }

    fn forward(&self, x: &Tensor, per_layer: &Tensor) -> Result<Tensor> {
        let attn = self.attention(&x.apply(&self.pre_attention)?)?;
        let x = (x + attn.apply(&self.post_attention)?)?;
        let normalized = x.apply(&self.pre_ff)?;
        let gated = (normalized.apply(&self.gate)?.gelu()? * normalized.apply(&self.up)?)?;
        let x = (x + gated.apply(&self.down)?.apply(&self.post_ff)?)?;
        let input = (x.apply(&self.input_gate)?.gelu()? * per_layer)?;
        (x + input
            .apply(&self.input_projection)?
            .apply(&self.input_norm)?)?
        .broadcast_mul(&self.scalar)
    }
}

pub(super) struct Model {
    tokens: Embedding,
    projection: Linear,
    projection_norm: RmsNorm,
    layers: Vec<Layer>,
    norm: RmsNorm,
    output: Linear,
    scale: f64,
}

impl Model {
    pub(super) fn load(cfg: &Config, vb: &VarBuilder<'_>) -> Result<Self> {
        cfg.validate()?;
        let vb = vb.pp("language_model");
        let h = cfg.hidden_size;
        let p = cfg.hidden_size_per_layer_input;
        let width = p
            .checked_mul(cfg.num_hidden_layers)
            .ok_or_else(|| candle_core::Error::Msg("Invalid per-layer projection width".into()))?;
        let tokens = embedding(cfg.vocab_size, h, vb.pp("embed_tokens"))?;
        let projection = linear(h, width, vb.pp("ple.per_layer_model_projection"))?;
        let mut rotations = BTreeMap::new();
        let mut layers = Vec::with_capacity(cfg.num_hidden_layers);
        // Serialized layer indices may have leading zeroes, e.g. "05".
        let mut overrides = BTreeMap::new();
        for (key, heads) in &cfg.overrides {
            let index = key.parse::<usize>().map_err(candle_core::Error::wrap)?;
            if index >= cfg.num_hidden_layers || overrides.insert(index, heads).is_some() {
                candle_core::bail!("Invalid per_layer_config index {key}")
            }
        }
        let default_heads = Heads {
            head_dim: cfg.head_dim,
            num_key_value_heads: cfg.num_key_value_heads,
        };
        for (i, &kind) in cfg.layer_types.iter().enumerate() {
            let heads = overrides.get(&i).copied().unwrap_or(&default_heads);
            let dim = heads.head_dim;
            if dim == 0
                || !dim.is_multiple_of(2)
                || heads.num_key_value_heads == 0
                || !cfg
                    .num_attention_heads
                    .is_multiple_of(heads.num_key_value_heads)
            {
                candle_core::bail!("Invalid attention head configuration at layer {i}")
            }
            let rotation = match rotations.entry((kind, dim)) {
                std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::btree_map::Entry::Vacant(e) => {
                    let Some(base) = cfg.rope_parameters.get(&kind) else {
                        candle_core::bail!("Missing rope_parameters for {kind:?}")
                    };
                    e.insert(Arc::new(Rotation::new(
                        base,
                        dim,
                        cfg.max_tokens(),
                        vb.device(),
                    )?))
                }
            };
            layers.push(Layer::load(
                cfg,
                heads,
                kind,
                Arc::clone(rotation),
                &vb.pp("layers").pp(i),
            )?);
        }
        Ok(Self {
            tokens,
            projection,
            layers,
            projection_norm: rms_norm(p, cfg.rms_norm_eps, vb.pp("ple.per_layer_projection_norm"))?,
            norm: rms_norm(h, cfg.rms_norm_eps, vb.pp("norm"))?,
            output: linear(h, cfg.embedding_dim, vb.pp("embedding_projection"))?,
            scale: f64::from(u32::try_from(h)?).sqrt(),
        })
    }

    pub(super) fn encode(&self, ids: &[u32]) -> Result<Vec<f32>> {
        let table = self.tokens.embeddings();
        let vocab = table.dim(0)?;
        if ids.is_empty() || ids.iter().any(|&id| id as usize >= vocab) {
            candle_core::bail!("Expected nonempty token IDs within the model vocabulary")
        }
        let ids = Tensor::new(ids, table.device())?;
        let mut x = (ids.apply(&self.tokens)? * self.scale)?;
        let per_layer = (x.apply(&self.projection)? / self.scale)?
            .reshape((x.dim(0)?, self.layers.len(), ()))?
            .apply(&self.projection_norm)?;
        for (i, layer) in self.layers.iter().enumerate() {
            x = layer.forward(&x, &per_layer.narrow(1, i, 1)?.squeeze(1)?)?;
        }
        // The final projection is linear, so pool first to project one row.
        let pooled = x.apply(&self.norm)?.mean_keepdim(0)?.apply(&self.output)?;
        let norm = pooled.sqr()?.sum_keepdim(D::Minus1)?.sqrt()?;
        let result = pooled.broadcast_div(&norm)?.squeeze(0)?.to_vec1::<f32>()?;
        if !result.iter().all(|v| v.is_finite()) || result.iter().all(|&v| v == 0.) {
            candle_core::bail!("EmbeddingGemma 2 produced an invalid embedding")
        }
        Ok(result)
    }
}
