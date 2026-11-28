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

use llms::chat::DistributedBackendSetting;
use runtime_parameters::TypedParams;
use secrecy::SecretString;

/// Parameters for `from: huggingface` chat models.
///
/// `prefix` must equal `ModelSource::HuggingFace.short_name()` (`hf`); enforced by
/// `model_param_prefixes_match_the_source_short_name`.
#[derive(TypedParams)]
#[params(
    prefix = "hf",
    passthrough = crate::model::params::common::PREFIXED_COMMON,
    emit_specs
)]
pub struct HuggingFaceModelParams {
    /// The architecture to load the model as. Supported text architectures: mistral, gemma, mixtral, llama, phi2, phi3, qwen2, gemma2, starcoder2, phi3.5moe, deepseekv2, deepseekv3, qwen3, glm4, glm4moelite, glm4moe, qwen3moe, smollm3, granitemoehybrid, gpt_oss, qwen3next. Supported multimodal architectures: phi3v, idefics2, llava_next, llava, vllama, qwen2vl, idefics3, minicpmo, phi4mm, qwen2_5vl, gemma3, mistral3, llama4, gemma3n, gemma4, qwen3vl, qwen3vlmoe, qwen3_5, qwen3_5moe, voxtral.
    // The architecture list contains snake_case identifiers that `doc_markdown`
    // would flag; they are literal model-type values, not code references.
    #[expect(clippy::doc_markdown)]
    #[param(runtime)]
    pub model_type: Option<String>,
    /// Customizes the transformation of `OpenAI` chat messages into a character stream for the model.
    #[param(runtime)]
    pub chat_template: Option<String>,
    /// The Hugging Face access token. `huggingface_token` is accepted as an alias.
    // `runtime` keeps the alias unprefixed (a component alias would render as
    // `hf_huggingface_token`). Unlike the embeddings and reranker `hf_token`, not
    // `autoload_secret`: a chat model that names no token must not start reading
    // one from the secret stores.
    #[param(runtime, alias = "huggingface_token")]
    pub hf_token: Option<SecretString>,
    /// The Hugging Face Hub endpoint to download the model from, to read through a mirror or proxy of the Hub. Defaults to `HF_ENDPOINT`, then `https://huggingface.co`.
    #[param(runtime)]
    pub hf_endpoint: Option<String>,
    /// Run the model tensor-parallel across multiple nodes (a Spice enterprise feature; standard builds are single-node only). Set to 'ring' to pool the model over the `nodes` list over TCP, or 'nccl' to pool it with NCCL's on-device collectives; omit or 'none' for single-node. A build carries one of 'ring' and 'nccl', fixed when it is built, and refuses the other.
    #[param(runtime, default = "none")]
    pub distributed_backend: DistributedBackendSetting,
    /// This node's 0-indexed rank in the distributed `nodes` list. Rank 0 is the head and serves the API; other ranks are compute replicas.
    #[param(runtime)]
    pub node_rank: Option<String>,
    /// Comma-separated, rank-ordered node addresses for distributed inference (e.g. '10.0.0.1,10.0.0.2'). Identical on every node; only `node_rank` differs. Any node count of 2 or more is accepted; whether a given model splits that many ways is the engine's call.
    #[param(runtime)]
    pub nodes: Option<String>,
    /// Where clients reach the head (rank 0) for a model in `nodes`, such as `http://192.168.1.100:8090`. A node other than the head names it when it refuses a request: `nodes` holds the addresses the nodes reach each other at, which a client may not reach. When unset, the refusal names the head's address in `nodes`.
    #[param(runtime)]
    pub head_url: Option<String>,
}
