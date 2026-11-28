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

// mistral.rs runs one multi-node backend per build: with both, `is_daemon` and the worker's
// request replicator take the ring path whenever its feature is compiled in
// (`cfg!(feature = "ring")` in mistralrs-core), so an NCCL worker would act as the head.
#[cfg(all(feature = "distributed", feature = "nccl"))]
compile_error!(
    "The `distributed` (ring) and `nccl` features are mutually exclusive: mistral.rs runs one multi-node backend per build. Enable one of them, not both."
);

pub mod accumulate;
pub mod anthropic;
pub mod azure;
pub mod bedrock;
pub mod chat;
pub mod config;
pub mod databricks;
pub mod embeddings;
pub mod evaluate;
pub mod google;
pub mod hf;
#[cfg(feature = "local_embed")]
pub mod model2vec;
mod model_http;
mod model_info;
pub mod openai;
pub mod progress;
pub mod provider;
pub mod rerank;
pub mod responses;
pub mod spiceai;
pub mod streaming_utils;
pub mod typesafe;
pub mod workload_identity;
pub mod xai;

// Engine crates register through `register_local_chat_engine!`, which names `linkme` through
// this crate so they need no `linkme` dependency of their own.
#[cfg(feature = "local_llm")]
#[doc(hidden)]
pub use linkme;

pub enum HealthCheck {
    Required,
    Skip,
}
