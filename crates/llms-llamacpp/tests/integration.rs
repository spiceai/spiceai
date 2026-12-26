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

//! The llama.cpp engine's integration tests. `ggml` and `load_errors` run offline in
//! `make nextest`; `model`, `control_tokens`, `deepseek`, `differential`, `distributed`, `exit`,
//! `greedy`, `harmony` and `inkling` download Qwen3-0.6B (639 MB), `mtp` Qwen3.5-0.8B (550 MB),
//! `prefix_reuse`, `content_parts` and `system_messages` both, `hf_resolution` two of unsloth's
//! Qwen3-0.6B quantizations, and `unsupported` flan-t5-small (83 MB), from Hugging Face, and
//! run in `integration_llms.yml`.

#![expect(
    clippy::expect_used,
    reason = "set-up and helpers outside `#[test]` functions fail fast with `expect`"
)]

// The engine registers itself through a `linkme` slice, which only a linked crate fills.
use llms_llamacpp as _;

mod batching;
mod content_parts;
mod control_tokens;
mod deepseek;
mod differential;
mod distributed;
mod exit;
mod fixture;
mod ggml;
#[path = "../../llms/tests/ggml_fixture.rs"]
mod ggml_fixture;
mod greedy;
mod harmony;
mod hf_resolution;
mod inkling;
mod load_errors;
mod model;
mod mtp;
mod prefix_reuse;
mod sequences;
mod system_messages;
mod unsupported;

use std::path::PathBuf;
use std::sync::Arc;

use async_openai::types::chat::CreateChatCompletionRequest;
use llms::chat::{Chat, ReasoningDefault};

/// Qwen's own GGUF of Qwen3-0.6B, at a pinned revision: it reasons and calls tools, and
/// decodes fast enough on a CPU.
pub(crate) const MODEL: &str = "Qwen/Qwen3-0.6B-GGUF";
pub(crate) const REVISION: &str = "23749fefcc72300e3a2ad315e1317431b06b590a";
pub(crate) const FILE: &str = "Qwen3-0.6B-Q8_0.gguf";

/// The model through the runtime's own path: `create_hf_model` downloads the GGUF and hands
/// it to the registered llama.cpp engine.
pub(crate) async fn qwen3() -> Arc<dyn Chat> {
    let file = [PathBuf::from(FILE)];
    assert_eq!(
        llms::chat::engine::engine_for(&file).map(|engine| engine.name),
        Some("llama.cpp"),
        "the llama.cpp engine must be registered, or the model would load on mistral.rs"
    );
    llms::chat::create_hf_model(
        &format!("{MODEL}:{REVISION}"),
        None,
        &[FILE],
        llms::hf::HubParams::default(),
        None,
        None,
        ReasoningDefault {
            model_name: "qwen3-0.6b",
            effort: None,
        },
    )
    .await
    .expect("Qwen3-0.6B loads on llama.cpp")
}

/// The downloaded Qwen3-0.6B GGUF, for a test that loads a changed copy of it.
pub(crate) async fn qwen3_gguf() -> PathBuf {
    llms::chat::hf_files::download_model(
        &format!("{MODEL}:{REVISION}"),
        &[FILE],
        llms::chat::hf_files::Budget::Unmeasured,
        llms::hf::HubParams::default(),
        "qwen3-0.6b",
    )
    .await
    .expect("Qwen3-0.6B downloads")
    .dir
    .join(FILE)
}

pub(crate) fn numbers(text: &str) -> Vec<u32> {
    text.split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .map(|s| s.parse().expect("a run of digits is a number"))
        .collect()
}

pub(crate) fn request(body: serde_json::Value) -> CreateChatCompletionRequest {
    serde_json::from_value(body).expect("the request is a valid chat completion request")
}
