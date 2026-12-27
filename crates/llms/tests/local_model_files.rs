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

//! Models mistral.rs loads from files on disk, with no network: a two-layer Llama with
//! generated safetensors weights, and the errors for files that are missing or damaged.
//!
//! Selected in the `nextest` gate (see `NEXTEST_FILTER` in the Makefile), like the other
//! credential-free `llms` integration tests.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequestArgs,
};
use llms::chat::{Chat, Error, LocalModelOptions, create_local_model};
use serde_json::json;

const EMBD: usize = 32;
const FEED_FORWARD: usize = 64;
const LAYERS: usize = 2;
const HEADS: usize = 4;
const EOS: usize = 256;
const VOCAB: usize = 257;

/// Every tensor of the model: its name and its shape, rows first.
fn tensors() -> Vec<(String, Vec<usize>)> {
    let mut all = vec![
        ("model.embed_tokens.weight".to_string(), vec![VOCAB, EMBD]),
        ("model.norm.weight".to_string(), vec![EMBD]),
        ("lm_head.weight".to_string(), vec![VOCAB, EMBD]),
    ];
    for layer in 0..LAYERS {
        for (name, shape) in [
            ("self_attn.q_proj", vec![EMBD, EMBD]),
            ("self_attn.k_proj", vec![EMBD, EMBD]),
            ("self_attn.v_proj", vec![EMBD, EMBD]),
            ("self_attn.o_proj", vec![EMBD, EMBD]),
            ("mlp.gate_proj", vec![FEED_FORWARD, EMBD]),
            ("mlp.down_proj", vec![EMBD, FEED_FORWARD]),
            ("mlp.up_proj", vec![FEED_FORWARD, EMBD]),
            ("input_layernorm", vec![EMBD]),
            ("post_attention_layernorm", vec![EMBD]),
        ] {
            all.push((format!("model.layers.{layer}.{name}.weight"), shape));
        }
    }
    all
}

/// Weights in [-0.1, 0.1), the same on every run, as little-endian `f32`s.
fn weights(seed: usize, shape: &[usize]) -> Vec<u8> {
    let mut state = 0x9E37_79B9_u32 ^ u32::try_from(seed).expect("a small seed");
    (0..shape.iter().product::<usize>())
        .flat_map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let unit = f32::from(u16::try_from(state >> 16).expect("16 bits")) / 65_536.0;
            ((unit - 0.5) * 0.2).to_le_bytes()
        })
        .collect()
}

fn write_safetensors(path: &Path) {
    let mut header = serde_json::Map::new();
    let mut data = Vec::new();
    for (seed, (name, shape)) in tensors().into_iter().enumerate() {
        let start = data.len();
        data.extend(weights(seed, &shape));
        header.insert(
            name,
            json!({"dtype": "F32", "shape": shape, "data_offsets": [start, data.len()]}),
        );
    }
    let header = serde_json::to_vec(&header).expect("the header serializes");
    let mut bytes = (header.len() as u64).to_le_bytes().to_vec();
    bytes.extend(header);
    bytes.extend(data);
    std::fs::write(path, bytes).expect("writes the weights");
}

/// A byte-level tokenizer: one token for each byte, and the end of sequence.
fn tokenizer() -> serde_json::Value {
    // GPT-2's printable stand-in for each byte.
    let printable =
        |b: u32| (33..=126).contains(&b) || (161..=172).contains(&b) || (174..=255).contains(&b);
    let mut next = 256;
    let vocab = (0..256u32)
        .map(|byte| {
            let code = if printable(byte) {
                byte
            } else {
                next += 1;
                next - 1
            };
            let stand_in = char::from_u32(code).expect("a valid character");
            (stand_in.to_string(), json!(byte))
        })
        .collect::<serde_json::Map<_, _>>();
    let byte_level = json!({"type": "ByteLevel", "add_prefix_space": false, "trim_offsets": true, "use_regex": true});
    json!({
        "version": "1.0", "truncation": null, "padding": null,
        "added_tokens": [{"id": EOS, "content": "</s>", "single_word": false, "lstrip": false, "rstrip": false, "normalized": false, "special": true}],
        "normalizer": null, "pre_tokenizer": byte_level, "post_processor": null, "decoder": byte_level,
        "model": {"type": "BPE", "dropout": null, "unk_token": null, "continuing_subword_prefix": null, "end_of_word_suffix": null, "fuse_unk": false, "byte_fallback": false, "vocab": vocab, "merges": []}
    })
}

/// A model directory without weights: `config.json`, `tokenizer.json`, `tokenizer_config.json`.
struct ModelDir(tempfile::TempDir);

impl ModelDir {
    fn new() -> Self {
        let dir = Self(tempfile::tempdir().expect("creates a model directory"));
        for (file, contents) in [
            (
                "config.json",
                json!({
                    "architectures": ["LlamaForCausalLM"], "model_type": "llama", "hidden_act": "silu",
                    "hidden_size": EMBD, "intermediate_size": FEED_FORWARD, "num_hidden_layers": LAYERS,
                    "num_attention_heads": HEADS, "num_key_value_heads": HEADS, "vocab_size": VOCAB,
                    "rms_norm_eps": 1e-5, "rope_theta": 10000.0, "max_position_embeddings": 512,
                    "eos_token_id": EOS, "tie_word_embeddings": false, "torch_dtype": "float32"
                }),
            ),
            ("tokenizer.json", tokenizer()),
            (
                "tokenizer_config.json",
                json!({"eos_token": "</s>", "chat_template": "{% for m in messages %}{{ m['content'] }}{% endfor %}"}),
            ),
        ] {
            std::fs::write(dir.path(file), contents.to_string()).expect("writes the file");
        }
        dir
    }

    fn path(&self, file: &str) -> PathBuf {
        self.0.path().join(file)
    }

    /// Loads `weights` with the directory's other files, those that exist, as Spice does for a
    /// `file:` model that names the directory.
    async fn load(&self, weights: &str) -> Result<Arc<dyn Chat>, Error> {
        let file = |name: &str| {
            let path = self.path(name);
            path.exists().then(|| path.to_string_lossy().to_string())
        };
        create_local_model(
            &[self.path(weights).to_string_lossy().to_string()],
            file("config.json").as_deref(),
            file("tokenizer.json").as_deref(),
            file("tokenizer_config.json").as_deref(),
            None,
            None,
            LocalModelOptions::default(),
        )
        .await
    }

    async fn load_error(&self, weights: &str) -> Error {
        match self.load(weights).await {
            Ok(_) => panic!("{weights} loaded"),
            Err(error) => error,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_safetensors_model_answers() {
    let dir = ModelDir::new();
    write_safetensors(&dir.path("model.safetensors"));
    let model = dir
        .load("model.safetensors")
        .await
        .expect("the model loads");
    let message = ChatCompletionRequestUserMessageArgs::default()
        .content("Hello")
        .build()
        .expect("a user message");
    let request = CreateChatCompletionRequestArgs::default()
        .model("test")
        .messages([message.into()])
        .temperature(0.0_f32)
        .max_completion_tokens(8u32)
        .build()
        .expect("a request");

    let response = model
        .chat_request(request)
        .await
        .expect("the model answers");

    let usage = response.usage.expect("the answer reports its usage");
    assert_eq!(usage.prompt_tokens, 5, "one token for each byte of `Hello`");
    assert_eq!(usage.completion_tokens, 8, "the model writes to its limit");
}

#[tokio::test]
async fn ggml_without_a_chat_template_is_not_retried() {
    crate::require_process_per_test("the local model loader configures the process-wide ring");
    let dir = ModelDir::new();
    std::fs::remove_file(dir.path("tokenizer_config.json")).expect("removes the template");
    let weights = crate::ggml_fixture::part(*b"tjgg", 3, None, b"D");
    std::fs::write(dir.path("model.ggml"), weights).expect("writes the weights");

    let error = dir.load_error("model.ggml").await;

    assert_eq!(
        error.to_string(),
        format!(
            "Invalid value for parameter chat_template. GGML model '{}' has no chat template. Set `params.chat_template` or supply a `tokenizer_config.json` with a chat template in `files`.",
            dir.path("model.ggml").display()
        )
    );
    assert!(
        matches!(&error, Error::InvalidParamValueError { param, .. } if param == "chat_template")
    );
    assert!(error.is_configuration_error(), "no retry can clear it");
}

#[tokio::test]
async fn a_file_the_weights_need_is_named() {
    for needed in ["config.json", "tokenizer.json"] {
        let dir = ModelDir::new();
        let weights = "model.safetensors";
        std::fs::write(dir.path(weights), "unread").expect("writes the weights");
        std::fs::remove_file(dir.path(needed)).expect("removes the file");

        let error = dir.load_error(weights).await;

        assert_eq!(
            error.to_string(),
            format!(
                "The model weights '{}' need a `{needed}`, and the model has none. Put `{needed}` beside the weights and point `from` at their folder, or list it in the model's `files`. See: https://spiceai.org/docs/components/models/filesystem",
                dir.path(weights).display()
            )
        );
        assert!(
            !error.is_configuration_error(),
            "the file can still arrive, so the load is retried"
        );
    }
}

/// A Git LFS pointer, what a clone without LFS leaves in place of the weights.
#[tokio::test]
async fn damaged_weights_are_named() {
    let dir = ModelDir::new();
    let weights = dir.path("model.safetensors");
    std::fs::write(
        &weights,
        "version https://git-lfs.github.com/spec/v1\noid sha256:0\nsize 1\n",
    )
    .expect("writes the pointer");

    let error = dir.load_error("model.safetensors").await;

    assert!(
        matches!(error, Error::FailedToLoadModel { .. }),
        "{error:?}"
    );
    let error = error.to_string();
    assert!(error.contains(&*weights.to_string_lossy()), "{error}");
}

/// mistral.rs unwraps its parse of `tokenizer_config.json`, so a damaged one panics in it.
#[tokio::test]
async fn a_panic_in_the_loader_is_a_load_error() {
    let dir = ModelDir::new();
    write_safetensors(&dir.path("model.safetensors"));
    std::fs::write(dir.path("tokenizer_config.json"), "{ not json").expect("writes the file");

    let error = dir.load_error("model.safetensors").await;

    assert!(
        matches!(error, Error::FailedToLoadModel { .. }),
        "{error:?}"
    );
    let error = error.to_string();
    assert!(error.contains("the model loader stopped: "), "{error}");
}

/// A model of `hidden` by `hidden` layers and a `vocab` of tokens, with weights of the size its
/// `config.json` declares. The weights are a hole in a sparse file, so they take no disk.
fn write_oversized(dir: &ModelDir, hidden: usize, vocab: usize) {
    let path = dir.path("config.json");
    let config = std::fs::read_to_string(&path).expect("reads the config");
    let mut config: serde_json::Value = serde_json::from_str(&config).expect("the config parses");
    config["hidden_size"] = json!(hidden);
    config["intermediate_size"] = json!(2 * hidden);
    config["vocab_size"] = json!(vocab);
    std::fs::write(&path, config.to_string()).expect("writes the config");

    let scaled = |dimension: usize| match dimension {
        VOCAB => vocab,
        FEED_FORWARD => 2 * hidden,
        EMBD => hidden,
        other => panic!("no scale for {other}"),
    };
    let mut header = serde_json::Map::new();
    let mut end = 0;
    for (name, shape) in tensors() {
        let shape: Vec<usize> = shape.into_iter().map(scaled).collect();
        let start = end;
        end += 4 * shape.iter().product::<usize>();
        header.insert(
            name,
            json!({"dtype": "F32", "shape": shape, "data_offsets": [start, end]}),
        );
    }
    let header = serde_json::to_vec(&header).expect("the header serializes");
    let mut bytes = (header.len() as u64).to_le_bytes().to_vec();
    bytes.extend(header);
    let length = bytes.len() + end;
    let weights = dir.path("model.safetensors");
    std::fs::write(&weights, bytes).expect("writes the header");
    std::fs::File::options()
        .write(true)
        .open(&weights)
        .and_then(|file| file.set_len(length as u64))
        .expect("extends the weights");
}

/// On the CPU the engine words a model whose layers do not fit differently from one whose
/// embeddings alone do not, and with the `metal` feature it has one wording for both. None is a
/// bug in Spice to report.
#[tokio::test]
async fn a_model_larger_than_memory_says_what_to_do() {
    const LAYERS_OF_5_TIB: (usize, usize) = (1 << 18, VOCAB);
    const EMBEDDINGS_OF_8_TIB: (usize, usize) = (1 << 10, 1 << 30);
    for (hidden, vocab) in [LAYERS_OF_5_TIB, EMBEDDINGS_OF_8_TIB] {
        let dir = ModelDir::new();
        write_oversized(&dir, hidden, vocab);

        let error = dir.load_error("model.safetensors").await;

        assert_eq!(
            error.to_string(),
            "The model needs more memory than is available. Free memory, run Spice on a machine with more, or use a smaller model, such as a GGUF quantization of this one. See: https://spiceai.org/docs/components/models"
        );
        assert!(
            !error.is_configuration_error(),
            "memory can be freed, so the load is retried"
        );
    }
}
