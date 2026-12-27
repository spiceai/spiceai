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
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
    CreateChatCompletionRequestArgs, FinishReason,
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

/// A request that takes the likeliest token each time, up to `limit` tokens.
fn greedy_request(text: &str, limit: u32) -> CreateChatCompletionRequest {
    let message = ChatCompletionRequestUserMessageArgs::default()
        .content(text)
        .build()
        .expect("a user message");
    CreateChatCompletionRequestArgs::default()
        .model("test")
        .messages([message.into()])
        .temperature(0.0_f32)
        .max_completion_tokens(limit)
        .build()
        .expect("a request")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_safetensors_model_answers() {
    let dir = ModelDir::new();
    write_safetensors(&dir.path("model.safetensors"));
    let model = dir
        .load("model.safetensors")
        .await
        .expect("the model loads");

    let response = model
        .chat_request(greedy_request("Hello", 8))
        .await
        .expect("the model answers");

    let usage = response.usage.expect("the answer reports its usage");
    assert_eq!(usage.prompt_tokens, 5, "one token for each byte of `Hello`");
    assert_eq!(usage.completion_tokens, 8, "the model writes to its limit");
}

/// The tokens of a [`ZeroGguf`]: two that end something, then the bytes.
fn gguf_tokens() -> Vec<String> {
    let vocab = tokenizer()["model"]["vocab"].clone();
    let mut bytes: Vec<_> = vocab
        .as_object()
        .expect("a vocabulary")
        .iter()
        .map(|(token, id)| (id.as_u64().expect("an id"), token.clone()))
        .collect();
    bytes.sort();
    ["<|user|>".to_string(), "<|endoftext|>".to_string()]
        .into_iter()
        .chain(bytes.into_iter().map(|(_, token)| token))
        .collect()
}

/// The `tokenizer.json` with those tokens, which a model can have beside its GGUF.
fn gguf_tokenizer_json() -> serde_json::Value {
    let mut json = tokenizer();
    json["added_tokens"][0]["id"] = json!(1);
    json["added_tokens"][0]["content"] = json!("<|endoftext|>");
    json["model"]["vocab"] = gguf_tokens()
        .into_iter()
        .enumerate()
        .map(|(id, token)| (token, json!(id)))
        .collect::<serde_json::Map<_, _>>()
        .into();
    json
}

/// A GGUF with no weights but zeros, so that every logit is equal and greedy decoding always
/// writes token 0, `<|user|>`. Token 1 is the end of sequence and the others are the bytes.
struct ZeroGguf {
    architecture: &'static str,
    metadata: Vec<u8>,
    entries: u64,
}

impl ZeroGguf {
    const U32: u32 = 4;
    const F32: u32 = 6;
    const STRING: u32 = 8;
    const ARRAY: u32 = 9;

    fn new(architecture: &'static str) -> Self {
        let mut gguf = Self {
            architecture,
            metadata: Vec::new(),
            entries: 0,
        };
        gguf.value(
            "general.architecture",
            Self::STRING,
            &Self::string(architecture),
        );
        gguf
    }

    fn string(text: &str) -> Vec<u8> {
        [&(text.len() as u64).to_le_bytes(), text.as_bytes()].concat()
    }

    fn value(&mut self, key: &str, kind: u32, value: &[u8]) {
        self.metadata.extend(Self::string(key));
        self.metadata.extend(kind.to_le_bytes());
        self.metadata.extend(value);
        self.entries += 1;
    }

    /// Sets `key` of the architecture, such as `block_count`.
    fn count(&mut self, key: &str, value: u32) {
        let key = format!("{}.{key}", self.architecture);
        self.value(&key, Self::U32, &value.to_le_bytes());
    }

    fn strings(&mut self, key: &str, values: &[String]) {
        let mut array = Self::STRING.to_le_bytes().to_vec();
        array.extend((values.len() as u64).to_le_bytes());
        array.extend(values.iter().flat_map(|value| Self::string(value)));
        self.value(key, Self::ARRAY, &array);
    }

    fn tokenizer(&mut self, model: &str) {
        self.value("tokenizer.ggml.model", Self::STRING, &Self::string(model));
        self.value("tokenizer.ggml.pre", Self::STRING, &Self::string("qwen2"));
        self.strings("tokenizer.ggml.tokens", &gguf_tokens());
        self.strings("tokenizer.ggml.merges", &[]);
        self.value(
            "tokenizer.ggml.eos_token_id",
            Self::U32,
            &1_u32.to_le_bytes(),
        );
        self.value(
            "tokenizer.chat_template",
            Self::STRING,
            &Self::string("{% for m in messages %}{{ m['content'] }}{% endfor %}"),
        );
    }

    /// Writes the file with `tensors`, each a name and its shape, rows first.
    fn write(self, path: &Path, tensors: &[(String, Vec<usize>)]) {
        const ALIGNMENT: usize = 32;
        const F32_TENSOR: u32 = 0;
        let mut bytes = b"GGUF".to_vec();
        bytes.extend(3_u32.to_le_bytes());
        bytes.extend((tensors.len() as u64).to_le_bytes());
        bytes.extend(self.entries.to_le_bytes());
        bytes.extend(self.metadata);
        let mut offset = 0_usize;
        for (name, shape) in tensors {
            bytes.extend(Self::string(name));
            bytes.extend(
                u32::try_from(shape.len())
                    .expect("few dimensions")
                    .to_le_bytes(),
            );
            for length in shape.iter().rev() {
                bytes.extend((*length as u64).to_le_bytes());
            }
            bytes.extend(F32_TENSOR.to_le_bytes());
            bytes.extend((offset as u64).to_le_bytes());
            offset += (shape.iter().product::<usize>() * 4).next_multiple_of(ALIGNMENT);
        }
        let data = bytes.len().next_multiple_of(ALIGNMENT);
        bytes.resize(data + offset, 0);
        std::fs::write(path, bytes).expect("writes the GGUF");
    }
}

/// A small GLM, three dense layers and one of experts, whose GGUF declares each token of
/// `end_of_turn` under its key, and a tokenizer of the kind `tokenizer`.
fn write_glm(path: &Path, end_of_turn: &[(&str, u32)], tokenizer: &str) {
    const WIDTH: usize = 8;
    const TOKENS: usize = 258;
    const DENSE_LAYERS: usize = 3;
    let mut gguf = ZeroGguf::new("glm-dsa");
    for (key, value) in [
        ("block_count", 4),
        ("leading_dense_block_count", 3),
        ("context_length", 128),
        ("embedding_length", 8),
        ("attention.head_count", 1),
        ("attention.head_count_kv", 1),
        ("attention.q_lora_rank", 8),
        ("attention.kv_lora_rank", 8),
        ("attention.key_length_mla", 8),
        ("attention.value_length_mla", 8),
        ("rope.dimension_count", 4),
        ("expert_count", 1),
        ("expert_used_count", 1),
    ] {
        gguf.count(key, value);
    }
    gguf.value(
        "glm-dsa.attention.layer_norm_rms_epsilon",
        ZeroGguf::F32,
        &1e-5_f32.to_le_bytes(),
    );
    gguf.tokenizer(tokenizer);
    for (key, token) in end_of_turn {
        gguf.value(key, ZeroGguf::U32, &token.to_le_bytes());
    }

    let vector = || vec![WIDTH];
    let square = || vec![WIDTH, WIDTH];
    let experts = || vec![1, WIDTH, WIDTH];
    let mut tensors = vec![
        ("token_embd.weight".to_string(), vec![TOKENS, WIDTH]),
        ("output.weight".to_string(), vec![TOKENS, WIDTH]),
        ("output_norm.weight".to_string(), vector()),
    ];
    for layer in 0..=DENSE_LAYERS {
        let mut parts = vec![
            ("attn_norm.weight", vector()),
            ("ffn_norm.weight", vector()),
            ("attn_q_a.weight", square()),
            ("attn_q_a_norm.weight", vector()),
            ("attn_q_b.weight", square()),
            ("attn_kv_a_mqa.weight", vec![WIDTH + 4, WIDTH]),
            ("attn_kv_a_norm.weight", vector()),
            ("attn_k_b.weight", vec![1, WIDTH, 4]),
            ("attn_v_b.weight", experts()),
            ("attn_output.weight", square()),
        ];
        if layer < DENSE_LAYERS {
            parts.extend([
                ("ffn_gate.weight", square()),
                ("ffn_up.weight", square()),
                ("ffn_down.weight", square()),
            ]);
        } else {
            parts.extend([
                ("ffn_gate_inp.weight", vec![1, WIDTH]),
                ("exp_probs_b.bias", vec![1]),
                ("ffn_gate_exps.weight", experts()),
                ("ffn_up_exps.weight", experts()),
                ("ffn_down_exps.weight", experts()),
                ("ffn_gate_shexp.weight", square()),
                ("ffn_up_shexp.weight", square()),
                ("ffn_down_shexp.weight", square()),
                // The sparse attention's, which the loader counts and does not use.
                ("indexer.attn_k.weight", square()),
                ("indexer.attn_q_b.weight", square()),
                ("indexer.k_norm.weight", vector()),
                ("indexer.proj.weight", square()),
            ]);
        }
        let parts = parts.into_iter();
        tensors.extend(parts.map(|(name, shape)| (format!("blk.{layer}.{name}"), shape)));
    }
    gguf.write(path, &tensors);
}

/// GLM ends its turn with `<|user|>`, which its GGUF declares as `eot_token_id`, whether the
/// tokenizer is the GGUF's own or a `tokenizer.json` beside it.
#[tokio::test(flavor = "multi_thread")]
async fn a_gguf_s_end_of_turn_tokens_end_the_reply() {
    const LIMIT: u32 = 4;
    const EOT: &str = "tokenizer.ggml.eot_token_id";
    const EOM: &str = "tokenizer.ggml.eom_token_id";
    // The model always writes token 0, so any other token ends nothing.
    for (end_of_turn, finish_reason, completion_tokens) in [
        (&[][..], FinishReason::Length, LIMIT),
        (&[(EOT, 0)], FinishReason::Stop, 1),
        (&[(EOM, 0)], FinishReason::Stop, 1),
        (&[(EOT, 0), (EOM, 2)], FinishReason::Stop, 1),
        (&[(EOT, 2), (EOM, 0)], FinishReason::Stop, 1),
        (&[(EOT, 2), (EOM, 3)], FinishReason::Length, LIMIT),
    ] {
        for tokenizer_json in [false, true] {
            let dir = tempfile::tempdir().expect("creates a model directory");
            let weights = dir.path().join("model.gguf");
            // Without a kind the loader knows, the model loads only with the `tokenizer.json`.
            let kind = if tokenizer_json { "unknown" } else { "gpt2" };
            write_glm(&weights, end_of_turn, kind);
            let tokenizer = tokenizer_json.then(|| dir.path().join("tokenizer.json"));
            if let Some(path) = &tokenizer {
                std::fs::write(path, gguf_tokenizer_json().to_string()).expect("writes the file");
            }
            let model = create_local_model(
                &[weights.to_string_lossy().to_string()],
                None,
                tokenizer.as_ref().and_then(|path| path.to_str()),
                None,
                None,
                None,
                LocalModelOptions::default(),
            )
            .await
            .expect("the model loads");

            let response = model
                .chat_request(greedy_request("Hello", LIMIT))
                .await
                .expect("the model answers");

            let usage = response.usage.expect("the answer reports its usage");
            assert_eq!(
                (response.choices[0].finish_reason, usage.completion_tokens),
                (Some(finish_reason), completion_tokens),
                "{end_of_turn:?}, with a tokenizer.json: {tokenizer_json}"
            );
        }
    }
}

/// `sysinfo` before 0.38.3 subtracts compressed pages from a Mac's available memory, so on a Mac
/// with many of them no model fits. Other machines show only the version.
#[test]
fn every_linked_sysinfo_counts_a_mac_s_available_memory() {
    let lock = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.lock"));
    let versions: Vec<[u64; 3]> = lock
        .split("[[package]]\nname = \"sysinfo\"\nversion = \"")
        .skip(1)
        .map(|package| {
            let (version, _) = package.split_once('"').expect("a closing quote");
            let parts: Vec<_> = version
                .split('.')
                .map(|part| part.parse().expect("a release version"))
                .collect();
            parts.try_into().expect("three numbers")
        })
        .collect();
    assert!(!versions.is_empty(), "Cargo.lock names no sysinfo");
    assert!(
        versions.iter().all(|version| *version >= [0, 38, 3]),
        "Cargo.lock holds a sysinfo before 0.38.3: {versions:?}"
    );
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
