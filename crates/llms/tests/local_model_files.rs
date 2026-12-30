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
//! generated safetensors weights, one that writes a reply the test chooses, and the errors for
//! files that are missing or damaged.
//!
//! Selected in the `nextest` gate (see `NEXTEST_FILTER` in the Makefile), like the other
//! credential-free `llms` integration tests.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_openai::error::OpenAIError;
use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequest,
    CreateChatCompletionRequestArgs,
};
use futures::StreamExt;
use llms::chat::{ApiErrorKind, Chat, Error, LocalModelOptions, create_local_model};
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
    write_tensors(
        path,
        tensors()
            .into_iter()
            .enumerate()
            .map(|(seed, (name, shape))| {
                let data = weights(seed, &shape);
                (name, shape, data)
            }),
    );
}

fn write_tensors(path: &Path, tensors: impl Iterator<Item = (String, Vec<usize>, Vec<u8>)>) {
    let mut header = serde_json::Map::new();
    let mut data = Vec::new();
    for (name, shape, bytes) in tensors {
        let start = data.len();
        data.extend(bytes);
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

/// A byte-level tokenizer: one token for each byte, the end of sequence, and `pieces`, tokens
/// that no prompt is encoded to, since the tokenizer has no merges.
fn tokenizer(pieces: &[&str]) -> serde_json::Value {
    // GPT-2's printable stand-in for each byte.
    let printable =
        |b: u32| (33..=126).contains(&b) || (161..=172).contains(&b) || (174..=255).contains(&b);
    let mut next = 256;
    let stand_ins = (0..256u32)
        .map(|byte| {
            let code = if printable(byte) {
                byte
            } else {
                next += 1;
                next - 1
            };
            char::from_u32(code).expect("a valid character")
        })
        .collect::<Vec<_>>();
    let bytes = stand_ins.iter().map(ToString::to_string);
    let written = pieces.iter().map(|piece| {
        let stand_in = |byte| stand_ins[usize::from(byte)];
        piece.bytes().map(stand_in).collect::<String>()
    });
    let vocab = (0..EOS)
        .chain(VOCAB..)
        .zip(bytes.chain(written))
        .map(|(id, token)| (token, json!(id)))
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
            ("tokenizer.json", tokenizer(&[])),
            (
                "tokenizer_config.json",
                json!({"eos_token": "</s>", "chat_template": "{% for m in messages %}{{ m['content'] }}{% endfor %}"}),
            ),
        ] {
            std::fs::write(dir.path(file), contents.to_string()).expect("writes the file");
        }
        dir
    }

    /// A model that answers every request with `pieces`, one token each. Its next token depends
    /// on the last one alone: the prompt ends in `Q`, `Q` is followed by the first piece, each
    /// piece by the next, and the last by the end of sequence.
    fn replying(pieces: &[&str]) -> Self {
        assert!(
            pieces.iter().all(|piece| piece.len() > 1),
            "a piece of one byte would take that byte's place in the vocabulary"
        );
        let dir = Self::new();
        let vocab = VOCAB + pieces.len();
        let hidden = vocab.next_multiple_of(2 * HEADS);
        let mut following = vec![EOS; vocab];
        let mut last = usize::from(b'Q');
        for piece in VOCAB..vocab {
            following[last] = piece;
            last = piece;
        }

        // The layer adds nothing to a token's embedding, which is the token's own direction.
        let matrix = |rows: usize, columns: usize, ones: &[(usize, usize)]| {
            let mut values = vec![0.0_f32; rows * columns];
            for (row, column) in ones {
                values[row * columns + column] = 10.0;
            }
            (vec![rows, columns], values)
        };
        let ones = || (vec![hidden], vec![1.0_f32; hidden]);
        let own = (0..vocab).map(|token| (token, token)).collect::<Vec<_>>();
        let next = following
            .iter()
            .enumerate()
            .map(|(token, next)| (*next, token));
        let next = next.collect::<Vec<_>>();
        let layer = |name: &str| format!("model.layers.0.{name}.weight");
        let tensors = [
            (
                "model.embed_tokens.weight".to_string(),
                matrix(vocab, hidden, &own),
            ),
            ("lm_head.weight".to_string(), matrix(vocab, hidden, &next)),
            ("model.norm.weight".to_string(), ones()),
            (layer("input_layernorm"), ones()),
            (layer("post_attention_layernorm"), ones()),
            (layer("self_attn.q_proj"), matrix(hidden, hidden, &[])),
            (layer("self_attn.k_proj"), matrix(hidden, hidden, &[])),
            (layer("self_attn.v_proj"), matrix(hidden, hidden, &[])),
            (layer("self_attn.o_proj"), matrix(hidden, hidden, &[])),
            (layer("mlp.gate_proj"), matrix(FEED_FORWARD, hidden, &[])),
            (layer("mlp.up_proj"), matrix(FEED_FORWARD, hidden, &[])),
            (layer("mlp.down_proj"), matrix(hidden, FEED_FORWARD, &[])),
        ];
        write_tensors(
            &dir.path("model.safetensors"),
            tensors.into_iter().map(|(name, (shape, values))| {
                (
                    name,
                    shape,
                    values.into_iter().flat_map(f32::to_le_bytes).collect(),
                )
            }),
        );

        let config = std::fs::read(dir.path("config.json")).expect("reads the config");
        let mut config: serde_json::Value =
            serde_json::from_slice(&config).expect("the config is JSON");
        config["hidden_size"] = json!(hidden);
        config["num_hidden_layers"] = json!(1);
        config["vocab_size"] = json!(vocab);
        let template = json!({"eos_token": "</s>", "chat_template": "{% for m in messages %}{{ m['content'] }}{% endfor %}Q"});
        for (file, contents) in [
            ("config.json", config),
            ("tokenizer.json", tokenizer(pieces)),
            ("tokenizer_config.json", template),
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

    let response = model
        .chat_request(hello(8))
        .await
        .expect("the model answers");

    let usage = response.usage.expect("the answer reports its usage");
    assert_eq!(usage.prompt_tokens, 5, "one token for each byte of `Hello`");
    assert_eq!(usage.completion_tokens, 8, "the model writes to its limit");
}

/// A client retries a server error, and a request the model can't serve fails the same way
/// again.
#[tokio::test(flavor = "multi_thread")]
async fn a_safetensors_model_refuses_what_it_cannot_serve_as_an_invalid_request() {
    let dir = ModelDir::new();
    write_safetensors(&dir.path("model.safetensors"));
    let model = dir
        .load("model.safetensors")
        .await
        .expect("the model loads");

    for (request, message) in [
        (
            asking(&"x".repeat(513), 8),
            "the prompt is longer than the 512 tokens the model's context holds. Shorten the conversation, or use a model with a longer context.",
        ),
        (asking("", 8), "Received an empty prompt."),
        (hello(0), "max_tokens must be at least 1."),
    ] {
        let mut streamed = request.clone();
        streamed.stream = Some(true);
        let whole = model.chat_request(request).await;
        let first = model
            .chat_stream(streamed)
            .await
            .expect("a stream")
            .next()
            .await
            .expect("an item");
        for error in [whole.err(), first.err()] {
            let Some(OpenAIError::ApiError(error)) = error else {
                panic!("expected `{message}`, got {error:?}");
            };
            assert_eq!(error.message, message);
            assert_eq!(
                ApiErrorKind::of(&error),
                Some(ApiErrorKind::InvalidRequest),
                "{message}"
            );
        }
    }

    model
        .chat_request(hello(8))
        .await
        .expect("the model answers the next request");
}

/// No request can succeed, so the model is at fault and not the client: a route counts it
/// against the model.
#[tokio::test(flavor = "multi_thread")]
async fn a_safetensors_model_without_a_chat_template_is_not_an_invalid_request() {
    let dir = ModelDir::new();
    write_safetensors(&dir.path("model.safetensors"));
    std::fs::write(
        dir.path("tokenizer_config.json"),
        r#"{"eos_token": "</s>"}"#,
    )
    .expect("writes a config without a template");
    let model = dir
        .load("model.safetensors")
        .await
        .expect("the model loads");

    let error = model.chat_request(hello(8)).await.err();

    let Some(OpenAIError::ApiError(error)) = error else {
        panic!("expected an API error, got {error:?}");
    };
    assert!(
        error.message.contains("does not have a chat template"),
        "{}",
        error.message
    );
    assert_eq!(ApiErrorKind::of(&error), None);
}

fn hello(limit: u32) -> CreateChatCompletionRequest {
    asking("Hello", limit)
}

fn asking(prompt: &str, limit: u32) -> CreateChatCompletionRequest {
    let message = ChatCompletionRequestUserMessageArgs::default()
        .content(prompt)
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

/// What a streamed reply adds up to: its text, its tool calls as `(index, name, arguments)`, how
/// it finished, and its `(prompt, completion)` tokens.
async fn streamed(
    model: &dyn Chat,
    mut request: CreateChatCompletionRequest,
) -> (
    String,
    Vec<(u32, String, String)>,
    Vec<String>,
    Vec<(u32, u32)>,
) {
    request.stream = Some(true);
    let mut stream = model.chat_stream(request).await.expect("a stream");
    let (mut text, mut calls, mut finishes, mut usages) = Default::default();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("a chunk");
        if let Some(usage) = chunk.usage {
            Vec::push(&mut usages, (usage.prompt_tokens, usage.completion_tokens));
        }
        for choice in chunk.choices {
            String::push_str(&mut text, &choice.delta.content.unwrap_or_default());
            for call in choice.delta.tool_calls.unwrap_or_default() {
                let function = call.function.expect("a function call");
                Vec::push(
                    &mut calls,
                    (
                        call.index,
                        function.name.expect("the function's name"),
                        function.arguments.expect("the function's arguments"),
                    ),
                );
            }
            if let Some(finish) = choice.finish_reason {
                Vec::push(&mut finishes, format!("{finish:?}"));
            }
        }
    }
    (text, calls, finishes, usages)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_safetensors_model_streams_its_answer() {
    let dir = ModelDir::replying(&["It is", " 4", " °C", " now."]);
    let model = dir
        .load("model.safetensors")
        .await
        .expect("the model loads");

    let (text, calls, finishes, usages) = streamed(model.as_ref(), hello(16)).await;

    assert_eq!(text, "It is 4 °C now.");
    assert_eq!(calls, []);
    assert_eq!(finishes, ["Stop"]);
    assert_eq!(usages, [(6, 5)], "`HelloQ`; four pieces and the end");
}

/// The index tells the calls of one reply apart: a client joins the parts of a call by it.
#[tokio::test(flavor = "multi_thread")]
async fn tool_calls_of_one_streamed_reply_have_their_own_index() {
    let call = |city: &str| {
        format!(
            "<tool_call>\n{{\"name\": \"weather\", \"arguments\": {{\"city\": \"{city}\"}}}}\n</tool_call>"
        )
    };
    let dir = ModelDir::replying(&[&format!("{}\n{}", call("Oslo"), call("Lima"))]);
    let model = dir
        .load("model.safetensors")
        .await
        .expect("the model loads");
    let mut request = hello(16);
    request.tools = serde_json::from_value(json!([{"type": "function", "function": {
        "name": "weather",
        "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}
    }}]))
    .expect("a tool");

    let (text, calls, finishes, _) = streamed(model.as_ref(), request).await;

    let expected = |index, city: &str| {
        let arguments = json!({"city": city}).to_string();
        (index, "weather".to_string(), arguments)
    };
    assert_eq!(calls, [expected(0, "Oslo"), expected(1, "Lima")]);
    assert_eq!(finishes, ["ToolCalls"]);
    assert_eq!(text, "");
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
