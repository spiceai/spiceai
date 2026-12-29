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

//! A local BERT embedding model run by `text-embeddings-inference`. It has no encoder layers, so
//! an embedding is the mean, over the tokens, of the layer-normalized sum of each token's word,
//! position and type vectors, which `expected` works out without the engine.
use async_openai::types::embeddings::EmbeddingInput;
use llms::embeddings::{Embed, candle::tei::TeiEmbed};
use serde_json::json;
use std::{path::Path, time::Duration};
use tokenizers::TruncationDirection;

const WORDS: [[f32; 4]; 4] = [
    [0.1, 0.2, 0.3, 0.4],
    [1.0, 0.0, -1.0, 0.5],
    [0.3, -2.0, 0.7, 1.0],
    [0.0, 1.5, 0.25, -1.0],
];
/// The vectors of the first two positions; the others are 0.
const POSITIONS: [[f32; 4]; 2] = [[0.0, 0.1, 0.0, -0.1], [0.2, 0.0, -0.2, 0.0]];
/// More positions than the engine runs tokens in one batch.
const MAX_POSITIONS: usize = 16400;
const TYPES: [f32; 4] = [0.05, 0.0, 0.0, -0.05];

/// `model.safetensors`: the length of a JSON header, the header, then the tensors.
fn safetensors(tensors: &[(&str, &[usize], Vec<f32>)]) -> Vec<u8> {
    let mut header = serde_json::Map::new();
    let mut data: Vec<u8> = vec![];
    for (name, shape, values) in tensors {
        let start = data.len();
        data.extend(values.iter().flat_map(|value| value.to_le_bytes()));
        header.insert(
            (*name).to_string(),
            json!({ "dtype": "F32", "shape": shape, "data_offsets": [start, data.len()] }),
        );
    }
    let mut header = serde_json::to_vec(&header).expect("header");
    header.resize(header.len().next_multiple_of(8), b' ');
    let mut file = (header.len() as u64).to_le_bytes().to_vec();
    file.extend(header);
    file.extend(data);
    file
}

/// Writes the model to `dir` and loads it. Its tokenizer adds no special tokens.
async fn load(
    dir: &Path,
    max_seq_length: Option<usize>,
    truncate: Option<TruncationDirection>,
) -> TeiEmbed {
    let config = json!({
        "architectures": ["BertModel"], "model_type": "bert", "hidden_act": "gelu",
        "vocab_size": 4, "hidden_size": 4, "num_hidden_layers": 0, "num_attention_heads": 1,
        "intermediate_size": 4, "hidden_dropout_prob": 0.0, "max_position_embeddings": MAX_POSITIONS,
        "type_vocab_size": 1, "initializer_range": 0.02, "layer_norm_eps": 1e-12,
        "pad_token_id": 0,
    });
    let tokenizer = json!({
        "version": "1.0", "truncation": null, "padding": null, "added_tokens": [],
        "normalizer": null, "pre_tokenizer": { "type": "Whitespace" }, "post_processor": null,
        "decoder": { "type": "WordPiece", "prefix": "##", "cleanup": true },
        "model": {
            "type": "WordPiece", "unk_token": "[UNK]", "continuing_subword_prefix": "##",
            "max_input_chars_per_word": 100,
            "vocab": { "[UNK]": 0, "world": 1, "worlds": 2, "##s": 3 },
        },
    });
    let mut positions = POSITIONS.concat();
    positions.resize(MAX_POSITIONS * 4, 0.0);
    let weights = safetensors(&[
        ("embeddings.word_embeddings.weight", &[4, 4], WORDS.concat()),
        (
            "embeddings.position_embeddings.weight",
            &[MAX_POSITIONS, 4],
            positions,
        ),
        (
            "embeddings.token_type_embeddings.weight",
            &[1, 4],
            TYPES.to_vec(),
        ),
        ("embeddings.LayerNorm.weight", &[4], vec![1.0; 4]),
        ("embeddings.LayerNorm.bias", &[4], vec![0.0; 4]),
    ]);
    std::fs::write(dir.join("config.json"), config.to_string()).expect("config.json");
    std::fs::write(dir.join("tokenizer.json"), tokenizer.to_string()).expect("tokenizer.json");
    std::fs::write(dir.join("model.safetensors"), weights).expect("model.safetensors");
    TeiEmbed::from_local(
        &dir.join("model.safetensors"),
        &dir.join("config.json"),
        &dir.join("tokenizer.json"),
        Some("mean".to_string()),
        max_seq_length,
        truncate,
    )
    .await
    .expect("load the model")
}

fn expected(ids: &[usize]) -> Vec<f32> {
    let mut sum = [0.0_f32; 4];
    for (position, id) in ids.iter().enumerate() {
        let token: [f32; 4] =
            std::array::from_fn(|i| WORDS[*id][i] + POSITIONS[position][i] + TYPES[i]);
        let mean = token.iter().sum::<f32>() / 4.0;
        let deviation = (token.iter().map(|x| (x - mean).powi(2)).sum::<f32>() / 4.0).sqrt();
        for (total, x) in sum.iter_mut().zip(token) {
            *total += (x - mean) / deviation;
        }
    }
    let length = sum.iter().map(|x| x * x).sum::<f32>().sqrt();
    sum.iter().map(|x| x / length).collect()
}

/// The embedding of `input`, or the error; a request the engine never answers fails the test.
async fn embed(model: &TeiEmbed, input: EmbeddingInput) -> Result<Vec<f32>, String> {
    let answer = tokio::time::timeout(Duration::from_secs(30), model.embed(input))
        .await
        .expect("an answer within 30 seconds");
    answer
        .map(|vectors| vectors[0].clone())
        .map_err(|e| e.to_string())
}

fn assert_embeds(actual: &Result<Vec<f32>, String>, ids: &[usize]) {
    let actual = actual.as_ref().expect("an embedding");
    let expected = expected(ids);
    assert_eq!(actual.len(), expected.len());
    for (a, b) in actual.iter().zip(&expected) {
        assert!((a - b).abs() < 1e-4, "{ids:?}: {actual:?} vs {expected:?}");
    }
}

#[tokio::test]
async fn local_bert_embeds_token_ids_as_given_or_not_at_all() {
    let dir = tempfile::tempdir().expect("model directory");
    let model = load(dir.path(), None, None).await;

    let text = embed(&model, EmbeddingInput::String("worlds world".into())).await;
    assert_embeds(&text, &[2, 1]);
    let ids = embed(&model, EmbeddingInput::IntegerArray(vec![2, 1])).await;
    assert_embeds(&ids, &[2, 1]);
    // "world" "##s" reads as "worlds", a token of its own with another embedding.
    let ids = embed(&model, EmbeddingInput::IntegerArray(vec![1, 3])).await;
    assert_eq!(
        ids.expect_err("IDs that do not survive as text"),
        "Failed to create embedding: Input validation error: `inputs` has token IDs this model \
         cannot embed as given. Send the text instead"
    );
}

#[tokio::test]
async fn local_bert_serves_after_an_input_it_rejects() {
    let dir = tempfile::tempdir().expect("model directory");
    let model = load(dir.path(), None, None).await;

    for (input, cause) in [
        (
            EmbeddingInput::IntegerArray(vec![1, 4]),
            "`inputs` has token ID 4, which is not in the model's vocabulary",
        ),
        (
            EmbeddingInput::IntegerArray(vec![4]),
            "`inputs` has token ID 4, which is not in the model's vocabulary",
        ),
        (
            EmbeddingInput::String("  ".into()),
            "`inputs` has no tokens",
        ),
        (
            EmbeddingInput::IntegerArray(vec![1; 16385]),
            "`inputs` must have less than 16384 tokens. Given: 16385",
        ),
    ] {
        let error = embed(&model, input).await.expect_err("a rejected input");
        assert_eq!(
            error,
            format!("Failed to create embedding: Input validation error: {cause}")
        );
        let next = embed(&model, EmbeddingInput::String("world".into())).await;
        assert_embeds(&next, &[1]);
    }
}

#[tokio::test]
async fn local_bert_truncates_token_ids_on_the_side_asked_for() {
    // "worldss world" is "worlds" "##s" "world", so the last two tokens start inside a word.
    for (direction, kept) in [
        (TruncationDirection::Left, [3, 1]),
        (TruncationDirection::Right, [2, 3]),
    ] {
        let dir = tempfile::tempdir().expect("model directory");
        let model = load(dir.path(), Some(2), Some(direction)).await;
        for input in [
            EmbeddingInput::String("worldss world".into()),
            EmbeddingInput::IntegerArray(vec![2, 3, 1]),
        ] {
            assert_embeds(&embed(&model, input).await, &kept);
        }
    }
}

/// The engine tokenizes at most 250 characters for each token of the limit.
#[tokio::test]
async fn local_bert_cuts_a_very_long_text_on_the_side_asked_for() {
    let words = format!("world {}world", "worlds ".repeat(200));
    let padded = format!("{}world", " ".repeat(500));
    for (direction, kept, padded_kept) in [
        (TruncationDirection::Left, [2, 1], Some([1])),
        (TruncationDirection::Right, [1, 2], None),
    ] {
        let dir = tempfile::tempdir().expect("model directory");
        let model = load(dir.path(), Some(2), Some(direction)).await;
        let vector = embed(&model, EmbeddingInput::String(words.clone())).await;
        assert_embeds(&vector, &kept);
        let vector = embed(&model, EmbeddingInput::String(padded.clone())).await;
        match padded_kept {
            Some(ids) => assert_embeds(&vector, &ids),
            None => assert_eq!(
                vector.expect_err("a text cut to spaces"),
                "Failed to create embedding: Input validation error: `inputs` is blank in the part \
                 that `truncate` keeps"
            ),
        }
    }
}

/// A limit of 2 tokens allows 500 bytes of tokens, and "worlds" is 6.
#[tokio::test]
async fn local_bert_bounds_the_text_that_token_ids_stand_for() {
    let dir = tempfile::tempdir().expect("model directory");
    let model = load(dir.path(), Some(2), Some(TruncationDirection::Right)).await;
    let vector = embed(&model, EmbeddingInput::IntegerArray(vec![2; 83])).await;
    assert_embeds(&vector, &[2, 2]);
    let vector = embed(&model, EmbeddingInput::IntegerArray(vec![2; 84])).await;
    assert_eq!(
        vector.expect_err("504 bytes of tokens"),
        "Failed to create embedding: Input validation error: `inputs` has token IDs for more than \
         500 bytes of text"
    );
}

/// The limit is 500 characters, however many bytes they take. The em spaces take 3 each.
#[tokio::test]
async fn local_bert_cuts_a_very_long_text_by_characters() {
    let spaces = "\u{2003}".repeat(400);
    let blanks = " ".repeat(101);
    for (direction, text) in [
        (
            TruncationDirection::Right,
            format!("worlds{spaces}world{blanks}"),
        ),
        (
            TruncationDirection::Left,
            format!("{blanks}worlds{spaces}world"),
        ),
    ] {
        let dir = tempfile::tempdir().expect("model directory");
        let model = load(dir.path(), Some(2), Some(direction)).await;
        assert_embeds(&embed(&model, EmbeddingInput::String(text)).await, &[2, 1]);
    }
}
