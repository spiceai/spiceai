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

//! A one-layer Llama in llama.cpp's legacy GGML, GGMF and GGJT layouts, written without the loader under test.
//! Zero attention and MLP leave the one-hot token embedding on the residual path. The
//! output matrix sends A to B, B to C, and C to EOS. RMS normalization preserves the argmax.

use std::sync::Arc;

use async_openai::types::chat::{CreateChatCompletionRequest, FinishReason};
use futures::TryStreamExt;
use llms::chat::Chat;
use serde_json::json;

pub(super) const TEMPLATE: &str = "{{ messages[0]['content'] }}";

// The extra token pads the vocabulary to an even row count for two checkpoint parts.
const VOCAB: usize = 264;

fn projection(version: u32) -> Vec<u8> {
    let mut rows = [[0u8; 32]; VOCAB];
    for (row, col) in [(260, 0), (261, 1), (2, 2)] {
        rows[row][col] = 1;
    }
    let mut output = Vec::new();
    for row in rows {
        if version == 3 {
            // Q8_0 uses a half-precision scale of 1 followed by signed bytes.
            output.extend([0x00, 0x3c]);
            output.extend(row);
        } else {
            // Older Q4_0 uses an f32 scale. The nibbles were adjacent until GGJT v2.
            output.extend(1f32.to_le_bytes());
            for i in 0..16 {
                let (lo, hi) = if version == 1 {
                    (2 * i, 2 * i + 1)
                } else {
                    (i, i + 16)
                };
                output.push((row[lo] + 8) | ((row[hi] + 8) << 4));
            }
        }
    }
    output
}

pub(super) fn part(magic: [u8; 4], version: u32, index: Option<usize>, last: &[u8]) -> Vec<u8> {
    // 3 special tokens, the 256 byte tokens, A, B, C, AB and one more piece.
    let mut bytes = magic.to_vec();
    if magic != *b"lmgg" {
        bytes.extend(version.to_le_bytes());
    }
    for n in [264u32, 32, 32, 2, 1, 16, if version == 3 { 7 } else { 2 }] {
        bytes.extend(n.to_le_bytes());
    }
    let mut token = |s: &[u8]| {
        bytes.extend(u32::try_from(s.len()).expect("token length").to_le_bytes());
        bytes.extend(s);
        // A+B is a valid pair merge, despite scoring below the sum of the separate pieces.
        let score = if s == b"AB" || s == b"AA" { -2f32 } else { 0. };
        if magic != *b"lmgg" {
            bytes.extend(score.to_le_bytes());
        }
    };
    for special in ["<unk>", "<s>", "</s>"] {
        token(special.as_bytes());
    }
    for byte in 0..=255 {
        token(&[byte]);
    }
    for byte in b"ABC" {
        token(&[*byte]);
    }

    token(b"AB");
    token(last);
    let mut tensor = |name: &str, dims: &[u32], kind: u32, data: Vec<u8>| {
        let mut dims = dims.to_vec();
        let mut data = data;
        if let Some(i) = index
            && dims.len() == 2
        {
            // llama.cpp 2d5db4837, llama_load_tensor::calc_split_type.
            if name == "tok_embeddings.weight" || name.contains(".wo.") || name.contains(".w2.") {
                let width = data.len() / dims[1] as usize / 2;
                dims[0] /= 2;
                data = data
                    .chunks_exact(2 * width)
                    .flat_map(|row| row[i * width..(i + 1) * width].iter().copied())
                    .collect();
            } else {
                dims[1] /= 2;
                let size = data.len() / 2;
                data = data[i * size..(i + 1) * size].to_vec();
            }
        }
        for n in [
            u32::try_from(dims.len()).expect("rank"),
            u32::try_from(name.len()).expect("name length"),
            kind,
        ] {
            bytes.extend(n.to_le_bytes());
        }
        for d in dims {
            bytes.extend(d.to_le_bytes());
        }
        bytes.extend(name.as_bytes());
        if magic == *b"tjgg" {
            bytes.resize(bytes.len().next_multiple_of(32), 0);
        }
        bytes.extend(data);
    };
    let mut embeddings = vec![0f32; VOCAB * 32];
    for i in 0..3 {
        embeddings[(259 + i) * 32 + i] = 1.;
    }
    // AB has the same embedding as A. Treating it as A then B would yield only C.
    embeddings[262 * 32] = 1.;
    tensor(
        "tok_embeddings.weight",
        &[32, 264],
        0,
        embeddings.into_iter().flat_map(f32::to_le_bytes).collect(),
    );
    tensor(
        "output.weight",
        &[32, 264],
        if version == 3 { 8 } else { 2 },
        projection(version),
    );
    for name in ["norm", "layers.0.attention_norm", "layers.0.ffn_norm"] {
        tensor(
            &format!("{name}.weight"),
            &[32],
            0,
            1f32.to_le_bytes().repeat(32),
        );
    }
    for (name, rows) in [
        ("attention.wq", 32),
        ("attention.wk", 16),
        ("attention.wv", 16),
        ("attention.wo", 32),
        ("feed_forward.w1", 96),
        ("feed_forward.w2", 32),
        ("feed_forward.w3", 96),
    ] {
        let cols = if name == "feed_forward.w2" { 96 } else { 32 };
        tensor(
            &format!("layers.0.{name}.weight"),
            &[cols, rows],
            0,
            vec![0; (cols * rows * 4) as usize],
        );
    }
    bytes
}

fn request(stream: bool, text: &str) -> CreateChatCompletionRequest {
    serde_json::from_value(json!({
        "model":"tiny", "messages":[{"role":"user","content":text}],
        "temperature":0.0, "stream":stream, "max_completion_tokens":5
    }))
    .expect("chat request")
}

pub(super) async fn replies(model: &Arc<dyn Chat>, text: &str, expected: &str) {
    let reply = model
        .chat_request(request(false, text))
        .await
        .expect("completion");
    assert_eq!(reply.choices.len(), 1);
    assert_eq!(reply.choices[0].message.content.as_deref(), Some(expected));
    assert_eq!(reply.choices[0].finish_reason, Some(FinishReason::Stop));
    let mut chunks = model
        .chat_stream(request(true, text))
        .await
        .expect("stream");
    let mut content = String::new();
    let mut finishes = Vec::new();
    while let Some(chunk) = chunks.try_next().await.expect("next chunk") {
        for choice in chunk.choices {
            content.push_str(choice.delta.content.as_deref().unwrap_or_default());
            finishes.extend(choice.finish_reason);
        }
    }
    assert_eq!(content, expected);
    assert_eq!(finishes, [FinishReason::Stop]);
}
