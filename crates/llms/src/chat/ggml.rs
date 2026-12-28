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

//! Legacy Llama files interleave tensor headers and data. Repack them for the same Llama
//! inference and KV cache implementation as GGUF. Only the vocabulary and the tensor index
//! are held in memory. Compatible blocks are copied verbatim. Obsolete encodings expand to f32.
//!
//! Format reference: llama.cpp's `convert_llama_ggml_to_gguf.py` at the workspace pin.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use serde::Deserialize;
use tempfile::NamedTempFile;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn word(input: &mut impl Read) -> io::Result<u32> {
    let mut bytes = [0; 4];
    input.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn string(out: &mut impl Write, value: &str) -> io::Result<()> {
    out.write_all(&(value.len() as u64).to_le_bytes())?;
    out.write_all(value.as_bytes())
}

#[derive(Default, Deserialize)]
struct Config {
    max_position_embeddings: Option<u32>,
    rms_norm_eps: Option<f32>,
    rope_theta: Option<f32>,
    rope_scaling: Option<serde::de::IgnoredAny>,
}

#[derive(PartialEq)]
struct Header {
    magic: [u8; 4],
    multiple: u32,
    file_type: u32,
    // Unversioned GGML lacks scores. GGMF adds them. GGJT also aligns tensor data.
    ggjt: Option<u32>,
    vocab: u32,
    width: u32,
    heads: u32,
    layers: u32,
    tokens: Vec<String>,
    scores: Vec<f32>,
    types: Vec<i32>,
}

impl Header {
    fn read(input: &mut impl Read) -> io::Result<Self> {
        let magic = word(input)?.to_le_bytes();
        let ggjt = match &magic {
            b"lmgg" => None,
            b"fmgg" if word(input)? == 1 => None,
            b"tjgg" => match word(input)? {
                version @ 1..=3 => Some(version),
                version => return Err(invalid(format!("unsupported GGJT version {version}"))),
            },
            _ => return Err(invalid("expected a GGML, GGMF v1 or GGJT v1–3 Llama file")),
        };
        let vocab = word(input)?;
        let width = word(input)?;
        let multiple = word(input)?;
        let heads = word(input)?;
        let layers = word(input)?;
        let rotary = word(input)?;
        let file_type = word(input)?;
        if vocab < 3
            || width == 0
            || heads == 0
            || layers == 0
            || !width.is_multiple_of(heads)
            || rotary != width / heads
            || !rotary.is_multiple_of(2)
        {
            return Err(invalid(
                "invalid GGML vocabulary, layer count or attention dimensions",
            ));
        }
        let mut tokens = Vec::new();
        let mut scores = Vec::new();
        let mut types = Vec::new();
        for id in 0..vocab {
            let len = word(input)?;
            // Match the converter's upper bound for a single vocabulary entry before
            // allocating. A length read from tensor data could otherwise be gigabytes.
            if len >= 4096 {
                return Err(invalid(format!(
                    "invalid GGML token length {len} at ID {id}"
                )));
            }
            let mut raw = vec![0; len as usize];
            input.read_exact(&mut raw)?;
            let score = if &magic == b"lmgg" {
                0.
            } else {
                f32::from_bits(word(input)?)
            };
            if !score.is_finite() {
                return Err(invalid(format!("invalid GGML score for token {id}")));
            }
            // GGML stores decoded pieces, including raw byte fallback tokens. Restore
            // SentencePiece spellings without lossy UTF-8 replacement or reordering IDs.
            let (piece, kind) = match id {
                0 => ("<unk>".to_owned(), 2),
                1 => ("<s>".to_owned(), 3),
                2 => ("</s>".to_owned(), 3),
                3..=258 if raw.len() == 1 => (format!("<0x{:02X}>", raw[0]), 6),
                _ if raw.is_empty() => (String::new(), 3),
                _ => (
                    String::from_utf8(raw)
                        .map_err(|_| invalid(format!("invalid GGML token {id}")))?
                        .replace(' ', "▁"),
                    1,
                ),
            };
            tokens.push(piece);
            scores.push(score);
            types.push(kind);
        }
        Ok(Self {
            magic,
            multiple,
            file_type,
            ggjt,
            vocab,
            width,
            heads,
            layers,
            tokens,
            scores,
            types,
        })
    }
}

/// Reconstruct Llama's `SentencePiece` BPE. The GGUF loader would use a unigram model.
/// Rank every valid pair by the score of its merged piece.
fn tokenizer(header: &Header) -> io::Result<NamedTempFile> {
    use serde_json::json;

    let vocab: BTreeMap<_, _> = header
        .tokens
        .iter()
        .enumerate()
        .map(|(i, token)| (token.as_str(), i))
        .collect();
    if vocab.len() != header.tokens.len() {
        return Err(invalid(
            "duplicate GGML vocabulary entries. Supply the model's tokenizer.json",
        ));
    }
    let mut pieces: Vec<_> = header
        .tokens
        .iter()
        .zip(&header.scores)
        .zip(&header.types)
        .filter_map(|((piece, score), kind)| {
            (*kind == 1 && piece.chars().nth(1).is_some()).then_some((piece, score))
        })
        .collect();
    pieces.sort_by(|(_, a), (_, b)| b.total_cmp(a));
    let mut merges = Vec::new();
    for group in pieces.chunk_by(|a, b| a.1.total_cmp(b.1).is_eq()) {
        let start = merges.len();
        for (piece, _) in group {
            for (at, _) in piece.char_indices().skip(1) {
                let (left, right) = piece.split_at(at);
                if vocab.contains_key(left) && vocab.contains_key(right) {
                    merges.push([left, right]);
                }
            }
        }
        if group.len() > 1 {
            // SentencePiece resolves equal scores by position. In Llama's runs of
            // spaces the leftmost merge extends the longest available prefix.
            // For overlapping rules like AB and BC no fixed BPE rank can do that.
            let ties = &mut merges[start..];
            if group
                .iter()
                .all(|(piece, _)| piece.chars().all(|c| c == '▁'))
            {
                ties.sort_by_key(|[left, _]| std::cmp::Reverse(left.len()));
            } else {
                let mut starts = BTreeMap::new();
                for [left, _] in ties.iter() {
                    *starts.entry(*left).or_insert(0_usize) += 1;
                }
                if ties.iter().any(|[left, right]| {
                    starts.get(right).copied().unwrap_or_default() > usize::from(left == right)
                }) {
                    return Err(invalid(
                        "ambiguous GGML merge scores. Supply the model's tokenizer.json",
                    ));
                }
            }
        }
    }
    let special = header
        .tokens
        .iter()
        .take(3)
        .enumerate()
        .map(|(id, token)| {
            json!({
                "id": id, "content": token, "special": true, "normalized": false,
                "single_word": false, "lstrip": false, "rstrip": false
            })
        })
        .collect::<Vec<_>>();
    let tokenizer = json!({
        "version": "1.0", "added_tokens": special,
        "normalizer": {"type":"Sequence", "normalizers":[
            {"type":"Prepend","prepend":"▁"},
            {"type":"Replace","pattern":{"String":" "},"content":"▁"}
        ]},
        "decoder": {"type":"Sequence","decoders":[
            {"type":"Replace","pattern":{"String":"▁"},"content":" "},
            {"type":"ByteFallback"}, {"type":"Fuse"},
            {"type":"Strip","content":" ","start":1,"stop":0}
        ]},
        "model": {"type":"BPE","vocab":vocab,"merges":merges,"byte_fallback":true,"unk_token":"<unk>"}
    });
    let file = tempfile::Builder::new().suffix(".json").tempfile()?;
    let mut out = BufWriter::new(file.as_file());
    serde_json::to_writer(&mut out, &tokenizer)?;
    out.flush()?;
    drop(out);
    Ok(file)
}

/// Before GGJT v3 the 32-value Q4 and Q8 blocks used f32 scales. Before v2
/// adjacent nibbles encoded adjacent values, including in Q5. The discontinued
/// `Q4_2` and `Q4_3` blocks held 16 values. Decode those layouts into f32 so the
/// GGUF loader never narrows a scale or applies the wrong permutation.
/// See `ggml.c` in llama.cpp before #1405 and #1508.
#[derive(Clone, Copy, PartialEq)]
struct Legacy {
    kind: u32,
    split: bool,
    values: u32,
}

impl Legacy {
    fn decode(self, input: &mut impl Read, out: &mut impl Write, blocks: u64) -> io::Result<()> {
        let half = |reader: &mut dyn Read| -> io::Result<f32> {
            let mut b = [0; 2];
            reader.read_exact(&mut b)?;
            Ok(half::f16::from_le_bytes(b).to_f32())
        };
        for _ in 0..blocks {
            let scale = if (4..=7).contains(&self.kind) {
                half(input)?
            } else {
                f32::from_bits(word(input)?)
            };
            let min = match self.kind {
                3 => f32::from_bits(word(input)?),
                5 | 7 => half(input)?,
                _ => 0.,
            };
            let high = if matches!(self.kind, 6 | 7) {
                word(input)?
            } else {
                0
            };
            let mut data = [0u8; 32];
            let n = self.values as usize;
            let len = if self.kind == 8 { n } else { n / 2 };
            input.read_exact(&mut data[..len])?;
            for i in 0..n {
                let q = if self.kind == 8 {
                    i16::from(data[i].cast_signed())
                } else {
                    let (byte, shift) = if self.split {
                        (i % len, i / len)
                    } else {
                        (i / 2, i % 2)
                    };
                    let lo = (data[byte] >> (shift * 4)) & 15;
                    let offset = match self.kind {
                        2 | 4 => 8,
                        6 => 16,
                        _ => 0,
                    };
                    i16::from(lo) + if high & (1 << i) != 0 { 16 } else { 0 } - offset
                };
                out.write_all(&(f32::from(q) * scale + min).to_le_bytes())?;
            }
        }
        Ok(())
    }
}

struct Tensor {
    dims: Vec<u32>,
    kind: u32,
    starts: Vec<u64>,
    stripes: u32,
    bytes: u64,
    legacy: Option<Legacy>,
}

impl Tensor {
    fn read(
        input: &mut BufReader<File>,
        ggjt: Option<u32>,
        end: u64,
    ) -> io::Result<(String, Self)> {
        let rank = word(input)?;
        let name_len = word(input)?;
        let kind = word(input)?;
        // The longest supported name is layers.<u32>.feed_forward.w1.weight.
        if !(1..=2).contains(&rank)
            || name_len as usize > "layers.4294967295.feed_forward.w1.weight".len()
        {
            return Err(invalid("invalid GGML Llama tensor header"));
        }
        let dims = (0..rank)
            .map(|_| word(input))
            .collect::<io::Result<Vec<_>>>()?;
        let mut name = vec![0; name_len as usize];
        input.read_exact(&mut name)?;
        let name = String::from_utf8(name).map_err(|_| invalid("invalid GGML tensor name"))?;

        // Values per block and bytes per block in the shared GGML/GGUF encoding.
        // Earlier Q4/Q8 blocks and pre-v2 quantizations have different layouts.
        let mut legacy = None;
        let (block, size) = match (kind, ggjt) {
            (0, _) => (1, 4u64),
            (1, _) => (1, 2),
            (2, Some(3)) => (32, 18),
            (3, Some(3)) => (32, 20),
            (6, Some(2 | 3)) => (32, 22),
            (7, Some(2 | 3)) => (32, 24),
            (8, Some(3)) => (32, 34),
            (10, Some(3)) => (256, 84),
            (11, Some(3)) => (256, 110),
            (12, Some(3)) => (256, 144),
            (13, Some(3)) => (256, 176),
            (14, Some(3)) => (256, 210),
            (2 | 3 | 8, None | Some(1 | 2)) | (4..=7, Some(1)) => {
                let (values, size) = match kind {
                    2 => (32, 20),
                    3 | 7 => (32, 24),
                    4 => (16, 10),
                    5 => (16, 12),
                    6 => (32, 22),
                    _ => (32, 36),
                };
                legacy = Some(Legacy {
                    kind,
                    split: ggjt == Some(2),
                    values,
                });
                (values, size)
            }
            _ => {
                return Err(invalid(format!(
                    "unsupported GGML tensor encoding {kind} for '{name}'"
                )));
            }
        };
        if dims.contains(&0) || !dims[0].is_multiple_of(block) {
            return Err(invalid(format!(
                "invalid GGML block dimensions for '{name}'"
            )));
        }
        let bytes = u64::from(dims[0] / block) * size;
        let bytes = bytes
            .checked_mul(u64::from(dims.get(1).copied().unwrap_or(1)))
            .ok_or_else(|| invalid("GGML tensor size overflow"))?;
        let pos = input.stream_position()?;
        let start = if ggjt.is_some() {
            pos.next_multiple_of(32)
        } else {
            pos
        };
        let next = start
            .checked_add(bytes)
            .filter(|&n| n <= end)
            .ok_or_else(|| invalid(format!("truncated GGML tensor '{name}'")))?;
        input.seek(SeekFrom::Start(next))?;
        Ok((
            name,
            Self {
                dims,
                kind: if legacy.is_some() { 0 } else { kind },
                starts: vec![start],
                stripes: 1,
                bytes: if legacy.is_some() {
                    (bytes / size)
                        .checked_mul(u64::from(block) * 4)
                        .ok_or_else(|| invalid("expanded GGML tensor size overflow"))?
                } else {
                    bytes
                },
                legacy,
            },
        ))
    }

    fn copy(&self, inputs: &mut [BufReader<File>], out: &mut impl Write) -> io::Result<()> {
        let parts = &mut inputs[..self.starts.len()];
        for (input, start) in parts.iter_mut().zip(&self.starts) {
            input.seek(SeekFrom::Start(*start))?;
        }
        let bytes = self.bytes / self.starts.len() as u64 / u64::from(self.stripes);
        for _ in 0..self.stripes {
            for input in &mut *parts {
                if let Some(legacy) = self.legacy {
                    legacy.decode(input, out, bytes / (4 * u64::from(legacy.values)))?;
                } else if io::copy(&mut input.by_ref().take(bytes), out)? != bytes {
                    return Err(invalid("GGML tensor truncated during load"));
                }
            }
        }
        Ok(())
    }
}

type Tensors = BTreeMap<String, Tensor>;

fn read_part(path: &Path) -> io::Result<(BufReader<File>, Header, Tensors)> {
    let file = File::open(path)
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))?;
    let mut input = BufReader::new(file);
    let end = input.get_ref().metadata()?.len();
    let header = Header::read(&mut input)?;
    let mut tensors = Tensors::new();
    while input.stream_position()? < end {
        let (name, tensor) = Tensor::read(&mut input, header.ggjt, end)?;
        if tensors.insert(name, tensor).is_some() {
            return Err(invalid("duplicate GGML tensor"));
        }
    }
    Ok((input, header, tensors))
}

/// Historical llama.cpp (2d5db4837, `llama_model_loader`) infers the part count
/// from the embedding width. Matrices split along different axes. Interleave
/// column shards one row at a time and read duplicated norms only once.
fn checkpoint(path: &Path) -> io::Result<(Vec<BufReader<File>>, Header, Tensors)> {
    let (first, header, mut tensors) = read_part(path)?;
    let width = tensors
        .get("tok_embeddings.weight")
        .and_then(|t| (t.dims.len() == 2).then_some(t.dims[0]))
        .ok_or_else(|| invalid("missing GGML embedding matrix"))?;
    if !header.width.is_multiple_of(width) {
        return Err(invalid("inconsistent GGML embedding width"));
    }
    let count = header.width / width;
    let mut inputs = vec![first];
    for i in 1..count {
        let mut filename = path.as_os_str().to_owned();
        filename.push(format!(".{i}"));
        let (input, part, shards) = read_part(Path::new(&filename))?;
        if part != header || shards.len() != tensors.len() {
            return Err(invalid(format!("inconsistent GGML part {i}")));
        }
        for (name, shard) in shards {
            let tensor = tensors
                .get_mut(&name)
                .filter(|t| {
                    t.dims == shard.dims && t.kind == shard.kind && t.legacy == shard.legacy
                })
                .ok_or_else(|| invalid(format!("inconsistent GGML part {i} for '{name}'")))?;
            if tensor.dims.len() == 2 {
                tensor.starts.extend(shard.starts);
            }
        }
        inputs.push(input);
    }
    if count > 1 {
        for (name, tensor) in &mut tensors {
            if tensor.dims.len() == 1 {
                continue;
            }
            let by_column = name == "tok_embeddings.weight"
                || name.ends_with(".attention.wo.weight")
                || name.ends_with(".feed_forward.w2.weight");
            if by_column {
                tensor.stripes = tensor.dims[1];
            }
            let dim = &mut tensor.dims[usize::from(!by_column)];
            *dim = dim
                .checked_mul(count)
                .ok_or_else(|| invalid("GGML dimension overflow"))?;
            tensor.bytes = tensor
                .bytes
                .checked_mul(u64::from(count))
                .ok_or_else(|| invalid("GGML tensor size overflow"))?;
        }
    }
    Ok((inputs, header, tensors))
}

/// Validate the entire shape before giving the file to the inference engine. The header
/// predates grouped query attention, so infer KV heads from the key projection's width.
fn llama_tensors(h: &Header, mut tensors: Tensors) -> io::Result<(Tensors, u32, u32)> {
    let rows = |name: &str| {
        tensors
            .get(name)
            .and_then(|t| t.dims.get(1))
            .copied()
            .ok_or_else(|| invalid(format!("missing GGML matrix '{name}'")))
    };
    let kv = rows("layers.0.attention.wk.weight")?;
    let ff = rows("layers.0.feed_forward.w1.weight")?;
    let d = h.width;
    let head_dim = d / h.heads;
    if !kv.is_multiple_of(head_dim) || !d.is_multiple_of(kv) {
        return Err(invalid("inconsistent GGML key/value heads"));
    }
    let mut renamed = Tensors::new();
    let mut take = |old: &str, new: &str, dims: &[u32]| -> io::Result<()> {
        let name = format!("{old}.weight");
        let tensor = tensors
            .remove(&name)
            .ok_or_else(|| invalid(format!("missing GGML tensor '{name}'")))?;
        if tensor.dims != dims {
            return Err(invalid(format!(
                "wrong shape for GGML tensor '{name}', expected {dims:?}"
            )));
        }
        renamed.insert(format!("{new}.weight"), tensor);
        Ok(())
    };
    take("tok_embeddings", "token_embd", &[d, h.vocab])?;
    take("norm", "output_norm", &[d])?;
    take("output", "output", &[d, h.vocab])?;
    for layer in 0..h.layers {
        for (old, new, dims) in [
            ("attention_norm", "attn_norm", &[d][..]),
            ("attention.wq", "attn_q", &[d, d]),
            ("attention.wk", "attn_k", &[d, kv]),
            ("attention.wv", "attn_v", &[d, kv]),
            ("attention.wo", "attn_output", &[d, d]),
            ("ffn_norm", "ffn_norm", &[d]),
            ("feed_forward.w1", "ffn_gate", &[d, ff]),
            ("feed_forward.w2", "ffn_down", &[ff, d]),
            ("feed_forward.w3", "ffn_up", &[d, ff]),
        ] {
            take(
                &format!("layers.{layer}.{old}"),
                &format!("blk.{layer}.{new}"),
                dims,
            )?;
        }
    }
    if let Some((name, _)) = tensors.first_key_value() {
        return Err(invalid(format!("unexpected GGML tensor '{name}'")));
    }
    Ok((renamed, kv / head_dim, ff))
}

// GGUF v3 metadata tags.
const UINT32: u32 = 4;
const INT32: u32 = 5;
const FLOAT32: u32 = 6;
const STRING: u32 = 8;
const ARRAY: u32 = 9;

fn metadata(
    h: &Header,
    kv_heads: u32,
    ff: u32,
    config: &Config,
    template: Option<&str>,
) -> io::Result<(Vec<u8>, u32)> {
    let mut fields = Vec::new();
    // Earlier formats predate Llama 2. GGJT v3 also carries Llama 1 models, whose
    // config.json overrides the legacy mistral.rs defaults.
    let early = h.ggjt != Some(3);
    let context = config
        .max_position_embeddings
        .unwrap_or(if early { 2048 } else { 4096 });
    let eps = config
        .rms_norm_eps
        .unwrap_or(if early { 1e-6 } else { 1e-5 });
    let theta = config.rope_theta.unwrap_or(10_000.);
    if context == 0 || !eps.is_finite() || eps <= 0. || !theta.is_finite() || theta <= 0. {
        return Err(invalid(
            "invalid GGML context length, RMS epsilon or RoPE base",
        ));
    }
    let mut count = 0u64;
    let mut key = |out: &mut Vec<u8>, name: &str, tag: u32| -> io::Result<()> {
        count += 1;
        string(out, name)?;
        out.extend(tag.to_le_bytes());
        Ok(())
    };
    for (name, value) in [
        ("general.architecture", "llama"),
        ("tokenizer.ggml.model", "llama"),
    ]
    .into_iter()
    .chain(template.map(|t| ("tokenizer.chat_template", t)))
    {
        key(&mut fields, name, STRING)?;
        string(&mut fields, value)?;
    }
    for (name, value) in [
        ("llama.embedding_length", h.width),
        ("llama.block_count", h.layers),
        ("llama.attention.head_count", h.heads),
        ("llama.attention.head_count_kv", kv_heads),
        ("llama.rope.dimension_count", h.width / h.heads),
        ("llama.feed_forward_length", ff),
        ("llama.context_length", context),
        ("llama.vocab_size", h.vocab),
        ("tokenizer.ggml.unknown_token_id", 0),
        ("tokenizer.ggml.bos_token_id", 1),
        ("tokenizer.ggml.eos_token_id", 2),
    ] {
        key(&mut fields, name, UINT32)?;
        fields.extend(value.to_le_bytes());
    }
    for (name, value) in [
        ("llama.attention.layer_norm_rms_epsilon", eps),
        ("llama.rope.freq_base", theta),
    ] {
        key(&mut fields, name, FLOAT32)?;
        fields.extend(value.to_le_bytes());
    }
    for (name, tag) in [
        ("tokenizer.ggml.tokens", STRING),
        ("tokenizer.ggml.scores", FLOAT32),
        ("tokenizer.ggml.token_type", INT32),
    ] {
        key(&mut fields, name, ARRAY)?;
        fields.extend(tag.to_le_bytes());
        fields.extend(u64::from(h.vocab).to_le_bytes());
        match tag {
            STRING => {
                for token in &h.tokens {
                    string(&mut fields, token)?;
                }
            }
            FLOAT32 => fields.extend(h.scores.iter().flat_map(|v| v.to_le_bytes())),
            _ => fields.extend(h.types.iter().flat_map(|v| v.to_le_bytes())),
        }
    }
    fields.splice(..0, count.to_le_bytes());
    Ok((fields, context))
}

fn pad(out: &mut impl Write, pos: u64) -> io::Result<()> {
    let n = usize::try_from(pos.next_multiple_of(32) - pos)
        .map_err(|_| invalid("invalid GGUF padding"))?;
    out.write_all(&[0; 32][..n])
}

pub(super) struct Repacked {
    pub weights: NamedTempFile,
    pub tokenizer: Option<NamedTempFile>,
    pub context: u32,
}

pub(super) enum Template {
    Literal,
    File,
    TokenizerConfig(Option<serde_json::Value>),
}

impl Template {
    pub(super) fn file<T>(&self, file: Option<T>) -> Option<T> {
        match self {
            Self::Literal => None,
            Self::File | Self::TokenizerConfig(_) => file,
        }
    }
}

/// Both engines need a template before loading. A JSON file containing
/// only a template should not change how embedded tokens are merged.
pub(super) fn template(
    model: &Path,
    file: Option<&Path>,
    literal: Option<&str>,
) -> super::Result<Template> {
    if let Some(path) = file {
        let invalid = |message: String| super::Error::InvalidParamValueError {
            param: "chat_template".into(),
            message: format!("Failed to read template '{}': {message}", path.display()),
        };
        let failed = |e: io::Error| super::Error::FailedToLoadModel {
            source: format!("Failed to read template '{}': {e}", path.display()).into(),
        };
        let text = std::fs::read_to_string(path).map_err(failed)?;
        match path.extension().and_then(|s| s.to_str()) {
            Some("jinja") if !text.trim().is_empty() => return Ok(Template::File),
            Some("jinja") => (),
            Some("json") => {
                let mut config: serde_json::Map<String, serde_json::Value> =
                    serde_json::from_str(&text).map_err(|e| invalid(e.to_string()))?;
                if let Some(value) = config.get("chat_template")
                    && !value.is_null()
                    && value.as_str().is_none_or(|s| !s.trim().is_empty())
                {
                    serde_json::from_str::<mistralrs_core::ChatTemplate>(&text)
                        .map_err(|e| invalid(e.to_string()))?;
                    return Ok(if config.len() == 1 {
                        Template::File
                    } else {
                        Template::TokenizerConfig(None)
                    });
                }
                if let Some(literal) = literal.filter(|s| !s.trim().is_empty())
                    && config.keys().any(|k| k != "chat_template")
                {
                    // A literal in GGUF metadata alone loses the config's special tokens.
                    config.insert("chat_template".into(), literal.into());
                    return Ok(Template::TokenizerConfig(Some(config.into())));
                }
            }
            _ => return Err(invalid("expected a .json or .jinja chat template".into())),
        }
    }
    if literal.is_some_and(|s| !s.trim().is_empty()) {
        return Ok(Template::Literal);
    }
    Err(super::Error::InvalidParamValueError {
        param: "chat_template".into(),
        message: format!(
            "GGML model '{}' has no chat template. Set `params.chat_template` or supply a `tokenizer_config.json` with a chat template in `files`.",
            model.display()
        ),
    })
}

/// The temporary file belongs to one load. No shared path or modification of the original
/// checkpoint is needed, even for concurrent loads from a read-only Hub cache.
pub(super) fn repack(
    path: &Path,
    config: Option<&Path>,
    template: Option<&str>,
    embedded_tokenizer: bool,
) -> super::Result<Repacked> {
    let failed = |err: io::Error| super::Error::FailedToLoadModel {
        source: format!("Failed to read GGML model '{}': {err}", path.display()).into(),
    };
    let config = match config {
        Some(file) => serde_json::from_reader(BufReader::new(File::open(file).map_err(failed)?))
            .map_err(|e| failed(e.into()))?,
        None => Config::default(),
    };
    if config.rope_scaling.is_some() {
        return Err(super::Error::InvalidParamValueError {
            param: "rope_scaling".into(),
            message: format!(
                "GGML model '{}' requires `rope_scaling`, which the GGML loader cannot apply. Use a compatible GGUF checkpoint with the scaling metadata.",
                path.display()
            ),
        });
    }
    write_gguf(path, &config, template, embedded_tokenizer).map_err(failed)
}

fn write_gguf(
    path: &Path,
    config: &Config,
    template: Option<&str>,
    embedded_tokenizer: bool,
) -> io::Result<Repacked> {
    let (mut inputs, header, tensors) = checkpoint(path)?;
    let (tensors, kv_heads, ff) = llama_tensors(&header, tensors)?;
    let embedded = embedded_tokenizer.then(|| tokenizer(&header)).transpose()?;
    let file = tempfile::Builder::new().suffix(".gguf").tempfile()?;
    let mut out = BufWriter::new(file.as_file());
    out.write_all(b"GGUF")?;
    out.write_all(&3u32.to_le_bytes())?;
    out.write_all(&(tensors.len() as u64).to_le_bytes())?;
    let (fields, context) = metadata(&header, kv_heads, ff, config, template)?;
    out.write_all(&fields)?;
    let mut offset = 0u64;
    for (name, t) in &tensors {
        string(&mut out, name)?;
        out.write_all(
            &u32::try_from(t.dims.len())
                .map_err(|_| invalid("invalid rank"))?
                .to_le_bytes(),
        )?;
        for dim in &t.dims {
            out.write_all(&u64::from(*dim).to_le_bytes())?;
        }
        out.write_all(&t.kind.to_le_bytes())?;
        out.write_all(&offset.to_le_bytes())?;
        offset = t
            .bytes
            .checked_next_multiple_of(32)
            .and_then(|size| offset.checked_add(size))
            .ok_or_else(|| invalid("GGUF data size overflow"))?;
    }
    let pos = out.stream_position()?;
    pad(&mut out, pos)?;
    for t in tensors.values() {
        t.copy(&mut inputs, &mut out)?;
        pad(&mut out, t.bytes)?;
    }
    out.flush()?;
    drop(out);
    Ok(Repacked {
        weights: file,
        tokenizer: embedded,
        context,
    })
}
