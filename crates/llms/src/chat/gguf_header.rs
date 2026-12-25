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

//! The architecture a GGUF model names in its header (`general.architecture`), read from the
//! start of its first shard without loading it: which engine serves a model split across
//! nodes depends on it, and every node has to decide alike. The header also sizes the model's
//! KV cache, which a cluster's scheduler counts when it places the model on GPUs.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};

use tokio::io::AsyncReadExt;

use super::gguf_files;

/// The architecture a draft model names; it drafts for a model, so it never decides.
const DRAFTER: &str = "dflash";

/// The bytes read first; `general.architecture` is the first key a GGUF writer writes.
const FIRST_READ: u64 = 64 * 1024;

/// The most bytes read looking for the key, past a tokenizer's vocabulary written before it.
const MAX_READ: u64 = 64 * 1024 * 1024;

/// Arrays nest no deeper than this in a header that is read.
const MAX_DEPTH: usize = 4;

/// The bytes of one key or value element in the KV cache: llama.cpp's default cache type, `f16`.
const KV_ELEMENT_BYTES: u64 = 2;

/// The keys that size a model's KV cache, after the `<architecture>.` they start with.
const KV_KEYS: [&str; 6] = [
    "block_count",
    "embedding_length",
    "attention.head_count",
    "attention.head_count_kv",
    "attention.key_length",
    "attention.value_length",
];

/// What the start of a GGUF file says about its architecture.
#[derive(Debug, PartialEq, Eq)]
enum Header {
    /// The value of `general.architecture`.
    Architecture(String),
    /// The bytes are not a GGUF header, or it names no architecture.
    Unknown,
    /// The header goes on past the bytes read.
    Truncated,
}

/// Reads GGUF values little-endian from the start of a file.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

/// The header ends before the value does.
struct Short;

/// A whole-number value of a header key: the same for every layer, or one for each.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Count {
    Each(u64),
    PerLayer(Vec<u64>),
}

impl Count {
    /// The value for `layer`; 0 past the last layer an array gives.
    fn at(&self, layer: usize) -> u64 {
        match self {
            Self::Each(n) => *n,
            Self::PerLayer(each) => each.get(layer).copied().unwrap_or(0),
        }
    }

    fn single(&self) -> Option<u64> {
        match self {
            Self::Each(n) => Some(*n),
            Self::PerLayer(_) => None,
        }
    }
}

/// A value read as a count.
enum Value {
    Count(Count),
    /// A value of another type, or a negative number.
    Other,
    /// A value of a type GGUF does not define.
    Undefined,
}

/// Whether GGUF type `kind` is a whole number: `uint8` to `int32`, `uint64` or `int64`.
fn is_whole(kind: u32) -> bool {
    matches!(kind, 0..=5 | 10 | 11)
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: u64) -> Result<&'a [u8], Short> {
        let n = usize::try_from(n).map_err(|_| Short)?;
        let end = self.at.checked_add(n).ok_or(Short)?;
        let taken = self.bytes.get(self.at..end).ok_or(Short)?;
        self.at = end;
        Ok(taken)
    }

    fn u32(&mut self) -> Result<u32, Short> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn u64(&mut self) -> Result<u64, Short> {
        let bytes = self.take(8)?;
        let mut word = [0; 8];
        word.copy_from_slice(bytes);
        Ok(u64::from_le_bytes(word))
    }

    fn string(&mut self) -> Result<&'a [u8], Short> {
        let len = self.u64()?;
        self.take(len)
    }

    /// A whole number of GGUF type `kind`, which [`is_whole`]; `None` when it is negative.
    fn whole(&mut self, kind: u32) -> Result<Option<u64>, Short> {
        let n = match kind {
            0 => i128::from(self.take(1)?[0]),
            1 => i128::from(i8::from_le_bytes([self.take(1)?[0]])),
            2 => {
                let b = self.take(2)?;
                i128::from(u16::from_le_bytes([b[0], b[1]]))
            }
            3 => {
                let b = self.take(2)?;
                i128::from(i16::from_le_bytes([b[0], b[1]]))
            }
            4 => i128::from(self.u32()?),
            5 => i128::from(self.u32()?.cast_signed()),
            10 => i128::from(self.u64()?),
            _ => i128::from(self.u64()?.cast_signed()),
        };
        Ok(u64::try_from(n).ok())
    }

    /// A value of GGUF type `kind` as a count: a whole number, or an array of them.
    fn count(&mut self, kind: u32) -> Result<Value, Short> {
        if is_whole(kind) {
            return Ok(self
                .whole(kind)?
                .map_or(Value::Other, |n| Value::Count(Count::Each(n))));
        }
        if kind != 9 {
            return Ok(match self.skip(kind, 0)? {
                Some(()) => Value::Other,
                None => Value::Undefined,
            });
        }
        let element = self.u32()?;
        let len = self.u64()?;
        if !is_whole(element) {
            for _ in 0..len {
                if self.skip(element, 1)?.is_none() {
                    return Ok(Value::Undefined);
                }
            }
            return Ok(Value::Other);
        }
        let mut each = Vec::new();
        let mut whole = true;
        for _ in 0..len {
            match self.whole(element)? {
                Some(n) if whole => each.push(n),
                _ => whole = false,
            }
        }
        Ok(if whole {
            Value::Count(Count::PerLayer(each))
        } else {
            Value::Other
        })
    }

    /// Skips a value of GGUF type `kind`. `None` for a type GGUF does not define.
    fn skip(&mut self, kind: u32, depth: usize) -> Result<Option<()>, Short> {
        let width = match kind {
            // uint8, int8, bool
            0 | 1 | 7 => 1,
            // uint16, int16
            2 | 3 => 2,
            // uint32, int32, float32
            4..=6 => 4,
            // uint64, int64, float64
            10..=12 => 8,
            // string
            8 => {
                self.string()?;
                return Ok(Some(()));
            }
            // array
            9 if depth < MAX_DEPTH => {
                let element = self.u32()?;
                let count = self.u64()?;
                for _ in 0..count {
                    if self.skip(element, depth + 1)?.is_none() {
                        return Ok(None);
                    }
                }
                return Ok(Some(()));
            }
            _ => return Ok(None),
        };
        self.take(width)?;
        Ok(Some(()))
    }
}

/// What `bytes`, the start of a GGUF file, say about its architecture.
fn architecture(bytes: &[u8]) -> Header {
    scan(&mut Reader { bytes, at: 0 }).unwrap_or(Header::Truncated)
}

fn scan(reader: &mut Reader<'_>) -> Result<Header, Short> {
    if reader.take(4)? != b"GGUF" {
        return Ok(Header::Unknown);
    }
    // Version 1 counted in 32 bits; every GGUF a current engine loads is version 2 or 3.
    if !matches!(reader.u32()?, 2 | 3) {
        return Ok(Header::Unknown);
    }
    let _tensors = reader.u64()?;
    let keys = reader.u64()?;
    for _ in 0..keys {
        let key = reader.string()?;
        let kind = reader.u32()?;
        if key == b"general.architecture" {
            if kind != 8 {
                return Ok(Header::Unknown);
            }
            let value = reader.string()?;
            return Ok(std::str::from_utf8(value).map_or(Header::Unknown, |arch| {
                Header::Architecture(arch.to_string())
            }));
        }
        if reader.skip(kind, 0)?.is_none() {
            return Ok(Header::Unknown);
        }
    }
    Ok(Header::Unknown)
}

/// What the start of a GGUF file says about its model's KV cache.
#[derive(Debug, PartialEq, Eq)]
enum Cache {
    /// The architecture `general.architecture` names, and the bytes each token of context
    /// takes in the KV cache ([`bytes_per_token`]).
    Sized {
        architecture: String,
        bytes_per_token: Option<u64>,
    },
    /// The bytes are not a GGUF header, or it names no architecture.
    Unknown,
    /// The header goes on past the bytes read.
    Truncated,
}

/// What `bytes`, the start of a GGUF file, say about its model's KV cache. Every key is read,
/// as a writer may put the keys that size the cache anywhere.
fn kv_cache(bytes: &[u8]) -> Cache {
    scan_kv_cache(&mut Reader { bytes, at: 0 }).unwrap_or(Cache::Truncated)
}

fn scan_kv_cache(reader: &mut Reader<'_>) -> Result<Cache, Short> {
    if reader.take(4)? != b"GGUF" || !matches!(reader.u32()?, 2 | 3) {
        return Ok(Cache::Unknown);
    }
    let _tensors = reader.u64()?;
    let keys = reader.u64()?;
    let mut architecture = None;
    let mut counts = HashMap::new();
    for _ in 0..keys {
        let key = String::from_utf8_lossy(reader.string()?).into_owned();
        let kind = reader.u32()?;
        if key == "general.architecture" {
            if kind != 8 {
                return Ok(Cache::Unknown);
            }
            architecture = std::str::from_utf8(reader.string()?)
                .ok()
                .map(str::to_string);
            continue;
        }
        let sizes_the_cache = KV_KEYS.iter().any(|name| {
            key.strip_suffix(name)
                .is_some_and(|start| start.ends_with('.'))
        });
        if sizes_the_cache {
            match reader.count(kind)? {
                Value::Count(count) => {
                    counts.insert(key, count);
                }
                Value::Other => {}
                Value::Undefined => return Ok(Cache::Unknown),
            }
        } else if reader.skip(kind, 0)?.is_none() {
            return Ok(Cache::Unknown);
        }
    }
    Ok(
        architecture.map_or(Cache::Unknown, |architecture| Cache::Sized {
            bytes_per_token: bytes_per_token(&architecture, &counts),
            architecture,
        }),
    )
}

/// The bytes each token of context takes in the KV cache of a model of `architecture` whose
/// header holds `counts`, as llama.cpp sizes the cache with its default context parameters, which
/// Spice keeps: each layer keeps a key and a value of `f16` elements for each of its KV heads
/// (`head_count_kv`, which defaults to `head_count`). A head's key and value lengths default to
/// the model's width over layer 0's heads. A sliding-window layer counts the whole context, as
/// llama.cpp's default full-size window cache (`swa_full`) holds it. A layer whose
/// `head_count_kv` is 0 takes none. The state of a recurrent layer does not grow with the context
/// and is not counted. A hybrid model that marks its recurrent layers by another key, such as
/// `full_attention_interval`, counts each of them as a layer with a cache. `None` when the
/// header lacks a key that sizes the cache.
fn bytes_per_token(architecture: &str, counts: &HashMap<String, Count>) -> Option<u64> {
    let get = |name: &str| counts.get(&format!("{architecture}.{name}"));
    let layers = get("block_count")?.single()?;
    let heads = get("attention.head_count");
    let kv_heads = get("attention.head_count_kv").or(heads)?;
    let default_length = || {
        let heads = heads?.at(0);
        if heads == 0 {
            return Some(0);
        }
        Some(get("embedding_length")?.single()? / heads)
    };
    let length = |name: &str| match get(name) {
        Some(count) => count.single(),
        None => default_length(),
    };
    let per_head =
        length("attention.key_length")?.checked_add(length("attention.value_length")?)?;
    let mut total: u64 = 0;
    for layer in 0..usize::try_from(layers).ok()? {
        let layer_bytes = per_head
            .checked_mul(kv_heads.at(layer))?
            .checked_mul(KV_ELEMENT_BYTES)?;
        total = total.checked_add(layer_bytes)?;
    }
    Some(total)
}

/// The architecture and the bytes per token of KV cache in the header of a GGUF whose first
/// `len` bytes `read` returns, reading more until the header ends or [`MAX_READ`] bytes were
/// read. `None` when the bytes are not a GGUF header that names an architecture.
async fn read_kv_cache<F, Fut, E>(read: F) -> Result<Option<(String, Option<u64>)>, E>
where
    F: Fn(u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, E>>,
{
    let mut len = FIRST_READ;
    loop {
        let bytes = read(len).await?;
        match kv_cache(&bytes) {
            Cache::Sized {
                architecture,
                bytes_per_token,
            } => return Ok(Some((architecture, bytes_per_token))),
            Cache::Unknown => return Ok(None),
            Cache::Truncated
                if u64::try_from(bytes.len()).unwrap_or(u64::MAX) < len || len >= MAX_READ =>
            {
                return Ok(None);
            }
            Cache::Truncated => len = (len * 4).min(MAX_READ),
        }
    }
}

/// The bytes each token of context takes in the KV cache of a model of GGUF `weights`, by its
/// first shard's header ([`bytes_per_token`]), read by `read(file, len)`; a drafter's header is
/// passed over. `None` when no header sizes the cache.
pub(crate) async fn model_kv_bytes_per_token<P, F, Fut, E>(
    weights: &[P],
    read: F,
) -> Result<Option<u64>, E>
where
    P: AsRef<Path>,
    F: Fn(&P, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, E>>,
{
    for file in candidates(weights) {
        match read_kv_cache(|len| read(file, len)).await? {
            Some((architecture, bytes_per_token)) if architecture != DRAFTER => {
                return Ok(bytes_per_token);
            }
            _ => {}
        }
    }
    Ok(None)
}

/// Whether the GGUF whose first `len` bytes `read` returns is a `DFlash` drafter by its header,
/// as the engine tells one apart from the model's weights.
pub(crate) async fn names_a_drafter<F, Fut, E>(read: F) -> Result<bool, E>
where
    F: Fn(u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, E>>,
{
    Ok(read_architecture(read).await?.as_deref() == Some(DRAFTER))
}

/// The architecture in the header of a GGUF whose first `len` bytes `read` returns, reading
/// more until the key is found or [`MAX_READ`] bytes were read.
async fn read_architecture<F, Fut, E>(read: F) -> Result<Option<String>, E>
where
    F: Fn(u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, E>>,
{
    let mut len = FIRST_READ;
    loop {
        let bytes = read(len).await?;
        match architecture(&bytes) {
            Header::Architecture(arch) => return Ok(Some(arch)),
            Header::Unknown => return Ok(None),
            // a file shorter than asked for has nothing more to give
            Header::Truncated
                if u64::try_from(bytes.len()).unwrap_or(u64::MAX) < len || len >= MAX_READ =>
            {
                return Ok(None);
            }
            Header::Truncated => len = (len * 4).min(MAX_READ),
        }
    }
}

/// The files whose headers decide a model's architecture, in the order to read them. An MTP
/// draft head is set aside, as the engine sets it aside to draft with. Of the rest, the files
/// that hold the model's weights by name ([`gguf_files::is_model_weights`]), or all of the rest
/// when none does: the `-00001-of-` shards a sharded model is opened from first, then the others.
/// A projector named ahead of the weights names another architecture.
fn candidates<P: AsRef<Path>>(weights: &[P]) -> Vec<&P> {
    fn name<P: AsRef<Path>>(w: &P) -> Option<&str> {
        w.as_ref().file_name().and_then(|name| name.to_str())
    }
    let trunk: Vec<&P> = weights
        .iter()
        .filter(|w| !name(w).is_some_and(gguf_files::is_draft_head))
        .collect();
    let model: Vec<&P> = trunk
        .iter()
        .copied()
        .filter(|w| name(w).is_some_and(gguf_files::is_model_weights))
        .collect();
    let weights: Vec<&P> = if model.is_empty() { trunk } else { model };
    // Only a series' first shard holds the architecture, as gguf-split writes it, so the other
    // shards are not read.
    let opening: Vec<&P> = weights
        .iter()
        .copied()
        .filter(|w| name(w).is_some_and(gguf_files::opens_a_set))
        .collect();
    let weights = if opening.is_empty() { weights } else { opening };
    // The engine opens a model from its first `-00001-of-` shard, else from its first file, and
    // sets aside a drafter it tells by its header: read in that order, so that when the first
    // file is a drafter's, passed over for its header, the weights' is read next.
    let (first, rest): (Vec<&P>, Vec<&P>) = weights
        .into_iter()
        .partition(|w| name(w).is_some_and(|name| name.contains("-00001-of-")));
    first.into_iter().chain(rest).collect()
}

/// The architecture a model of GGUF `weights` names in its first shard's header, read by
/// `read(file, len)`; a drafter's header is passed over. `None` when no header names one.
pub(crate) async fn model_architecture<P, F, Fut, E>(
    weights: &[P],
    read: F,
) -> Result<Option<String>, E>
where
    P: AsRef<Path>,
    F: Fn(&P, u64) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, E>>,
{
    for file in candidates(weights) {
        match read_architecture(|len| read(file, len)).await? {
            Some(arch) if arch != DRAFTER => return Ok(Some(arch)),
            _ => {}
        }
    }
    Ok(None)
}

/// The architecture a model of local GGUF `weights` names in its first shard's header. `None`
/// when no file can be read or names one, as on a node that does not hold the weights.
pub(crate) async fn local_architecture(weights: &[PathBuf]) -> Option<String> {
    model_architecture(weights, |file: &PathBuf, len| read_local(file.clone(), len))
        .await
        .ok()
        .flatten()
}

/// The bytes each token of context takes in the KV cache of a model of local GGUF `weights`
/// ([`model_kv_bytes_per_token`]). `None` when no file can be read or sizes the cache.
pub async fn local_kv_bytes_per_token(weights: &[PathBuf]) -> Option<u64> {
    model_kv_bytes_per_token(weights, |file: &PathBuf, len| read_local(file.clone(), len))
        .await
        .ok()
        .flatten()
}

/// The first `len` bytes of the file at `path`, or the whole file when it is shorter.
async fn read_local(path: PathBuf, len: u64) -> Result<Vec<u8>, std::io::Error> {
    let mut bytes = Vec::new();
    tokio::fs::File::open(&path)
        .await?
        .take(len)
        .read_to_end(&mut bytes)
        .await?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::{
        Cache, Header, architecture, kv_cache, local_architecture, local_kv_bytes_per_token,
    };

    fn string(bytes: &mut Vec<u8>, text: &str) {
        let len = u64::try_from(text.len()).expect("a short string");
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
    }

    /// A GGUF header with a string array, a `u32` and a string before `general.architecture`,
    /// as a GGUF whose writer put its vocabulary first would have.
    fn header(arch: &str) -> Vec<u8> {
        let mut bytes = b"GGUF".to_vec();
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&4u64.to_le_bytes());
        string(&mut bytes, "tokenizer.ggml.tokens");
        bytes.extend_from_slice(&9u32.to_le_bytes());
        bytes.extend_from_slice(&8u32.to_le_bytes());
        bytes.extend_from_slice(&3u64.to_le_bytes());
        for token in ["a", "bc", "def"] {
            string(&mut bytes, token);
        }
        string(&mut bytes, "general.alignment");
        bytes.extend_from_slice(&4u32.to_le_bytes());
        bytes.extend_from_slice(&32u32.to_le_bytes());
        string(&mut bytes, "general.name");
        bytes.extend_from_slice(&8u32.to_le_bytes());
        string(&mut bytes, "a model");
        string(&mut bytes, "general.architecture");
        bytes.extend_from_slice(&8u32.to_le_bytes());
        string(&mut bytes, arch);
        bytes
    }

    #[test]
    fn the_architecture_is_read_past_the_keys_before_it() {
        assert_eq!(
            architecture(&header("glm-dsa")),
            Header::Architecture("glm-dsa".to_string())
        );
    }

    #[test]
    fn a_header_cut_short_anywhere_asks_for_more() {
        let full = header("qwen3");
        for len in 0..full.len() {
            assert_eq!(architecture(&full[..len]), Header::Truncated, "{len} bytes");
        }
    }

    #[test]
    fn a_file_that_is_not_a_gguf_names_no_architecture() {
        assert_eq!(architecture(b"PK\x03\x04 a zip file"), Header::Unknown);
        let mut v1 = header("qwen3");
        v1[4] = 1;
        assert_eq!(architecture(&v1), Header::Unknown);
    }

    #[tokio::test]
    async fn the_first_shard_decides_and_a_drafter_does_not() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let write = |name: &str, arch: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, header(arch)).expect("the header is written");
            path
        };
        let drafter = write("dspark-model-Q8_0.gguf", "dflash");
        let second = write("model-00002-of-00002.gguf", "deepseek41");
        let first = write("model-00001-of-00002.gguf", "glm-dsa");
        let mtp = write("mtp-model.gguf", "qwen3");
        assert_eq!(
            local_architecture(&[drafter.clone(), second, first, mtp.clone()]).await,
            Some("glm-dsa".to_string())
        );
        let single = write("model.gguf", "qwen3");
        // a drafter listed first is passed over, and so is an MTP head
        assert_eq!(
            local_architecture(&[mtp, drafter, single]).await,
            Some("qwen3".to_string())
        );
        // a node without the weights cannot read them
        assert_eq!(
            local_architecture(&[dir.path().join("absent-00001-of-00002.gguf")]).await,
            None
        );
        // a projector named ahead of the weights, or named as a shard, is passed over; named
        // alone, it is read
        let projector = write("mmproj-F16.gguf", "clip");
        let sharded_projector = write("model-mmproj-00001-of-00001.gguf", "clip");
        let weights = write("model-Q4_K_M.gguf", "qwen3");
        assert_eq!(
            local_architecture(&[projector.clone(), sharded_projector, weights]).await,
            Some("qwen3".to_string())
        );
        assert_eq!(
            local_architecture(&[projector]).await,
            Some("clip".to_string())
        );
        // lone weights beside a sharded drafter: each set's opening file is read in turn, and
        // the drafter's is passed over
        let lone_weights = write("model-IQ4_XS.gguf", "qwen3");
        let drafter_first = write("helper-Q8_0-00001-of-00002.gguf", "dflash");
        let drafter_second = dir.path().join("helper-Q8_0-00002-of-00002.gguf");
        std::fs::write(&drafter_second, b"no header").expect("the second shard is written");
        assert_eq!(
            local_architecture(&[lone_weights, drafter_first, drafter_second]).await,
            Some("qwen3".to_string())
        );
        // a series' other shards are never read: only its first holds the architecture
        let silent_first = dir.path().join("silent-Q8_0-00001-of-00002.gguf");
        std::fs::write(&silent_first, b"no header").expect("the first shard is written");
        let speaking_second = write("silent-Q8_0-00002-of-00002.gguf", "qwen3");
        assert_eq!(
            local_architecture(&[silent_first, speaking_second]).await,
            None
        );
        // an MTP head is set aside before the weights are looked for, sharded or not
        let imatrix_named = write("model-Q4_K_M-imatrix.gguf", "qwen3");
        let head = write("mtp-model-Q8_0.gguf", "qwen3-mtp");
        assert_eq!(
            local_architecture(&[imatrix_named, head]).await,
            Some("qwen3".to_string())
        );
        let sharded_head = write("mtp-model-Q8_0-00001-of-00001.gguf", "qwen3-mtp");
        let lone = write("model-Q8_0.gguf", "qwen3");
        assert_eq!(
            local_architecture(&[sharded_head, lone]).await,
            Some("qwen3".to_string())
        );
    }

    /// A key's value in a test header.
    enum Key<'a> {
        U32(u32),
        U32s(&'a [u32]),
        I32s(&'a [i32]),
        F32(f32),
        Text(&'a str),
    }

    /// A GGUF header of `keys`, in order.
    fn header_of(keys: &[(&str, Key<'_>)]) -> Vec<u8> {
        let mut bytes = b"GGUF".to_vec();
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        let count = u64::try_from(keys.len()).expect("a few keys");
        bytes.extend_from_slice(&count.to_le_bytes());
        for (name, value) in keys {
            string(&mut bytes, name);
            match value {
                Key::U32(n) => {
                    bytes.extend_from_slice(&4u32.to_le_bytes());
                    bytes.extend_from_slice(&n.to_le_bytes());
                }
                Key::U32s(each) => {
                    bytes.extend_from_slice(&9u32.to_le_bytes());
                    bytes.extend_from_slice(&4u32.to_le_bytes());
                    let len = u64::try_from(each.len()).expect("a few layers");
                    bytes.extend_from_slice(&len.to_le_bytes());
                    for n in *each {
                        bytes.extend_from_slice(&n.to_le_bytes());
                    }
                }
                Key::I32s(each) => {
                    bytes.extend_from_slice(&9u32.to_le_bytes());
                    bytes.extend_from_slice(&5u32.to_le_bytes());
                    let len = u64::try_from(each.len()).expect("a few layers");
                    bytes.extend_from_slice(&len.to_le_bytes());
                    for n in *each {
                        bytes.extend_from_slice(&n.to_le_bytes());
                    }
                }
                Key::F32(x) => {
                    bytes.extend_from_slice(&6u32.to_le_bytes());
                    bytes.extend_from_slice(&x.to_le_bytes());
                }
                Key::Text(text) => {
                    bytes.extend_from_slice(&8u32.to_le_bytes());
                    string(&mut bytes, text);
                }
            }
        }
        bytes
    }

    fn per_token(bytes: &[u8]) -> Option<u64> {
        match kv_cache(bytes) {
            Cache::Sized {
                bytes_per_token, ..
            } => bytes_per_token,
            other => panic!("the header sizes no cache: {other:?}"),
        }
    }

    #[test]
    fn each_layer_keeps_a_key_and_a_value_for_each_kv_head() {
        // Qwen3-0.6B's keys: 28 layers of 8 KV heads, 128 wide each.
        let qwen3 = header_of(&[
            ("general.architecture", Key::Text("qwen3")),
            ("qwen3.block_count", Key::U32(28)),
            ("qwen3.context_length", Key::U32(40960)),
            ("qwen3.embedding_length", Key::U32(1024)),
            ("qwen3.attention.head_count", Key::U32(16)),
            ("qwen3.attention.head_count_kv", Key::U32(8)),
            ("qwen3.attention.key_length", Key::U32(128)),
            ("qwen3.attention.value_length", Key::U32(128)),
            ("qwen3.rope.freq_base", Key::F32(1_000_000.0)),
        ]);
        assert_eq!(per_token(&qwen3), Some(28 * 8 * (128 + 128) * 2));
        // llama.cpp: `llama_kv_cache: size =  896.00 MiB (  8192 cells,  28 layers, ...)`
        assert_eq!(per_token(&qwen3).map(|n| n * 8192), Some(896 << 20));
    }

    #[test]
    fn a_sliding_window_layer_keeps_the_whole_context() {
        // Gemma 3 270M's keys: 18 layers, 15 of them with a 512-token window.
        let gemma3 = header_of(&[
            ("general.architecture", Key::Text("gemma3")),
            ("gemma3.context_length", Key::U32(32768)),
            ("gemma3.embedding_length", Key::U32(640)),
            ("gemma3.block_count", Key::U32(18)),
            ("gemma3.attention.head_count", Key::U32(4)),
            ("gemma3.attention.key_length", Key::U32(256)),
            ("gemma3.attention.value_length", Key::U32(256)),
            ("gemma3.attention.sliding_window", Key::U32(512)),
            ("gemma3.attention.head_count_kv", Key::U32(1)),
        ]);
        // llama.cpp, with its full-size window cache: `size =   24.00 MiB (  8192 cells,   3
        // layers, ...)` and `size =  120.00 MiB (  8192 cells,  15 layers, ...)`
        assert_eq!(per_token(&gemma3).map(|n| n * 8192), Some((24 + 120) << 20));
    }

    #[test]
    fn a_head_is_the_width_over_layer_zeros_heads_unless_the_header_says() {
        let llama = header_of(&[
            ("llama.embedding_length", Key::U32(4096)),
            ("llama.attention.head_count", Key::U32(32)),
            ("llama.attention.head_count_kv", Key::U32(8)),
            ("llama.block_count", Key::U32(32)),
            // written after the keys it sizes, and it still sizes them
            ("general.architecture", Key::Text("llama")),
        ]);
        assert_eq!(per_token(&llama), Some(32 * 8 * (128 + 128) * 2));

        // no `head_count_kv`: every head keeps its own key and value
        let full = header_of(&[
            ("general.architecture", Key::Text("gpt2")),
            ("gpt2.block_count", Key::U32(12)),
            ("gpt2.embedding_length", Key::U32(768)),
            ("gpt2.attention.head_count", Key::U32(12)),
        ]);
        assert_eq!(per_token(&full), Some(12 * 12 * (64 + 64) * 2));
    }

    #[test]
    fn a_layer_without_kv_heads_keeps_no_cache() {
        let hybrid = header_of(&[
            ("general.architecture", Key::Text("hybrid")),
            ("hybrid.block_count", Key::U32(4)),
            ("hybrid.attention.head_count", Key::U32s(&[0, 16, 0, 16])),
            ("hybrid.attention.head_count_kv", Key::I32s(&[0, 2, 0, 2])),
            ("hybrid.attention.key_length", Key::U32(256)),
            ("hybrid.attention.value_length", Key::U32(128)),
        ]);
        assert_eq!(per_token(&hybrid), Some(2 * 2 * (256 + 128) * 2));

        let recurrent = header_of(&[
            ("general.architecture", Key::Text("mamba")),
            ("mamba.block_count", Key::U32(64)),
            ("mamba.embedding_length", Key::U32(2560)),
            ("mamba.attention.head_count", Key::U32(0)),
        ]);
        assert_eq!(per_token(&recurrent), Some(0));
    }

    #[test]
    fn a_header_without_the_keys_that_size_the_cache_does_not_size_it() {
        let no_layers = header_of(&[
            ("general.architecture", Key::Text("qwen3")),
            ("qwen3.attention.head_count", Key::U32(16)),
            ("qwen3.attention.key_length", Key::U32(128)),
            ("qwen3.attention.value_length", Key::U32(128)),
        ]);
        assert_eq!(per_token(&no_layers), None);
        // another architecture's keys do not size this one's cache
        let other = header_of(&[
            ("general.architecture", Key::Text("qwen3")),
            ("llama.block_count", Key::U32(32)),
            ("llama.attention.head_count", Key::U32(32)),
            ("llama.embedding_length", Key::U32(4096)),
        ]);
        assert_eq!(per_token(&other), None);
        // a negative count is no count
        let negative = header_of(&[
            ("general.architecture", Key::Text("odd")),
            ("odd.block_count", Key::U32(2)),
            ("odd.attention.head_count", Key::I32s(&[4, -1])),
            ("odd.attention.key_length", Key::U32(64)),
            ("odd.attention.value_length", Key::U32(64)),
        ]);
        assert_eq!(per_token(&negative), None);
        assert_eq!(kv_cache(b"PK\x03\x04 a zip file"), Cache::Unknown);
        assert_eq!(
            kv_cache(&header_of(&[("qwen3.block_count", Key::U32(28))])),
            Cache::Unknown
        );
    }

    #[test]
    fn a_header_cut_short_anywhere_asks_for_more_to_size_the_cache() {
        let full = header_of(&[
            ("general.architecture", Key::Text("qwen3")),
            ("qwen3.block_count", Key::U32(28)),
            ("qwen3.attention.head_count_kv", Key::U32s(&[8; 28])),
            ("qwen3.attention.head_count", Key::U32(16)),
            ("qwen3.embedding_length", Key::U32(1024)),
        ]);
        for len in 0..full.len() {
            assert_eq!(kv_cache(&full[..len]), Cache::Truncated, "{len} bytes");
        }
        assert_eq!(per_token(&full), Some(28 * 8 * (64 + 64) * 2));
    }

    #[tokio::test]
    async fn the_first_shard_sizes_the_cache_and_a_drafter_does_not() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let write = |name: &str, bytes: Vec<u8>| {
            let path = dir.path().join(name);
            std::fs::write(&path, bytes).expect("the header is written");
            path
        };
        let shape = |arch: &str, layers: u32| {
            header_of(&[
                ("general.architecture", Key::Text(arch)),
                (&format!("{arch}.block_count"), Key::U32(layers)),
                (&format!("{arch}.attention.head_count"), Key::U32(4)),
                (&format!("{arch}.attention.key_length"), Key::U32(64)),
                (&format!("{arch}.attention.value_length"), Key::U32(64)),
            ])
        };
        let drafter = write("dspark-model-Q8_0.gguf", shape("dflash", 2));
        let first = write("model-00001-of-00002.gguf", shape("qwen3", 10));
        let second = write("model-00002-of-00002.gguf", shape("qwen3", 99));
        assert_eq!(
            local_kv_bytes_per_token(&[drafter, second, first]).await,
            Some(10 * 4 * 128 * 2)
        );
        assert_eq!(
            local_kv_bytes_per_token(&[dir.path().join("absent.gguf")]).await,
            None
        );
    }
}
