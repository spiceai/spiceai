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

use crate::embeddings::{
    Error, FailedToInstantiateEmbeddingModelSnafu, Result, candle::ModelConfig,
};
use crate::hf::{SAFETENSORS_INDEX, read_shards};
use async_openai::types::embeddings::EmbeddingInput;
use huggingface_hub::{DownloadError, Snapshot};
use serde::Deserialize;
use snafu::ResultExt;
use std::{
    collections::HashMap,
    fs,
    path::{self, Path, PathBuf},
};
use tei_backend::Pool;
use tei_core::{
    TextEmbeddingsError,
    download::ST_CONFIG_NAMES,
    tokenization::{EncodingInput, Tokenization},
};

use tempfile::{TempDir, tempdir};
use tokenizers::{PostProcessor, Tokenizer, TruncationDirection};

/// The most tokens the TEI backend runs in one batch.
pub(crate) const MAX_BATCH_TOKENS: usize = 16384;

/// The error for a model file that is damaged, or is not the kind of file its name says.
fn unreadable(file: &str, error: &dyn std::fmt::Display) -> Error {
    Error::FailedToInstantiateEmbeddingModel {
        source: format!(
            "The model's `{file}` is not valid: {error}. Replace it with the one published with the model's weights."
        )
        .into(),
    }
}

pub(crate) fn load_tokenizer(model_root: &Path) -> Result<Tokenizer> {
    tracing::trace!(
        "Loading model tokenizer from {:?}",
        model_root.join("tokenizer.json")
    );
    let mut tokenizer = Tokenizer::from_file(model_root.join("tokenizer.json"))
        .map_err(|e| unreadable("tokenizer.json", &e))?;

    // Some Sentence-Transformers tokenizers bake a fixed-length padding and truncation into `tokenizer.json`.
    // Clear both here so TEI is the single source of truth, matching upstream text-embeddings-inference.
    tokenizer.with_padding(None);
    tokenizer
        .with_truncation(None)
        .context(FailedToInstantiateEmbeddingModelSnafu)?;

    Ok(tokenizer)
}

pub(crate) enum LoadedTokenization {
    Tei {
        tokenizer: Tokenizer,
        config: ModelConfig,
        tokenization: Tokenization,
        /// The longest input, in tokens, that `tokenization` accepts.
        max_input_length: usize,
    },
    Gemma {
        tokenizer: Tokenizer,
        config: Box<super::gemma2::Config>,
        max_tokens: usize,
    },
}

/// Loads the tokenizer, config, and derives the [`Tokenization`] settings needed to build a TEI
/// `Infer` pipeline from a directory of model artifacts. Shared by
/// [`crate::embeddings::candle::tei::TeiEmbed::from_dir`] and
/// [`crate::rerank::tei::TeiRerank::from_dir`], which both instantiate the same backend and would
/// otherwise duplicate this setup.
///
/// Runs the synchronous load — reading `config.json`, the sentence-transformers
/// config, and parsing `tokenizer.json` — on a blocking thread. For a large
/// tokenizer the parse alone can exceed the runtime's per-task latency budget,
/// so keeping it off the Tokio worker thread prevents it from stalling other
/// tasks (and `/health`) during model registration.
pub(crate) async fn load_tokenization(
    root: &Path,
    max_seq_length_overwrite: Option<usize>,
) -> Result<LoadedTokenization> {
    let root = root.to_path_buf();
    tokio::task::spawn_blocking(move || {
        #[derive(Deserialize)]
        struct Kind {
            model_type: String,
        }

        let tokenizer = load_tokenizer(&root)?;
        tracing::trace!("Loading model config from {:?}", root.join("config.json"));
        let config_str = fs::read_to_string(root.join("config.json"))
            .boxed()
            .context(FailedToInstantiateEmbeddingModelSnafu)?;
        tracing::trace!("Model config loaded.");
        let kind: Kind =
            serde_json::from_str(&config_str).map_err(|e| unreadable("config.json", &e))?;
        if kind.model_type == "embedding_gemma2" {
            let config: Box<super::gemma2::Config> = serde_json::from_str(&config_str)
                .map_err(|e| unreadable("config.json", &e))?;
            let max = config.max_tokens();
            let limit = match max_seq_length_overwrite {
                Some(limit) => limit,
                None => max_seq_length_from_st_config(&root)
                    .boxed()
                    .context(FailedToInstantiateEmbeddingModelSnafu)?
                    .unwrap_or(max),
            };
            // Leave room for content after the tokenizer adds BOS/EOS.
            let min = 1 + tokenizer
                .get_post_processor()
                .map_or(0, |p| p.added_tokens(false));
            if !(min..=max).contains(&limit) {
                return Err(Error::FailedToInstantiateEmbeddingModel {
                    source: format!(
                        "Set `max_seq_length` between {min} and {max} for EmbeddingGemma 2."
                    )
                    .into(),
                });
            }
            return Ok(LoadedTokenization::Gemma {
                tokenizer,
                config,
                max_tokens: limit,
            });
        }
        let config: ModelConfig =
            serde_json::from_str(&config_str).map_err(|e| unreadable("config.json", &e))?;
        tracing::trace!("Model config parsed: {:?}", config);
        let position_offset = position_offset(&config);
        let max_input_length = if let Some(max_seq_length) = max_seq_length_overwrite {
            max_seq_length
        } else {
            match max_seq_length_from_st_config(&root) {
                Ok(max_seq_length_opt) => {
                    max_seq_length_opt.unwrap_or(config.max_position_embeddings - position_offset)
                }
                Err(e) => {
                    tracing::warn!("Failed to load max_seq_length from ST config: {e}");
                    config.max_position_embeddings - position_offset
                }
            }
        };
        // An input that fits no batch would hold up every request queued behind it.
        let max_input_length = max_input_length.min(MAX_BATCH_TOKENS);
        let tokenization = Tokenization::new(
            1,
            tokenizer.clone(),
            max_input_length,
            position_offset,
            None,
            None,
        );

        Ok(LoadedTokenization::Tei {
            tokenizer,
            config,
            tokenization,
            max_input_length,
        })
    })
    .await
    .boxed()
    .context(FailedToInstantiateEmbeddingModelSnafu)?
}

pub(crate) fn position_offset(config: &ModelConfig) -> usize {
    // Position IDs offset. Used for Roberta and camembert.
    if config.model_type == "xlm-roberta"
        || config.model_type == "camembert"
        || config.model_type == "roberta"
    {
        config.pad_token_id + 1
    } else {
        0
    }
}

/// Whether a text can have no tokens, because the tokenizer adds none of its own.
fn adds_no_special_tokens(tokenizer: &Tokenizer) -> bool {
    tokenizer
        .get_post_processor()
        .is_none_or(|p| p.added_tokens(false) == 0)
}

/// The characters of text, for each token of its limit, that TEI tokenizes. It rejects a longer
/// text, or, when truncating, cuts it first.
const CHARACTERS_PER_TOKEN: usize = 250;

/// Whether [`check_input`] has anything to check in `input`.
pub(crate) fn needs_check(
    input: &EncodingInput,
    tokenizer: &Tokenizer,
    max_input_length: usize,
) -> bool {
    match input {
        EncodingInput::Single(text) => {
            text.len() > max_input_length * CHARACTERS_PER_TOKEN
                || adds_no_special_tokens(tokenizer)
        }
        EncodingInput::Dual(..) => false,
        EncodingInput::Ids(_) => true,
    }
}

/// `input`, checked to be one the TEI backend embeds as given.
///
/// TEI decodes token IDs to text and tokenizes that text again. IDs that come back different, such
/// as a continuation token on its own, would get the embedding of other tokens, and an input left
/// with no tokens stops the backend's thread, so both are errors here. IDs to truncate are checked
/// whole, as TEI truncates them after tokenizing: the part it keeps can start inside a word.
///
/// TEI keeps the start of a text it cuts, whichever side it truncates, so this cuts the text on
/// the side `truncation` names, before TEI would. A cut that keeps only blank text is an error, as
/// its embedding would say nothing about the input.
///
/// Tokenizes, so call it from a thread that may block, for one input at a time.
///
/// # Errors
///
/// Returns an error if the backend cannot embed `input` as given.
pub(crate) fn check_input(
    input: EncodingInput,
    tokenizer: &Tokenizer,
    max_input_length: usize,
    truncation: Option<TruncationDirection>,
) -> Result<EncodingInput, TextEmbeddingsError> {
    match input {
        EncodingInput::Ids(ids) if !ids.is_empty() => {
            // Enough IDs for any text TEI would tokenize.
            let limit = match truncation {
                None => max_input_length,
                Some(_) => max_input_length * CHARACTERS_PER_TOKEN,
            };
            if ids.len() > limit {
                return Err(TextEmbeddingsError::Validation(format!(
                    "`inputs` must have less than {limit} tokens. Given: {}",
                    ids.len()
                )));
            }
            // A few IDs can stand for a very long text, so bound that text before building it.
            let max_bytes = max_input_length * CHARACTERS_PER_TOKEN;
            let mut bytes = 0;
            for id in &ids {
                let Some(token) = tokenizer.id_to_token(*id) else {
                    return Err(TextEmbeddingsError::Validation(format!(
                        "`inputs` has token ID {id}, which is not in the model's vocabulary"
                    )));
                };
                bytes += token.len();
                if bytes > max_bytes {
                    return Err(TextEmbeddingsError::Validation(format!(
                        "`inputs` has token IDs for more than {max_bytes} bytes of text"
                    )));
                }
            }
            let text = tokenizer.decode(&ids, false)?;
            if tokenizer.encode_fast(text, false)?.get_ids() != ids {
                return Err(TextEmbeddingsError::Validation(
                    "`inputs` has token IDs this model cannot embed as given. Send the text instead"
                        .to_string(),
                ));
            }
            Ok(EncodingInput::Ids(ids))
        }
        EncodingInput::Single(mut text) if !text.is_empty() => {
            let limit = max_input_length * CHARACTERS_PER_TOKEN;
            if text.len() > limit && text.chars().count() > limit {
                match truncation {
                    // TEI rejects it without tokenizing it.
                    None => return Ok(EncodingInput::Single(text)),
                    Some(TruncationDirection::Right) => {
                        if let Some((end, _)) = text.char_indices().nth(limit) {
                            text.truncate(end);
                        }
                    }
                    Some(TruncationDirection::Left) => {
                        if let Some((last, c)) = text.char_indices().rev().nth(limit) {
                            text.drain(..last + c.len_utf8());
                        }
                    }
                }
                if text.trim().is_empty() {
                    return Err(TextEmbeddingsError::Empty(
                        "`inputs` is blank in the part that `truncate` keeps".to_string(),
                    ));
                }
            }
            if adds_no_special_tokens(tokenizer)
                && tokenizer.encode_fast(text.as_str(), true)?.is_empty()
            {
                return Err(TextEmbeddingsError::Empty(
                    "`inputs` has no tokens".to_string(),
                ));
            }
            Ok(EncodingInput::Single(text))
        }
        // TEI rejects an empty text or list of IDs.
        input => Ok(input),
    }
}

/// Converts the `OpenAI` format to the TEI format
pub(crate) fn inputs_from_openai(input: &EmbeddingInput) -> Vec<EncodingInput> {
    match input {
        EmbeddingInput::String(s) => vec![EncodingInput::Single(s.clone())],
        EmbeddingInput::StringArray(arr) => arr
            .iter()
            .map(|s| EncodingInput::Single(s.clone()))
            .collect::<Vec<_>>(),
        EmbeddingInput::IntegerArray(i) => vec![EncodingInput::Ids(i.clone())],
        EmbeddingInput::ArrayOfIntegerArray(arr) => arr
            .iter()
            .map(|x| EncodingInput::Ids(x.clone()))
            .collect::<Vec<_>>(),
    }
}

/// Downloads the files the TEI backend loads an embedding or reranker model from into the
/// Hugging Face cache, and returns the snapshot directory that holds them. One listing of the
/// repository picks them, as `text-embeddings-inference` would: `config.json` and
/// `tokenizer.json`; the Sentence Transformers configs the repository has
/// (`1_Pooling/config.json`, `config_sentence_transformers.json`, and the first of
/// [`ST_CONFIG_NAMES`]); and the weights: `model.safetensors`, else the shards
/// `model.safetensors.index.json` names, else `pytorch_model.bin`.
///
/// # Errors
///
/// Returns an error if the repository lacks `config.json`, `tokenizer.json` or weights, or a
/// download fails.
pub(crate) async fn download_hf_artifacts(snapshot: &Snapshot) -> Result<PathBuf, DownloadError> {
    let (files, weights) = tei_files(|path| snapshot.file(path).is_some())
        .map_err(|missing| DownloadError::missing(snapshot, missing))?;
    let mut paths: Vec<String> = files.iter().map(ToString::to_string).collect();
    match weights {
        TeiWeights::Safetensors => {}
        TeiWeights::ShardedSafetensors => paths.extend(read_shards(snapshot).await?),
        TeiWeights::Pickle => tracing::warn!(
            "{} has no safetensors weights in Hugging Face repo '{}', so it loads 'pytorch_model.bin', which is significantly slower.",
            snapshot.requester().capitalized(),
            snapshot.repo()
        ),
    }
    let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
    snapshot.download(&paths).await?;
    Ok(snapshot.dir())
}

/// The weights the TEI backend loads from a model's directory.
#[derive(Debug, PartialEq, Eq)]
enum TeiWeights {
    /// `model.safetensors`.
    Safetensors,
    /// `model.safetensors.index.json` and the shards it names.
    ShardedSafetensors,
    /// `pytorch_model.bin`, which loads significantly slower.
    Pickle,
}

/// The files the TEI backend reads that a repository holds, chosen as
/// `text-embeddings-inference` chooses them, with `has` saying whether the repository holds a
/// path; or, when the repository lacks something the backend needs, what it lacks.
fn tei_files(has: impl Fn(&str) -> bool) -> Result<(Vec<&'static str>, TeiWeights), String> {
    let mut paths = Vec::new();
    for required in ["config.json", "tokenizer.json"] {
        if !has(required) {
            return Err(format!("'{required}'"));
        }
        paths.push(required);
    }
    for optional in ["1_Pooling/config.json", "config_sentence_transformers.json"] {
        if has(optional) {
            paths.push(optional);
        }
    }
    if let Some(st_config) = ST_CONFIG_NAMES.iter().find(|name| has(name)) {
        paths.push(*st_config);
    }
    let weights = if has("model.safetensors") {
        paths.push("model.safetensors");
        TeiWeights::Safetensors
    } else if has(SAFETENSORS_INDEX) {
        paths.push(SAFETENSORS_INDEX);
        TeiWeights::ShardedSafetensors
    } else if has("pytorch_model.bin") {
        paths.push("pytorch_model.bin");
        TeiWeights::Pickle
    } else {
        return Err(
            "weights the model can load ('model.safetensors', 'model.safetensors.index.json' or 'pytorch_model.bin')"
                .to_string(),
        );
    };
    Ok((paths, weights))
}

/// For a local repo of model artifacts, attempt to find a relevant `sentence_transformers` config file, and extract the `max_seq_length` from it.
///
/// If no config file is found, or config files don't contain `max_seq_length`, return `None`.
pub(crate) fn max_seq_length_from_st_config(
    model_root: &Path,
) -> Result<Option<usize>, serde_json::Error> {
    #[derive(Debug, Deserialize)]
    struct STConfig {
        max_seq_length: Option<usize>,
    }
    for name in ST_CONFIG_NAMES {
        let config = match fs::read_to_string(model_root.join(name)) {
            Ok(config) => config,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(serde_json::Error::io(e)),
        };
        let st_config: STConfig = serde_json::from_str(&config)?;
        return Ok(st_config.max_seq_length);
    }
    Ok(None)
}

/// Creates a temporary directory that holds a link to each file, under the name its key gives
/// (never nested), and returns it. Dropping the [`TempDir`] removes the links, never the files
/// they point at, so keep it until the model has loaded.
///
/// # Errors
///
/// Returns an error that names the file when one cannot be read.
///
/// Example:
///
/// ```rust,no_run
/// use std::collections::HashMap;
/// use std::path::PathBuf;
/// use llms::embeddings::candle::link_files_into_tmp_dir;
///
/// let files: HashMap<String, PathBuf> = vec![
///    ("model.safetensors".to_string(), PathBuf::from("path/to/model.safetensors")),
///   ("config.json".to_string(), PathBuf::from("path/to/irrelevant_filename.json")),
/// ].into_iter().collect();
///
/// let temp_dir = link_files_into_tmp_dir(files);
///
/// ```
///
#[expect(clippy::implicit_hasher)]
pub fn link_files_into_tmp_dir(files: HashMap<String, PathBuf>) -> Result<TempDir> {
    let temp_dir = tempdir()
        .boxed()
        .context(FailedToInstantiateEmbeddingModelSnafu)?;

    for (name, file) in files {
        path::absolute(&file)
            .and_then(|file| {
                // A symbolic link to an unreadable file succeeds, so read the file here, where
                // its path is known.
                if !fs::File::open(&file)?.metadata()?.is_file() {
                    return Err(std::io::Error::other("not a file"));
                }
                link_file(&file, &temp_dir.path().join(name))
            })
            .map_err(|e| Error::FailedToInstantiateEmbeddingModel {
                source: format!("Cannot read '{}': {e}", file.display()).into(),
            })?;
    }

    Ok(temp_dir)
}

/// A symbolic link reaches a file on another filesystem, such as a mounted volume, and a file
/// this process may read but not own; a hard link reaches neither.
#[cfg(unix)]
fn link_file(file: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(file, link)
}

/// Windows needs developer mode for a symbolic link, so this makes a hard link, or a copy when
/// the file is on another volume.
#[cfg(not(unix))]
fn link_file(file: &Path, link: &Path) -> std::io::Result<()> {
    fs::hard_link(file, link).or_else(|_| fs::copy(file, link).map(|_| ()))
}

/// Async wrapper around [`link_files_into_tmp_dir`] that runs its synchronous
/// filesystem I/O on a blocking thread, so it never stalls a Tokio
/// worker thread (and `/health`) during model registration.
pub async fn link_files_into_tmp_dir_blocking(files: HashMap<String, PathBuf>) -> Result<TempDir> {
    tokio::task::spawn_blocking(move || link_files_into_tmp_dir(files))
        .await
        .boxed()
        .context(FailedToInstantiateEmbeddingModelSnafu)?
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PoolConfig {
    pooling_mode_cls_token: bool,
    pooling_mode_mean_tokens: bool,
    #[serde(default)]
    pooling_mode_lasttoken: bool,
}

impl From<PoolConfig> for Option<Pool> {
    fn from(value: PoolConfig) -> Self {
        if value.pooling_mode_cls_token {
            return Some(Pool::Cls);
        }
        if value.pooling_mode_mean_tokens {
            return Some(Pool::Mean);
        }
        if value.pooling_mode_lasttoken {
            return Some(Pool::LastToken);
        }
        None
    }
}

impl PoolConfig {
    /// The pooling a model's `1_Pooling/config.json` selects, as `text-embeddings-inference` reads it.
    /// `None` when the file is absent, unreadable, or selects no supported pooling.
    pub(crate) fn pool_from_dir(root: &Path) -> Option<Pool> {
        let path = root.join("1_Pooling/config.json");
        let contents = fs::read_to_string(&path).ok()?;
        match serde_json::from_str::<PoolConfig>(&contents) {
            Ok(config) => config.into(),
            Err(e) => {
                tracing::warn!("Failed to parse '{}': {e}", path.display());
                None
            }
        }
    }
}

pub(crate) fn pool_from_str(p: &str) -> Option<Pool> {
    match p {
        "cls" => Some(Pool::Cls),
        "mean" => Some(Pool::Mean),
        "splade" => Some(Pool::Splade),
        "last_token" => Some(Pool::LastToken),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{PoolConfig, TeiWeights, link_files_into_tmp_dir, load_tokenizer, tei_files};
    use std::{collections::HashMap, fs, path::PathBuf};
    use tei_backend::Pool;
    use tempfile::tempdir;
    use tokenizers::models::bpe::BPE;
    use tokenizers::{PaddingParams, PaddingStrategy, Tokenizer, TruncationParams};

    /// The Hugging Face cache and Kubernetes volumes present a file as a relative link, which
    /// reads as the file's contents only from the directory it is in.
    #[cfg(unix)]
    #[test]
    fn linked_files_read_as_the_files_they_link_to_until_dropped() {
        let source = tempdir().expect("source directory");
        fs::create_dir(source.path().join("blobs")).expect("blobs directory");
        fs::write(source.path().join("blobs/abc"), "weights").expect("write weights");
        let weights = source.path().join("model.safetensors");
        std::os::unix::fs::symlink("blobs/abc", &weights).expect("relative link");

        let files = HashMap::from([("pytorch_model.bin".to_string(), weights.clone())]);
        let linked = link_files_into_tmp_dir(files).expect("link the file");
        let root = linked.path().to_path_buf();
        assert_eq!(
            fs::read_to_string(root.join("pytorch_model.bin")).expect("read through the link"),
            "weights"
        );

        drop(linked);
        assert!(!root.exists(), "{} is left behind", root.display());
        assert_eq!(
            fs::read_to_string(&weights).expect("the source is still there"),
            "weights"
        );
    }

    #[test]
    fn a_file_that_cannot_be_linked_is_named() {
        let source = tempdir().expect("source directory");
        for (path, cause) in [
            (source.path().join("absent.json"), "(os error 2)"),
            (source.path().to_path_buf(), "not a file"),
        ] {
            let files: HashMap<String, PathBuf> =
                HashMap::from([("config.json".to_string(), path.clone())]);
            let error = link_files_into_tmp_dir(files)
                .expect_err("not a readable file")
                .to_string();
            assert!(
                error.contains(&format!("Cannot read '{}': ", path.display()))
                    && error.ends_with(cause),
                "{error}"
            );
        }
    }

    /// The files `text-embeddings-inference` would read, from what a repository holds.
    #[test]
    fn tei_files_are_chosen_as_text_embeddings_inference_chooses_them() {
        let repo = |names: &'static [&'static str]| move |path: &str| names.contains(&path);
        // A Sentence Transformers repository: its configs and its single safetensors file, not
        // its pickle, ONNX export or other legacy configs.
        assert_eq!(
            tei_files(repo(&[
                "config.json",
                "tokenizer.json",
                "1_Pooling/config.json",
                "config_sentence_transformers.json",
                "sentence_roberta_config.json",
                "sentence_bert_config.json",
                "modules.json",
                "model.safetensors",
                "pytorch_model.bin",
                "onnx/model.onnx",
            ])),
            Ok((
                vec![
                    "config.json",
                    "tokenizer.json",
                    "1_Pooling/config.json",
                    "config_sentence_transformers.json",
                    "sentence_bert_config.json",
                    "model.safetensors",
                ],
                TeiWeights::Safetensors
            ))
        );
        // A legacy config is read when it is the only one; sharded safetensors come before a
        // pickle.
        assert_eq!(
            tei_files(repo(&[
                "config.json",
                "tokenizer.json",
                "sentence_xlnet_config.json",
                "model.safetensors.index.json",
                "pytorch_model.bin",
            ])),
            Ok((
                vec![
                    "config.json",
                    "tokenizer.json",
                    "sentence_xlnet_config.json",
                    "model.safetensors.index.json",
                ],
                TeiWeights::ShardedSafetensors
            ))
        );
        assert_eq!(
            tei_files(repo(&[
                "config.json",
                "tokenizer.json",
                "pytorch_model.bin"
            ])),
            Ok((
                vec!["config.json", "tokenizer.json", "pytorch_model.bin"],
                TeiWeights::Pickle
            ))
        );
        // What a repository lacks, worded to follow "the repo has no".
        assert_eq!(
            tei_files(repo(&["config.json", "model.safetensors"])),
            Err("'tokenizer.json'".to_string())
        );
        assert_eq!(
            tei_files(repo(&["config.json", "tokenizer.json", "onnx/model.onnx"])),
            Err("weights the model can load ('model.safetensors', 'model.safetensors.index.json' or 'pytorch_model.bin')".to_string())
        );
    }

    // Regression test for #13415: a tokenizer.json that bakes in a fixed-length padding and
    // truncation must not keep them. TEI owns padding/masking; a leaked fixed padding pads every
    // input to that width and the padding then corrupts mean-pooled embeddings (near-random
    // retrieval). `load_tokenizer` must strip both so TEI is the single source of truth.
    #[test]
    fn load_tokenizer_clears_baked_in_padding_and_truncation() {
        let mut tokenizer = Tokenizer::new(BPE::default());
        tokenizer.with_padding(Some(PaddingParams {
            strategy: PaddingStrategy::Fixed(128),
            ..Default::default()
        }));
        tokenizer
            .with_truncation(Some(TruncationParams {
                max_length: 128,
                ..Default::default()
            }))
            .expect("failed to set truncation on fixture tokenizer");

        // Sanity check that the fixture actually carries the settings we intend to strip.
        assert!(tokenizer.get_padding().is_some());
        assert!(tokenizer.get_truncation().is_some());

        let dir = tempdir().expect("failed to create temp dir");
        tokenizer
            .save(dir.path().join("tokenizer.json"), false)
            .expect("failed to save fixture tokenizer");

        let loaded = load_tokenizer(dir.path()).expect("failed to load tokenizer");

        assert!(
            loaded.get_padding().is_none(),
            "load_tokenizer must clear the baked-in padding"
        );
        assert!(
            loaded.get_truncation().is_none(),
            "load_tokenizer must clear the baked-in truncation"
        );
    }

    #[test]
    fn pool_is_read_from_the_pooling_config() {
        let pool_in = |config: Option<&str>| {
            let dir = tempdir().expect("temp dir");
            if let Some(config) = config {
                std::fs::create_dir(dir.path().join("1_Pooling")).expect("create dir");
                std::fs::write(dir.path().join("1_Pooling/config.json"), config).expect("write");
            }
            PoolConfig::pool_from_dir(dir.path())
        };
        let cls = r#"{"pooling_mode_cls_token": true, "pooling_mode_mean_tokens": false}"#;
        let mean = r#"{"pooling_mode_cls_token": false, "pooling_mode_mean_tokens": true}"#;
        let last = r#"{"pooling_mode_cls_token": false, "pooling_mode_mean_tokens": false, "pooling_mode_lasttoken": true}"#;
        assert_eq!(pool_in(Some(cls)), Some(Pool::Cls));
        assert_eq!(pool_in(Some(mean)), Some(Pool::Mean));
        assert_eq!(pool_in(Some(last)), Some(Pool::LastToken));
        assert_eq!(pool_in(Some("not json")), None);
        assert_eq!(pool_in(None), None);
    }
}
