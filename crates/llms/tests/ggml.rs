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

//! Legacy checkpoint loading on the standalone mistral.rs path.

use llms::chat::{LocalModelOptions, ReasoningDefault, create_hf_model, create_local_model};
use llms::hf::HubParams;
use serde_json::json;
use std::path::Path;

use crate::ggml_fixture::{TEMPLATE, part, replies};

fn weights(version: u32) -> Vec<u8> {
    checkpoint(*b"tjgg", version)
}

fn checkpoint(magic: [u8; 4], version: u32) -> Vec<u8> {
    part(magic, version, None, b"D")
}

fn tokenizer(dir: &Path) {
    let mut vocab =
        json!({"<unk>":0, "<s>":1, "</s>":2, "A":259, "B":260, "C":261, "AB":262, "D":263});
    for byte in 0u8..=255 {
        vocab[format!("<0x{byte:02X}>")] = json!(u32::from(byte) + 3);
    }
    let tokenizer = json!({
        "version":"1.0", "added_tokens":[],
        "decoder":{"type":"Sequence", "decoders":[
            {"type":"Replace","pattern":{"String":"▁"},"content":" "},
            {"type":"ByteFallback"},{"type":"Fuse"}
        ]},
        "model":{"type":"BPE", "vocab":vocab, "merges":[], "unk_token":"<unk>"}
    });
    std::fs::write(dir.join("tokenizer.json"), tokenizer.to_string()).expect("tokenizer");
    std::fs::write(
        dir.join("tokenizer_config.json"),
        json!({"chat_template":TEMPLATE, "eos_token":"</s>"}).to_string(),
    )
    .expect("template");
}

#[tokio::test]
async fn local_ggml_chat() {
    crate::require_process_per_test("the local model loader configures the process-wide ring");
    let dir = tempfile::tempdir().expect("model directory");
    let weight = dir.path().join("tiny.ggml");
    std::fs::write(&weight, weights(3)).expect("weights");
    tokenizer(dir.path());
    let model = create_local_model(
        &[weight.display().to_string()],
        None,
        dir.path().join("tokenizer.json").to_str(),
        dir.path().join("tokenizer_config.json").to_str(),
        None,
        None,
        LocalModelOptions::default(),
    )
    .await
    .expect("load local GGML");
    // Two live models share the checkpoint. One takes the external tokenizer without
    // an AB merge, the other uses the embedded merge scores.
    let embedded = create_local_model(
        &[weight.display().to_string()],
        None,
        None,
        None,
        None,
        None,
        LocalModelOptions {
            chat_template_literal: Some(TEMPLATE),
            ..Default::default()
        },
    )
    .await
    .expect("load the same weights with the embedded vocabulary");
    tokio::join!(replies(&model, "AB", "C"), replies(&embedded, "AB", "BC"));
    assert_eq!(std::fs::read(weight).expect("original model"), weights(3));
}

#[tokio::test]
async fn hf_ggml_chat() {
    crate::require_process_per_test("the test sets HF_HUB_CACHE and HF_HUB_OFFLINE");
    let cache = tempfile::tempdir().expect("cache");
    let dir = crate::gguf_hf_cache::offline_snapshot(cache.path());
    std::fs::create_dir(dir.join("legacy")).expect("weights folder");
    std::fs::write(dir.join("legacy/tiny.ggml"), weights(3)).expect("weights");
    std::fs::write(dir.join("other.gguf"), b"wrong model").expect("other format");
    let mut component = spicepod::component::model::Model::new(
        "huggingface:huggingface.co/spiceai-test/legacy",
        "tiny",
    );
    component
        .files
        .push(spicepod::component::model::ModelFile::from_path(Path::new(
            "legacy/tiny.ggml",
        )));
    let selectors = component.hf_weight_selectors();
    assert_eq!(selectors, ["legacy/tiny.ggml"]);
    let model = create_hf_model(
        crate::gguf_hf_cache::REPO_ID,
        None,
        &[&selectors[0]],
        HubParams::default(),
        Some(TEMPLATE),
        None,
        ReasoningDefault::default(),
    )
    .await
    .expect("load cached GGML");
    replies(&model, "AB", "BC").await;
    std::fs::write(dir.join("chat_template.jinja"), TEMPLATE).expect("template");
    component
        .files
        .push(spicepod::component::model::ModelFile::from_path(Path::new(
            "chat_template.jinja",
        )));
    let selectors = component.hf_weight_selectors();
    assert_eq!(selectors, ["legacy/tiny.ggml"]);
    let model = create_hf_model(
        crate::gguf_hf_cache::REPO_ID,
        None,
        &[&selectors[0]],
        HubParams::default(),
        None,
        None,
        ReasoningDefault::default(),
    )
    .await
    .expect("load cached GGML");
    replies(&model, "AB", "BC").await;
}

#[tokio::test]
async fn legacy_q4_checkpoints() {
    crate::require_process_per_test("the local model loader configures the process-wide ring");
    let dir = tempfile::tempdir().expect("model directory");
    for (name, bytes) in [
        ("ggml", checkpoint(*b"lmgg", 1)),
        ("ggmf", checkpoint(*b"fmgg", 1)),
        ("ggjt1", weights(1)),
        ("ggjt2", weights(2)),
    ] {
        let path = dir.path().join(format!("{name}.GGML"));
        std::fs::write(&path, bytes).expect("weights");
        let model = create_local_model(
            &[path.display().to_string()],
            None,
            None,
            None,
            None,
            None,
            LocalModelOptions {
                chat_template_literal: Some(TEMPLATE),
                ..Default::default()
            },
        )
        .await
        .expect("legacy Q4_0");
        replies(&model, "A", "BC").await;
    }
}

#[tokio::test]
async fn invalid_ggml_is_rejected_before_inference() {
    use llms::chat::Error;
    crate::require_process_per_test("the local model loader configures the process-wide ring");
    let dir = tempfile::tempdir().expect("model directory");
    let path = dir.path().join("malformed.ggml");
    let weight = path.display().to_string();
    let mut data = weights(3);
    data.pop();
    let mut bad_score = weights(3);
    // 9 header words, the first token's length and the five bytes of <unk>.
    bad_score[45..49].copy_from_slice(&f32::NAN.to_le_bytes());
    let ambiguous = part(*b"tjgg", 3, None, b"AA");
    for (bytes, reason) in [
        (
            ambiguous.as_slice(),
            "ambiguous GGML merge scores. Supply the model's tokenizer.json",
        ),
        (
            b"FAKE".as_slice(),
            "expected a GGML, GGMF v1 or GGJT v1–3 Llama file",
        ),
        (bad_score.as_slice(), "invalid GGML score for token 0"),
        (
            data.as_slice(),
            "truncated GGML tensor 'layers.0.feed_forward.w3.weight'",
        ),
    ] {
        std::fs::write(&path, bytes).expect("malformed checkpoint");
        let result = create_local_model(
            std::slice::from_ref(&weight),
            None,
            None,
            None,
            None,
            None,
            LocalModelOptions {
                chat_template_literal: Some(TEMPLATE),
                ..Default::default()
            },
        )
        .await;
        let Err(Error::FailedToLoadModel { source }) = result else {
            panic!("expected a GGML load failure");
        };
        assert_eq!(
            source.to_string(),
            format!("Failed to read GGML model '{weight}': {reason}")
        );
    }
    let other = dir.path().join("other.gguf");
    std::fs::write(&other, b"GGUF").expect("second file");
    for files in [
        [weight.clone(), other.display().to_string()],
        [other.display().to_string(), weight],
    ] {
        let result = create_local_model(
            &files,
            None,
            None,
            None,
            None,
            None,
            LocalModelOptions::default(),
        )
        .await;
        assert!(
            matches!(result, Err(Error::InvalidParamValueError {param, ..}) if param == "files")
        );
    }
}

#[tokio::test]
async fn a_single_ggml_uses_assets_from_its_folder() {
    crate::require_process_per_test("the test sets HF_HUB_CACHE and HF_HUB_OFFLINE");
    let cache = tempfile::tempdir().expect("cache");
    let root = crate::gguf_hf_cache::offline_snapshot(cache.path());
    let dir = root.join("model");
    std::fs::create_dir(&dir).expect("weights folder");
    std::fs::write(dir.join("tiny.ggml"), weights(3)).expect("weights");
    std::fs::write(root.join("tokenizer.json"), "wrong tokenizer").expect("root tokenizer");
    tokenizer(&dir);
    std::fs::write(
        dir.join("config.json"),
        r#"{"max_position_embeddings":512}"#,
    )
    .expect("model config");
    let model = create_hf_model(
        crate::gguf_hf_cache::REPO_ID,
        None,
        &[],
        HubParams::default(),
        None,
        None,
        ReasoningDefault::default(),
    )
    .await
    .expect("one GGML model with a sibling tokenizer and template");
    assert_eq!(model.token_limits().await.context_window, Some(512));
    replies(&model, "AB", "C").await;
}

#[tokio::test]
async fn numbered_parts_are_combined_by_tensor_axis() {
    crate::require_process_per_test("the local model loader configures the process-wide ring");
    let dir = tempfile::tempdir().expect("model directory");
    let path = dir.path().join("tiny.ggml");
    let files = [path.display().to_string()];
    let load = || {
        create_local_model(
            &files,
            None,
            None,
            None,
            None,
            None,
            LocalModelOptions {
                chat_template_literal: Some(TEMPLATE),
                ..Default::default()
            },
        )
    };
    std::fs::write(&path, part(*b"tjgg", 3, Some(0), b"D")).expect("first part");
    let Err(llms::chat::Error::FailedToLoadModel { source }) = load().await else {
        panic!("missing part should be a load error");
    };
    assert!(source.to_string().contains("tiny.ggml.1"), "{source}");
    std::fs::write(
        dir.path().join("tiny.ggml.1"),
        part(*b"tjgg", 3, Some(1), b"D"),
    )
    .expect("second part");
    let model = load().await.expect("load two parts");
    replies(&model, "A", "BC").await;
}

#[tokio::test]
async fn a_literal_template_keeps_special_tokens_from_the_config() {
    crate::require_process_per_test("the local model loader configures the process-wide ring");
    let dir = tempfile::tempdir().expect("model directory");
    let path = dir.path().join("tiny.ggml");
    let config = dir.path().join("tokenizer_config.json");
    std::fs::write(&path, weights(3)).expect("weights");
    std::fs::write(&config, r#"{"bos_token":"A","eos_token":"</s>"}"#).expect("tokenizer config");
    let model = create_local_model(
        &[path.display().to_string()],
        None,
        None,
        config.to_str(),
        None,
        None,
        LocalModelOptions {
            chat_template_literal: Some("{{ bos_token }}"),
            ..Default::default()
        },
    )
    .await
    .expect("load with a literal template and a configured BOS token");
    // Rendering the configured BOS produces A, even though the message is B.
    replies(&model, "B", "BC").await;
}

/// Hold the tokenizer read open until a second task has run on the only worker.
/// A synchronous engine load on that worker would prevent the task from running.
#[cfg(unix)]
#[test]
fn a_pending_tokenizer_read_leaves_the_worker_available() {
    use std::io::Write;
    use std::sync::mpsc;
    use std::time::Duration;

    crate::require_process_per_test("the local model loader configures the process-wide ring");
    let dir = tempfile::tempdir().expect("model directory");
    let weight = dir.path().join("tiny.ggml");
    std::fs::write(&weight, weights(3)).expect("weights");
    tokenizer(dir.path());
    let pipe = dir.path().join("tokenizer.json");
    let bytes = std::fs::read(&pipe).expect("tokenizer");
    std::fs::remove_file(&pipe).expect("replace tokenizer with a pipe");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&pipe)
            .status()
            .expect("run mkfifo")
            .success()
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    let folder = dir.path().to_owned();
    let load = runtime.spawn(async move {
        create_local_model(
            &[weight.display().to_string()],
            None,
            folder.join("tokenizer.json").to_str(),
            folder.join("tokenizer_config.json").to_str(),
            None,
            None,
            LocalModelOptions::default(),
        )
        .await
    });

    // Opening the write end completes only once the real loader opens the read end.
    let (opened, reader) = mpsc::channel();
    let writer_path = pipe.clone();
    std::thread::spawn(move || {
        let writer = std::fs::OpenOptions::new().write(true).open(writer_path);
        opened.send(writer).expect("send the open pipe");
    });
    let mut writer = reader
        .recv_timeout(Duration::from_secs(30))
        .expect("loader opens the tokenizer")
        .expect("open writer");
    std::fs::remove_file(&pipe).expect("unlink the open pipe");
    std::fs::write(&pipe, &bytes).expect("restore tokenizer for subsequent reads");

    let (send, receive) = mpsc::channel();
    runtime.spawn(async move { send.send(()).expect("signal worker progress") });
    let progress = receive.recv_timeout(Duration::from_secs(2));
    writer.write_all(&bytes).expect("supply the tokenizer");
    drop(writer);
    let model = runtime
        .block_on(load)
        .expect("loader task")
        .expect("load GGML");
    runtime.block_on(replies(&model, "AB", "C"));
    assert_eq!(progress, Ok(()), "worker stalled during the tokenizer read");
}
