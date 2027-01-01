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

//! A GGUF model's `files` resolved against what the Hugging Face cache holds, with the Hub out
//! of reach: the repository is listed from the cached files alone.
//!
//! Selected in the `nextest` gate (see `NEXTEST_FILTER` in the Makefile), like the other
//! credential-free `llms` integration tests.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use llms::chat::gguf_files::{self, ListedFile};
use llms::chat::hf_files::{Budget, download_model, model_architecture, model_footprint};
use llms::chat::{DistributedBackend, DistributedConfig, ReasoningDefault, create_hf_model};
use llms::hf::HubParams;

pub(super) const REPO_ID: &str = "spiceai-test/gguf-not-on-the-hub";

const WHY: &str =
    "this test sets the process-wide `HF_HUB_CACHE` and `HF_HUB_OFFLINE` environment variables";

/// A quantization pinned while the Hub listed the whole repository loads again from a cache
/// that holds only what the pin downloaded.
///
/// Two quantizations in one folder go by their tags, so the pin names `Q4_K_M`. With the Hub
/// out of reach the repository is listed from the cache, where the folder holds only that
/// quantization; the pin must still name it, or a restart without egress cannot load a model
/// it already downloaded.
#[tokio::test]
async fn a_quantization_pinned_online_loads_from_a_cache_holding_only_it() {
    crate::require_process_per_test(WHY);
    let repository = listing(&[("gguf/Model-Q4_K_M.gguf", 4), ("gguf/Model-Q8_0.gguf", 8)]);
    let q4 = gguf_files::quantizations(&repository)
        .into_iter()
        .find(|q| q.files == ["gguf/Model-Q4_K_M.gguf"])
        .expect("the repository offers Q4_K_M");
    let pinned = gguf_files::pin(&repository, &q4);
    assert_eq!(pinned, ["Q4_K_M"]);

    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "gguf/Model-Q4_K_M.gguf");

    let files: Vec<&str> = pinned.iter().map(String::as_str).collect();
    let downloaded = download_model(
        REPO_ID,
        &files,
        Budget::Unmeasured,
        HubParams::default(),
        "test",
    )
    .await
    .unwrap_or_else(|e| panic!("the pin {pinned:?} must load from the cache: {e}"));
    assert_eq!(downloaded.gguf, ["gguf/Model-Q4_K_M.gguf"]);
}

/// A quantization pinned while the Hub listed the whole repository loads again from a cache
/// that also holds part of another folder, one named like the quantization's tag.
///
/// Online, `Q4_K_M/` holds two quantizations, so the folder names neither; in a cache holding
/// only one of them it would name that one, and a pin of the tag `Q4_K_M` would load it
/// instead of the file the pin downloaded.
#[tokio::test]
async fn a_pin_is_not_taken_by_a_folder_another_quantization_has_alone_in_the_cache() {
    crate::require_process_per_test(WHY);
    let repository = listing(&[
        ("gguf/Model-Q4_K_M.gguf", 4),
        ("gguf/Model-Q8_0.gguf", 8),
        ("Q4_K_M/Other-Q2_K.gguf", 2),
        ("Q4_K_M/Other-Q8_0.gguf", 8),
    ]);
    let q4 = gguf_files::quantizations(&repository)
        .into_iter()
        .find(|q| q.files == ["gguf/Model-Q4_K_M.gguf"])
        .expect("the repository offers gguf/Model-Q4_K_M.gguf");
    let pinned = gguf_files::pin(&repository, &q4);

    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "gguf/Model-Q4_K_M.gguf");
    write_file(&snapshot, "Q4_K_M/Other-Q2_K.gguf");

    let files: Vec<&str> = pinned.iter().map(String::as_str).collect();
    let downloaded = download_model(
        REPO_ID,
        &files,
        Budget::Unmeasured,
        HubParams::default(),
        "test",
    )
    .await
    .unwrap_or_else(|e| panic!("the pin {pinned:?} must load from the cache: {e}"));
    assert_eq!(
        downloaded.gguf,
        ["gguf/Model-Q4_K_M.gguf"],
        "pin {pinned:?}"
    );
}

/// Every shard of a draft head published as a series is downloaded, shard 1 first, which the
/// engine opens: whether `files` names every shard, one shard, or a quantization that brings
/// the head.
#[tokio::test]
async fn every_shard_of_a_sharded_draft_head_is_downloaded() {
    const HEAD_1: &str = "MTP/mtp-Model-Q8_0-00001-of-00002.gguf";
    const HEAD_2: &str = "MTP/mtp-Model-Q8_0-00002-of-00002.gguf";
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    for file in ["Model-Q4_K_M.gguf", HEAD_1, HEAD_2] {
        write_file(&snapshot, file);
    }

    for files in [
        &["Model-Q4_K_M.gguf", HEAD_1, HEAD_2][..],
        &["Model-Q4_K_M.gguf", HEAD_2],
        &["Q4_K_M"],
    ] {
        let downloaded = download_model(
            REPO_ID,
            files,
            Budget::Unmeasured,
            HubParams::default(),
            "test",
        )
        .await
        .unwrap_or_else(|e| panic!("{files:?} must load from the cache: {e}"));
        assert_eq!(
            downloaded.gguf,
            ["Model-Q4_K_M.gguf", HEAD_1, HEAD_2],
            "{files:?}"
        );
    }
}

/// A repository that offers safetensors loads them when `files` names nothing, offline as
/// online, even when the cache holds one of its GGUFs and the safetensors index without the
/// shards: loading the GGUF there would serve other weights than the same model serves online.
#[tokio::test]
async fn a_model_with_no_files_keeps_its_safetensors_offline() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "Model-Q4_K_M.gguf");
    std::fs::write(
        snapshot.join("model.safetensors.index.json"),
        br#"{"metadata":{},"weight_map":{"embed":"model-00001-of-00001.safetensors"}}"#,
    )
    .expect("writes the safetensors index");
    std::fs::write(snapshot.join("config.json"), b"{}").expect("writes the config");
    std::fs::write(snapshot.join("tokenizer.json"), b"{}").expect("writes the tokenizer");

    let error = download_model(
        REPO_ID,
        &[],
        Budget::Unmeasured,
        HubParams::default(),
        "test",
    )
    .await
    .expect_err("the safetensors shards are not in the cache");
    // the shard the safetensors index names is what is missing, not a GGUF
    assert_eq!(
        error.to_string(),
        format!(
            "Failed to download model 'test' from Hugging Face repo '{REPO_ID}' (revision 'main'): `HF_HUB_OFFLINE` is set and the Hugging Face cache at '{}' does not hold 'model-00001-of-00001.safetensors', which 'model.safetensors.index.json' names. Run `hf download {REPO_ID} --revision main` while online, or unset `HF_HUB_OFFLINE`. See: https://spiceai.org/docs/components/models/huggingface",
            cache.path().display()
        )
    );
}

/// Offline, a safetensors index the cache holds whose content cannot be used fails to load, and
/// is not retried: retries read the same copy. The error says the cache alone was read, since
/// its copy need not be the one the repository committed, and that unsetting `HF_HUB_OFFLINE`
/// has Spice compare that copy with the Hub. An index that is not UTF-8 is one of these.
#[tokio::test]
async fn a_safetensors_index_the_cache_holds_that_cannot_be_used_offline_says_to_read_the_hub() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    std::fs::write(snapshot.join("config.json"), b"{}").expect("writes the config");
    std::fs::write(snapshot.join("tokenizer.json"), b"{}").expect("writes the tokenizer");

    for (index, why) in [
        (&b"not json"[..], "is not valid JSON"),
        (
            &b"{\"weight_map\":{\"a\":\"\xff\"}}"[..],
            "is not valid JSON",
        ),
        (&b"{}"[..], "has no `weight_map`"),
        (&br#"{"weight_map":{}}"#[..], "names no weight files"),
    ] {
        std::fs::write(snapshot.join("model.safetensors.index.json"), index)
            .expect("writes the safetensors index");
        let error = download_model(
            REPO_ID,
            &[],
            Budget::Unmeasured,
            HubParams::default(),
            "test",
        )
        .await
        .expect_err("the safetensors index cannot be used");
        assert_eq!(
            error.to_string(),
            format!(
                "Failed to download model 'test' from Hugging Face repo '{REPO_ID}' (revision 'main'): `HF_HUB_OFFLINE` is set, so Spice read only the Hugging Face cache at '{}', where 'model.safetensors.index.json' {why}. Unset `HF_HUB_OFFLINE` so that Spice compares the cache's copy with the Hugging Face Hub and downloads it again if its size differs. See: https://spiceai.org/docs/components/models/huggingface",
                cache.path().display()
            )
        );
        assert!(error.is_configuration_error(), "{why}");
    }
}

/// With the Hub out of reach, what the cache lacks is a gap in the cache, not a mistake in the
/// Spicepod: the error says only the cache was read and how to fill it, and Spice retries the
/// load. A file `files` names that the cache lacks, and, for a model with no `files`, a cache
/// whose quantizations none fit the memory, where the Hub may offer a smaller one.
#[tokio::test]
async fn what_the_cache_lacks_is_retried_and_says_how_to_fill_it() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "Model-Q4_K_M.gguf");
    let fill = format!(
        "Run `hf download {REPO_ID} --revision main` while online, or unset `HF_HUB_OFFLINE`. See: https://spiceai.org/docs/components/models/huggingface"
    );
    let read = format!(
        "Failed to download model 'test' from Hugging Face repo '{REPO_ID}' (revision 'main'): `HF_HUB_OFFLINE` is set, so Spice read only the Hugging Face cache at '{}', where",
        cache.path().display()
    );

    write_file(&snapshot, "Model-Q2_K-00001-of-00002.gguf");
    write_file(&snapshot, "dspark-Model-Q8_0.gguf");

    // each says what is not in the cache, and nothing of the repository it did not read
    for (files, budget, why) in [
        (
            &["Model-Q8_0.gguf"][..],
            Budget::Unmeasured,
            "there is no file 'Model-Q8_0.gguf'",
        ),
        (
            &["Model-Q2_K-00001-of-00002.gguf"][..],
            Budget::Unmeasured,
            "'Model-Q2_K-00001-of-00002.gguf' is a shard of a series whose shards Model-Q2_K-00002-of-00002.gguf are not there",
        ),
        (
            &["Q3_K_M"][..],
            Budget::Unmeasured,
            "there is no file or quantization 'Q3_K_M'; the quantizations there are Model-Q4_K_M.gguf",
        ),
        // the repository may hold a Q8_0 of the model beside its drafter's
        (
            &["Q8_0"][..],
            Budget::Unmeasured,
            "'Q8_0' names only dspark-Model-Q8_0.gguf, which Spice, like llama.cpp, takes by name for an importance matrix or a drafter, not the model's weights; to load one as the weights, name its path in `files`",
        ),
        (
            &[],
            Budget::Free(1),
            "none of its GGUF quantizations fits the 0.0 GiB of memory free for the model with room for the context; the smallest, Model-Q4_K_M.gguf, is 0.0 GB. Name one in the model's `files` to load it anyway, across machines with `nodes` if one cannot hold it: Model-Q4_K_M.gguf (0.0 GB)",
        ),
    ] {
        let error = download_model(REPO_ID, files, budget, HubParams::default(), "test")
            .await
            .expect_err("the cache holds no file the model can load");
        assert_eq!(
            error.to_string(),
            format!("{read} {why}. {fill}"),
            "{files:?}"
        );
        assert!(!error.is_configuration_error(), "{files:?}");
    }
}

/// A model with no `files` never loads a drafter as the model, whatever the drafter is called:
/// `Model-DSpark.gguf`, named as `AtomicChat/DeepSeek-V4.1-Flash-1214-GGUF` names one, can be the
/// repository's first file by path, and the largest that fits when the default does not.
#[tokio::test]
async fn a_model_with_no_files_does_not_load_a_drafter_as_the_model() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    let load = |budget| download_model(REPO_ID, &[], budget, HubParams::default(), "test");

    // a repository of drafters alone offers no model
    write_padded(&snapshot, "Model-DSpark.gguf", "dflash", 6144);
    let error = load(Budget::Unmeasured)
        .await
        .expect_err("a drafter is not a model")
        .to_string();
    assert!(
        error.contains("it offers no complete GGUF quantization"),
        "{error}"
    );

    write_padded(&snapshot, "Model-IQ1_S.gguf", "deepseek41", 4096);
    write_padded(&snapshot, "Model-IQ2_XS.gguf", "deepseek41", 8192);
    // a drafter that carries the default's tag
    write_padded(&snapshot, "Model-assistant-Q4_K_M.gguf", "dflash", 7168);
    for budget in [
        // the first by path that is the model's
        Budget::Unmeasured,
        Budget::Split,
        Budget::Free(memory_for(8192)),
        Budget::Free(memory_for(4096)),
    ] {
        let downloaded = load(budget)
            .await
            .unwrap_or_else(|e| panic!("{budget:?} must load the weights: {e}"));
        assert_eq!(downloaded.gguf, ["Model-IQ1_S.gguf"], "{budget:?}");
    }

    // The default does not fit: past both drafters, the largest of the model's that does.
    write_padded(&snapshot, "Model-Q4_K_M.gguf", "deepseek41", 16384);
    for (bytes, expected) in [
        (8192, "Model-IQ2_XS.gguf"),
        (7168, "Model-IQ1_S.gguf"),
        (4096, "Model-IQ1_S.gguf"),
    ] {
        let downloaded = load(Budget::Free(memory_for(bytes)))
            .await
            .unwrap_or_else(|e| panic!("weights of {bytes} bytes fit: {e}"));
        assert_eq!(downloaded.gguf, [expected], "{bytes}");
    }

    // Only a drafter fits, or not even that: the error names the smallest of the model's, and
    // offers no drafter to load instead.
    write_padded(&snapshot, "Model-DSpark.gguf", "dflash", 2048);
    for bytes in [4095, 2047] {
        let error = load(Budget::Free(memory_for(bytes)))
            .await
            .expect_err("no quantization of the model fits")
            .to_string();
        assert!(
            error.contains("none of its GGUF quantizations fits")
                && error.contains("the smallest, Model-IQ1_S.gguf, is 0.0 GB"),
            "{bytes}: {error}"
        );
        assert!(!error.contains("DSpark"), "{bytes}: {error}");
    }
}

/// A drafter that is too large to load is not the default either, though it carries the
/// default's tag: the model's own default loads where it fits, not the largest that does.
#[tokio::test]
async fn a_drafter_that_does_not_fit_is_not_the_default() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_padded(&snapshot, "Model-assistant-Q4_K_M.gguf", "dflash", 16384);
    write_padded(&snapshot, "Model-Q8_0.gguf", "qwen3", 4096);
    write_padded(&snapshot, "Model-BF16.gguf", "qwen3", 8192);

    let budget = Budget::Free(memory_for(8192));
    let (downloaded, log) = logged(download_model(
        REPO_ID,
        &[],
        budget,
        HubParams::default(),
        "test",
    ))
    .await;
    assert_eq!(
        downloaded.expect("the default loads").gguf,
        ["Model-Q8_0.gguf"]
    );
    assert!(log.contains("Model-BF16.gguf"), "{log}");
    assert!(!log.contains("assistant"), "{log}");
}

/// A model loads from the cache whatever becomes of the read of another file's header, be it a
/// larger quantization that fits too or a default that does not fit. Only the file that loads has
/// to be read: whether it is a drafter has to be known.
#[cfg(unix)]
#[tokio::test]
async fn a_model_loads_though_the_header_of_another_quantization_cannot_be_read() {
    use std::os::unix::fs::PermissionsExt as _;
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    let readable = |name: &str, mode| {
        let path = snapshot.join(name);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))
            .expect("sets who can read the quantization");
        assert_eq!(
            std::fs::read(&path).is_ok(),
            mode != 0,
            "this test needs a user that file permissions hold back, so not root"
        );
    };
    let load = |bytes| {
        let budget = Budget::Free(memory_for(bytes));
        download_model(REPO_ID, &[], budget, HubParams::default(), "test")
    };
    write_padded(&snapshot, "Model-IQ1_S.gguf", "qwen3", 2048);
    write_padded(&snapshot, "Model-Q4_K_M.gguf", "qwen3", 4096);
    write_padded(&snapshot, "Model-BF16.gguf", "qwen3", 8192);

    readable("Model-BF16.gguf", 0);
    let downloaded = load(8192).await.expect("the default loads");
    assert_eq!(downloaded.gguf, ["Model-Q4_K_M.gguf"]);

    readable("Model-Q4_K_M.gguf", 0);
    let downloaded = load(2048).await.expect("the one that fits loads");
    assert_eq!(downloaded.gguf, ["Model-IQ1_S.gguf"]);

    let error = load(8192)
        .await
        .expect_err("a default that cannot be read does not load")
        .to_string();
    assert!(error.contains("Model-Q4_K_M.gguf"), "{error}");
}

/// A `DFlash` drafter, which the engine tells by its header, can be named beside the model's
/// weights under a name that does not say it is one: its header is read before two sets of
/// weights are refused, and it goes after the weights, which a model opens from. Two sets of
/// weights the headers do not tell apart are refused.
#[tokio::test]
async fn a_drafter_told_by_its_header_can_be_named_beside_the_weights() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_gguf(&snapshot, "Model-Q4_K_M.gguf", "qwen3");
    write_gguf(&snapshot, "Model-Q8_0.gguf", "qwen3");
    write_gguf(&snapshot, "assistant.gguf", "dflash");

    for files in [
        &["Q4_K_M", "assistant.gguf"][..],
        &["assistant.gguf", "Q4_K_M"],
    ] {
        let downloaded = download_model(
            REPO_ID,
            files,
            Budget::Unmeasured,
            HubParams::default(),
            "test",
        )
        .await
        .unwrap_or_else(|e| panic!("{files:?} must load the weights and the drafter: {e}"));
        assert_eq!(
            downloaded.gguf,
            ["Model-Q4_K_M.gguf", "assistant.gguf"],
            "{files:?}"
        );
    }

    let error = download_model(
        REPO_ID,
        &["Q4_K_M", "Model-Q8_0.gguf"],
        Budget::Unmeasured,
        HubParams::default(),
        "test",
    )
    .await
    .expect_err("two sets of weights");
    assert_eq!(
        error.to_string(),
        format!(
            "Failed to download model 'test' from Hugging Face repo '{REPO_ID}' (revision 'main'): `HF_HUB_OFFLINE` is set, so Spice read only the Hugging Face cache at '{}', where `files` names 2 sets of model weights there, Model-Q4_K_M.gguf, Model-Q8_0.gguf, and a model loads one; name one of them. Run `hf download {REPO_ID} --revision main` while online, or unset `HF_HUB_OFFLINE`. See: https://spiceai.org/docs/components/models/huggingface",
            cache.path().display()
        )
    );
    assert!(!error.is_configuration_error());
}

/// A file named beside the weights whose name says it is no weights, as a `dspark-` drafter's, is
/// told by its header: a `dflash` one drafts, in place of the MTP head the quantization would
/// bring, and one whose header names a model's architecture leaves the head to draft.
#[tokio::test]
async fn a_drafter_named_beside_the_weights_is_told_by_its_header() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_gguf(&snapshot, "Model-Q4_K_M.gguf", "qwen3");
    write_gguf(&snapshot, "mtp-Model-Q8_0.gguf", "qwen3");
    write_gguf(&snapshot, "dspark-Model-Q8_0.gguf", "dflash");
    write_gguf(&snapshot, "dspark-Other-Q8_0.gguf", "qwen3");

    for (files, gguf) in [
        (
            &["Q4_K_M", "dspark-Model-Q8_0.gguf"][..],
            &["Model-Q4_K_M.gguf", "dspark-Model-Q8_0.gguf"][..],
        ),
        (
            &["Q4_K_M", "dspark-Other-Q8_0.gguf"],
            &[
                "Model-Q4_K_M.gguf",
                "dspark-Other-Q8_0.gguf",
                "mtp-Model-Q8_0.gguf",
            ],
        ),
    ] {
        let downloaded = download_model(
            REPO_ID,
            files,
            Budget::Unmeasured,
            HubParams::default(),
            "test",
        )
        .await
        .unwrap_or_else(|e| panic!("{files:?} must load: {e}"));
        assert_eq!(downloaded.gguf, gguf, "{files:?}");
    }
}

/// A name several quantizations in the cache answer to says so of the cache, and to name one of
/// them, and is retried: the Hub's listing, once read, can make the name answer to one
/// (`gguf_files::tests::a_name_can_be_ambiguous_in_the_cache_alone`).
#[tokio::test]
async fn a_name_several_quantizations_in_the_cache_answer_to_says_to_name_one() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "gguf/Model-Q8_0.gguf");
    write_file(&snapshot, "gguf/Model-Q4_K_M.gguf");

    let error = download_model(
        REPO_ID,
        &["gguf"],
        Budget::Unmeasured,
        HubParams::default(),
        "test",
    )
    .await
    .expect_err("two quantizations answer to the folder");
    assert_eq!(
        error.to_string(),
        format!(
            "Failed to download model 'test' from Hugging Face repo '{REPO_ID}' (revision 'main'): `HF_HUB_OFFLINE` is set, so Spice read only the Hugging Face cache at '{}', where 'gguf' matches 2 quantizations there, gguf/Model-Q4_K_M.gguf, gguf/Model-Q8_0.gguf; name one of them. Run `hf download {REPO_ID} --revision main` while online, or unset `HF_HUB_OFFLINE`. See: https://spiceai.org/docs/components/models/huggingface",
            cache.path().display()
        )
    );
    assert!(!error.is_configuration_error());
}

/// A split model with no `files` loads, with the Hub out of reach, the default of what the
/// cache holds, which need not be the repository's: here its `Q8_0`, the cache holding no
/// `Q4_K_M`.
#[tokio::test]
async fn a_model_with_no_files_loads_the_default_of_what_the_cache_holds() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "Model-Q8_0.gguf");
    write_file(&snapshot, "Model-Q2_K.gguf");

    let downloaded = download_model(REPO_ID, &[], Budget::Split, HubParams::default(), "test")
        .await
        .unwrap_or_else(|e| panic!("the cached Q8_0 loads: {e}"));
    assert_eq!(downloaded.gguf, ["Model-Q8_0.gguf"]);
}

/// A model split across nodes, with the Hub out of reach, resolves its files from each node's
/// own cache. The node that loads the weights logs what the model loads. A node that reads only
/// their architecture, as a rank other than 0 does, logs what it resolved at debug, never as
/// what the model loads: the head sends it its share of the head's weights, which here are
/// `Q4_K_M` while this node's cache holds only `Q8_0`.
#[tokio::test]
async fn only_the_node_that_loads_the_weights_says_what_the_model_loads() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "Model-Q8_0.gguf");
    let line = "llms::chat::hf_files: Model 'test' loads quantization Q8_0 (1 file, 0.0 GB) from Hugging Face repo 'spiceai-test/gguf-not-on-the-hub', the quantization a model with no `files` loads: its Q8_0, as llama.cpp loads it when a repository has no Q4_K_M. `HF_HUB_OFFLINE` is set, so Spice chose among what the Hugging Face cache holds, and a load that reads the Hub may choose another. The cache holds no other complete GGUF quantization of the repo.";

    let (downloaded, log) = logged(download_model(
        REPO_ID,
        &[],
        Budget::Split,
        HubParams::default(),
        "test",
    ))
    .await;
    assert_eq!(
        downloaded.expect("the cached Q8_0 loads").gguf,
        ["Model-Q8_0.gguf"]
    );
    assert_eq!(resolution_lines(&log), [format!(" INFO {line}")], "{log}");

    let (resolved, log) = logged(model_architecture(
        REPO_ID,
        &[],
        Budget::Split,
        HubParams::default(),
        "test",
    ))
    .await;
    let resolved = resolved.expect("the cached Q8_0 is read");
    assert_eq!(resolved.gguf, ["Model-Q8_0.gguf"]);
    assert_eq!(
        resolved.bytes, 4,
        "the size of the one file the model loads"
    );
    assert_eq!(resolution_lines(&log), [format!("DEBUG {line}")], "{log}");
}

/// What a cluster's scheduler places a model by: the files every rank loads and their size, the
/// KV cache each token of context takes by the first file's header, and the next smaller
/// quantization in the repository. A drafter tagged as a quantization is told by its header and
/// passed over.
#[tokio::test]
async fn a_footprint_sizes_the_kv_cache_and_names_the_next_smaller_quantization() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_sized(&snapshot, "Model-Q8_0.gguf", "qwen3", 8192);
    write_sized(&snapshot, "Model-Q4_K_M.gguf", "qwen3", 4096);
    write_sized(&snapshot, "Model-helper-Q3_K_M.gguf", "dflash", 2048);
    write_sized(&snapshot, "Model-Q2_K.gguf", "qwen3", 1024);

    let footprint = model_footprint(REPO_ID, &[], HubParams::default(), "test")
        .await
        .unwrap_or_else(|e| panic!("the cached model is read: {e}"));
    assert_eq!(footprint.gguf, ["Model-Q4_K_M.gguf"]);
    assert_eq!(footprint.bytes, 4096);
    assert_eq!(footprint.kv_bytes_per_token, Some(28 * 8 * (128 + 128) * 2));
    let smaller = footprint.smaller.expect("a smaller quantization");
    assert_eq!(
        (smaller.files.as_slice(), smaller.bytes),
        (["Model-Q2_K.gguf".to_string()].as_slice(), 1024)
    );

    let smallest = model_footprint(REPO_ID, &["Q2_K"], HubParams::default(), "test")
        .await
        .unwrap_or_else(|e| panic!("the cached Q2_K is read: {e}"));
    assert_eq!(smallest.gguf, ["Model-Q2_K.gguf"]);
    assert_eq!(smallest.smaller, None);
}

/// A model split across nodes that each load its weights, as mistral.rs splits one, does not
/// choose its quantization among what one node's cache holds: another node's cache need not
/// hold the same, and the nodes would then each load different weights. Named in `files`, the
/// quantization gets past the refusal, to the engine. No engine that splits a model by sending
/// each node its share is linked here, so the model goes to mistral.rs.
#[tokio::test]
async fn a_split_model_whose_nodes_each_load_the_weights_does_not_choose_from_a_cache() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "Model-Q8_0.gguf");

    let error = load_split(&[], HubParams::default())
        .await
        .err()
        .expect("a quantization chosen from the cache is refused");
    assert_eq!(
        error.to_string(),
        "Model 'test' is split across nodes by mistral.rs, which has each node load the weights itself, and `HF_HUB_OFFLINE` is set, so this node chose quantization Q8_0 among what its Hugging Face cache holds, and another node's cache need not hold the same. Name the quantization in the model's `files`, so that every node loads the same quantization: `files: [{path: Model-Q8_0.gguf}]`. See: https://spiceai.org/docs/components/models/huggingface"
    );
    assert!(
        error.is_configuration_error(),
        "with `HF_HUB_OFFLINE` set, no retry reads the Hub"
    );

    let named = load_split(&["Q8_0"], HubParams::default())
        .await
        .err()
        .expect("the placeholder file is not a model mistral.rs loads");
    assert!(
        !matches!(named, llms::chat::Error::SplitModelChoseFromCache { .. }),
        "a quantization named in `files` is loaded as named: {named}"
    );
}

#[tokio::test]
async fn a_split_model_does_not_choose_a_ggml_checkpoint_from_one_cache() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "tiny.ggml");
    let error = load_split(&[], HubParams::default())
        .await
        .err()
        .expect("cache-only selection");
    assert!(
        matches!(&error, llms::chat::Error::SplitModelChoseFromCache { configuration: true, pinned, .. } if pinned == "{path: tiny.ggml}"),
        "{error}"
    );
    let named = download_model(
        REPO_ID,
        &["tiny.ggml"],
        Budget::Split,
        HubParams::default(),
        "test",
    )
    .await
    .expect("explicit checkpoint");
    assert_eq!(named.chosen_from_cache, None);
    assert_eq!(
        named.ggml.expect("GGML files").weights,
        snapshot.join("tiny.ggml")
    );
}

/// With the Hub out of reach, the same refusal is retried: a later load can read the Hub's
/// listing, which every node reads alike.
#[tokio::test]
async fn a_split_model_that_chose_from_the_cache_in_an_outage_is_retried() {
    crate::require_process_per_test(WHY);
    let cache = tempfile::tempdir().expect("creates a cache directory");
    let snapshot = offline_snapshot(cache.path());
    write_file(&snapshot, "Model-Q8_0.gguf");
    // SAFETY: `require_process_per_test` established that no other thread reads or writes the
    // environment.
    unsafe { std::env::remove_var("HF_HUB_OFFLINE") };
    // Nothing listens on the discard port of the loopback address.
    let hub = HubParams {
        endpoint: Some("http://127.0.0.1:9"),
        ..HubParams::default()
    };

    let error = load_split(&[], hub)
        .await
        .err()
        .expect("a quantization chosen from the cache is refused");
    let message = error.to_string();
    assert!(
        message.starts_with("Model 'test' is split across nodes by mistral.rs, which has each node load the weights itself, and the Hugging Face Hub could not be reached ("),
        "{message}"
    );
    assert!(
        message.ends_with("), so this node chose quantization Q8_0 among what its Hugging Face cache holds, and another node's cache need not hold the same. Name the quantization in the model's `files`, so that every node loads the same quantization: `files: [{path: Model-Q8_0.gguf}]`. See: https://spiceai.org/docs/components/models/huggingface"),
        "{message}"
    );
    assert!(
        !error.is_configuration_error(),
        "a later load can reach the Hub"
    );
}

/// Loads [`REPO_ID`] with `files`, split across two nodes as the head, the model named `test`.
async fn load_split(
    files: &[&str],
    hub: HubParams<'_>,
) -> llms::chat::Result<Arc<dyn llms::chat::Chat>> {
    create_hf_model(
        REPO_ID,
        None,
        files,
        hub,
        None,
        Some(DistributedConfig {
            backend: DistributedBackend::Ring,
            node_rank: 0,
            nodes: vec!["127.0.0.1".to_string(), "127.0.0.2".to_string()],
            allow_insecure_connections: true,
            head_url: None,
            on_lost_rank: None,
        }),
        ReasoningDefault {
            model_name: "test",
            effort: None,
        },
    )
    .await
}

/// `future`'s output, and what it logged at debug and above, without times or colours.
async fn logged<T>(future: impl Future<Output = T>) -> (T, String) {
    let log = Arc::new(Mutex::new(Vec::<u8>::new()));
    let writer = Arc::clone(&log);
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || Capture(Arc::clone(&writer)))
        .with_ansi(false)
        .without_time()
        .finish();
    let output = {
        let _capture = tracing::subscriber::set_default(subscriber);
        future.await
    };
    let log = String::from_utf8_lossy(&log.lock().expect("the log")).into_owned();
    (output, log)
}

/// The lines of `log` the resolver wrote.
fn resolution_lines(log: &str) -> Vec<String> {
    log.lines()
        .filter(|line| line.contains("llms::chat::hf_files:"))
        .map(ToString::to_string)
        .collect()
}

/// A `tracing` writer into a shared buffer.
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("the log").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn listing(files: &[(&str, u64)]) -> Vec<ListedFile> {
    files
        .iter()
        .map(|&(path, size)| ListedFile {
            path: path.to_string(),
            size,
        })
        .collect()
}

/// Writes a placeholder for `path` in the snapshot: resolving reads only the listing.
fn write_file(snapshot: &Path, path: &str) {
    let file = snapshot.join(path);
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir).expect("creates the file's folder");
    }
    std::fs::write(&file, b"GGUF").expect("writes the cached file");
}

/// Writes a GGUF for `path` in the snapshot whose header names `architecture`, as a drafter's
/// (`dflash`) or a model's, and holds nothing else.
fn write_gguf(snapshot: &Path, path: &str, architecture: &str) {
    let string = |bytes: &mut Vec<u8>, text: &str| {
        bytes.extend_from_slice(&(text.len() as u64).to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
    };
    let mut bytes = b"GGUF".to_vec();
    bytes.extend_from_slice(&3u32.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&1u64.to_le_bytes());
    string(&mut bytes, "general.architecture");
    bytes.extend_from_slice(&8u32.to_le_bytes());
    string(&mut bytes, architecture);
    let file = snapshot.join(path);
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir).expect("creates the file's folder");
    }
    std::fs::write(&file, bytes).expect("writes the cached GGUF");
}

/// Lays out an empty snapshot of [`REPO_ID`] at `main` in the Hugging Face cache `cache`,
/// points `HF_HUB_CACHE` at it and sets `HF_HUB_OFFLINE`, and returns the snapshot directory.
///
/// Call it only after `require_process_per_test`, which establishes that no other thread
/// reads or writes the environment.
pub(super) fn offline_snapshot(cache: &Path) -> PathBuf {
    // `huggingface_hub`'s on-disk layout: `refs/<revision>` holds the commit hash, and the
    // files live under `snapshots/<commit hash>/`.
    let repo_dir = cache.join(format!("models--{}", REPO_ID.replace('/', "--")));
    let commit = "0000000000000000000000000000000000000000";
    let snapshot = repo_dir.join("snapshots").join(commit);
    std::fs::create_dir_all(&snapshot).expect("creates the snapshot directory");
    std::fs::create_dir_all(repo_dir.join("refs")).expect("creates the refs directory");
    std::fs::write(repo_dir.join("refs").join("main"), commit).expect("writes the ref");

    // SAFETY: the caller has established, through `require_process_per_test`, that this test
    // runs in a process of its own, so no other thread is reading or writing the environment
    // while this runs.
    unsafe {
        std::env::set_var("HF_HUB_CACHE", cache);
        std::env::set_var("HF_HUB_OFFLINE", "1");
    }
    snapshot
}

/// Writes a GGUF of `architecture` that is `size` bytes long, and returns that size.
fn write_padded(snapshot: &Path, name: &str, architecture: &str, size: u64) -> u64 {
    write_gguf(snapshot, name, architecture);
    std::fs::File::options()
        .write(true)
        .open(snapshot.join(name))
        .and_then(|file| file.set_len(size))
        .expect("pads the GGUF");
    size
}

/// Writes a GGUF of `architecture` that is `size` bytes long, whose header sizes its KV cache
/// as Qwen3-0.6B's does: 28 layers of 8 KV heads, each key and value 128 wide.
fn write_sized(snapshot: &Path, name: &str, architecture: &str, size: u64) {
    let string = |bytes: &mut Vec<u8>, text: &str| {
        bytes.extend_from_slice(&(text.len() as u64).to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
    };
    let counts = [
        ("block_count", 28u32),
        ("attention.head_count", 16),
        ("attention.head_count_kv", 8),
        ("attention.key_length", 128),
        ("attention.value_length", 128),
    ];
    let mut bytes = b"GGUF".to_vec();
    bytes.extend_from_slice(&3u32.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&(1 + counts.len() as u64).to_le_bytes());
    string(&mut bytes, "general.architecture");
    bytes.extend_from_slice(&8u32.to_le_bytes());
    string(&mut bytes, architecture);
    for (key, value) in counts {
        string(&mut bytes, &format!("{architecture}.{key}"));
        bytes.extend_from_slice(&4u32.to_le_bytes());
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    let file = snapshot.join(name);
    std::fs::write(&file, bytes).expect("writes the cached GGUF");
    std::fs::File::options()
        .write(true)
        .open(&file)
        .and_then(|file| file.set_len(size))
        .expect("pads the GGUF");
}

/// Memory whose weights budget is exactly `bytes`.
fn memory_for(bytes: u64) -> u64 {
    let memory = ((4 << 30) + bytes) * 10 / 9;
    assert_eq!(gguf_files::weights_budget(memory), bytes);
    memory
}
