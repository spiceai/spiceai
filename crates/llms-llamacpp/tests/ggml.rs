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

//! The embedded vocabulary uses llama.cpp's positional tie break for Llama.

use crate::ggml_fixture::{TEMPLATE, part, replies};
use crate::request;
use async_openai::error::OpenAIError;
use futures::StreamExt;
use llms::chat::{ApiErrorKind, LocalModelOptions, create_local_model};
use serde_json::json;

#[tokio::test]
async fn equal_score_merges_choose_the_leftmost_pair() {
    let dir = tempfile::tempdir().expect("model directory");
    let path = dir.path().join("ties.ggml");
    std::fs::write(&path, part(*b"tjgg", 3, None, b"AA")).expect("checkpoint");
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
    .expect("load the GGML checkpoint with llama.cpp");
    // AA and AB have the same score. For AAB the leftmost AA wins, leaving
    // B as the final prompt token. A fixed vocabulary rank would prefer AB.
    replies(&model, "AAB", "C").await;
    replies(&model, "AB", "BC").await;
}

/// A client retries a server error, and a prompt over the context fails the same way again.
#[tokio::test]
async fn a_prompt_longer_than_the_context_is_an_invalid_request() {
    let dir = tempfile::tempdir().expect("model directory");
    let path = dir.path().join("tiny.ggml");
    std::fs::write(&path, part(*b"tjgg", 3, None, b"AA")).expect("checkpoint");
    let model = create_local_model(
        &[path.display().to_string()],
        None,
        None,
        None,
        None,
        None,
        LocalModelOptions {
            chat_template_literal: Some(TEMPLATE),
            context_length: Some(256),
            ..Default::default()
        },
    )
    .await
    .expect("load the GGML checkpoint with llama.cpp");
    let context = model
        .token_limits()
        .await
        .context_window
        .expect("the context llama.cpp runs with");
    let long = "B".repeat(usize::try_from(context).expect("a small context") + 1);
    let body = |stream: bool| {
        request(json!({
            "model": "tiny",
            "messages": [{ "role": "user", "content": long }],
            "max_tokens": 1,
            "stream": stream,
        }))
    };

    let whole = model.chat_request(body(false)).await;
    let mut stream = model.chat_stream(body(true)).await.expect("a stream");
    let first = stream.next().await.expect("an item");

    for error in [whole.err(), first.err()] {
        let Some(OpenAIError::ApiError(error)) = error else {
            panic!("expected a refusal, got {error:?}");
        };
        assert!(
            error.message.ends_with(&format!(
                "tokens, and the model's context holds {context}. Shorten the conversation, or raise `context_length`."
            )),
            "{}",
            error.message
        );
        assert_eq!(ApiErrorKind::of(&error), Some(ApiErrorKind::InvalidRequest));
    }
    replies(&model, "AB", "BC").await;
}

#[tokio::test]
async fn a_template_only_config_preserves_positional_merges() {
    let dir = tempfile::tempdir().expect("model directory");
    let weight = dir.path().join("ties.ggml");
    let template = dir.path().join("tokenizer_config.json");
    std::fs::write(&weight, part(*b"tjgg", 3, None, b"AA")).expect("checkpoint");
    std::fs::write(
        &template,
        serde_json::json!({"chat_template": TEMPLATE}).to_string(),
    )
    .expect("template");
    let model = create_local_model(
        &[weight.display().to_string()],
        None,
        None,
        template.to_str(),
        None,
        None,
        LocalModelOptions::default(),
    )
    .await
    .expect("the template should not select a different tokenizer");
    replies(&model, "AAB", "C").await;
    replies(&model, "AB", "BC").await;
}

#[tokio::test]
async fn missing_template_is_permanent_before_reading_weights() {
    let dir = tempfile::tempdir().expect("model directory");
    let path = dir.path().join("tiny.ggml");
    std::fs::write(&path, b"unreadable model").expect("placeholder");
    let error = create_local_model(
        &[path.display().to_string()],
        None,
        None,
        None,
        None,
        None,
        LocalModelOptions::default(),
    )
    .await
    .err()
    .expect("missing template");
    assert!(error.is_configuration_error(), "{error}");
    assert!(
        matches!(error, llms::chat::Error::InvalidParamValueError { param, .. } if param == "chat_template")
    );
}

#[tokio::test]
async fn unsupported_rotary_scaling_does_not_silently_change_positions() {
    let dir = tempfile::tempdir().expect("model directory");
    let path = dir.path().join("tiny.ggml");
    let config = dir.path().join("config.json");
    std::fs::write(&path, part(*b"tjgg", 3, None, b"D")).expect("checkpoint");
    std::fs::write(
        &config,
        r#"{"rope_scaling":{"type":"linear","factor":2.0}}"#,
    )
    .expect("config");
    let error = create_local_model(
        &[path.display().to_string()],
        config.to_str(),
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
    .err()
    .expect("linear scaling cannot be discarded");
    assert!(error.is_configuration_error(), "{error}");
    assert!(
        matches!(error, llms::chat::Error::InvalidParamValueError { param, .. } if param == "rope_scaling")
    );
}
