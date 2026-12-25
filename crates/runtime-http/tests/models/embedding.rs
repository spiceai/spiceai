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

#![allow(clippy::expect_used)]
use super::send_embeddings_request;
use crate::{
    models::{create_api_bindings_config, normalize_embeddings_response},
    utils::{runtime_ready_check, runtime_ready_check_with_timeout},
};
use app::AppBuilder;
use async_openai::types::embeddings::{CreateEmbeddingResponse, EmbeddingInput, EmbeddingVector};
use core::time;
use runtime::{Runtime, auth::EndpointAuth};
use spicepod::component::embeddings::Embeddings;
use std::sync::Arc;

pub(crate) struct EmbeddingTestCase<'a> {
    pub input: EmbeddingInput,
    pub encoding_format: Option<&'static str>,
    pub user: Option<&'static str>,
    pub model_name: &'a str,
    pub dimensions: Option<u32>,
    pub test_id: &'static str,
}

/// Handle running a set of test cases against an Embeddings model.
/// This function sets up and runs the server.
pub(crate) async fn run_embedding_tests(
    models: Vec<Embeddings>,
    tests: Vec<EmbeddingTestCase<'_>>,
) -> Result<(), anyhow::Error> {
    let (_, http_base) = start_runtime_with_embedding(models, None).await?;

    for EmbeddingTestCase {
        input,
        encoding_format,
        user,
        model_name,
        dimensions,
        test_id,
    } in tests
    {
        let response = send_embeddings_request(
            http_base.as_str(),
            model_name,
            input,
            encoding_format,
            user,
            dimensions,
        )
        .await?;

        insta::assert_snapshot!(
            format!("{model_name}_{test_id}"),
            normalize_embeddings_response(response)
        );
    }
    Ok(())
}

/// The token IDs of the texts `alpha_string_array` sends, `[CLS]` and `[SEP]` included, for a model
/// with the `bert-base-uncased` vocabulary. An ID is its token's line in that `vocab.txt`, from 0.
pub(crate) fn bert_uncased_token_ids() -> [Vec<u32>; 2] {
    [
        vec![101, 1996, 2833, 2001, 12090, 102],
        vec![101, 1998, 1996, 15610, 1012, 1012, 1012, 102],
    ]
}

/// Handle tests for beta embedding criteria. Does not run performance tests needed to satisfy beta criteria.
///
/// `text_token_ids` are the token IDs of the texts `alpha_string_array` sends, which must embed as
/// those texts do. Without them, the test sends other IDs and does not compare the vectors.
pub(crate) async fn run_beta_functionality_criteria_test(
    model: Embeddings,
    ready_timeout: time::Duration,
    text_token_ids: Option<[Vec<u32>; 2]>,
) -> Result<(), anyhow::Error> {
    let compare_to_text = text_token_ids.is_some();
    let [first_ids, second_ids] = text_token_ids.unwrap_or_else(|| {
        [
            vec![83, 8251, 2488, 382, 2212, 0],
            vec![17, 1343, 362, 796, 604],
        ]
    });
    let mut text_vectors: Vec<Vec<f32>> = vec![];
    let model_name = model.name.clone();
    let (_rt, http_base) = start_runtime_with_embedding(vec![model], Some(ready_timeout)).await?;

    let tests = vec![
        EmbeddingTestCase {
            input: EmbeddingInput::String("The food was delicious and the waiter...".to_string()),
            model_name: model_name.as_str(),
            encoding_format: Some("float"),
            user: None,
            dimensions: None,
            test_id: "alpha_float",
        },
        EmbeddingTestCase {
            input: EmbeddingInput::String("The food was delicious and the waiter...".to_string()),
            model_name: model_name.as_str(),
            encoding_format: Some("base64"),
            user: None,
            dimensions: None,
            test_id: "alpha_base64",
        },
        EmbeddingTestCase {
            input: EmbeddingInput::StringArray(vec![
                "The food was delicious".to_string(),
                "and the waiter...".to_string(),
            ]),
            encoding_format: None,
            model_name: model_name.as_str(),
            user: None,
            dimensions: Some(256),
            test_id: "alpha_string_array",
        },
        EmbeddingTestCase {
            input: EmbeddingInput::IntegerArray(first_ids.clone()),
            encoding_format: None,
            model_name: model_name.as_str(),
            user: None,
            dimensions: Some(256),
            test_id: "alpha_integer_array",
        },
        EmbeddingTestCase {
            input: EmbeddingInput::ArrayOfIntegerArray(vec![second_ids, first_ids]),
            encoding_format: None,
            model_name: model_name.as_str(),
            user: None,
            dimensions: Some(256),
            test_id: "alpha_array_integer_array",
        },
    ];

    for EmbeddingTestCase {
        input,
        encoding_format,
        user: _,
        model_name,
        dimensions,
        test_id,
    } in tests
    {
        let response_raw = send_embeddings_request(
            http_base.as_str(),
            model_name,
            input,
            encoding_format,
            Some(test_id),
            dimensions,
        )
        .await?;

        let response: CreateEmbeddingResponse = serde_json::from_value(response_raw.clone())
            .unwrap_or_else(|_| {
                panic!("Failed to parse response for test {test_id} for model {model_name}.")
            });

        // Beta: Check for usage
        assert!(
            response.usage.prompt_tokens > 0,
            "Prompt tokens in usage should not be empty in response for test {test_id} and model {model_name}."
        );
        assert!(
            response.usage.total_tokens > 0,
            "Total tokens in usage should not be empty in response for test {test_id} and model {model_name}."
        );

        let mut vectors: Vec<Vec<f32>> = response
            .data
            .into_iter()
            .map(|d| match d.embedding {
                EmbeddingVector::Float(vector) => vector,
                // Only `alpha_base64` asks for it, and it is not compared.
                EmbeddingVector::Base64(_) => vec![],
            })
            .collect();
        match test_id {
            "alpha_string_array" => text_vectors = vectors,
            "alpha_integer_array" | "alpha_array_integer_array" if compare_to_text => {
                if test_id == "alpha_array_integer_array" {
                    // It sends the second text's IDs first.
                    vectors.reverse();
                    assert_eq!(vectors.len(), text_vectors.len());
                }
                for (ids, text) in vectors.iter().zip(&text_vectors) {
                    assert_eq!(ids.len(), text.len());
                    // Batching changes the last digits.
                    let furthest = ids
                        .iter()
                        .zip(text)
                        .map(|(a, b)| (a - b).abs())
                        .fold(0.0, f32::max);
                    assert!(
                        furthest < 1e-4,
                        "In {test_id}, {model_name} embeds a text's token IDs {furthest} away from the text."
                    );
                }
            }
            _ => {}
        }

        // Beta (TODO): Check for tracing
        // Beta (TODO): Check for metrics

        // Check consistenct of response.
        insta::assert_snapshot!(
            format!("{model_name}_{test_id}"),
            normalize_embeddings_response(response_raw)
        );
    }
    Ok(())
}

async fn start_runtime_with_embedding(
    models: Vec<Embeddings>,
    ready_timeout: Option<std::time::Duration>,
) -> Result<(Arc<Runtime>, String), anyhow::Error> {
    let mut app_builder = AppBuilder::new("embedding_app");

    for m in models {
        app_builder = app_builder.with_embedding(m);
    }
    let app = app_builder.build();

    let api_config = create_api_bindings_config();
    let http_base = format!("http://{}", api_config.http_bind_address);

    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );

    let rt_ref_copy = Arc::clone(&rt);
    tokio::spawn(async move {
        Box::pin(rt_ref_copy.start_servers(api_config, None, EndpointAuth::no_auth())).await
    });

    tokio::select! {
        () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
            return Err(anyhow::anyhow!("Timed out waiting for components to load"));
        }
        () = Arc::clone(&rt).load_components() => {}
    }

    match ready_timeout {
        Some(timeout) => runtime_ready_check_with_timeout(&rt, timeout).await,
        None => runtime_ready_check(&rt).await,
    }

    Ok((rt, http_base))
}
