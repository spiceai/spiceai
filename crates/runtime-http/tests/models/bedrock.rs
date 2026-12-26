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

/// The credential params of a Bedrock model or embedding under test: the access key pair in
/// `AWS_BEDROCK_KEY` and `AWS_BEDROCK_SECRET` (with `AWS_BEDROCK_SESSION_TOKEN` for temporary
/// credentials, such as those from an SSO login or an assumed role), or none when
/// `AWS_BEDROCK_KEY` is unset, so that `spiced` resolves credentials through the AWS credential
/// chain, as it does on EKS (IRSA, Pod Identity) or with `AWS_ROLE_ARN` and
/// `AWS_WEB_IDENTITY_TOKEN_FILE`.
#[cfg(feature = "bedrock")]
fn bedrock_credential_params() -> Vec<(&'static str, &'static str)> {
    if std::env::var_os("AWS_BEDROCK_KEY").is_none() {
        return Vec::new();
    }
    let mut params = vec![
        ("aws_access_key_id", "${env:AWS_BEDROCK_KEY}"),
        ("aws_secret_access_key", "${env:AWS_BEDROCK_SECRET}"),
    ];
    if std::env::var_os("AWS_BEDROCK_SESSION_TOKEN").is_some() {
        params.push(("aws_session_token", "${env:AWS_BEDROCK_SESSION_TOKEN}"));
    }
    params
}

#[cfg(feature = "bedrock")]
pub(crate) mod embeddings {
    use super::super::embedding::{
        EmbeddingTestCase, run_beta_functionality_criteria_test, run_embedding_tests,
    };
    use crate::utils::test_request_context;
    use async_openai::types::embeddings::EmbeddingInput;
    use serde_json::Value;
    use spicepod::component::embeddings::Embeddings;
    use std::collections::HashMap;
    use std::time::Duration;

    // Test data for Bedrock embeddings
    const TEST_TEXT: &str = "The food was delicious and the waiter...";
    const TEST_TEXTS: &[&str] = &[
        "The food was delicious and the waiter was very friendly.",
        "I had a great experience at this restaurant.",
        "The service was outstanding and the atmosphere was perfect.",
    ];

    #[must_use]
    pub fn create_titan_v1_embedding() -> Embeddings {
        let mut params = HashMap::new();
        params.insert(
            "aws_region".to_string(),
            Value::String("us-east-1".to_string()),
        );
        params.insert("normalize".to_string(), Value::String("true".to_string()));
        params.insert("dimensions".to_string(), Value::String("1024".to_string()));

        Embeddings {
            from: "bedrock:amazon.titan-embed-text-v1".to_string(),
            name: "titan-v1".to_string(),
            files: vec![],
            params: with_auth(params),
            datasets: vec![],
            depends_on: vec![],
            metrics: None,
            route: None,
        }
    }

    #[must_use]
    pub fn create_titan_v2_embedding() -> Embeddings {
        let mut params = HashMap::new();
        params.insert(
            "aws_region".to_string(),
            Value::String("us-east-1".to_string()),
        );
        params.insert("normalize".to_string(), Value::String("true".to_string()));
        params.insert("dimensions".to_string(), Value::String("512".to_string()));

        Embeddings {
            from: "bedrock:amazon.titan-embed-text-v2:0".to_string(),
            name: "titan-v2".to_string(),
            files: vec![],
            params: with_auth(params),
            datasets: vec![],
            depends_on: vec![],
            metrics: None,
            route: None,
        }
    }

    #[must_use]
    pub fn create_cohere_english_embedding() -> Embeddings {
        let mut params = HashMap::new();
        params.insert(
            "aws_region".to_string(),
            Value::String("us-east-1".to_string()),
        );
        params.insert(
            "input_type".to_string(),
            Value::String("search_document".to_string()),
        );
        params.insert("truncate".to_string(), Value::String("END".to_string()));

        Embeddings {
            from: "bedrock:cohere.embed-english-v3".to_string(),
            name: "cohere-english".to_string(),
            files: vec![],
            params: with_auth(params),
            datasets: vec![],
            depends_on: vec![],
            metrics: None,
            route: None,
        }
    }

    #[must_use]
    pub fn create_cohere_multilingual_embedding() -> Embeddings {
        let mut params = HashMap::new();
        params.insert(
            "aws_region".to_string(),
            Value::String("us-east-1".to_string()),
        );
        params.insert(
            "input_type".to_string(),
            Value::String("classification".to_string()),
        );
        params.insert("truncate".to_string(), Value::String("NONE".to_string()));

        Embeddings {
            from: "bedrock:cohere.embed-multilingual-v3".to_string(),
            name: "cohere-multilingual".to_string(),
            files: vec![],
            params: with_auth(params),
            datasets: vec![],
            depends_on: vec![],
            metrics: None,
            route: None,
        }
    }

    fn with_auth(mut params: HashMap<String, Value>) -> HashMap<String, Value> {
        for (key, value) in super::bedrock_credential_params() {
            params.insert(key.to_string(), Value::String(value.to_string()));
        }
        params
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_embeddings_beta_requirements() {
        let mut model = create_titan_v2_embedding();
        model.name = "bedrock-embeddings".to_string();
        test_request_context()
            .scope(run_beta_functionality_criteria_test(
                model,
                Duration::from_secs(30),
                None,
            ))
            .await
            .expect("Titan V2 should meet the Beta requirements");
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_titan_v1_embeddings() {
        let model = create_titan_v1_embedding();
        let tests = vec![
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-v1",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "single_text_float",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-v1",
                encoding_format: Some("base64"),
                user: None,
                dimensions: Some(1024),
                test_id: "single_text_base64",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::StringArray(
                    TEST_TEXTS.iter().map(|s| (*s).to_string()).collect(),
                ),
                model_name: "titan-v1",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "multiple_texts_float",
            },
        ];

        run_embedding_tests(vec![model], tests)
            .await
            .expect("Titan V1 embedding tests should pass");
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_titan_v2_embeddings() {
        let model = create_titan_v2_embedding();
        let tests = vec![
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-v2",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(512),
                test_id: "single_text_float_512",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::StringArray(
                    TEST_TEXTS.iter().map(|s| (*s).to_string()).collect(),
                ),
                model_name: "titan-v2",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(512),
                test_id: "multiple_texts_float_512",
            },
        ];

        run_embedding_tests(vec![model], tests)
            .await
            .expect("Titan V2 embedding tests should pass");
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_cohere_english_embeddings() {
        let model = create_cohere_english_embedding();
        let tests = vec![
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "cohere-english",
                encoding_format: Some("float"),
                user: None,
                dimensions: None, // Cohere models have fixed dimensions
                test_id: "single_text_float",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::StringArray(
                    TEST_TEXTS.iter().map(|s| (*s).to_string()).collect(),
                ),
                model_name: "cohere-english",
                encoding_format: Some("float"),
                user: None,
                dimensions: None,
                test_id: "multiple_texts_float",
            },
        ];

        run_embedding_tests(vec![model], tests)
            .await
            .expect("Cohere English embedding tests should pass");
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_cohere_multilingual_embeddings() {
        let model = create_cohere_multilingual_embedding();
        let tests = vec![
            EmbeddingTestCase {
                input: EmbeddingInput::String("Bonjour, comment ça va?".to_string()),
                model_name: "cohere-multilingual",
                encoding_format: Some("float"),
                user: None,
                dimensions: None,
                test_id: "french_text_float",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::StringArray(vec![
                    "Hello, how are you?".to_string(),
                    "Hola, ¿cómo estás?".to_string(),
                    "Bonjour, comment ça va?".to_string(),
                ]),
                model_name: "cohere-multilingual",
                encoding_format: Some("float"),
                user: None,
                dimensions: None,
                test_id: "multilingual_texts_float",
            },
        ];

        run_embedding_tests(vec![model], tests)
            .await
            .expect("Cohere Multilingual embedding tests should pass");
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_all_bedrock_models() {
        let models = vec![
            create_titan_v1_embedding(),
            create_titan_v2_embedding(),
            create_cohere_english_embedding(),
            create_cohere_multilingual_embedding(),
        ];

        let tests = vec![
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-v1",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "comparison_test",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-v2",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(512),
                test_id: "comparison_test",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "cohere-english",
                encoding_format: Some("float"),
                user: None,
                dimensions: None,
                test_id: "comparison_test",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "cohere-multilingual",
                encoding_format: Some("float"),
                user: None,
                dimensions: None,
                test_id: "comparison_test",
            },
        ];

        run_embedding_tests(models, tests)
            .await
            .expect("All Bedrock embedding models should work");
    }

    /// Test for handling various input types and edge cases
    #[tokio::test]
    // thread 'models::bedrock::embeddings::test_bedrock_edge_cases' panicked at crates/runtime-http/tests/models/bedrock.rs:362:14:
    // Bedrock edge case tests should pass: HTTP status server error (500 Internal Server Error) for url (http://127.0.0.1:50488/v1/embeddings)
    // note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
    // https://github.com/spiceai/spiceai/issues/6479
    #[ignore = "bug issue"]
    async fn bedrock_test_bedrock_edge_cases() {
        let model: Embeddings = create_titan_v1_embedding();
        let tests = vec![
            // Empty string test
            EmbeddingTestCase {
                input: EmbeddingInput::String(String::new()),
                model_name: "titan-v1",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "empty_string",
            },
            // Very long string test (should be truncated)
            EmbeddingTestCase {
                input: EmbeddingInput::String("a".repeat(10000)),
                model_name: "titan-v1",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "long_string",
            },
            // Special characters test
            EmbeddingTestCase {
                input: EmbeddingInput::String(
                    "Special chars: !@#$%^&*()_+-=[]{}|;':,.<>?".to_string(),
                ),
                model_name: "titan-v1",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "special_chars",
            },
            // Unicode test
            EmbeddingTestCase {
                input: EmbeddingInput::String("Unicode: 你好世界 🌍 αβγδε".to_string()),
                model_name: "titan-v1",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "unicode",
            },
        ];

        run_embedding_tests(vec![model], tests)
            .await
            .expect("Bedrock edge case tests should pass");
    }

    /// Test different dimension configurations for Titan models
    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_titan_dimensions() {
        let mut titan_256 = create_titan_v1_embedding();
        titan_256.name = "titan-256".to_string();
        titan_256
            .params
            .insert("dimensions".to_string(), Value::String("256".to_string()));

        let mut titan_512 = create_titan_v1_embedding();
        titan_512.name = "titan-512".to_string();
        titan_512
            .params
            .insert("dimensions".to_string(), Value::String("512".to_string()));

        let mut titan_1024 = create_titan_v1_embedding();
        titan_1024.name = "titan-1024".to_string();
        titan_1024
            .params
            .insert("dimensions".to_string(), Value::String("1024".to_string()));

        let models = vec![titan_256, titan_512, titan_1024];
        let tests = vec![
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-256",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(256),
                test_id: "dim_256",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-512",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(512),
                test_id: "dim_512",
            },
            EmbeddingTestCase {
                input: EmbeddingInput::String(TEST_TEXT.to_string()),
                model_name: "titan-1024",
                encoding_format: Some("float"),
                user: None,
                dimensions: Some(1024),
                test_id: "dim_1024",
            },
        ];

        run_embedding_tests(models, tests)
            .await
            .expect("Titan dimension tests should pass");
    }
}

#[cfg(feature = "bedrock")]
pub(crate) mod chat {
    use crate::{
        init_tracing,
        utils::{runtime_ready_check, test_request_context, verify_env_secret_exists},
    };
    use app::AppBuilder;
    use arrow::util::display::array_value_to_string;
    use futures::TryStreamExt;
    use runtime::Runtime;
    use spicepod::component::model::Model;
    use std::{sync::Arc, time::Duration};

    const MODEL_NAME: &str = "nova-lite";

    pub(crate) fn create_nova_lite_model(name: &str) -> Model {
        let mut model = Model::new("bedrock:us.amazon.nova-lite-v1:0", name);
        model
            .params
            .insert("aws_region".to_string(), "us-east-1".into());
        for (key, value) in super::bedrock_credential_params() {
            model.params.insert(key.to_string(), value.into());
        }
        model
    }

    async fn query_value(rt: &Runtime, sql: &str) -> String {
        let batches: Vec<_> = tokio::time::timeout(Duration::from_mins(1), async {
            rt.datafusion()
                .query_builder(sql)
                .build()
                .run()
                .await
                .unwrap_or_else(|e| panic!("{sql} failed to run: {e}"))
                .data
                .try_collect()
                .await
                .unwrap_or_else(|e| panic!("{sql} failed: {e}"))
        })
        .await
        .unwrap_or_else(|_| panic!("{sql} did not finish within a minute"));
        let batch = batches
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .unwrap_or_else(|| panic!("{sql} returned no rows"));
        array_value_to_string(batch.column(0).as_ref(), 0).expect("the value renders as text")
    }

    /// The `ai_*` decision functions read a Bedrock reply that answers as an answer.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "extended_tests"),
        ignore = "Extended test - run with --features extended_tests"
    )]
    async fn bedrock_test_ai_if_answers() {
        let _tracing = init_tracing(None);
        test_request_context()
            .scope(async {
                if std::env::var_os("AWS_BEDROCK_KEY").is_some() {
                    for secret in ["AWS_BEDROCK_KEY", "AWS_BEDROCK_SECRET"] {
                        verify_env_secret_exists(secret)
                            .await
                            .unwrap_or_else(|e| panic!("{e}"));
                    }
                }

                let app = AppBuilder::new("bedrock_ai_if")
                    .with_model(create_nova_lite_model(MODEL_NAME))
                    .build();
                let rt = Arc::new(Runtime::builder().with_app(app).build().await);
                tokio::time::timeout(Duration::from_mins(1), Arc::clone(&rt).load_components())
                    .await
                    .expect("components load within a minute");
                runtime_ready_check(&rt).await;

                assert_eq!(
                    query_value(
                        &rt,
                        &format!("SELECT ai_if('ping', 'contains ping', '{MODEL_NAME}')")
                    )
                    .await,
                    "true"
                );
                assert_eq!(
                    query_value(
                        &rt,
                        &format!("SELECT ai_if('pong', 'contains ping', '{MODEL_NAME}')")
                    )
                    .await,
                    "false"
                );
            })
            .await;
    }
}
