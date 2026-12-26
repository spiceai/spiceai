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
use crate::DEFAULT_TRACING_MODELS;
use crate::models::{sort_json_keys, sql_to_display, sql_to_single_json_value};
use crate::{
    init_tracing,
    models::{
        create_api_bindings_config, get_params_with_secrets_value, get_taxi_trips_dataset,
        get_tpcds_dataset, normalize_chat_completion_response, send_chat_completions_request,
    },
    utils::{
        init_tracing_with_task_history, init_tracing_with_task_history_captured_context,
        runtime_ready_check, test_request_context, verify_env_secret_exists,
    },
};
use app::AppBuilder;
use arrow::array::StringArray;
use async_openai::Client as OpenAIClient;
use async_openai::config::OpenAIConfig;
use async_openai::types::chat::{
    ChatCompletionRequestSystemMessageArgs, ChatCompletionRequestUserMessageArgs,
    CreateChatCompletionRequestArgs,
};
use async_openai::types::embeddings::EmbeddingInput;
use async_openai::types::responses::{
    CreateResponse, CreateResponseArgs, FunctionTool, OutputItem, OutputMessage,
    OutputMessageContent, ResponseStreamEvent, Status, Tool as ToolDefinition, ToolChoiceFunction,
    ToolChoiceParam,
};
use async_openai::types::responses::{OutputTextContent, Response as OpenAIResponse};
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt};
use jsonpath_rust::JsonPath;
use llms::chat::Chat;
use opentelemetry_sdk::trace::SdkTracerProvider;
use runtime::tools::utils::get_tools;
use runtime::{Runtime, auth::EndpointAuth, model::try_to_chat_model};
use serde_json::Value;
use serde_json::json;
use spicepod::component::runtime::TaskHistoryCapturedContext;
use spicepod::component::{dataset::Dataset, embeddings::Embeddings, model::Model};
use spicepod::param::Params;
use spicepod::semantic::{Column, ColumnLevelEmbeddingConfig};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;

mod nsql {
    use super::*;
    use crate::models::nsql::{TestCase, run_nsql_test};

    #[tokio::test]
    async fn openai_test_nsql() -> Result<(), anyhow::Error> {
        let _tracing = init_tracing(None);

        test_request_context().scope_retry(3, || async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let mut taxi_trips_with_embeddings = get_taxi_trips_dataset();
            taxi_trips_with_embeddings.columns = vec![Column {
                    name: "store_and_fwd_flag".to_string(),
                    embeddings: vec![ColumnLevelEmbeddingConfig {
                        model: "openai_embeddings".to_string(),
                        row_ids: None,
                        chunking: None,
                        vector_size: None,
                        engine: None,
                        params: None,
                        aggregation: None,
                        max_elements_per_row: None,
                    }],
                    description: None,
                    full_text_search: None,
                    r#type: None,
                    nullable: None,
                    metadata: HashMap::new(),
            }];

            let app = AppBuilder::new("text-to-sql")
                .with_dataset(taxi_trips_with_embeddings)
                .with_model(get_openai_model("gpt-4o-mini", "nql"))
                .with_model(get_openai_model("gpt-4o-mini", "nql-2"))
                .with_embedding(get_openai_embeddings(
                    Some("text-embedding-3-small"),
                    "openai_embeddings",
                ))
                .build();

            let api_config = create_api_bindings_config();
            let http_base_url = format!("http://{}", api_config.http_bind_address);

            let rt = Arc::new(Runtime::builder().with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi)).with_app(app).build().await);

            let (_tracing, trace_provider) = init_tracing_with_task_history(DEFAULT_TRACING_MODELS, &rt);

            let rt_ref_copy = Arc::clone(&rt);
            tokio::spawn(async move {
                Box::pin(rt_ref_copy.start_servers(api_config, None, EndpointAuth::no_auth())).await
            });

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(2)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for components to load"));
                }
                () = Arc::clone(&rt).load_components() => {}
            }

            runtime_ready_check(&rt).await;

            let test_cases = [
                TestCase {
                    name: "openai_basic",
                    body: json!({
                        "query": "how many records (as 'total_records') are in taxi_trips dataset?",
                        "model": "nql",
                        "sample_data_enabled": false,
                    }),
                    // The dataset is refreshed with `LIMIT 10`.
                    expected_response: Some(r#"[{"total_records":10}]"#),
                },
                TestCase {
                    name: "openai_with_model",
                    body: json!({
                        "query": "how many records (as 'total_records') are in taxi_trips dataset?",
                        "model": "nql-2",
                        "sample_data_enabled": false,
                    }),
                    // The dataset is refreshed with `LIMIT 10`.
                    expected_response: Some(r#"[{"total_records":10}]"#),
                },
                TestCase {
                    name: "openai_with_sample_data_enabled",
                    body: json!({
                        "query": "how many records (as 'total_records') are in taxi_trips dataset?",
                        "model": "nql",
                        "sample_data_enabled": true,
                    }),
                    // The dataset is refreshed with `LIMIT 10`.
                    expected_response: Some(r#"[{"total_records":10}]"#),
                },
            ];

            for ts in test_cases {
                run_nsql_test(http_base_url.as_str(), &ts, &trace_provider).await?;
            }

            Ok(())
        }).await?;
        Ok(())
    }
}

mod search {
    use spicepod::component::embeddings::EmbeddingChunkConfig;

    use crate::models::{
        get_mega_science_dataset, get_small_clickbench_dataset,
        search::{SearchTestCase, SearchTestType, run_search_w_explain},
    };

    use super::*;

    #[tokio::test]
    async fn openai_test_search() -> Result<(), anyhow::Error> {
        verify_env_secret_exists(crate::utils::openai_credential_secret())
            .await
            .map_err(anyhow::Error::msg)?;
        run_search_w_explain(
            AppBuilder::new("search_app")
                .with_embedding(get_openai_embeddings(
                    Some("text-embedding-3-small"),
                    "openai_embeddings",
                ))
                .with_dataset(get_mega_science_dataset(
                    Some("qs"),
                    None,
                    Some(Column {
                        name: "answer".to_string(),
                        embeddings: vec![ColumnLevelEmbeddingConfig {
                            model: "openai_embeddings".into(),
                            chunking: None,
                            row_ids: Some(vec!["id".to_string()]),
                            vector_size: None,
                            engine: None,
                            params: None,
                            aggregation: None,
                            max_elements_per_row: None,
                        }],
                        description: None,
                        full_text_search: None,
                        r#type: None,
                        nullable: None,
                        metadata: HashMap::new(),
                    }),
                ))
                .build(),
            vec![
                SearchTestCase::new(
                    "openai_basic",
                    SearchTestType::Http(json!({
                        "text": "second",
                        "limit": 4,
                        "datasets": ["qs"],
                    })),
                ),
                SearchTestCase::new(
                    "openai_additional_columns",
                    SearchTestType::Http(json!({
                        "text": "second",
                        "limit": 4,
                        "datasets": ["qs"],
                        "additional_columns": ["question"],
                    })),
                ),
                SearchTestCase::new(
                    "openai_with_where",
                    SearchTestType::Http(json!({
                        "text": "secondary",
                        "datasets": ["qs"],
                        "where": "subject!='math'",
                        "limit": 4,
                    })),
                ),
            ],
            false,
            false,
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_search_column_casing() -> Result<(), anyhow::Error> {
        verify_env_secret_exists(crate::utils::openai_credential_secret())
            .await
            .map_err(anyhow::Error::msg)?;

        let mut clickbench_dataset_no_chunking =
            get_small_clickbench_dataset("clickbench_no_chunking");
        let mut clickbench_dataset_chunking = get_small_clickbench_dataset("clickbench_chunking");
        clickbench_dataset_no_chunking.columns = vec![Column {
            name: "Referer".to_string(),
            embeddings: vec![ColumnLevelEmbeddingConfig {
                model: "openai_embeddings".to_string(),
                row_ids: None,
                chunking: None,
                vector_size: None,
                engine: None,
                params: None,
                aggregation: None,
                max_elements_per_row: None,
            }],
            description: None,
            full_text_search: None,
            r#type: None,
            nullable: None,
            metadata: HashMap::new(),
        }];

        clickbench_dataset_chunking.columns = vec![Column {
            name: "Referer".to_string(),
            embeddings: vec![ColumnLevelEmbeddingConfig {
                model: "openai_embeddings".to_string(),
                row_ids: None,
                chunking: Some(EmbeddingChunkConfig {
                    enabled: true,
                    target_chunk_size: 512,
                    overlap_size: 128,
                    trim_whitespace: false,
                }),
                vector_size: None,
                engine: None,
                params: None,
                aggregation: None,
                max_elements_per_row: None,
            }],
            description: None,
            full_text_search: None,
            r#type: None,
            nullable: None,
            metadata: HashMap::new(),
        }];

        let app = AppBuilder::new("search_app")
            .with_dataset(clickbench_dataset_no_chunking)
            .with_dataset(clickbench_dataset_chunking)
            .with_embedding(get_openai_embeddings(
                Some("text-embedding-3-small"),
                "openai_embeddings",
            ))
            .build();
        run_search_w_explain(
            app,
            vec![
                SearchTestCase::new(
                    "openai_casing_no_chunking",
                    SearchTestType::Http(json!({
                        "text": "go.mail",
                        "limit": 2,
                        "datasets": ["clickbench_no_chunking"],
                    })),
                ),
                SearchTestCase::new(
                    "openai_casing_chunking",
                    SearchTestType::Http(json!({
                        "text": "go.mail",
                        "limit": 2,
                        "datasets": ["clickbench_chunking"],
                    })),
                ),
            ],
            false,
            false,
        )
        .await
    }
}

mod embeddings {
    use spicepod::component::caching::CacheConfig;
    use std::time::{Duration, Instant};

    use crate::models::embedding::{
        EmbeddingTestCase, run_beta_functionality_criteria_test, run_embedding_tests,
    };

    use crate::models::search::start_app;
    use crate::models::send_embeddings_request;

    use super::*;

    #[tokio::test]
    async fn openai_embeddings_beta_requirements() -> Result<(), anyhow::Error> {
        let _tracing = init_tracing(None);
        verify_env_secret_exists(crate::utils::openai_credential_secret())
            .await
            .map_err(anyhow::Error::msg)?;

        test_request_context()
            .scope(async {
                run_beta_functionality_criteria_test(
                    get_openai_embeddings(Some("text-embedding-3-small"), "openai_embeddings"),
                    Duration::from_secs(30),
                    None,
                )
                .await
            })
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn openai_test_embeddings() -> Result<(), anyhow::Error> {
        let _tracing = init_tracing(None);
        verify_env_secret_exists(crate::utils::openai_credential_secret())
            .await
            .map_err(anyhow::Error::msg)?;

        test_request_context()
            .scope(async {
                run_embedding_tests(
                    vec![get_openai_embeddings(
                        Some("text-embedding-3-small"),
                        "openai_embeddings",
                    )],
                    vec![
                        EmbeddingTestCase {
                            input: EmbeddingInput::String(
                                "The food was delicious and the waiter...".to_string(),
                            ),
                            model_name: "openai_embeddings",
                            encoding_format: Some("float"),
                            user: None,
                            dimensions: None,
                            test_id: "basic",
                        },
                        EmbeddingTestCase {
                            input: EmbeddingInput::StringArray(vec![
                                "The food was delicious".to_string(),
                                "and the waiter...".to_string(),
                            ]),
                            model_name: "openai_embeddings",
                            encoding_format: None,
                            user: Some("test_user_id"),
                            dimensions: Some(256),
                            test_id: "multiple_inputs",
                        },
                        EmbeddingTestCase {
                            input: EmbeddingInput::StringArray(vec![
                                "The food was delicious".to_string(),
                                "and the waiter...".to_string(),
                            ]),
                            model_name: "openai_embeddings",
                            encoding_format: Some("base64"),
                            user: Some("test_user_id"),
                            dimensions: Some(128),
                            test_id: "base64_format",
                        },
                    ],
                )
                .await?;
                Ok(())
            })
            .await
    }

    #[tokio::test]
    async fn openai_test_embeddings_cache() -> Result<(), anyhow::Error> {
        let app = AppBuilder::new("embeddings_cache")
            .with_embedding(get_openai_embeddings(
                Some("text-embedding-3-small"),
                "openai_embeddings",
            ))
            .with_embeddings_cache(CacheConfig {
                enabled: true,
                max_size: Some("512mb".to_string()),
                item_ttl: Some("30s".to_string()),
                ..Default::default()
            })
            .build();

        let _tracing = init_tracing(None);

        test_request_context()
        .scope(async {
            let api_config = start_app(app).await?;
            let http_base_url = format!("http://{}", api_config.http_bind_address);
            let embedding_input = EmbeddingInput::StringArray((0..10).map(|i| format!("The food was delicious {i}")).collect());
            let start = Instant::now();
            send_embeddings_request(http_base_url.as_str(), "openai_embeddings", embedding_input.clone(), Some("float"), None, None).await?;
            let duration = start.elapsed();
            let start = Instant::now();
            send_embeddings_request(http_base_url.as_str(), "openai_embeddings", embedding_input, Some("float"), None, None).await?;
            let duration_cached = start.elapsed();
            assert!(duration_cached * 10 < duration, "Cache did not improve performance by an order of magnitude. First: {duration:?}, Second: {duration_cached:?}");
            Ok(())
        })
        .await
    }
}

#[tokio::test]
async fn openai_test_chat_completion() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context().scope(async {
        verify_env_secret_exists(crate::utils::openai_credential_secret())
            .await
            .map_err(anyhow::Error::msg)?;

        let mut model_with_tools = get_openai_model("gpt-4o-mini", "openai_model");
        model_with_tools
            .params
            .insert("tools".to_string(), "auto".into());

        let app = AppBuilder::new("text-to-sql")
            .with_dataset(get_taxi_trips_dataset())
            .with_model(model_with_tools)
            .build();

        let api_config = create_api_bindings_config();
        let http_base_url = format!("http://{}", api_config.http_bind_address);
        let rt = Arc::new(Runtime::builder().with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi)).with_app(app).build().await);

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

        runtime_ready_check(&rt).await;

        let response = send_chat_completions_request(
            http_base_url.as_str(),
            vec![
                ("system".to_string(), "You are an assistant that responds to queries by providing only the requested data values without extra explanation.".to_string()),
                ("user".to_string(), "Provide the total number of records in the taxi trips dataset. If known, return a single numeric value.".to_string()),
            ],
            "openai_model",
            false,
        ).await?;

        insta::assert_snapshot!(
            "chat_completion",
            normalize_chat_completion_response(response, false)
        );

        Ok(())
    }).await
}

#[tokio::test]
async fn openai_test_chat_completion_gpt5_mini() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context().scope(async {
        verify_env_secret_exists(crate::utils::openai_credential_secret())
            .await
            .map_err(anyhow::Error::msg)?;

        let mut model_with_tools = get_openai_model("gpt-6.1-terra", "openai_model");
        model_with_tools
            .params
            .insert("tools".to_string(), "auto".into());
        // /v1/chat/completions rejects function tools beside the model's default reasoning effort.
        model_with_tools
            .params
            .insert("reasoning_effort".to_string(), "none".into());

        let app = AppBuilder::new("text-to-sql")
            .with_dataset(get_taxi_trips_dataset())
            .with_model(model_with_tools)
            .build();

        let api_config = create_api_bindings_config();
        let http_base_url = format!("http://{}", api_config.http_bind_address);
        let rt = Arc::new(Runtime::builder().with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi)).with_app(app).build().await);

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

        runtime_ready_check(&rt).await;

        let response = send_chat_completions_request(
            http_base_url.as_str(),
            vec![
                ("system".to_string(), "You are an assistant that responds to queries by providing only the requested data values without extra explanation.".to_string()),
                ("user".to_string(), "Provide the total number of records in the taxi trips dataset. If known, return a single numeric value.".to_string()),
            ],
            "openai_model",
            false,
        ).await?;

        insta::assert_snapshot!(
            "chat_completion_gpt5_mini",
            normalize_chat_completion_response(response, false)
        );

        Ok(())
    }).await
}

#[tokio::test]
async fn openai_test_chat_completion_gpt5_mini_with_endpoint() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context().scope(async {
        verify_env_secret_exists(crate::utils::openai_credential_secret())
            .await
            .map_err(anyhow::Error::msg)?;

        let mut model_with_tools = get_openai_model("gpt-6.1-terra", "openai_model");
        model_with_tools
            .params
            .insert("tools".to_string(), "auto".into());
        // /v1/chat/completions rejects function tools beside the model's default reasoning effort.
        model_with_tools
            .params
            .insert("reasoning_effort".to_string(), "none".into());
        model_with_tools
            .params
            .insert("endpoint".to_string(), "https://api.openai.com/v1".into());

        let app = AppBuilder::new("text-to-sql")
            .with_dataset(get_taxi_trips_dataset())
            .with_model(model_with_tools)
            .build();

        let api_config = create_api_bindings_config();
        let http_base_url = format!("http://{}", api_config.http_bind_address);
        let rt = Arc::new(Runtime::builder().with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi)).with_app(app).build().await);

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

        runtime_ready_check(&rt).await;

        let response = send_chat_completions_request(
            http_base_url.as_str(),
            vec![
                ("system".to_string(), "You are an assistant that responds to queries by providing only the requested data values without extra explanation.".to_string()),
                ("user".to_string(), "Provide the total number of records in the taxi trips dataset. If known, return a single numeric value.".to_string()),
            ],
            "openai_model",
            false,
        ).await?;

        insta::assert_snapshot!(
            "chat_completion_gpt5_mini_with_endpoint",
            normalize_chat_completion_response(response, false)
        );

        Ok(())
    }).await
}

/// A counter's value summed over its series for `model`, or 0 when none is exported.
fn model_counter(registry: &prometheus::Registry, name: &str, model: &str) -> f64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.name() == "model" && pair.value() == model)
        })
        .map(|metric| metric.get_counter().value())
        .sum()
}

/// The answer in the body of a `/v1/chat/completions` reply: its text, finish reason and usage.
/// A streamed reply must end with `[DONE]` and carry no error event.
fn read_chat_answer(body: &str, stream: bool) -> Result<(String, Value, Value), anyhow::Error> {
    if !stream {
        let reply: Value = serde_json::from_str(body)?;
        let choice = &reply["choices"][0];
        return Ok((
            choice["message"]["content"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            choice["finish_reason"].clone(),
            reply["usage"].clone(),
        ));
    }
    anyhow::ensure!(
        !body.contains("event: error") && body.trim_end().ends_with("data: [DONE]"),
        "the stream did not end as a whole answer: {body}"
    );
    let (mut text, mut finish_reason, mut usage) = (String::new(), Value::Null, Value::Null);
    for data in body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| *data != "[DONE]")
    {
        let chunk: Value = serde_json::from_str(data)?;
        let choice = &chunk["choices"][0];
        text.push_str(choice["delta"]["content"].as_str().unwrap_or_default());
        if !choice["finish_reason"].is_null() {
            finish_reason = choice["finish_reason"].clone();
        }
        if !chunk["usage"].is_null() {
            usage = chunk["usage"].clone();
        }
    }
    Ok((text, finish_reason, usage))
}

/// The Beta criteria of a model provider (`docs/criteria/models/beta.md`) against `OpenAI`
/// itself, streamed and not: an answer that needs a `tools: auto` tool, an answer from a
/// `tool` message, usage, the request and token metrics, and each completion's task under the
/// request's `ai_chat` task.
#[tokio::test]
async fn openai_test_chat_beta_requirements() -> Result<(), anyhow::Error> {
    // Installed before anything records, since an instrument keeps the provider it was built
    // with. nextest runs each test in its own process.
    let registry = prometheus::Registry::new();
    opentelemetry::global::set_meter_provider(
        opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(runtime::prometheus_reader(registry.clone())?)
            .build(),
    );

    test_request_context()
        .scope(async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let mut model = get_openai_model("gpt-4o-mini", "openai_model");
            model.params.insert("tools".to_string(), "auto".into());
            let app = AppBuilder::new("chat_beta")
                .with_dataset(get_taxi_trips_dataset())
                .with_model(model)
                .build();
            let api_config = create_api_bindings_config();
            let url = format!("http://{}/v1/chat/completions", api_config.http_bind_address);
            let rt = Arc::new(
                Runtime::builder()
                    .with_http_api(Arc::new(runtime_http::SpiceHttpApi))
                    .with_app(app)
                    .build()
                    .await,
            );
            let (_tracing, trace_provider) =
                init_tracing_with_task_history(DEFAULT_TRACING_MODELS, &rt);
            let server = Arc::clone(&rt);
            tokio::spawn(async move {
                Box::pin(server.start_servers(api_config, None, EndpointAuth::no_auth())).await
            });
            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for components to load"));
                }
                () = Arc::clone(&rt).load_components() => {}
            }
            runtime_ready_check(&rt).await;

            let count = sql_to_single_json_value(
                &rt,
                "SELECT arrow_cast(count(*), 'Utf8') FROM taxi_trips",
            )
            .await
            .to_string();
            let needs_a_tool = json!([
                {"role": "system", "content": "Answer with only the requested value, as digits."},
                {"role": "user", "content": "How many records does the taxi_trips dataset have? Query it."},
            ]);
            let has_a_tool_result = json!([
                {"role": "user", "content": "What is the temperature in Paris, in degrees? Answer with only the number."},
                {"role": "assistant", "content": null, "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "get_temperature", "arguments": "{\"city\":\"Paris\"}"},
                }]},
                {"role": "tool", "tool_call_id": "call_1", "content": "-37"},
            ]);

            // A client that sends a tool's result also declares the tool. Without it the model can
            // answer that it has no weather data.
            let client_tools = json!([{
                "type": "function",
                "function": {
                    "name": "get_temperature",
                    "description": "Get the current temperature of a city, in degrees Celsius.",
                    "parameters": {
                        "type": "object",
                        "properties": {"city": {"type": "string"}},
                        "required": ["city"],
                    },
                },
            }]);

            // Spice itself runs `list_datasets` for every request, so only `sql` shows that the model
            // called a tool.
            for (messages, tools, expected, uses_sql_tool) in [
                (needs_a_tool, None, count.as_str(), true),
                (has_a_tool_result, Some(client_tools), "37", false),
            ] {
                for stream in [false, true] {
                    let case = format!("expected {expected}, stream={stream}");
                    let since = DateTime::<Utc>::from(std::time::SystemTime::now()).to_rfc3339();
                    let counters = || {
                        [
                            "llm_requests",
                            "llm_failures",
                            "llm_prompt_tokens_total",
                            "llm_completion_tokens_total",
                        ]
                        .map(|name| model_counter(&registry, name, "openai_model"))
                    };
                    let before = counters();

                    let mut request = json!({
                        "model": "openai_model",
                        "messages": messages,
                        "stream": stream,
                    });
                    if let Some(tools) = &tools {
                        request["tools"] = tools.clone();
                    }
                    if stream {
                        request["stream_options"] = json!({"include_usage": true});
                    }
                    let response = reqwest::Client::new().post(&url).json(&request).send().await?;
                    let status = response.status();
                    let body = response.text().await?;
                    anyhow::ensure!(status.is_success(), "{case}: {status}: {body}");

                    let (text, finish_reason, usage) = read_chat_answer(&body, stream)?;
                    let digits: String = text.chars().filter(char::is_ascii_digit).collect();
                    assert_eq!(digits, expected, "{case}: {text}");
                    assert_eq!(finish_reason, "stop", "{case}");
                    for tokens in ["prompt_tokens", "completion_tokens", "total_tokens"] {
                        assert!(usage[tokens].as_u64() > Some(0), "{case}: usage {usage}");
                    }

                    // The request's own task ends just after its reply does, so wait until each
                    // completion's parent is recorded.
                    let mut waited = 0;
                    let [completions, under_the_request, sql_calls] = loop {
                        let _ = trace_provider.force_flush();
                        let tasks = sql_to_single_json_value(
                            &rt,
                            &format!(
                                "SELECT arrow_cast(concat('[', \
                                    count(*) FILTER (WHERE c.task = 'ai_completion'), ',', \
                                    count(*) FILTER (WHERE c.task = 'ai_completion' AND p.task = 'ai_chat'), ',', \
                                    count(*) FILTER (WHERE c.task IN ('tool_use::sql', 'tool_use::sql_query')), ']'), 'Utf8') \
                                 FROM runtime.task_history c LEFT JOIN runtime.task_history p \
                                    ON c.parent_span_id = p.span_id AND c.trace_id = p.trace_id \
                                 WHERE c.start_time >= '{since}'"
                            ),
                        )
                        .await;
                        let counts = [0, 1, 2].map(|i| tasks[i].as_u64().unwrap_or_default());
                        if (counts[0] > 0 && counts[0] == counts[1]) || waited == 20 {
                            break counts;
                        }
                        waited += 1;
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    };
                    assert!(completions > 0, "{case}: no `ai_completion` task");
                    assert_eq!(under_the_request, completions, "{case}: a completion's parent");
                    assert_eq!(sql_calls > 0, uses_sql_tool, "{case}: the model's `sql` calls");

                    let after = counters();
                    let [requests, failures, prompt, completion] =
                        std::array::from_fn(|i| after[i] - before[i]);
                    assert_eq!(
                        requests.to_string(),
                        completions.to_string(),
                        "{case}: `llm_requests` counts each completion"
                    );
                    assert_eq!(failures.to_string(), "0", "{case}: `llm_failures`");
                    assert!(prompt > 0.0 && completion > 0.0, "{case}: token counters");
                }
            }
            Ok(())
        })
        .await
}

#[tokio::test]
async fn openai_test_chat_messages() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope_retry(3, || async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let mut ds_tpcds_item = get_tpcds_dataset("item", None, None);
            ds_tpcds_item.columns = vec![Column {
                name: "i_item_desc".to_string(),
                embeddings: vec![ColumnLevelEmbeddingConfig {
                    model: "openai_embeddings".to_string(),
                    row_ids: Some(vec!["i_item_sk".to_string()]),
                    chunking: None,
                    vector_size: None,
                    engine: None,
                    params: None,
                    aggregation: None,
                    max_elements_per_row: None,
                }],
                description: None,
                full_text_search: None,
                r#type: None,
                nullable: None,
                metadata: HashMap::new(),
            }];

            let app = AppBuilder::new("text-to-sql")
                .with_dataset(get_taxi_trips_dataset())
                .with_dataset(ds_tpcds_item)
                .with_embedding(get_openai_embeddings(
                    Some("text-embedding-3-small"),
                    "openai_embeddings",
                ))
                .build();

            let rt = Arc::new(
                Runtime::builder()
                    .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                    .with_app(app)
                    .build()
                    .await,
            );

            let (_tracing, trace_provider) = init_tracing_with_task_history_captured_context(
                DEFAULT_TRACING_MODELS,
                &rt,
                TaskHistoryCapturedContext::Full,
            );

            tokio::select! {
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for components to load"));
                }
                () = Arc::clone(&rt).load_components() => {}
            }

            runtime_ready_check(&rt).await;

            verify_sql_query_chat_completion(Arc::clone(&rt), &trace_provider).await?;
            verify_similarity_search_chat_completion(Arc::clone(&rt)).await?;

            Ok(())
        })
        .await
}

/// The text of the first message in `response`. A reasoning model's output starts with a
/// reasoning item, so the message is not always the first item.
pub(crate) fn extract_text(response: &OpenAIResponse) -> Option<String> {
    response.output.iter().find_map(|out| {
        if let OutputItem::Message(OutputMessage { content, .. }) = out {
            match content.first() {
                Some(OutputMessageContent::OutputText(OutputTextContent { text, .. })) => {
                    Some(text.clone())
                }
                _ => None,
            }
        } else {
            None
        }
    })
}

#[tokio::test]
async fn openai_test_responses_api_non_streaming() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let model = get_openai_model("gpt-4o-mini", "openai_model");

            let app = AppBuilder::new("responses_api").with_model(model).build();

            let api_config = create_api_bindings_config();
            let http_base_url = format!("http://{}", api_config.http_bind_address);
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

            runtime_ready_check(&rt).await;

            let openai_config =
                OpenAIConfig::default().with_api_base(format!("{http_base_url}/v1"));
            let openai_client = OpenAIClient::with_config(openai_config);
            let request = CreateResponseArgs::default()
                .model("openai_model")
                .input("Copy exactly what I say: The quick brown fox jumps over the lazy dog")
                .build()?;

            let response = openai_client.responses().create(request).await?;
            let text = extract_text(&response);
            assert_eq!(response.model, "openai_model".to_string());
            assert!(text.is_some());
            assert_eq!(response.status, Status::Completed);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn openai_test_responses_api_streaming() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let model = get_openai_model("gpt-4o-mini", "openai_model");

            let app = AppBuilder::new("responses_api").with_model(model).build();

            let api_config = create_api_bindings_config();
            let http_base_url = format!("http://{}", api_config.http_bind_address);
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

            runtime_ready_check(&rt).await;

            let openai_config =
                OpenAIConfig::default().with_api_base(format!("{http_base_url}/v1"));
            let openai_client = OpenAIClient::with_config(openai_config);
            let request = CreateResponseArgs::default()
                .model("openai_model")
                .input("Copy exactly what I say: The quick brown fox jumps over the lazy dog")
                .stream(true)
                .build()?;
            let mut stream = openai_client.responses().create_stream(request).await?;

            let mut final_response = String::new();
            let mut delta_count = 0;
            let mut failure = false;

            while let Some(result) = stream.next().await {
                match result {
                    Ok(response_event) => match &response_event {
                        ResponseStreamEvent::ResponseOutputTextDelta(delta) => {
                            final_response += &delta.delta;
                            delta_count += 1;
                        }
                        ResponseStreamEvent::ResponseCompleted(_) => {
                            break;
                        }
                        ResponseStreamEvent::ResponseIncomplete(_)
                        | ResponseStreamEvent::ResponseFailed(_) => {
                            failure = true;
                            break;
                        }
                        _ => {
                            // Handle other events if necessary
                        }
                    },
                    Err(e) => {
                        eprintln!("{e:#?}");
                        // When a stream ends, it returns Err(OpenAIError::StreamError("Stream ended"))
                        // Without this, the stream will never end
                        break;
                    }
                }
            }

            // Check that we received a non-empty response
            assert_ne!(final_response, "");
            // Check that we didn't fail at any point while streaming
            assert!(!failure);
            // Check that we received more than 1 delta, indicating streaming
            assert!(delta_count > 1);

            Ok(())
        })
        .await
}

/// The models the Responses tool-use tests run against. `OpenAI` pairs a reasoning model's tool
/// call with a reasoning item, which Spice does not replay, so the reasoning model also covers how
/// a call is replayed without it.
const RESPONSES_TOOL_USE_MODELS: [(&str, &str); 2] = [
    ("gpt-4o-mini", "openai_model"),
    ("gpt-6.1-terra", "openai_reasoning_model"),
];

/// A model with Spice tools and no system prompt: the default system prompt names `taxi_trips`, so
/// without it the dataset name can only come from the `list_datasets` result.
fn get_openai_model_with_spice_tools(model: &str, name: &str) -> Model {
    let mut model = get_openai_model(model, name);
    model.params.remove("system_prompt");
    model
        .params
        .insert("tools".to_string(), Value::String("auto".to_string()));
    model
}

/// Asks `model` which datasets it has access to, forcing a `list_datasets` call so that every
/// request makes the tool-call round trip.
fn list_datasets_request(model: &str, stream: bool) -> Result<CreateResponse, anyhow::Error> {
    Ok(CreateResponseArgs::default()
        .model(model)
        .input("What datasets do you have access to? Answer with their exact names.")
        .tool_choice(ToolChoiceParam::Function(ToolChoiceFunction {
            name: "list_datasets".to_string(),
        }))
        .stream(stream)
        .build()?)
}

/// Whether `text` names the `taxi_trips` dataset, which a model sometimes writes as "Taxi Trips".
fn mentions_taxi_trips(text: &str) -> bool {
    text.to_lowercase().replace('_', " ").contains("taxi trips")
}

/// Asserts that task history recorded a `list_datasets` tool call since `since`.
async fn assert_list_datasets_called(
    rt: &Arc<Runtime>,
    trace_provider: &SdkTracerProvider,
    since: std::time::SystemTime,
    model: &str,
) {
    let _ = trace_provider.force_flush();
    let tasks = sql_to_display(
        rt,
        &format!(
            "SELECT task, count(1) > 0 AS task_used
            FROM runtime.task_history
            WHERE start_time >= '{}'
            AND task = 'tool_use::list_datasets'
            GROUP BY task",
            Into::<DateTime<Utc>>::into(since).to_rfc3339()
        ),
    )
    .await
    .expect("Failed to query task history");
    assert_eq!(
        tasks,
        "+-------------------------+-----------+\n\
         | task                    | task_used |\n\
         +-------------------------+-----------+\n\
         | tool_use::list_datasets | true      |\n\
         +-------------------------+-----------+",
        "{model}"
    );
}

/// Asserts that `events`, the stream a client received, reads as one response, however many
/// rounds Spice ran: one `response.created`, one run of `sequence_number`s from 0, `output_index`es
/// that count the items added so far, and a `response.completed` whose output is the items
/// streamed.
fn assert_one_response(model: &str, events: &[Value]) {
    let types = events
        .iter()
        .map(|event| event["type"].as_str().unwrap_or_default())
        .collect::<Vec<_>>();
    assert_eq!(
        types.iter().filter(|t| **t == "response.created").count(),
        1,
        "{model}: {types:?}"
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event["sequence_number"].as_u64())
            .collect::<Vec<_>>(),
        (0_u64..).take(events.len()).map(Some).collect::<Vec<_>>(),
        "{model}: {types:?}"
    );

    let mut items_added = 0;
    for event in events {
        let Some(index) = event["output_index"].as_u64() else {
            continue;
        };
        if event["type"] == "response.output_item.added" {
            assert_eq!(index, items_added, "{model}: {event}");
            items_added += 1;
        } else {
            assert!(index < items_added, "{model}: {event}");
        }
    }

    let streamed_items = events
        .iter()
        .filter(|event| event["type"] == "response.output_item.done")
        .map(|event| event["item"]["id"].clone())
        .collect::<Vec<_>>();
    let completed = events.last().expect("the stream's events");
    assert_eq!(completed["type"], "response.completed", "{model}");
    assert_eq!(
        completed["response"]["output"]
            .as_array()
            .map(|output| output
                .iter()
                .map(|item| item["id"].clone())
                .collect::<Vec<_>>()),
        Some(streamed_items),
        "{model}"
    );
}

// regression test for #14905
#[tokio::test]
async fn openai_test_responses_api_with_tools_streaming() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let mut app = AppBuilder::new("responses_api").with_dataset(get_taxi_trips_dataset());
            for (model, name) in RESPONSES_TOOL_USE_MODELS {
                app = app.with_model(get_openai_model_with_spice_tools(model, name));
            }
            let app = app.build();

            let api_config = create_api_bindings_config();
            let http_base_url = format!("http://{}", api_config.http_bind_address);
            let rt = Arc::new(
                Runtime::builder()
                    .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                    .with_app(app)
                    .build()
                    .await,
            );

            let (_tracing, trace_provider) =
                init_tracing_with_task_history(DEFAULT_TRACING_MODELS, &rt);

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

            runtime_ready_check(&rt).await;

            let openai_config =
                OpenAIConfig::default().with_api_base(format!("{http_base_url}/v1"));
            let openai_client = OpenAIClient::with_config(openai_config);

            for (_, model) in RESPONSES_TOOL_USE_MODELS {
                let start = std::time::SystemTime::now();
                let mut stream = openai_client
                    .responses()
                    .create_stream(list_datasets_request(model, true)?)
                    .await?;

                let mut text = String::new();
                let mut delta_count = 0;
                let mut completed = None;
                let mut events = Vec::new();

                while let Some(result) = stream.next().await {
                    let event = match result {
                        Ok(event) => event,
                        Err(e) => {
                            eprintln!("{e:#?}");
                            // When a stream ends, it returns Err(OpenAIError::StreamError("Stream ended"))
                            // Without this, the stream will never end
                            break;
                        }
                    };
                    events.push(serde_json::to_value(&event)?);
                    match event {
                        ResponseStreamEvent::ResponseOutputTextDelta(delta) => {
                            text += &delta.delta;
                            delta_count += 1;
                        }
                        ResponseStreamEvent::ResponseCompleted(event) => {
                            completed = Some(event.response);
                            break;
                        }
                        ResponseStreamEvent::ResponseIncomplete(_)
                        | ResponseStreamEvent::ResponseFailed(_) => break,
                        _ => {}
                    }
                }

                let Some(completed) = completed else {
                    panic!("{model}: the stream ended without a completed response");
                };
                // Spice ran the `list_datasets` call, so the response completes with the answer
                // rather than with the call.
                assert!(
                    !completed
                        .output
                        .iter()
                        .any(|item| matches!(item, OutputItem::FunctionCall(_))),
                    "{model}: {:#?}",
                    completed.output
                );
                assert!(mentions_taxi_trips(&text), "{model}: {text}");
                // More than one delta: the answer was streamed.
                assert!(delta_count > 1, "{model}: {delta_count} deltas");
                assert_one_response(model, &events);
                assert_list_datasets_called(&rt, &trace_provider, start, model).await;
            }

            Ok(())
        })
        .await
}

// regression test for #14905
#[tokio::test]
async fn openai_test_responses_api_with_tools_non_streaming() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let mut app = AppBuilder::new("responses_api").with_dataset(get_taxi_trips_dataset());
            for (model, name) in RESPONSES_TOOL_USE_MODELS {
                app = app.with_model(get_openai_model_with_spice_tools(model, name));
            }
            let app = app.build();

            let api_config = create_api_bindings_config();
            let http_base_url = format!("http://{}", api_config.http_bind_address);
            let rt = Arc::new(
                Runtime::builder()
                    .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                    .with_app(app)
                    .build()
                    .await,
            );

            let (_tracing, trace_provider) =
                init_tracing_with_task_history(DEFAULT_TRACING_MODELS, &rt);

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

            runtime_ready_check(&rt).await;

            let openai_config =
                OpenAIConfig::default().with_api_base(format!("{http_base_url}/v1"));
            let openai_client = OpenAIClient::with_config(openai_config);

            for (_, model) in RESPONSES_TOOL_USE_MODELS {
                let start = std::time::SystemTime::now();
                let response = openai_client
                    .responses()
                    .create(list_datasets_request(model, false)?)
                    .await?;

                assert_eq!(response.model, model);
                assert_eq!(response.status, Status::Completed, "{model}");
                // Spice ran the `list_datasets` call, so the client gets the answer rather than
                // the call.
                assert!(
                    !response
                        .output
                        .iter()
                        .any(|item| matches!(item, OutputItem::FunctionCall(_))),
                    "{model}: {:#?}",
                    response.output
                );
                let text = extract_text(&response);
                assert!(
                    text.as_deref().is_some_and(mentions_taxi_trips),
                    "{model}: {text:?}"
                );
                assert_list_datasets_called(&rt, &trace_provider, start, model).await;
            }

            Ok(())
        })
        .await
}

/// The `orders` dataset the tool-history test queries.
const ORDERS_CSV: &str = "order_id,region,product,quantity,unit_price
1,north,widget,3,9.50
2,south,gadget,1,24.00
3,north,gadget,2,24.00
4,east,widget,10,9.50
5,south,widget,4,9.50
6,east,gizmo,1,120.00
7,west,gizmo,2,120.00
8,north,widget,5,9.50
";

/// Sends `request` to `/v1/responses` and returns the response, and, for a streamed request, the
/// events the client received.
pub(crate) async fn create_response(
    client: &OpenAIClient<OpenAIConfig>,
    request: Value,
) -> Result<(OpenAIResponse, Option<Vec<Value>>), anyhow::Error> {
    let request: CreateResponse = serde_json::from_value(request)?;
    if request.stream != Some(true) {
        return Ok((client.responses().create(request).await?, None));
    }
    let mut stream = client.responses().create_stream(request).await?;
    let mut events = Vec::new();
    while let Some(result) = stream.next().await {
        let event = match result {
            Ok(event) => event,
            Err(e) => {
                eprintln!("{e:#?}");
                break;
            }
        };
        events.push(serde_json::to_value(&event)?);
        match event {
            ResponseStreamEvent::ResponseCompleted(completed) => {
                return Ok((completed.response, Some(events)));
            }
            ResponseStreamEvent::ResponseIncomplete(_) | ResponseStreamEvent::ResponseFailed(_) => {
                break;
            }
            _ => {}
        }
    }
    Err(anyhow::anyhow!(
        "the stream ended without a completed response: {events:#?}"
    ))
}

/// The `input` of each `responses` task that started at `since` or later, in order: the requests
/// Spice sent the provider.
async fn responses_task_inputs(
    rt: &Arc<Runtime>,
    since: &str,
) -> Result<Vec<Value>, anyhow::Error> {
    let batches = rt
        .datafusion()
        .query_builder(&format!(
            "SELECT input FROM runtime.task_history \
             WHERE task = 'responses' AND start_time >= '{since}' ORDER BY start_time"
        ))
        .build()
        .run()
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .data
        .try_collect::<Vec<_>>()
        .await?;
    let mut inputs = Vec::new();
    for batch in &batches {
        let column = arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Utf8)?;
        let column = column
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("`input` is not a string column"))?;
        for input in column.iter().flatten() {
            inputs.push(serde_json::from_str(input)?);
        }
    }
    Ok(inputs)
}

/// `sql` lowercased, with its whitespace collapsed, no trailing semicolon, and unescaped quotes, to
/// find a query a model quotes in its own layout or as it appears in the call's JSON arguments.
pub(crate) fn normalized_sql(sql: &str) -> String {
    sql.replace("\\\"", "\"")
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(';')
        .to_string()
}

/// Asserts that each Spice tool call in `events` streamed as one hosted MCP call, without
/// interleaving with another item: `output_item.added`, `mcp_call.in_progress`, the arguments,
/// `mcp_call.completed`, and `output_item.done`.
fn assert_mcp_call_events(model: &str, events: &[Value]) {
    let added = events
        .iter()
        .enumerate()
        .filter(|(_, event)| {
            event["type"] == "response.output_item.added" && event["item"]["type"] == "mcp_call"
        })
        .map(|(position, _)| position)
        .collect::<Vec<_>>();
    assert!(!added.is_empty(), "{model}: no mcp_call streamed");
    for start in added {
        let index = &events[start]["output_index"];
        let end = start
            + events[start..]
                .iter()
                .position(|event| event["type"] == "response.output_item.done")
                .unwrap_or_else(|| panic!("{model}: the mcp_call at {start} never finished"));
        let types = events[start..=end]
            .iter()
            .inspect(|event| assert_eq!(&event["output_index"], index, "{model}: {event}"))
            .map(|event| event["type"].as_str().unwrap_or_default())
            .collect::<Vec<_>>();
        assert_eq!(
            types.first(),
            Some(&"response.output_item.added"),
            "{model}"
        );
        assert_eq!(
            types.get(1),
            Some(&"response.mcp_call.in_progress"),
            "{model}"
        );
        assert!(
            types[2..types.len() - 3]
                .iter()
                .all(|t| *t == "response.mcp_call_arguments.delta"),
            "{model}: {types:?}"
        );
        assert_eq!(
            types[types.len() - 3..],
            [
                "response.mcp_call_arguments.done",
                "response.mcp_call.completed",
                "response.output_item.done"
            ],
            "{model}: {types:?}"
        );
    }
}

/// A client that keeps its own history sends a response's `output` back as the next request's
/// `input`. The Spice tool calls in that output must give the model, on the next turn, the calls
/// and results it saw, so it answers from them instead of running its tools again.
#[tokio::test]
async fn openai_test_responses_api_tool_history_replay() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let data_dir = tempfile::tempdir()?;
            let orders_path = data_dir.path().join("orders.csv");
            std::fs::write(&orders_path, ORDERS_CSV)?;
            let mut orders = Dataset::new(format!("file:{}", orders_path.display()), "orders");
            orders.params = Some(Params::from_string_map(
                [("file_format".to_string(), "csv".to_string())].into(),
            ));

            let mut app = AppBuilder::new("responses_api").with_dataset(orders);
            for (model, name) in RESPONSES_TOOL_USE_MODELS {
                let mut model = get_openai_model_with_spice_tools(model, name);
                model
                    .params
                    .insert("tools".into(), Value::String("sql".into()));
                app = app.with_model(model);
            }
            let app = app.build();

            let api_config = create_api_bindings_config();
            let http_base_url = format!("http://{}", api_config.http_bind_address);
            let rt = Arc::new(
                Runtime::builder()
                    .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                    .with_app(app)
                    .build()
                    .await,
            );

            // The turn-2 request Spice sends to OpenAI is the input of a `responses` task.
            let (_tracing, trace_provider) = init_tracing_with_task_history_captured_context(
                DEFAULT_TRACING_MODELS,
                &rt,
                TaskHistoryCapturedContext::Full,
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

            runtime_ready_check(&rt).await;

            let openai_client = OpenAIClient::with_config(
                OpenAIConfig::default().with_api_base(format!("{http_base_url}/v1")),
            );
            let question = json!({
                "role": "user",
                "content": "Using the `orders` table (columns: region, quantity, unit_price), \
                    what is the total revenue, quantity * unit_price, of each region?",
            });

            for (_, model) in RESPONSES_TOOL_USE_MODELS {
                for stream in [false, true] {
                    let label = format!("{model} (stream: {stream})");

                    // Turn 1 forces a `sql` call, so Spice runs at least one tool round.
                    let (turn_1, events) = create_response(
                        &openai_client,
                        json!({
                            "model": model,
                            "input": [question],
                            "tool_choice": { "type": "function", "name": "sql" },
                            "stream": stream,
                        }),
                    )
                    .await?;
                    let output = serde_json::to_value(&turn_1.output)?;
                    let calls = output
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|item| item["type"] == "mcp_call")
                        .collect::<Vec<_>>();
                    assert!(!calls.is_empty(), "{label}: {output:#}");
                    for call in &calls {
                        assert_eq!(call["server_label"], "spice", "{label}: {call:#}");
                        assert_eq!(call["name"], "sql", "{label}: {call:#}");
                        assert_eq!(call["status"], "completed", "{label}: {call:#}");
                        // The result is the `sql` tool's `{"columns", "rows"}` as JSON, not a JSON
                        // string holding it: a name per column, and a value per column in each row.
                        let result = call["output"]
                            .as_str()
                            .and_then(|output| serde_json::from_str::<Value>(output).ok());
                        let columns = result
                            .as_ref()
                            .and_then(|result| result["columns"].as_array())
                            .filter(|columns| columns.iter().all(Value::is_string));
                        let rows = result.as_ref().and_then(|result| result["rows"].as_array());
                        assert!(
                            columns.zip(rows).is_some_and(|(columns, rows)| {
                                !columns.is_empty()
                                    && !rows.is_empty()
                                    && rows.iter().all(|row| {
                                        row.as_array().is_some_and(|row| row.len() == columns.len())
                                    })
                            }),
                            "{label}: {call:#}"
                        );
                        assert!(
                            call["id"]
                                .as_str()
                                .is_some_and(|id| id.starts_with("mcp_spice_")),
                            "{label}: {call:#}"
                        );
                    }
                    assert!(
                        !turn_1
                            .output
                            .iter()
                            .any(|item| matches!(item, OutputItem::FunctionCall(_))),
                        "{label}: {output:#}"
                    );
                    if let Some(events) = &events {
                        assert_one_response(&label, events);
                        assert_mcp_call_events(&label, events);
                    }

                    // Turn 2 sends turn 1's output back, as is.
                    let turn_2_start = std::time::SystemTime::now();
                    let mut input = vec![question.clone()];
                    input.extend(output.as_array().into_iter().flatten().cloned());
                    input.push(json!({
                        "role": "user",
                        "content": "What exact SQL query did you run? Quote it verbatim.",
                    }));
                    let (turn_2, _) = create_response(
                        &openai_client,
                        json!({ "model": model, "input": input, "stream": stream }),
                    )
                    .await?;

                    let _ = trace_provider.force_flush();
                    let since = Into::<DateTime<Utc>>::into(turn_2_start).to_rfc3339();
                    let upstream_requests = responses_task_inputs(&rt, &since).await?;
                    // One round: the model answered from the history instead of running a tool.
                    let [upstream_request] = upstream_requests.as_slice() else {
                        panic!(
                            "{label}: turn 2 made other than one request: {upstream_requests:#?}"
                        );
                    };
                    let upstream_input = upstream_request["input"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();

                    // Each call reaches OpenAI as the model saw it: a `function_call` followed by
                    // its result, paired by `call_id`.
                    assert!(
                        !upstream_input.iter().any(|item| item["type"] == "mcp_call"),
                        "{label}: {upstream_input:#?}"
                    );
                    for call in &calls {
                        let call_id = call["id"]
                            .as_str()
                            .and_then(|id| id.strip_prefix("mcp_spice_"))
                            .unwrap_or_default();
                        let position = upstream_input
                            .iter()
                            .position(|item| {
                                item["type"] == "function_call" && item["call_id"] == call_id
                            })
                            .unwrap_or_else(|| {
                                panic!("{label}: no function_call {call_id}: {upstream_input:#?}")
                            });
                        assert_eq!(upstream_input[position]["name"], "sql", "{label}");
                        assert_eq!(
                            upstream_input[position]["arguments"], call["arguments"],
                            "{label}"
                        );
                        assert_eq!(
                            upstream_input.get(position + 1),
                            Some(&json!({
                                "type": "function_call_output",
                                "call_id": call_id,
                                "output": call["output"],
                            })),
                            "{label}"
                        );
                    }

                    // And the model quotes a query it ran in turn 1. A reasoning model may run
                    // several, such as a catalog lookup and then the query that answers, and
                    // quotes the one that answered, so any of them counts.
                    let queries = calls
                        .iter()
                        .filter_map(|call| {
                            serde_json::from_str::<Value>(call["arguments"].as_str()?)
                                .ok()?["query"]
                                .as_str()
                                .map(normalized_sql)
                        })
                        .collect::<Vec<_>>();
                    assert!(!queries.is_empty(), "{label}: no query in {calls:#?}");
                    let text = extract_text(&turn_2).unwrap_or_default();
                    let quoted = normalized_sql(&text);
                    assert!(
                        queries.iter().any(|query| quoted.contains(query)),
                        "{label}: turn 2 did not quote any of {queries:?}: {text}"
                    );
                }
            }

            Ok(())
        })
        .await
}

fn get_responses_model_with_tools(
    model: impl Into<String>,
    name: impl Into<String>,
    openai_responses_tools: impl Into<String>,
) -> Model {
    let mut model = get_openai_model(model, name);
    model.params.insert(
        "openai_responses_tools".into(),
        serde_json::Value::String(openai_responses_tools.into()),
    );
    model
        .params
        .insert("tools".into(), serde_json::Value::String("auto".into()));
    model
}

#[tokio::test]
async fn openai_test_responses_api_tools() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            verify_env_secret_exists(crate::utils::openai_credential_secret())
                .await
                .map_err(anyhow::Error::msg)?;

            let model = get_responses_model_with_tools(
                "gpt-4o-mini",
                "openai_model",
                "web_search, code_interpreter",
            );

            let app = AppBuilder::new("responses_api").with_model(model).build();

            let api_config = create_api_bindings_config();
            let http_base_url = format!("http://{}", api_config.http_bind_address);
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

            runtime_ready_check(&rt).await;

            let openai_config =
                OpenAIConfig::default().with_api_base(format!("{http_base_url}/v1"));
            let openai_client = OpenAIClient::with_config(openai_config);
            let request = CreateResponseArgs::default()
                .model("openai_model")
                .input("Tell me about the movie Ocean's Eleven")
                .build()?;

            let responses_client = openai_client.responses();

            let response = tokio::select! {
                resp = responses_client.create(request) => {
                    resp?
                }
                () = tokio::time::sleep(std::time::Duration::from_mins(1)) => {
                    return Err(anyhow::anyhow!("Timed out waiting for OpenAI response"));
                }
            };
            let tools = get_tools(
                Arc::clone(&rt),
                &runtime_tools::options::SpiceToolsOptions::Auto,
            )
            .await;

            let mut desired_tools = tools.iter().map(|t| t.name()).collect::<HashSet<_>>();
            desired_tools.insert(std::borrow::Cow::Borrowed("web_search"));
            desired_tools.insert(std::borrow::Cow::Borrowed("code_interpreter"));

            assert!(response.tools.is_some());

            let Some(tools) = response.tools.as_ref() else {
                unreachable!("We just asserted that response.tools is Some");
            };

            // Validate that the tools provided to the model are of the types we expect
            assert!(tools.iter().all(|tool| matches!(
                tool,
                ToolDefinition::CodeInterpreter(_)
                    | ToolDefinition::WebSearch(_)
                    | ToolDefinition::Function(_)
            )));

            // Validate that the individual tools themselves are correct
            for tool in tools {
                match tool {
                    ToolDefinition::CodeInterpreter(_) => {
                        assert!(desired_tools.remove("code_interpreter"));
                    }
                    ToolDefinition::WebSearch(_) => {
                        assert!(desired_tools.remove("web_search"));
                    }
                    ToolDefinition::Function(FunctionTool { name, .. }) => {
                        assert!(desired_tools.remove(name.as_str()));
                    }
                    _ => {}
                }
            }

            assert!(
                desired_tools.is_empty(),
                "Not all desired tools were found in the response: {desired_tools:?}"
            );

            Ok(())
        })
        .await
}

/// Verifies that the model correctly uses the SQL tool to process user query and return the result
#[expect(clippy::expect_used)]
async fn verify_sql_query_chat_completion(
    rt: Arc<Runtime>,
    trace_provider: &SdkTracerProvider,
) -> Result<(), anyhow::Error> {
    let model =
        get_openai_chat_model(Arc::clone(&rt), "gpt-4o-mini", "openai_model", "auto").await?;
    let req = CreateChatCompletionRequestArgs::default()
            .messages(vec![ChatCompletionRequestSystemMessageArgs::default()
                .content("You are an assistant that responds to queries by providing only the requested data values without extra explanation.".to_string())
                .build()?
                .into(),ChatCompletionRequestUserMessageArgs::default()
                .content("Provide the total number of records in the taxi trips dataset. If known, return a single numeric value.".to_string())
                .build()?
                .into()])
            .build()?;

    let task_start_time = std::time::SystemTime::now();
    let response = model.chat_request(req).await?;

    insta::assert_snapshot!(
        "chat_1_response_choices",
        format!("{:#?}", response.choices)
    );

    let _ = trace_provider.force_flush();

    // Verify Task History
    insta::assert_snapshot!(
        "chat_1_sql_tasks",
        sql_to_display(
            &rt,
            format!(
                "SELECT task, count(1) > 0 as task_used
                FROM runtime.task_history
                WHERE start_time >= '{}'
                AND task in ('tool_use::list_datasets', 'tool_use::sql', 'tool_use::sql_query')
                GROUP BY task
                ORDER BY task;",
                Into::<DateTime<Utc>>::into(task_start_time).to_rfc3339()
            )
            .as_str()
        )
        .await
        .expect("Failed to execute HTTP SQL query")
    );

    let mut task_input = sql_to_single_json_value(
        &rt,
        format!(
            "SELECT input
        FROM runtime.task_history
        WHERE start_time >= '{}'
        AND task='ai_completion'
        ORDER BY start_time
        LIMIT 1;
    ",
            Into::<DateTime<Utc>>::into(task_start_time).to_rfc3339()
        )
        .as_str(),
    )
    .await;

    sort_json_keys(&mut task_input);

    insta::assert_snapshot!(
        "chat_1_ai_completion_input",
        serde_json::to_string_pretty(&task_input).expect("Failed to serialize task_input")
    );

    Ok(())
}

/// Verifies that the model correctly uses similirity search tool to process user query and return the result
#[expect(clippy::expect_used)]
async fn verify_similarity_search_chat_completion(rt: Arc<Runtime>) -> Result<(), anyhow::Error> {
    let model =
        get_openai_chat_model(Arc::clone(&rt), "gpt-4o-mini", "openai_model", "auto").await?;

    let req = CreateChatCompletionRequestArgs::default()
        .messages(vec![ChatCompletionRequestSystemMessageArgs::default()
            .content("You are an assistant that responds to queries by providing only the requested data values without extra explanation.".to_string())
            .build()?
            .into(),ChatCompletionRequestUserMessageArgs::default()
            .content("Find information about vehicles and journalists".to_string())
            .build()?
            .into()])
        .build()?;

    let response = model.chat_request(req).await?;

    // Verify Response
    let mut resp_value =
        serde_json::to_value(&response).expect("Failed to serialize response.choices: {}");
    sort_json_keys(&mut resp_value);

    let selector = JsonPath::from_str(r#"$.choices[?(@.finish_reason=="stop")].length()"#)
        .expect("Failed to create JSONPath selector");

    // Verify Response exsitence instead of correctness - Model is not guaranteed to return the same response
    insta::assert_snapshot!(
        "chat_2_response",
        serde_json::to_string_pretty(&selector.find(&resp_value))
            .expect("Failed to serialize response.choices")
    );

    Ok(())
}

pub(crate) fn get_openai_model(model: impl Into<String>, name: impl Into<String>) -> Model {
    let mut model = Model::new(format!("openai:{}", model.into()), name);
    model
        .params
        .extend(crate::utils::openai_credential_params());
    model.params.insert("system_prompt".to_string(), r#"
    When writing SQL queries, do not put double quotes around schema-qualified table names. For example:

    Correct: SELECT * FROM schema.table
    Correct: SELECT * FROM database.schema.table
    Incorrect: SELECT * FROM "schema.table"
    Incorrect: SELECT * FROM "database.schema.table"

    Only use double quotes when you need to preserve case sensitivity or when identifiers contain special characters.

    Prefer quoting column names. For example:
    Correct: `SELECT COUNT(*) AS "total_records" FROM "spice"."public"."taxi_trips"`
    Incorrect: `SELECT COUNT(*) AS total_records FROM "spice"."public"."taxi_trips"`
    "#.to_string().into());
    model
}

async fn get_openai_chat_model(
    rt: Arc<Runtime>,
    model: impl Into<String>,
    name: impl Into<String>,
    tools: impl Into<String>,
) -> Result<Arc<dyn Chat>, anyhow::Error> {
    let mut model_with_tools = get_openai_model(model, name);
    model_with_tools
        .params
        .insert("tools".to_string(), tools.into().into());

    let model_secrets = get_params_with_secrets_value(&model_with_tools.params, &rt).await;
    try_to_chat_model(&model_with_tools, &model_secrets, rt)
        .await
        .map(|loaded| loaded.chat)
        .map_err(anyhow::Error::from)
}

pub(crate) fn get_openai_embeddings(
    model: Option<impl Into<String>>,
    name: impl Into<String>,
) -> Embeddings {
    let mut embedding = match model {
        Some(model) => Embeddings::new(format!("openai:{}", model.into()), name),
        None => Embeddings::new("openai", name),
    };
    embedding
        .params
        .extend(crate::utils::openai_credential_params());
    embedding
}
