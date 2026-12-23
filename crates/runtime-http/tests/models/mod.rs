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

use arrow::{array::StringArray, util::pretty::pretty_format_batches};
use async_openai::types::embeddings::EmbeddingInput;
use futures::TryStreamExt;
use rand::RngExt;
use reqwest::{Client, header::HeaderMap};
use runtime::{Runtime, config::Config};
use runtime_secrets::get_params_with_secrets;
use secrecy::SecretString;
use snafu::ResultExt;
use spicepod::acceleration::Acceleration;
use spicepod::{
    component::{dataset::Dataset, view::View},
    param::Params,
};
use std::sync::{Arc, LazyLock, Mutex};
use std::{
    collections::{HashMap, hash_map::Entry},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
mod ai_udf;
mod anthropic;
mod bedrock;
mod decisions;
mod embedding;
mod embedding_filter_limit;
mod fts_and_not;
mod fts_caching_restart;
mod fts_restart;
pub(crate) mod hf;
mod local;
mod messages;
mod models_http_endpoint;
pub(crate) mod openai;
#[cfg(feature = "s3_vectors")]
mod s3_vectors;
pub(crate) mod search;
mod spice_tool_turns;
mod text_match;
mod tools;
mod vector_search_flight_schema;
mod vector_search_top_k;

mod nsql {
    use chrono::{DateTime, Utc};
    use http::{
        HeaderMap, HeaderValue,
        header::{ACCEPT, CONTENT_TYPE},
    };
    use opentelemetry_sdk::trace::SdkTracerProvider;

    use crate::models::http_post;

    pub struct TestCase {
        pub name: &'static str,
        pub body: serde_json::Value,
        /// The exact `/v1/nsql` response body. `None` for a request that is expected to fail, or
        /// a model too small to answer reliably.
        pub expected_response: Option<&'static str>,
    }

    /// Matches a row lookup of `sample_distinct_columns`, given a task `t` and its parent `p`.
    /// It runs one for each distinct value until it has enough different rows, so how many it
    /// takes depends on the rows the dataset holds. Its other queries, and those of
    /// `random_sample`, end in a different `LIMIT`.
    const IS_ROW_LOOKUP: &str =
        "t.task = 'sql_query' AND p.task = 'tool_use::sample_data' AND t.input LIKE '% LIMIT 1'";

    pub async fn run_nsql_test(
        base_url: &str,
        ts: &TestCase,
        trace_provider: &SdkTracerProvider,
    ) -> Result<(), anyhow::Error> {
        tracing::info!("Running test cases {}", ts.name);
        let task_start_time = std::time::SystemTime::now();

        // Call /v1/nsql, check response
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let response = http_post(
            format!("{base_url}/v1/nsql").as_str(),
            &ts.body.to_string(),
            headers,
        )
        .await;
        tracing::info!("run_nsql_test response: {response:?}");
        if let Some(expected) = ts.expected_response {
            let response = response.map_err(|e| e.context(format!("/v1/nsql for {}", ts.name)))?;
            assert_eq!(response, expected, "/v1/nsql response for {}", ts.name);
        }

        // ensure all spans are exported into task_history
        let _ = trace_provider.force_flush();

        // Check task_history table for expected rows.
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("text/plain"));
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));

        // With `sample_data_enabled`, tools run concurrently, so for deterministic results, order by task and input for verification instead of start time.
        let order_by = if ts
            .body
            .get("sample_data_enabled")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
        {
            "task, input"
        } else {
            "MIN(start_time), task"
        };

        // `/v1/nsql` sends SQL that fails back to the model and tries again. When the final answer
        // was checked above, how many tries the model took is not part of the result. A failed
        // query of a tool is still listed.
        let without_model_retries = if ts.expected_response.is_some() {
            "AND NOT (t.task = 'sql_query' AND t.error_message IS NOT NULL
                AND p.task IS DISTINCT FROM 'tool_use::sample_data')"
        } else {
            ""
        };

        // Use `truncated` for `sql_query` task as the model is not guaranteed to return the same valid SQL query each time, depending on the model quality.
        // All row lookups are listed as one entry; every other task is an entry of its own.
        let query = format!(
            "SELECT task, input FROM (
                SELECT t.task,
                    CASE WHEN {IS_ROW_LOOKUP} THEN 'row lookups'
                        WHEN t.task = 'sql_query' THEN 'truncated'
                        ELSE t.input END AS input,
                    CASE WHEN {IS_ROW_LOOKUP} THEN 'row lookups' ELSE t.span_id END AS entry,
                    t.start_time
                FROM runtime.task_history t
                LEFT JOIN runtime.task_history p
                    ON t.trace_id = p.trace_id AND t.parent_span_id = p.span_id
                WHERE t.task NOT IN ('ai_completion', 'health', 'acceleration_refresh')
                AND t.start_time > '{}'
                {without_model_retries}
            )
            GROUP BY task, input, entry
            ORDER BY {order_by};",
            Into::<DateTime<Utc>>::into(task_start_time).to_rfc3339()
        );

        let response = http_post(
            format!("{base_url}/v1/sql").as_str(),
            query.as_str(),
            headers,
        )
        .await
        .map_err(anyhow::Error::msg)?;

        insta::assert_snapshot!(format!("{}_tasks", ts.name), response,);

        Ok(())
    }
}

/// How long a port [`reserve_local_port`] handed out stays off-limits to later calls:
/// long enough for the runtime it was promised to to build and bind it, short enough
/// that a full test run cannot use up the range it picks from.
const PORT_RESERVATION_TTL: Duration = Duration::from_mins(5);

/// The ports [`reserve_local_port`] handed out in this process, and when.
static RESERVED_PORTS: LazyLock<Mutex<HashMap<u16, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Returns a loopback port in `50000..60000` that no call in this process returned
/// within [`PORT_RESERVATION_TTL`] and that nothing was listening on when checked.
///
/// `cargo test` runs this binary's tests as threads of one process, so two runtimes
/// started together must never be given the same port. A port stays free from when
/// it is handed out until its runtime has finished building and binds it, so only
/// [`RESERVED_PORTS`] keeps another test from picking it in the meantime; a reserved
/// port is skipped without being bound, so the check never occupies it either.
fn reserve_local_port() -> u16 {
    const MAX_ATTEMPTS: usize = 1024;

    let mut reserved = RESERVED_PORTS
        .lock()
        .expect("the reserved-port map is not poisoned");
    let now = Instant::now();
    reserved.retain(|_, reserved_at| now.duration_since(*reserved_at) < PORT_RESERVATION_TTL);
    let mut rng = rand::rng();
    for _ in 0..MAX_ATTEMPTS {
        let port: u16 = rng.random_range(50000..60000);
        let Entry::Vacant(entry) = reserved.entry(port) else {
            continue;
        };
        // Another process listening on the port would fail the runtime's bind.
        if std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
            entry.insert(now);
            return port;
        }
    }
    panic!("found no free loopback port in 50000..60000 after {MAX_ATTEMPTS} attempts")
}

pub(crate) fn create_api_bindings_config() -> Config {
    let http_port = reserve_local_port();
    let flight_port = reserve_local_port();
    let metrics_port = reserve_local_port();

    let localhost: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    let api_config = Config::new()
        .with_http_bind_address(SocketAddr::new(localhost, http_port))
        .with_flight_bind_address(SocketAddr::new(localhost, flight_port));

    tracing::debug!(
        "Created api bindings configuration: http: {http_port}, flight: {flight_port}, metrics: {metrics_port}"
    );

    api_config
}

fn get_taxi_trips_dataset() -> Dataset {
    let mut dataset = Dataset::new(
        "s3://spice-datasets-gjezag77s0hu/taxi_trips_2024_partitioned/",
        "taxi_trips",
    );
    dataset.params = Some(Params::from_string_map(
        vec![
            ("file_format".to_string(), "parquet".to_string()),
            ("client_timeout".to_string(), "120s".to_string()),
        ]
        .into_iter()
        .collect(),
    ));
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        refresh_sql: Some("SELECT * FROM taxi_trips LIMIT 10".to_string()),
        ..Default::default()
    });
    dataset
}

fn get_small_clickbench_dataset(name: &str) -> Dataset {
    let mut dataset = Dataset::new(
        "s3://spice-datasets-gjezag77s0hu/clickbench/hits_small.parquet",
        name,
    );
    dataset.params = Some(Params::from_string_map(
        vec![
            ("file_format".to_string(), "parquet".to_string()),
            ("client_timeout".to_string(), "120s".to_string()),
        ]
        .into_iter()
        .collect(),
    ));
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        refresh_sql: Some(format!("SELECT * FROM {name} LIMIT 500")),
        ..Default::default()
    });
    dataset
}

// This dataset is derived from https://huggingface.co/datasets/MegaScience/MegaScience, with the following alterations:
//  - Any `question` or `answer` > 256 characters is removed.
//  - An arbitrary but unique `id` integer column is added.
pub fn get_mega_science_dataset(
    spice_name: Option<&str>,
    question_column: Option<spicepod::semantic::Column>,
    answer_column: Option<spicepod::semantic::Column>,
) -> Dataset {
    let mut dataset = mega_science_dataset(spice_name, true);

    dataset.columns = [question_column, answer_column]
        .into_iter()
        .flatten()
        .collect();

    dataset
}

fn mega_science_dataset(spice_name: Option<&str>, accelerate: bool) -> Dataset {
    let mut dataset = Dataset::new(
        // Can use this to run efficiently, locally:
        // "file:../../data/mega-science-small.jsonl",
        "s3://spice-datasets-gjezag77s0hu/MegaScience/mega-science-small.jsonl",
        spice_name.unwrap_or("megascience"),
    );
    dataset.params = Some(Params::from_string_map(
        vec![("client_timeout".to_string(), "120s".to_string())]
            .into_iter()
            .collect(),
    ));

    dataset.acceleration = Some(Acceleration {
        enabled: accelerate,
        ..Default::default()
    });

    dataset
}

// This dataset view is derived from https://huggingface.co/datasets/MegaScience/MegaScience, with the following alterations:
//  - Any `question` or `answer` > 256 characters is removed.
//  - An arbitrary but unique `id` integer column is added.
//
// ```sql
//   SELECT *
//   FROM (
//      SELECT id, question, reference_answer FROM mega_science_ds where subject!='math'
//   ) v1
//   INNER JOIN (
//     SELECT id, answer, source, subject FROM mega_science_ds where subject!='math'
//   ) v2
//   ON v1.id = v2.id
//   UNION ALL (
//     SELECT id, question, answer, reference_answer, source, subject FROM mega_science_ds where subject='math'
//   )
// ```
pub fn get_mega_science_view(
    spice_name: Option<&str>,
    question_column: Option<spicepod::semantic::Column>,
    answer_column: Option<spicepod::semantic::Column>,
) -> (Dataset, Vec<View>) {
    let ds = mega_science_dataset(Some("mega_science_ds"), false);

    let mut v1 = View::new("v1".to_string());
    v1.sql = Some(
        "SELECT id, question, reference_answer FROM mega_science_ds where subject!='math'"
            .to_string(),
    );

    let mut v2 = View::new("v2".to_string());
    v2.sql = Some(
        "SELECT id, answer, source, subject FROM mega_science_ds where subject!='math'".to_string(),
    );
    v2.acceleration = Some(Acceleration {
        enabled: true,
        ..Default::default()
    });

    let mut v3 = View::new("v3".to_string());
    v3.sql = Some("SELECT * FROM mega_science_ds where subject='math'".to_string());

    let mut v = View::new(spice_name.unwrap_or("megascience").to_string());
    v.sql = Some("SELECT v1.*, v2.answer, v2.source, v2.subject FROM v1 INNER JOIN v2 ON v1.id = v2.id UNION ALL (SELECT id, question, reference_answer, answer, source, subject FROM v3)".to_string());

    v.acceleration = Some(Acceleration {
        enabled: true,
        ..Default::default()
    });
    v.columns = [question_column, answer_column]
        .into_iter()
        .flatten()
        .collect();

    (ds, vec![v1, v2, v3, v])
}

pub fn get_tpcds_dataset(
    ds_name: &str,
    spice_name: Option<&str>,
    refresh_sql: Option<&str>,
) -> Dataset {
    let mut dataset = Dataset::new(
        format!("s3://spice-datasets-gjezag77s0hu/tpcds/{ds_name}/"),
        spice_name.unwrap_or(ds_name),
    );
    dataset.params = Some(Params::from_string_map(
        vec![
            ("file_format".to_string(), "parquet".to_string()),
            ("client_timeout".to_string(), "120s".to_string()),
        ]
        .into_iter()
        .collect(),
    ));
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        refresh_sql: Some(
            refresh_sql
                .unwrap_or(&format!(
                    "SELECT * FROM {} LIMIT 20",
                    spice_name.unwrap_or(ds_name)
                ))
                .to_string(),
        ),
        ..Default::default()
    });
    dataset
}

/// Normalizes embeddings response for consistent snapshot testing by replacing actual embedding arrays with a placeholder,
fn normalize_embeddings_response(mut json: Value) -> String {
    if let Some(data) = json.get_mut("data").and_then(|d| d.as_array_mut()) {
        for entry in data {
            if let Some(embedding) = entry.get_mut("embedding") {
                if let Some(embedding_array) = embedding.as_array_mut() {
                    let num_elements = embedding_array.len();
                    *embedding = json!(format!("array_{}_items", num_elements));
                } else if let Some(embedding_str) = embedding.as_str() {
                    *embedding = json!(format!("str_len_{}", embedding_str.len()));
                }
            }
        }
    }

    sort_json_keys(&mut json);

    serde_json::to_string_pretty(&json).unwrap_or_default()
}

/// Normalizes chat completion response for consistent snapshot testing by replacing dynamic values
fn normalize_chat_completion_response(mut json: Value, normalize_message_content: bool) -> String {
    // Replace `content`
    if normalize_message_content
        && let Some(choices) = json.get_mut("choices").and_then(|c| c.as_array_mut())
    {
        for choice in choices {
            if let Some(message) = choice.get_mut("message")
                && let Some(content) = message.get_mut("content")
            {
                *content = json!("content_val");
            }
        }
    }

    if let Some(created) = json.get_mut("created") {
        *created = json!("created_val");
    }

    // Replace `completion_tokens`, `prompt_tokens`, and `total_tokens` fields in `usage`
    if let Some(usage) = json.get_mut("usage") {
        if let Some(completion_tokens) = usage.get_mut("completion_tokens") {
            *completion_tokens = json!("completion_tokens_val");
        }
        if let Some(completion_tokens_details) = usage.get_mut("completion_tokens_details") {
            *completion_tokens_details = json!("completion_tokens_details_val");
        }
        if let Some(prompt_tokens_details) = usage.get_mut("prompt_tokens_details") {
            *prompt_tokens_details = json!("prompt_tokens_details_val");
        }
        if let Some(prompt_tokens) = usage.get_mut("prompt_tokens") {
            *prompt_tokens = json!("prompt_tokens_val");
        }
        if let Some(total_tokens) = usage.get_mut("total_tokens") {
            *total_tokens = json!("total_tokens_val");
        }
    }

    if let Some(system_fingerprint) = json.get_mut("system_fingerprint") {
        *system_fingerprint = json!("system_fingerprint_val");
    }

    if let Some(id) = json.get_mut("id") {
        *id = json!("id_val");
    }

    sort_json_keys(&mut json);

    serde_json::to_string_pretty(&json).unwrap_or_default()
}

/// Sorts the keys of a JSON object in place for consistent snapshot testing
pub(crate) fn sort_json_keys(value: &mut Value) {
    match value {
        Value::Object(map) => {
            let mut sorted_map = serde_json::Map::new();
            let mut keys: Vec<_> = map.keys().cloned().collect();
            keys.sort();

            for key in keys {
                if let Some(mut val) = map.remove(&key) {
                    sort_json_keys(&mut val); // Recurse into nested objects
                    sorted_map.insert(key, val);
                }
            }

            *map = sorted_map;
        }
        Value::Array(array) => {
            for element in array.iter_mut() {
                sort_json_keys(element);
            }
        }
        _ => {}
    }
}

pub async fn send_embeddings_request(
    base_url: &str,
    model: &str,
    input: EmbeddingInput,
    // The format to return the embeddings in. Can be either `float` or [`base64`](https://pypi.org/project/pybase64/). Defaults to float
    encoding_format: Option<&str>,
    // OpenAI only: A unique identifier representing your end-user, [Learn more](https://platform.openai.com/docs/usage-policies/end-user-ids).
    user: Option<&str>,
    // The number of dimensions the resulting output embeddings should have. Only supported in `text-embedding-3` and later models.
    dimensions: Option<u32>,
) -> Result<Value, reqwest::Error> {
    let mut request_body = json!({
        "model": model,
        "input": input,
    });

    if let Some(ef) = encoding_format {
        request_body["encoding_format"] = json!(ef);
    }

    if let Some(u) = user {
        request_body["user"] = Value::String(u.to_string());
    }

    if let Some(d) = dimensions {
        request_body["dimensions"] = json!(d);
    }

    let response = Client::new()
        .post(format!("{base_url}/v1/embeddings"))
        .header("Content-Type", "application/json")
        .json(&request_body)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;

    Ok(response)
}

async fn send_chat_completions_request(
    base_url: &str,
    messages: Vec<(String, String)>,
    model: &str,
    stream: bool,
) -> Result<Value, reqwest::Error> {
    let request_body = json!({
        "messages": messages.iter().map(|(role, content)| {
            json!({
                "role": role,
                "content": content,
            })
        }).collect::<Vec<_>>(),
        "model": model,
        "stream": stream,
    });

    let response = Client::new()
        .post(format!("{base_url}/v1/chat/completions"))
        .header("Content-Type", "application/json")
        .json(&request_body)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;

    Ok(response)
}

/// Generic function to send a POST request, returning the response as a String.
pub async fn http_post(url: &str, body: &str, headers: HeaderMap) -> Result<String, anyhow::Error> {
    let response = Client::new()
        .post(url)
        .headers(headers)
        .body(body.to_string())
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("Request error: {e}"))?;

    if !response.status().is_success() {
        let status = response.status();
        let message = response
            .text()
            .await
            .unwrap_or_else(|_| "No error message".to_string());
        return Err(anyhow::anyhow!("HTTP error: {status} - {message}"));
    }

    response
        .text()
        .await
        .map_err(|e| anyhow::anyhow!("Error reading response body: {e}")) // Map body read error to anyhow
}

pub async fn http_get(url: &str, headers: HeaderMap) -> Result<Value, anyhow::Error> {
    let response = Client::new()
        .get(url)
        .headers(headers)
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("Request error: {e}"))?;

    if !response.status().is_success() {
        let status = response.status();
        let message = response
            .text()
            .await
            .unwrap_or_else(|_| "No error message".to_string());
        return Err(anyhow::anyhow!("HTTP error: {status} - {message}"));
    }

    response
        .json::<Value>()
        .await
        .map_err(|e| anyhow::anyhow!("Error reading response body: {e}"))
}

/// Returns a human-readable representation of the SQL query result against a [`Runtime`].
async fn sql_to_display(
    rt: &Arc<Runtime>,
    query: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let data = rt
        .datafusion()
        .query_builder(query)
        .build()
        .run()
        .await
        .boxed()?
        .data
        .try_collect::<Vec<_>>()
        .await
        .boxed()?;
    pretty_format_batches(&data).map(|d| format!("{d}")).boxed()
}

#[expect(clippy::expect_used)]
async fn sql_to_single_json_value(rt: &Arc<Runtime>, query: &str) -> Value {
    let data = rt
        .datafusion()
        .query_builder(query)
        .build()
        .run()
        .await
        .boxed()
        .expect("Failed to collect data")
        .data
        .try_collect::<Vec<_>>()
        .await
        .boxed()
        .expect("Failed to collect data");
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].columns().len(), 1);
    serde_json::from_str(
        data[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("column is a StringArray")
            .value(0),
    )
    .expect("value is a JSON string")
}

async fn get_params_with_secrets_value(
    params: &HashMap<String, Value>,
    rt: &Runtime,
) -> HashMap<String, SecretString> {
    let params = params
        .clone()
        .iter()
        .map(|(k, v)| {
            let k = k.clone();
            match v.as_str() {
                Some(s) => (k, s.to_string()),
                None => (k, v.to_string()),
            }
        })
        .collect::<HashMap<_, _>>();

    get_params_with_secrets(rt.secrets(), &params).await
}

pub(crate) fn get_anthropic_model(
    model: impl Into<String>,
    name: impl Into<String>,
) -> spicepod::component::model::Model {
    let mut model =
        spicepod::component::model::Model::new(format!("anthropic:{}", model.into()), name);
    model
        .params
        .extend(crate::utils::anthropic_credential_params());
    model
}

pub(crate) fn get_xai_model(
    model: impl Into<String>,
    name: impl Into<String>,
) -> spicepod::component::model::Model {
    let mut model = spicepod::component::model::Model::new(format!("xai:{}", model.into()), name);
    model.params.insert(
        "xai_api_key".to_string(),
        "${ secrets:SPICE_XAI_API_KEY }".into(),
    );
    model
}

pub(crate) fn get_local_model(
    hf_model: impl Into<String>,
    model_type: impl Into<String>,
    name: impl Into<String>,
) -> spicepod::component::model::Model {
    let mut model = spicepod::component::model::Model::new(
        format!("huggingface:huggingface.co/{}", hf_model.into()),
        name,
    );
    model
        .params
        .insert("model_type".to_string(), model_type.into().into());
    model
        .params
        .insert("hf_max_completion_tokens".to_string(), 4.into());
    // Local models don't require HF token for public models like Phi
    model
}
