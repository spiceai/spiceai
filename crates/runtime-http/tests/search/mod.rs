/*
Copyright 2025 The Spice.ai OSS Authors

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

//! Search integration tests for Spice runtime.
//!
//! Each test function runs a single configured `spicepod.yaml` and a single data source. Spice runtime configurations
//! are defined in YAML, and test functions are generated (at `build.rs`, into `generated_search_tests.rs`) for all
//!  combinations of:
//!   - Acceleration, in `acceleration.yaml`
//!   - Vector Store, in `vector_store.yaml`
//!
//! In combination with, for each source of data (currently only `./megascience`):
//!   - Search tables, in `megascience/tables.yaml`. Either a [`spicepod::component::View`] or
//!     [`spicepod::component::Dataset`] component. A data source might require multiple (e.g. a view atop a dataset),
//!     but tests are run on one table (`.[].table_name` in YAML).
//!   - Column configurations, in `megascience/columns.yaml`.
//!   - Test cases, in `megascience/tests.yaml`
//!
//! All tests are run only with the `extended_tests` feature flag.

use anyhow::Context;
use app::{App, AppBuilder};
use futures::TryStreamExt;
use http::{
    HeaderValue,
    header::{ACCEPT, CONTENT_TYPE},
};
use reqwest::header::HeaderMap;
use rstest::rstest;
use runtime::{Runtime, auth::EndpointAuth, config::Config};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use spicepod::{
    acceleration::{Acceleration, Mode, ZeroResultsAction},
    component::embeddings::Embeddings,
    component::runtime::{Runtime as SpicepodRuntime, RuntimeState},
    fts::FtsStore,
    param::ParamValue,
    vector::VectorStore,
};
use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::HashMap,
    fmt::{self, Display},
    hash::{DefaultHasher, Hash, Hasher},
    sync::Arc,
};

use super::models::sort_json_keys;
#[cfg(feature = "s3_vectors")]
use crate::search::s3_vectors::prepare_for_aws_tests;
#[cfg(feature = "s3_vectors")]
use crate::utils::verify_env_secret_exists;
use crate::{
    DEFAULT_TRACING_MODELS, configure_test_datafusion, init_tracing,
    models::{create_api_bindings_config, http_post, search::replace_s3_vector_index_names},
    search::tables::{SearchTable, enrich_table},
    utils::{
        init_tracing_with_task_history, register_test_connectors, runtime_ready_check,
        test_request_context,
    },
};

mod elasticsearch;
pub mod megascience;
#[cfg(feature = "s3_vectors")]
mod s3_vectors;
mod sidecar;
mod tables;

#[derive(Clone, Serialize, Debug, Deserialize)]
#[serde(untagged)]
pub enum SearchTestType {
    Sql(String),
    Http(serde_json::Value),
}

impl Display for SearchTestType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SearchTestType::Http(value) => write!(f, "{value}"),
            SearchTestType::Sql(query) => write!(f, "{query}"),
        }
    }
}

#[derive(Clone, Serialize, Debug, Deserialize)]
pub struct SearchTestCase {
    pub name: String,

    #[serde(rename = "input")]
    pub body: SearchTestType,

    #[serde(default)]
    pub should_fail: bool,
    #[serde(default)]
    pub skip: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum AccelerationOptions {
    NoAcceleration,
    CayenneMemory,
    Cayenne,
    /// Cayenne acceleration with `on_zero_results: use_source`, so a warm search
    /// tier that returns nothing falls through to the external vector engine index.
    CayenneWithZeroResults,
    /// Cayenne file mode with `runtime.params.cayenne_vnext: enabled`, so the dataset is on the
    /// object-native metastore in a local `runtime.state.location`.
    CayenneVnext,
}

impl fmt::Display for AccelerationOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            AccelerationOptions::NoAcceleration => "no_acceleration",
            AccelerationOptions::CayenneMemory => "cayenne_memory",
            AccelerationOptions::Cayenne => "cayenne",
            AccelerationOptions::CayenneWithZeroResults => "cayenne_with_zero_results",
            AccelerationOptions::CayenneVnext => "cayenne_vnext",
        };
        write!(f, "{s}")
    }
}

impl AccelerationOptions {
    /// Converts to Spicepod [`Acceleration`] configuration.
    ///
    /// `unique_id` enables accelerations to set unique filepaths, when needed. `table_name` is the
    /// accelerated dataset name, used to build `refresh_sql` for the zero-results fallback variant.
    fn to_acceleration(&self, unique_id: &str, table_name: &str) -> Acceleration {
        match self {
            AccelerationOptions::NoAcceleration => Acceleration {
                enabled: false,
                ..Default::default()
            },
            AccelerationOptions::CayenneMemory => Acceleration {
                enabled: true,
                engine: Some("cayenne".to_string()),
                ..Default::default()
            },
            // Under `cayenne_vnext` the data files go to `runtime.state.location`, which
            // `runtime` sets per permutation; `cayenne_file_path` would be ignored.
            AccelerationOptions::CayenneVnext => Acceleration {
                enabled: true,
                engine: Some("cayenne".to_string()),
                mode: Mode::File,
                ..Default::default()
            },
            AccelerationOptions::Cayenne | AccelerationOptions::CayenneWithZeroResults => {
                let with_zero_results = matches!(self, AccelerationOptions::CayenneWithZeroResults);
                Acceleration {
                    enabled: true,
                    engine: Some("cayenne".to_string()),
                    mode: Mode::File,
                    // `CayenneWithZeroResults` opts the warm tier into falling through to the
                    // external vector engine index when it returns no results, and refreshes zero
                    // rows so the warm tier stays empty and every search takes that fallback path.
                    on_zero_results: if with_zero_results {
                        ZeroResultsAction::UseSource
                    } else {
                        ZeroResultsAction::default()
                    },
                    refresh_sql: with_zero_results
                        .then(|| format!("SELECT * FROM {table_name} LIMIT 0")),
                    params: Some(spicepod::param::Params::from_string_map(HashMap::from([
                        (
                            "cayenne_metadata_dir".to_string(),
                            format!(".spice/metadata/cayenne_acceleration_{unique_id}/"),
                        ),
                        (
                            "cayenne_file_path".to_string(),
                            format!(".spice/data/cayenne_acceleration_{unique_id}/"),
                        ),
                    ]))),
                    ..Default::default()
                }
            }
        }
    }
}

impl AccelerationOptions {
    /// The Spicepod runtime config this option needs, if any.
    ///
    /// `CayenneVnext` gets its own state location: permutations run in parallel in one process,
    /// and two runtimes must not share one object-native metastore.
    fn spicepod_runtime(&self, unique_id: &str) -> Option<SpicepodRuntime> {
        match self {
            AccelerationOptions::CayenneVnext => Some(SpicepodRuntime {
                params: HashMap::from([("cayenne_vnext".to_string(), "enabled".to_string())]),
                state: Some(RuntimeState {
                    location: format!(
                        "file://{}/cayenne_vnext_state_{unique_id}/",
                        runtime::spice_data_base_path()
                    ),
                    params: None,
                }),
                ..SpicepodRuntime::default()
            }),
            _ => None,
        }
    }
}

/// Name of the environment variable holding the ARN of the long-lived, pre-seeded S3 Vectors index
/// that [`VectorEngineOptions::S3VectorsFallback`] targets.
///
/// The index must be created and populated out of band (the zero-row acceleration writes nothing),
/// and it is referenced by ARN precisely because an ARN-identified index is never created or
/// written to by the runtime — so the persisted vectors survive across runs for the warm-tier
/// fallback to read.
const S3_VECTORS_FALLBACK_ARN_ENV: &str = "AWS_S3_VECTORS_FALLBACK_INDEX_ARN";

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum VectorEngineOptions {
    NoVectorEngine,
    S3Vectors,
    /// S3 Vectors backed by a long-lived, never-deleted index, used to exercise the warm-tier
    /// fallback path: when the warm tier is empty, searches fall through to this persisted index.
    S3VectorsFallback,
}

impl fmt::Display for VectorEngineOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            VectorEngineOptions::NoVectorEngine => "no_vector_engine",
            VectorEngineOptions::S3Vectors => "s3_vectors",
            VectorEngineOptions::S3VectorsFallback => "s3_vectors_fallback",
        };
        write!(f, "{s}")
    }
}

impl VectorEngineOptions {
    fn to_vector_store(&self) -> VectorStore {
        match self {
            VectorEngineOptions::NoVectorEngine => VectorStore {
                enabled: false,
                ..Default::default()
            },
            VectorEngineOptions::S3Vectors | VectorEngineOptions::S3VectorsFallback => {
                let mut params = HashMap::from([
                    ("s3_vectors_aws_region".to_string(), "us-east-2".to_string()),
                    (
                        "s3_vectors_aws_access_key_id".to_string(),
                        "${ env:AWS_S3_VECTORS_KEY }".to_string(),
                    ),
                    (
                        "s3_vectors_aws_secret_access_key".to_string(),
                        "${ env:AWS_S3_VECTORS_SECRET }".to_string(),
                    ),
                ]);
                params.extend(crate::utils::aws_session_token_param(
                    "s3_vectors_aws_session_token",
                    "AWS_S3_VECTORS_SESSION_TOKEN",
                ));
                match self {
                    // The fallback engine targets a pre-seeded index by ARN. `s3_vectors_arn` is
                    // mutually exclusive with `s3_vectors_bucket`/`s3_vectors_index`, and an
                    // ARN-identified index is never created or written to by the runtime — so the
                    // zero-row acceleration leaves the persisted vectors intact to fall back on.
                    VectorEngineOptions::S3VectorsFallback => {
                        params.insert(
                            "s3_vectors_arn".to_string(),
                            format!("${{ env:{S3_VECTORS_FALLBACK_ARN_ENV} }}"),
                        );
                    }
                    // The per-permutation index name is injected by the caller
                    // (`test_megascience_permutations`); only the bucket is fixed here.
                    _ => {
                        params.insert(
                            "s3_vectors_bucket".to_string(),
                            "spice-ci-tests-s3-vectors".to_string(),
                        );
                    }
                }
                VectorStore {
                    enabled: true,
                    engine: Some("s3_vectors".to_string()),
                    params: Some(spicepod::param::Params::from_string_map(params)),
                    ..Default::default()
                }
            }
        }
    }
}

enum TextEngineOptions {
    NoTextEngine,
    Elasticsearch,
}

impl fmt::Display for TextEngineOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            TextEngineOptions::NoTextEngine => "no_text_engine",
            TextEngineOptions::Elasticsearch => "elasticsearch",
        };
        write!(f, "{s}")
    }
}

impl TextEngineOptions {
    /// Build an [`FtsStore`] pointing at `endpoint`.
    ///
    /// Pass the actual container endpoint (e.g. `http://localhost:19200`) for
    /// local Docker runs, or the CI service endpoint for CI.
    fn to_fts_store(&self, endpoint: &str) -> Option<FtsStore> {
        match self {
            TextEngineOptions::NoTextEngine => None,
            TextEngineOptions::Elasticsearch => Some(FtsStore {
                enabled: true,
                engine: Some("elasticsearch".to_string()),
                params: Some(spicepod::param::Params::from_string_map(
                    std::collections::HashMap::from([(
                        "endpoint".to_string(),
                        endpoint.to_string(),
                    )]),
                )),
            }),
        }
    }
}

enum EmbeddingModels {
    Model2Vec8m,
    Model2Vec,
}

impl EmbeddingModels {
    fn all() -> Vec<Self> {
        vec![EmbeddingModels::Model2Vec8m, EmbeddingModels::Model2Vec]
    }
    fn to_app_embedding(&self) -> Embeddings {
        match self {
            EmbeddingModels::Model2Vec8m => {
                Embeddings::new("model2vec:minishlab/potion-base-8M", "openai_embeddings")
            }
            EmbeddingModels::Model2Vec => {
                Embeddings::new("model2vec:minishlab/potion-base-2M", "hf_minilm")
            }
        }
    }
}

#[rstest]
#[tokio::test]
#[cfg_attr(
    not(feature = "extended_tests"),
    ignore = "Extended test - run with --features extended_tests"
)]
async fn test_megascience_permutations(
    #[values(
        VectorEngineOptions::NoVectorEngine,
        VectorEngineOptions::S3Vectors,
        VectorEngineOptions::S3VectorsFallback
    )]
    vector_engine: VectorEngineOptions,
    #[values(TextEngineOptions::NoTextEngine, TextEngineOptions::Elasticsearch)]
    text_engine: TextEngineOptions,
    #[values(
        AccelerationOptions::NoAcceleration,
        AccelerationOptions::CayenneMemory,
        AccelerationOptions::Cayenne,
        AccelerationOptions::CayenneWithZeroResults,
        AccelerationOptions::CayenneVnext
    )]
    acceleration_opt: AccelerationOptions,
    #[values(
        megascience::TableOptions::Dataset,
        megascience::TableOptions::ViewUnionAllJoin
    )]
    table_option: megascience::TableOptions,

    #[values(
        megascience::ColumnConfigOptions::Basic,
        megascience::ColumnConfigOptions::MultiColumn,
        megascience::ColumnConfigOptions::HybridSingleColumn,
        megascience::ColumnConfigOptions::HybridMultipleColumn,
        megascience::ColumnConfigOptions::TextSearch,
        megascience::ColumnConfigOptions::MultiTextColumn,
        megascience::ColumnConfigOptions::TextSearchMetadata,
        megascience::ColumnConfigOptions::MultiEmbeddings,
        megascience::ColumnConfigOptions::VectorSearchMetadata
    )]
    column_config: megascience::ColumnConfigOptions,
) {
    use runtime::spice_data_base_path;

    let slug = format!(
        "{acceleration_opt}-{vector_engine}-{text_engine}-{table_option}-{column_config}_megascience"
    );
    if let Err(e) = validate_combination(
        &vector_engine,
        &text_engine,
        &acceleration_opt,
        &table_option,
        &column_config,
    ) {
        tracing::info!("Skipping test {slug}. {e}");
        return;
    }

    let columns = column_config.to_columns();

    // use some hash of slug
    let mut z = DefaultHasher::new();
    slug.hash(&mut z);
    std::fs::create_dir_all(spice_data_base_path()).expect("failed to create spice data base path");
    let unique_id = z.finish().to_string();
    let acceleration =
        acceleration_opt.to_acceleration(&unique_id, table_option.table_to_search_on());

    let mut app = AppBuilder::new(slug);
    if let Some(runtime) = acceleration_opt.spicepod_runtime(&unique_id) {
        app = app.with_runtime(runtime);
    }
    let (views, datasets) = table_option.to_tables();

    // Prepare vector store for AWS tests if needed.
    let mut vector_store = vector_engine.to_vector_store();

    // Give the (non-fallback) S3 Vectors engine a unique per-permutation index name so parallel
    // runs don't clobber each other. The fallback engine deliberately keeps the ARN-identified,
    // long-lived index it set in `to_vector_store`, so a prior run's vectors remain to fall back to.
    // S3 Vectors index names allow lowercase letters, digits, hyphens and dots, not underscores.
    if matches!(vector_engine, VectorEngineOptions::S3Vectors)
        && let Some(params) = vector_store.params.as_mut()
    {
        params.data.insert(
            "s3_vectors_index".to_string(),
            ParamValue::String(format!(
                "{}-{}-{}-{}",
                acceleration_opt.to_string().replace('_', "-"),
                table_option.to_string().replace('_', "-"),
                column_config.to_string().replace('_', "-"),
                rand::random::<u8>() % 11
            )),
        );
    }
    // The fallback engine reads a pre-seeded index identified by ARN. Fail fast with an actionable
    // message if that ARN wasn't supplied, rather than surfacing an opaque secret-resolution error
    // once the runtime tries to load the vector store.
    #[cfg(feature = "s3_vectors")]
    if matches!(vector_engine, VectorEngineOptions::S3VectorsFallback) {
        verify_env_secret_exists(S3_VECTORS_FALLBACK_ARN_ENV)
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "S3VectorsFallback requires the {S3_VECTORS_FALLBACK_ARN_ENV} environment variable to point at a pre-seeded S3 Vectors index ARN: {e}"
                )
            });
    }
    // The fallback engine reuses a long-lived index across runs, so it is never pre-deleted;
    // every other engine starts each test from a clean index.
    #[cfg(feature = "s3_vectors")]
    prepare_for_aws_tests(
        &vector_store,
        vector_store.enabled && !matches!(vector_engine, VectorEngineOptions::S3VectorsFallback),
    )
    .await
    .expect("could not prepare vector store for tests");

    // Start Elasticsearch Docker container if needed, and get the endpoint URL.
    // The container is kept alive for the duration of the test then dropped.
    let _es_container;
    let es_endpoint: String;
    if matches!(text_engine, TextEngineOptions::Elasticsearch) {
        let container = elasticsearch::start_elasticsearch_docker_container()
            .await
            .expect("failed to start Elasticsearch Docker container");
        let port = container
            .host_port(9200)
            .expect("Elasticsearch container must publish TCP port 9200");
        es_endpoint = elasticsearch::elasticsearch_endpoint(port);
        _es_container = Some(container);
    } else {
        es_endpoint = String::new();
        _es_container = None;
    }

    // Build the FTS store, injecting the live endpoint and a unique per-combination index name.
    let mut fts_store = text_engine.to_fts_store(&es_endpoint);
    if let Some(fts) = fts_store.as_mut()
        && fts.engine.as_deref() == Some("elasticsearch")
    {
        let params = fts
            .params
            .get_or_insert_with(spicepod::param::Params::default);
        // Unique index name per permutation so parallel runs don't clobber each other.
        params.data.insert(
            "index".to_string(),
            ParamValue::String(format!(
                "{}-{}-{}-{}",
                acceleration_opt,
                table_option.to_string().replace('_', "-"),
                column_config.to_string().replace('_', "-"),
                rand::random::<u8>() % 11
            )),
        );
    }

    let (views, datasets) = enrich_table(
        SearchTable {
            table_name: table_option.table_to_search_on().to_string(),
            datasets,
            views,
        },
        columns,
        Some(vector_store),
        fts_store.as_ref(),
        &acceleration,
    );

    for model in EmbeddingModels::all() {
        app = app.with_embedding(model.to_app_embedding());
    }

    for ds in datasets {
        app = app.with_dataset(ds);
    }

    for v in views {
        app = app.with_view(v);
    }

    run_search(
        app.build(),
        megascience::TestCases::all()
            .into_iter()
            .map(|tc| SearchTestCase {
                name: format!("{tc}"),
                body: tc.to_input(),
                should_fail: false,
                skip: false,
            })
            .collect(),
    )
    .await
    .expect("failed to run search tests");
}

fn validate_combination(
    vector_engine: &VectorEngineOptions,
    text_engine: &TextEngineOptions,
    acceleration_opt: &AccelerationOptions,
    table_option: &megascience::TableOptions,
    column_config: &megascience::ColumnConfigOptions,
) -> Result<(), String> {
    // The warm-tier fallback path is exercised by exactly one pairing: `CayenneWithZeroResults`
    // acceleration (an enabled warm tier whose `on_zero_results` falls through) over the
    // `S3VectorsFallback` engine (a long-lived index that survives across runs, so the fallback has
    // data to return). Bind the two to each other, and to a single table/column/text combination,
    // so the pairing stays one deterministic permutation.
    let fallback_acceleration = matches!(
        acceleration_opt,
        AccelerationOptions::CayenneWithZeroResults
    );
    let fallback_vector = matches!(vector_engine, VectorEngineOptions::S3VectorsFallback);
    if fallback_acceleration || fallback_vector {
        if fallback_acceleration != fallback_vector {
            return Err(
                "CayenneWithZeroResults and S3VectorsFallback are only tested together".to_string(),
            );
        }
        if !matches!(table_option, megascience::TableOptions::Dataset)
            || !matches!(column_config, megascience::ColumnConfigOptions::Basic)
            || !matches!(text_engine, TextEngineOptions::NoTextEngine)
        {
            return Err(
                "S3 Vectors fallback is tested only on the dataset/basic/no-text-engine combination"
                    .to_string(),
            );
        }
        return Ok(());
    }

    if matches!(
        (&table_option, &acceleration_opt),
        (
            megascience::TableOptions::ViewUnionAllJoin,
            AccelerationOptions::NoAcceleration
        )
    ) {
        return Err("Cannot have view with no acceleration".to_string());
    }
    if matches!(&acceleration_opt, AccelerationOptions::NoAcceleration) && column_config.is_fts() {
        return Err("Cannot have hybrid column with no acceleration".to_string());
    }
    if matches!(text_engine, TextEngineOptions::Elasticsearch) && !column_config.is_fts() {
        return Err(
            "Elasticsearch text engine only applies to FTS column configurations".to_string(),
        );
    }
    if matches!(&vector_engine, VectorEngineOptions::S3Vectors)
        && !matches!(
            (&table_option, &acceleration_opt),
            (
                megascience::TableOptions::Dataset,
                AccelerationOptions::CayenneMemory | AccelerationOptions::Cayenne
            )
        )
    {
        return Err("S3 Vectors on reduced set of combinations".to_string());
    }
    if matches!(text_engine, TextEngineOptions::Elasticsearch) {
        if cfg!(not(feature = "elasticsearch")) {
            return Err(
                "Elasticsearch text engine tests require the elasticsearch feature".to_string(),
            );
        }
        if !column_config.is_fts() {
            return Err("Elasticsearch text engine tests require full-text columns".to_string());
        }
        if !matches!(table_option, megascience::TableOptions::Dataset) {
            return Err("Elasticsearch text engine tests are limited to datasets".to_string());
        }
        if std::env::var("ELASTICSEARCH_URL").is_err() {
            return Err("Elasticsearch text engine tests require ELASTICSEARCH_URL".to_string());
        }
    }
    Ok(())
}

async fn http_sql(base_url: &str, sql: &str) -> Result<Value, anyhow::Error> {
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));

    let response_str = http_post(&format!("{base_url}/v1/sql").to_string(), sql, headers).await?;
    serde_json::from_str(&response_str)
        .map_err(|e| anyhow::anyhow!("Failed to parse 'v1/sql' HTTP response: {e}"))
}

pub async fn run_search_test(
    app_name: &String,
    base_url: &str,
    ts: &SearchTestCase,
    extra_headers: Option<HeaderMap>,
    should_fail: bool,
) -> Result<(), anyhow::Error> {
    tracing::info!("Running test cases {}", ts.name);

    // Call /v1/search, check response
    let mut headers = HeaderMap::new();
    headers.extend(extra_headers.unwrap_or_default());

    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let resp = http_post(
        &format!("{base_url}/v1/search").to_string(),
        &ts.body.to_string(),
        headers,
    )
    .await;

    if should_fail {
        if resp.is_ok() {
            return Err(anyhow::anyhow!(format!(
                "Test {} was expected to fail but succeeded",
                ts.name
            )));
        }

        let err = resp.err().context("Test was expected to fail")?;
        insta::assert_snapshot!(
            format!("{app_name}_{}_error_response", ts.name),
            err.to_string()
        );
        return Ok(());
    }

    let resp = serde_json::from_str(&resp?).context("Failed to parse HTTP response")?;
    insta::assert_snapshot!(
        format!("{app_name}_{}_response", ts.name),
        normalize_search_response(resp)
    );

    Ok(())
}

/// Normalizes vector similarity search response for consistent snapshot testing by replacing dynamic
/// values such as duration with placeholder.
fn normalize_search_response(mut json: Value) -> String {
    if let Some(duration) = json.get_mut("duration_ms") {
        *duration = json!("duration_ms_val");
    }
    // JSON object members are unordered, so sort every object's keys before the tie-break below
    // compares them: equal scores then order the same way whatever order the server writes a
    // result's members in.
    sort_json_keys(&mut json);
    if let Some(matches) = json.get_mut("results").and_then(|m| m.as_array_mut()) {
        // To avoid inconsistent snapshots when scores are equal (common when using RRF),
        // we also order based on primary key.
        matches.sort_by(|a, b| {
            let Some(Value::Number(num_a)) = a.get("_score") else {
                return Ordering::Greater;
            };
            let Some(score_a) = num_a.as_f64() else {
                return Ordering::Greater;
            };
            let Some(Value::Number(num_b)) = b.get("_score") else {
                return Ordering::Less;
            };
            let Some(score_b) = num_b.as_f64() else {
                return Ordering::Less;
            };

            // Opposite because we want to order descendingly
            if score_a > score_b {
                return Ordering::Less;
            } else if score_a < score_b {
                return Ordering::Greater;
            }

            let Some(Value::Object(a_pks)) = a.get("primary_key") else {
                return Ordering::Equal;
            };
            let Some(Value::Object(b_pks)) = b.get("primary_key") else {
                return Ordering::Equal;
            };
            format!("{b_pks:?}").cmp(&format!("{a_pks:?}"))
        });
        for m in matches {
            if let Some(obj) = m.as_object_mut()
                && let Some(Value::Number(n)) = obj.get("_score")
                && let Some(score) = n.as_f64()
            {
                let truncated = (100.0 * score).trunc() / 100.0;
                obj.insert(
                    "_score".to_string(),
                    Value::String(format!("{truncated:.2}")),
                );
            }
        }
    }

    sort_json_keys(&mut json);

    serde_json::to_string_pretty(&json).unwrap_or_default()
}

// JSON object members are unordered, so results with equal scores must come out of the
// normalizer in the same order whatever order the response lists each `primary_key`'s members in.
// The ids and questions sort in opposite orders, so a tie-break that reads the members as written
// gives a different order for a different member order.
#[test]
fn normalized_search_tie_order_ignores_primary_key_member_order() {
    let result = |id: u64, question: &str, id_first: bool| -> String {
        let primary_key = if id_first {
            format!(r#"{{"id":{id},"question":"{question}"}}"#)
        } else {
            format!(r#"{{"question":"{question}","id":{id}}}"#)
        };
        format!(
            r#"{{"_score":0.5,"dataset":"qs","matches":{{"answer":["a{id}"]}},"primary_key":{primary_key}}}"#
        )
    };

    // Every member order for each result, with the results in either order.
    let mut normalized = std::collections::BTreeSet::new();
    for first_id_first in [true, false] {
        for second_id_first in [true, false] {
            let first = result(821, "a question", first_id_first);
            let second = result(449, "z question", second_id_first);
            for results in [format!("{first},{second}"), format!("{second},{first}")] {
                let response: Value =
                    serde_json::from_str(&format!(r#"{{"duration_ms":1,"results":[{results}]}}"#))
                        .expect("response is valid JSON");
                normalized.insert(normalize_search_response(response));
            }
        }
    }

    assert_eq!(
        normalized.len(),
        1,
        "the tie order depends on the primary_key member order: {normalized:#?}"
    );
    let response: Value =
        serde_json::from_str(normalized.first().expect("one normalized response"))
            .expect("normalized response is valid JSON");
    let keys: Vec<(Value, Value)> = response["results"]
        .as_array()
        .expect("normalized response has a results array")
        .iter()
        .map(|result| {
            (
                result["primary_key"]["id"].clone(),
                result["_score"].clone(),
            )
        })
        .collect();
    // Ties order by primary key, descending, comparing the key's members by name (`id` first);
    // each score is written with two decimals.
    assert_eq!(
        keys,
        vec![(json!(821), json!("0.50")), (json!(449), json!("0.50"))]
    );
}

pub async fn start_app(app: App) -> Result<Config, anyhow::Error> {
    register_test_connectors().await;
    configure_test_datafusion();
    let api_config = create_api_bindings_config();
    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );

    let _ = init_tracing_with_task_history(DEFAULT_TRACING_MODELS, &rt);

    let rt_ref_copy = Arc::clone(&rt);
    let api_config_clone = api_config.clone();
    tokio::spawn(async move {
        Box::pin(rt_ref_copy.start_servers(api_config_clone, None, EndpointAuth::no_auth())).await
    });

    tokio::select! {
        () = tokio::time::sleep(std::time::Duration::from_mins(2)) => {
            return Err(anyhow::anyhow!("Timed out waiting for components to load"));
        }
        () = Arc::clone(&rt).load_components() => {}
    }

    runtime_ready_check(&rt).await;

    Ok(api_config)
}

// if `explain_sql`, for any [`SearchTestCase`] that is [`SearchTestType::Sql`], a snapshot will be taken of the associated explain query.
pub(crate) async fn run_search(
    app: App,
    test_cases: Vec<SearchTestCase>,
) -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            let app_name = app.name.clone();
            let api_config = start_app(app).await?;
            let http_base_url = format!("http://{}", api_config.http_bind_address);
            let client = spiceai::ClientBuilder::new()
                .flight_url(format!("http://{}", api_config.flight_bind_address).as_str())
                .http_url(http_base_url.as_str())
                .build()
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "Failed to build Spice client with flight address: 'http://{}'",
                        api_config.flight_bind_address
                    )
                });

            for ts in test_cases {
                if ts.skip {
                    tracing::info!("Skipping test {}", ts.name);
                    continue;
                }

                match ts.body {
                    SearchTestType::Http(_) => {
                        run_search_test(
                            &app_name,
                            http_base_url.as_str(),
                            &ts,
                            None,
                            ts.should_fail,
                        )
                        .await?;
                    }
                    SearchTestType::Sql(sql) => {
                        let test_name = ts.name.clone();
                        let resp = http_sql(http_base_url.as_str(), &sql).await;
                        if ts.should_fail {
                            if resp.is_ok() {
                                return Err(anyhow::anyhow!(format!(
                                    "Test {test_name} was expected to fail but succeeded",
                                )));
                            }

                            let err = resp.err().context("Test was expected to fail")?;
                            insta::assert_snapshot!(
                                format!("{app_name}_{test_name}_error_response"),
                                err.to_string()
                            );
                            continue;
                        }
                        let resp = match resp {
                            Ok(v) => v,
                            Err(e) => Value::String(e.to_string()),
                        };
                        insta::with_settings!({
                            omit_expression => true,
                            description => sql.clone()
                        }, {
                            insta::assert_json_snapshot!(format!("{app_name}_{test_name}"), resp);
                        });

                        // This is okay to fail. Some times SQL plans cannot be prepared (e.g. FTS on a vector index).
                        // Do not return error, but snapshot the real error so a future change is tracked.
                        let mut disp =
                            match client.sql(format!("EXPLAIN {sql}").as_str()).await {
                                Ok(stream) => match stream
                                    .try_collect::<Vec<arrow::record_batch::RecordBatch>>()
                                    .await
                                {
                                    Ok(c) => arrow::util::pretty::pretty_format_batches(
                                        &sanitize_cayenne_file_paths_in_batches(&c)?,
                                    )?
                                    .to_string(),
                                    Err(e) => format!("Could not prepare EXPLAIN plan: {e}"),
                                },
                                Err(e) => format!("Could not prepare EXPLAIN plan: {e}"),
                            };
                        disp = sanitize_cayenne_file_paths(&disp);
                        disp = replace_s3_vector_index_names(&disp);
                        insta::with_settings!({
                            omit_expression => true,
                            description => sql
                        }, {
                            insta::assert_snapshot!(format!("{app_name}_{test_name}_explain"), disp);
                        });
                    }
                }
            }
            Ok(())
        })
        .await
}

/// `/v1/search` rejects empty and whitespace-only `text` with HTTP 400 before
/// any dataset or embedding model is loaded.
#[tokio::test]
async fn search_rejects_empty_and_whitespace_text_with_http_400() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    test_request_context()
        .scope(async {
            let api_config = start_app(AppBuilder::new("search_empty_text").build()).await?;
            let base_url = format!("http://{}", api_config.http_bind_address);

            for text in ["", "   ", "\t\n "] {
                let mut headers = HeaderMap::new();
                headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                let err = http_post(
                    &format!("{base_url}/v1/search"),
                    &json!({
                        "datasets": ["products"],
                        "text": text,
                        "limit": 3
                    })
                    .to_string(),
                    headers,
                )
                .await
                .expect_err("empty text must be rejected");
                // Every 400 from `/v1/search` carries a JSON `{"error": ...}` body
                // (`.schema/openapi.json`).
                let message = err.to_string();
                let body = message
                    .strip_prefix("HTTP error: 400 Bad Request - ")
                    .unwrap_or_else(|| panic!("expected a 400 for text={text:?}, got {message}"));
                assert_eq!(
                    serde_json::from_str::<Value>(body).expect("the 400 body is JSON"),
                    json!({"error": "Search text must not be empty"}),
                    "text={text:?}"
                );
            }
            Ok(())
        })
        .await
}

/// `/v1/search` writes each result's composite `primary_key` in the order of its key columns,
/// over HTTP from a running runtime. The key is (question, id): `id` comes first both in the
/// file and by name, so neither the file's column order nor a sort by name passes. Each of the
/// 64 results is its own object, so a per-row hash order passes by chance with odds of 2^-64.
#[tokio::test]
async fn search_writes_each_primary_key_in_key_column_order() -> Result<(), anyhow::Error> {
    const ROWS: usize = 64;
    let _tracing = init_tracing(None);

    let dir = tempfile::tempdir()?;
    let csv = dir.path().join("docs.csv");
    let rows: String = std::iter::once("id,question,answer\n".to_string())
        .chain((0..ROWS).map(|i| format!("{i},q{i},common answer {i}\n")))
        .collect();
    std::fs::write(&csv, rows)?;
    let mut dataset =
        spicepod::component::dataset::Dataset::new(format!("file://{}", csv.display()), "docs");
    dataset.params = Some(spicepod::param::Params::from_string_map(HashMap::from([(
        "file_format".to_string(),
        "csv".to_string(),
    )])));
    dataset.columns = vec![
        spicepod::semantic::Column::new("answer").with_full_text_search(
            spicepod::semantic::FullTextSearchConfig::enabled()
                .with_row_id("question")
                .with_row_id("id"),
        ),
    ];
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Mode::Memory,
        refresh_mode: Some(spicepod::acceleration::RefreshMode::Full),
        ..Acceleration::default()
    });

    test_request_context()
        .scope(async {
            let app = AppBuilder::new("search_primary_key_order")
                .with_dataset(dataset)
                .build();
            let api_config = start_app(app).await?;
            let base_url = format!("http://{}", api_config.http_bind_address);
            let mut headers = HeaderMap::new();
            headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            let body = http_post(
                &format!("{base_url}/v1/search"),
                &json!({"datasets": ["docs"], "text": "common", "limit": ROWS}).to_string(),
                headers,
            )
            .await?;

            // The raw body, not a parsed `Value`, whose maps need not keep the order.
            let results = serde_json::from_str::<Value>(&body)?
                .get("results")
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            assert_eq!(results, ROWS, "{body}");
            for i in 0..ROWS {
                let expected = format!(r#""primary_key":{{"question":"q{i}","id":{i}}}"#);
                assert!(
                    body.contains(&expected),
                    "row {i}: expected {expected} in {body}"
                );
            }
            Ok(())
        })
        .await
}

/// The members of one JSON object, in the order the body lists them. A parsed `Value` would not
/// show the order: its maps need not keep it.
struct Members(Vec<(String, Value)>);

impl Members {
    fn names(&self) -> Vec<&str> {
        self.0.iter().map(|(name, _)| name.as_str()).collect()
    }

    fn get(&self, name: &str) -> Option<&Value> {
        self.0.iter().find(|(n, _)| n == name).map(|(_, v)| v)
    }
}

impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MembersVisitor;

        impl<'de> serde::de::Visitor<'de> for MembersVisitor {
            type Value = Members;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut access: A,
            ) -> Result<Members, A::Error> {
                let mut members = Vec::new();
                while let Some(member) = access.next_entry::<String, Value>()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }

        deserializer.deserialize_map(MembersVisitor)
    }
}

/// One `/v1/search` result, with its objects' members in the order the body lists them.
#[derive(Deserialize)]
struct OrderedMatch {
    matches: Members,
    #[serde(default = "no_members")]
    data: Members,
    primary_key: Members,
}

fn no_members() -> Members {
    Members(Vec::new())
}

#[derive(Deserialize)]
struct OrderedResults {
    results: Vec<OrderedMatch>,
}

/// `/v1/search` writes each result's `matches` in the dataset's column order, the values under
/// each column in the order of the searches that found them (vector search, then full-text
/// search), and `data` in the order the request lists `additional_columns`, over HTTP from a
/// running runtime.
///
/// The dataset's columns are (id, zq, answer, alpha, zeta). `answer` has a chunked vector search
/// and a full-text search, and `zq` a full-text search. The searches run vector first, so the
/// order they find columns in is (answer, zq), which is also name order: only column order gives
/// (zq, answer). The request asks for (zeta, alpha), the reverse of both column and name order.
/// Each row is its own object, so a per-row hash order passes by chance with odds of 2^-32 for
/// the order of `matches` and of `data`, and 2^-28 for the values of `answer`, which both searches
/// find in 28 rows.
///
/// In four rows `answer` lacks the search text, so only the vector search finds it there: a search
/// that does not find a row adds no value, and `answer` holds the chunk alone.
#[tokio::test]
async fn search_writes_data_and_matches_in_column_order() -> Result<(), anyhow::Error> {
    const ROWS: usize = 32;
    let _tracing = init_tracing(None);

    let dir = tempfile::tempdir()?;
    let jsonl = dir.path().join("docs.jsonl");
    let vector_only = |i: usize| i % 8 == 3;
    let answer = |i: usize| {
        let lead = if vector_only(i) { "other" } else { "common" };
        format!("{lead} answer {i} one two three four five six seven eight nine ten eleven twelve")
    };
    let rows = (0..ROWS)
        .map(|i| {
            json!({"id": i, "zq": format!("common question {i}"), "answer": answer(i),
                   "alpha": format!("a{i}"), "zeta": format!("z{i}")})
            .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&jsonl, rows)?;
    let mut dataset =
        spicepod::component::dataset::Dataset::new(format!("file://{}", jsonl.display()), "docs");
    let mut embedding =
        spicepod::semantic::ColumnLevelEmbeddingConfig::model("m2v").with_row_id("id");
    embedding.chunking = Some(spicepod::component::embeddings::EmbeddingChunkConfig {
        enabled: true,
        target_chunk_size: 8,
        overlap_size: 0,
        trim_whitespace: false,
    });
    dataset.columns = vec![
        spicepod::semantic::Column::new("zq").with_full_text_search(
            spicepod::semantic::FullTextSearchConfig::enabled().with_row_id("id"),
        ),
        spicepod::semantic::Column::new("answer")
            .with_embedding(embedding)
            .with_full_text_search(
                spicepod::semantic::FullTextSearchConfig::enabled().with_row_id("id"),
            ),
    ];
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Mode::Memory,
        refresh_mode: Some(spicepod::acceleration::RefreshMode::Full),
        ..Acceleration::default()
    });

    test_request_context()
        .scope(async {
            let app = AppBuilder::new("search_data_and_matches_order")
                .with_embedding(Embeddings::new("model2vec:minishlab/potion-base-2M", "m2v"))
                .with_dataset(dataset)
                .build();
            let api_config = start_app(app).await?;
            let base_url = format!("http://{}", api_config.http_bind_address);
            let mut headers = HeaderMap::new();
            headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            let body = http_post(
                &format!("{base_url}/v1/search"),
                &json!({"datasets": ["docs"], "text": "common", "limit": ROWS,
                        "additional_columns": ["zeta", "alpha"]})
                .to_string(),
                headers,
            )
            .await?;

            let results = serde_json::from_str::<OrderedResults>(&body)
                .with_context(|| format!("the search response parses: {body}"))?
                .results;
            assert_eq!(results.len(), ROWS, "{body}");
            let mut ids = Vec::with_capacity(ROWS);
            for result in &results {
                let id = result
                    .primary_key
                    .get("id")
                    .and_then(Value::as_u64)
                    .with_context(|| format!("a result has an id: {body}"))?;
                let i = usize::try_from(id)?;
                ids.push(i);
                assert_eq!(result.matches.names(), ["zq", "answer"], "row {i}: {body}");
                assert_eq!(
                    result.matches.get("zq"),
                    Some(&json!([format!("common question {i}")])),
                    "row {i}: {body}"
                );
                // The vector search's chunk of the answer, then the full-text search's whole
                // answer, when it found the row.
                let found = result
                    .matches
                    .get("answer")
                    .and_then(Value::as_array)
                    .with_context(|| format!("row {i} has answer matches: {body}"))?;
                if vector_only(i) {
                    assert_eq!(found.len(), 1, "row {i}: {body}");
                } else {
                    assert_eq!(found.len(), 2, "row {i}: {body}");
                    assert_eq!(found[1], json!(answer(i)), "row {i}: {body}");
                }
                let chunk = found[0]
                    .as_str()
                    .with_context(|| format!("row {i}'s chunk is text: {body}"))?;
                assert!(
                    chunk != answer(i)
                        && !chunk.trim().is_empty()
                        && answer(i).contains(chunk.trim()),
                    "row {i}: expected a chunk of {:?} first, got {chunk:?}",
                    answer(i)
                );
                assert_eq!(result.data.names(), ["zeta", "alpha"], "row {i}: {body}");
                assert_eq!(result.data.get("zeta"), Some(&json!(format!("z{i}"))));
                assert_eq!(result.data.get("alpha"), Some(&json!(format!("a{i}"))));
            }
            ids.sort_unstable();
            assert_eq!(ids, (0..ROWS).collect::<Vec<_>>(), "{body}");
            Ok(())
        })
        .await
}

/// `/v1/search` writes a NULL component of a composite `primary_key` as `null`, in its place in
/// the key column order, over HTTP from a running runtime, so every result names every key
/// column. The key is (k, id); rows 2 and 5 have no `k`. Vector search finds every row.
#[tokio::test]
async fn search_writes_a_null_primary_key_component_as_null() -> Result<(), anyhow::Error> {
    const ROWS: usize = 8;
    const NULL_KEYS: [usize; 2] = [2, 5];
    let _tracing = init_tracing(None);

    let dir = tempfile::tempdir()?;
    let jsonl = dir.path().join("docs.jsonl");
    let rows = (0..ROWS)
        .map(|i| {
            let k = if NULL_KEYS.contains(&i) {
                Value::Null
            } else {
                json!(format!("k{i}"))
            };
            json!({"id": i, "k": k, "answer": format!("shared answer number {i}")}).to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&jsonl, rows)?;
    let mut dataset =
        spicepod::component::dataset::Dataset::new(format!("file://{}", jsonl.display()), "docs");
    dataset.columns = vec![
        spicepod::semantic::Column::new("answer").with_embedding(
            spicepod::semantic::ColumnLevelEmbeddingConfig::model("m2v")
                .with_row_id("k")
                .with_row_id("id"),
        ),
    ];
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Mode::Memory,
        refresh_mode: Some(spicepod::acceleration::RefreshMode::Full),
        ..Acceleration::default()
    });

    test_request_context()
        .scope(async {
            let app = AppBuilder::new("search_null_primary_key_component")
                .with_embedding(Embeddings::new("model2vec:minishlab/potion-base-2M", "m2v"))
                .with_dataset(dataset)
                .build();
            let api_config = start_app(app).await?;
            let base_url = format!("http://{}", api_config.http_bind_address);
            let mut headers = HeaderMap::new();
            headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            let body = http_post(
                &format!("{base_url}/v1/search"),
                &json!({"datasets": ["docs"], "text": "shared answer", "limit": ROWS}).to_string(),
                headers,
            )
            .await?;

            // The raw body, not a parsed `Value`, whose maps need not keep the order.
            let results = serde_json::from_str::<Value>(&body)?
                .get("results")
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            assert_eq!(results, ROWS, "{body}");
            for i in 0..ROWS {
                let expected = if NULL_KEYS.contains(&i) {
                    format!(r#""primary_key":{{"k":null,"id":{i}}}"#)
                } else {
                    format!(r#""primary_key":{{"k":"k{i}","id":{i}}}"#)
                };
                assert_eq!(
                    body.matches(&expected).count(),
                    1,
                    "row {i}: expected {expected} once in {body}"
                );
            }
            Ok(())
        })
        .await
}

/// End-to-end regression test for SQL DML (INSERT, UPDATE, DELETE, TRUNCATE)
/// keeping the Tantivy full-text search index synchronized on a writable
/// file-mode Cayenne dataset (`access: read_write`, `write_mode: acceleration`).
///
/// Covers PK-only, PK+`_score`, `count(*)`, full projection, and `/v1/search`.
#[tokio::test]
async fn test_cayenne_file_fts_dml_sync() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);

    let dir = tempfile::tempdir()?;
    let jsonl = dir.path().join("kb.jsonl");
    let initial_rows = [
        json!({"kb_id": 1_i64, "title": "Reset password", "answer": "Click forgot password on the sign-in screen to reset your password.", "topic": "account"}),
        json!({"kb_id": 2_i64, "title": "Search operators", "answer": "Use quotes for phrase search and minus to exclude words from search results.", "topic": "search"}),
        json!({"kb_id": 3_i64, "title": "Billing invoices", "answer": "Invoices are issued monthly; contact billing for duplicate charges.", "topic": "billing"}),
    ]
    .iter()
    .map(ToString::to_string)
    .collect::<Vec<_>>()
    .join("\n");
    std::fs::write(&jsonl, initial_rows)?;

    let mut dataset =
        spicepod::component::dataset::Dataset::new(format!("file://{}", jsonl.display()), "kb");
    dataset.access = spicepod::component::access::AccessMode::ReadWrite;
    dataset.columns = vec![
        spicepod::semantic::Column::new("answer").with_full_text_search(
            spicepod::semantic::FullTextSearchConfig {
                enabled: true,
                row_ids: Some(vec!["kb_id".to_string()]),
                ..Default::default()
            },
        ),
    ];
    let mut acc_params = HashMap::new();
    acc_params.insert(
        "cayenne_file_path".to_string(),
        ParamValue::String(
            dir.path()
                .join("cayenne_data")
                .to_string_lossy()
                .to_string(),
        ),
    );
    acc_params.insert(
        "cayenne_metadata_dir".to_string(),
        ParamValue::String(
            dir.path()
                .join("cayenne_meta")
                .to_string_lossy()
                .to_string(),
        ),
    );
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        engine: Some("cayenne".to_string()),
        mode: Mode::File,
        primary_key: Some("kb_id".to_string()),
        write_mode: Some(spicepod::acceleration::WriteMode::Acceleration),
        params: Some(spicepod::param::Params::from_string_map(
            acc_params
                .into_iter()
                .map(|(k, v)| (k, v.as_string().unwrap_or_default()))
                .collect(),
        )),
        ..Acceleration::default()
    });

    test_request_context()
        .scope(async {
            let app = AppBuilder::new("cayenne_file_fts_dml_sync")
                .with_dataset(dataset)
                .build();
            let api_config = start_app(app).await?;
            let base_url = format!("http://{}", api_config.http_bind_address);

            let sql_headers = || {
                let mut h = HeaderMap::new();
                h.insert(ACCEPT, HeaderValue::from_static("application/json"));
                h.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
                h
            };
            let json_headers = || {
                let mut h = HeaderMap::new();
                h.insert(ACCEPT, HeaderValue::from_static("application/json"));
                h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                h
            };

            let run_sql = |query: &str| {
                let url = format!("{base_url}/v1/sql");
                let body = query.to_string();
                let headers = sql_headers();
                async move {
                    let resp = http_post(&url, &body, headers).await?;
                    serde_json::from_str::<Value>(&resp)
                        .with_context(|| format!("invalid JSON for SQL '{body}': {resp}"))
                }
            };
            let run_search = |text: &str| {
                let url = format!("{base_url}/v1/search");
                let body = json!({"text": text, "datasets": ["kb"]}).to_string();
                let headers = json_headers();
                async move {
                    let resp = http_post(&url, &body, headers).await?;
                    serde_json::from_str::<Value>(&resp)
                        .with_context(|| format!("invalid JSON for /v1/search '{text}': {resp}"))
                }
            };

            // Initial search hits row 1 for 'password'.
            let before = run_sql("SELECT kb_id FROM text_search(kb, 'password', answer)").await?;
            assert_eq!(before, json!([{"kb_id": 1}]));

            // INSERT, UPDATE, DELETE on the writable Cayenne table.
            run_sql(
                "INSERT INTO kb (kb_id, title, answer, topic) VALUES (4, 'Rotate API keys', 'Rotate the spicekey quarterly from the portal.', 'security')",
            )
            .await?;
            run_sql(
                "UPDATE kb SET answer = 'Invoices are issued monthly; chargedback items are refunded within five days.' WHERE kb_id = 3",
            )
            .await?;
            run_sql("DELETE FROM kb WHERE kb_id = 1").await?;

            // Deleted row 1 ('password') must not ghost-match in any projection or /v1/search.
            assert_eq!(
                run_sql("SELECT kb_id FROM text_search(kb, 'password', answer)").await?,
                json!([])
            );
            assert_eq!(
                run_sql("SELECT kb_id, _score FROM text_search(kb, 'password', answer)").await?,
                json!([])
            );
            assert_eq!(
                run_sql("SELECT count(*) AS c FROM text_search(kb, 'password', answer)").await?,
                json!([{"c": 0}])
            );
            assert_eq!(
                run_sql("SELECT kb_id, answer FROM text_search(kb, 'password', answer)").await?,
                json!([])
            );
            assert_eq!(
                run_search("password").await?["results"].as_array().map(Vec::len),
                Some(0)
            );

            // Updated row 3: old term 'duplicate' gone; new term 'chargedback' searchable.
            assert_eq!(
                run_sql("SELECT kb_id FROM text_search(kb, 'duplicate', answer)").await?,
                json!([])
            );
            assert_eq!(
                run_sql("SELECT kb_id, answer FROM text_search(kb, 'duplicate', answer)").await?,
                json!([])
            );
            assert_eq!(
                run_sql("SELECT kb_id FROM text_search(kb, 'chargedback', answer)").await?,
                json!([{"kb_id": 3}])
            );
            assert_eq!(
                run_sql("SELECT kb_id, answer FROM text_search(kb, 'chargedback', answer)").await?,
                json!([{"kb_id": 3, "answer": "Invoices are issued monthly; chargedback items are refunded within five days."}])
            );
            assert_eq!(
                run_search("chargedback").await?["results"].as_array().map(Vec::len),
                Some(1)
            );

            // Inserted row 4 ('spicekey') immediately searchable across SQL and /v1/search.
            assert_eq!(
                run_sql("SELECT kb_id FROM text_search(kb, 'spicekey', answer)").await?,
                json!([{"kb_id": 4}])
            );
            assert_eq!(
                run_sql("SELECT kb_id, answer FROM text_search(kb, 'spicekey', answer)").await?,
                json!([{"kb_id": 4, "answer": "Rotate the spicekey quarterly from the portal."}])
            );
            assert_eq!(
                run_search("spicekey").await?["results"].as_array().map(Vec::len),
                Some(1)
            );

            // Updating the primary key removes the old PK from FTS and indexes the new PK.
            run_sql("UPDATE kb SET kb_id = 40 WHERE kb_id = 4").await?;
            assert_eq!(
                run_sql("SELECT kb_id FROM text_search(kb, 'spicekey', answer)").await?,
                json!([{"kb_id": 40}])
            );

            // Unfiltered DELETE clears the FTS index immediately.
            run_sql("DELETE FROM kb").await?;
            assert_eq!(
                run_sql("SELECT kb_id FROM text_search(kb, 'spicekey', answer)").await?,
                json!([])
            );
            assert_eq!(
                run_sql("SELECT count(*) AS c FROM text_search(kb, 'chargedback', answer)").await?,
                json!([{"c": 0}])
            );

            Ok(())
        })
        .await
}

/// Sanitize file paths in physical plans for deterministic snapshots.
/// Replaces absolute file paths with placeholders.
fn sanitize_cayenne_file_paths(plan: &str) -> String {
    let mut result = String::new();
    for line in plan.lines() {
        result.push_str(&sanitize_cayenne_file_path_line(line));
        result.push('\n');
    }
    result
}

/// Replaces the absolute `.vortex` paths in one line of a plan with placeholders.
fn sanitize_cayenne_file_path_line(line: &str) -> Cow<'_, str> {
    if !(line.contains("file_groups={") && line.contains(".vortex")) {
        return Cow::Borrowed(line);
    }
    let Some(fg_start) = line.find("file_groups=") else {
        return Cow::Borrowed(line);
    };
    // Find the closing ]]}
    let Some(fg_end) = line[fg_start..].find("]]}") else {
        return Cow::Borrowed(line);
    };
    let prefix = &line[..fg_start];
    let suffix = &line[fg_start + fg_end + 3..];
    // need to add the correct number of file_groups.
    let num_files = line[fg_start..fg_start + fg_end + 3]
        .matches(".vortex")
        .count();
    Cow::Owned(format!(
        r"{prefix}file_groups={{{num_files} group: [[{}]]}}{suffix}",
        ["<NORMALIZED_PATH>/.vortex"].repeat(num_files).join(", ")
    ))
}

/// Replaces the absolute Cayenne data file paths in an `EXPLAIN` result before it is laid out as
/// a table. The paths are under the test's working directory; replacing them in the laid-out text
/// instead would leave each row padded for the absolute path, so the snapshot would change with
/// the length of the directory the tests run in.
fn sanitize_cayenne_file_paths_in_batches(
    batches: &[arrow::record_batch::RecordBatch],
) -> Result<Vec<arrow::record_batch::RecordBatch>, arrow::error::ArrowError> {
    use arrow::array::{ArrayRef, AsArray, StringArray};
    use arrow::datatypes::DataType;

    batches
        .iter()
        .map(|batch| {
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    if !matches!(
                        column.data_type(),
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    ) {
                        return Ok(Arc::clone(column));
                    }
                    let text = arrow::compute::cast(column, &DataType::Utf8)?;
                    let sanitized: StringArray = text
                        .as_string::<i32>()
                        .iter()
                        .map(|value| {
                            value.map(|value| {
                                // `split`, not `lines`: a cell's trailing newline is a row of
                                // the laid-out table.
                                value
                                    .split('\n')
                                    .map(sanitize_cayenne_file_path_line)
                                    .collect::<Vec<_>>()
                                    .join("\n")
                            })
                        })
                        .collect();
                    let sanitized: ArrayRef = Arc::new(sanitized);
                    arrow::compute::cast(&sanitized, column.data_type())
                })
                .collect::<Result<Vec<_>, _>>()?;
            arrow::record_batch::RecordBatch::try_new(batch.schema(), columns)
        })
        .collect()
}
