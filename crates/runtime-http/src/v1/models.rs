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
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use app::App;
use axum::{
    Extension,
    extract::Query,
    http::status,
    response::{IntoResponse, Json, Response},
};
use csv::Writer;
use http::StatusCode;
use runtime_api_types::v1::{ComponentStatus, ModelMetadata, ModelRouteInfo, ModelRouteTarget};
use serde::{Deserialize, Serialize};
use spicepod::component::route::{ModelRoute, RouteStrategy};
use tokio::sync::RwLock;

use runtime::Runtime;

use super::Format;

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
pub struct ModelsQueryParams {
    /// The format of the response (e.g., `json` or `csv`).
    #[serde(default)]
    pub format: Format,

    /// If true, includes the status of each model in the response.
    #[serde(default)]
    pub status: bool,

    /// A comma-separated list of metadata fields to include in the response (e.g., `supports_responses_api`)
    #[serde(default)]
    pub metadata_fields: String,
}

// Re-export shared types for backwards compatibility
pub use runtime_api_types::v1::ModelInfo as OpenAIModel;
pub use runtime_api_types::v1::ModelListResponse as OpenAIModelResponse;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub(crate) enum MetadataKeys {
    SupportsResponsesAPI,
}

impl TryFrom<&str> for MetadataKeys {
    type Error = String;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "supports_responses_api" => Ok(MetadataKeys::SupportsResponsesAPI),
            _ => Err(format!("Invalid metadata key: {value}")),
        }
    }
}

fn get_metadata_keys(params: &ModelsQueryParams) -> Result<Vec<MetadataKeys>, String> {
    let mut keys = Vec::new();
    for field in params
        .metadata_fields
        .split(',')
        .filter(|s| !s.trim().is_empty())
    {
        keys.push(MetadataKeys::try_from(field.trim())?);
    }
    Ok(keys)
}

fn generate_metadata(
    model_name: &str,
    metadata_keys: &Vec<MetadataKeys>,
    responses_models: &HashSet<String>,
) -> Option<ModelMetadata> {
    if metadata_keys.is_empty() {
        return None;
    }

    let mut metadata = ModelMetadata::default();
    for key in metadata_keys {
        match key {
            MetadataKeys::SupportsResponsesAPI => {
                metadata.supports_responses_api = responses_models.contains(model_name);
            }
        }
    }
    Some(metadata)
}

/// List Models
///
/// List all models, both machine learning and language models, available in the runtime.
/// When `status=true` and a model is in `Error`, the response also includes:
/// - `error`: structured code object with `category`, `type`, and stable `code`
/// - `error_message`: user-visible details
#[cfg_attr(feature = "openapi", utoipa::path(
    get,
    path = "/v1/models",
    operation_id = "get_models",
    tag = "AI",
    params(ModelsQueryParams),
    responses(
        (status = 200, description = "List of models in JSON format", content((
            OpenAIModelResponse = "application/json",
            example = json!({
                "object": "list",
                "data": [
                    {
                        "id": "gpt-4",
                        "object": "model",
                        "owned_by": "openai",
                        "datasets": null,
                        "status": "ready",
                        "error": null,
                        "error_message": null
                    },
                    {
                        "id": "text-embedding-ada-002",
                        "object": "model",
                        "owned_by": "openai-internal",
                        "datasets": ["text-dataset-1", "text-dataset-2"],
                        "status": "error",
                        "error": {
                            "category": "model",
                            "type": "auth",
                            "code": "model.auth"
                        },
                        "error_message": "Invalid API key"
                    }
                ]
            })
        ), (
            String = "text/csv",
            example = "
id,object,owned_by,datasets,status,error,error_message
gpt-4,model,openai,,ready,,
text-embedding-ada-002,model,openai-internal,\"text-dataset-1,text-dataset-2\",error,model.auth,Invalid API key
"
        ))),
        (status = 500, description = "Internal server error occurred while processing models", content((
            serde_json::Value = "application/json",
            example = json!({
                "error": "App not initialized"
            })
        )))
    )
))]
pub(crate) async fn get(
    Extension(app): Extension<Arc<RwLock<Option<Arc<App>>>>>,
    Extension(rt): Extension<Arc<Runtime>>,
    Query(params): Query<ModelsQueryParams>,
) -> Response {
    let statuses = if params.status {
        rt.status().get_model_statuses()
    } else {
        HashMap::default()
    };

    let metadata_keys = match get_metadata_keys(&params) {
        Ok(keys) => keys,
        Err(err) => {
            return (StatusCode::BAD_REQUEST, err).into_response();
        }
    };

    let responses_models = if metadata_keys.contains(&MetadataKeys::SupportsResponsesAPI) {
        rt.responses_supported_model_names().await
    } else {
        HashSet::default()
    };

    let limits = chat_token_limits(&rt).await;
    let node_ranks = rt.model_node_ranks().read().await.clone();
    let mut placements = if params.status {
        rt.forwarded_model_placements()
    } else {
        HashMap::default()
    };
    let app = app.read().await.clone();
    let mut models = match app.as_ref() {
        Some(a) => a
            .models
            .iter()
            .map(|m| {
                let d = if m.datasets.is_empty() {
                    None
                } else {
                    Some(m.datasets.clone())
                };
                let status = statuses.get(&m.name).cloned();
                let error = status.as_ref().and_then(|s| {
                    if s.is_error() {
                        Some(runtime_api_types::v1::ComponentError::from_status_message(
                            runtime_api_types::v1::ComponentErrorCategory::Model,
                            s.error_message(),
                        ))
                    } else {
                        None
                    }
                });
                // Reported as `/v1/datasets` reports a dataset's: without the credentials a URL
                // in the model's `from` can carry.
                let error_message = status
                    .as_ref()
                    .and_then(|s| s.error_message().map(super::redact_message_credentials));
                OpenAIModel {
                    id: m.name.clone(),
                    object: "model".to_string(),
                    owned_by: if m.route.is_some() {
                        "spiceai".to_string()
                    } else {
                        super::redact_source_credentials(&m.from)
                    },
                    datasets: d,
                    status,
                    error,
                    error_message,
                    metadata: generate_metadata(&m.name, &metadata_keys, &responses_models),
                    context_window: limits.get(&m.name).and_then(|limits| limits.context_window),
                    max_output_tokens: limits
                        .get(&m.name)
                        .and_then(|limits| limits.max_output_tokens),
                    node_rank: node_ranks
                        .get(&m.name)
                        .and_then(|&rank| u64::try_from(rank).ok()),
                    placement: placements.remove(&m.name),
                    route: m.route.as_ref().map(|route| route_info(route, &statuses)),
                }
            })
            .collect::<Vec<OpenAIModel>>(),
        None => {
            return (
                status::StatusCode::INTERNAL_SERVER_ERROR,
                "App not initialized",
            )
                .into_response();
        }
    };

    let worker_statuses = if params.status {
        rt.status().get_worker_statuses()
    } else {
        HashMap::default()
    };
    let routers: Vec<(String, Arc<dyn llms::chat::Chat>)> = {
        let workers = rt.workers();
        let worker_registry = workers.read().await;
        worker_registry
            .iter()
            .filter_map(|(name, worker)| Some((name.clone(), Arc::clone(worker).as_model()?)))
            .collect()
    };
    models.extend(token_limits_of(routers).await.iter().map(|(name, limits)| {
        let status = worker_statuses.get(name).cloned();
        let error = status.as_ref().and_then(|s| {
            if s.is_error() {
                Some(runtime_api_types::v1::ComponentError::from_status_message(
                    runtime_api_types::v1::ComponentErrorCategory::Worker,
                    s.error_message(),
                ))
            } else {
                None
            }
        });
        let error_message = status
            .as_ref()
            .and_then(|s| s.error_message().map(String::from));
        OpenAIModel {
            id: name.clone(),
            object: "model".to_string(),
            owned_by: "spiceai".to_string(),
            datasets: None,
            status,
            error,
            error_message,
            metadata: generate_metadata(name, &metadata_keys, &responses_models),
            context_window: limits.context_window,
            max_output_tokens: limits.max_output_tokens,
            node_rank: None,
            placement: None,
            route: app
                .as_ref()
                .and_then(|app| app.workers.iter().find(|worker| &worker.name == name))
                .and_then(|worker| worker.load_balance.as_ref())
                .map(|load_balance| {
                    route_info(
                        &ModelRoute::from_load_balance(&load_balance.routing),
                        &statuses,
                    )
                }),
        }
    }));

    match params.format {
        Format::Json => (
            status::StatusCode::OK,
            Json(OpenAIModelResponse {
                object: "list".to_string(),
                data: models,
            }),
        )
            .into_response(),
        Format::Csv => match convert_details_to_csv(&models) {
            Ok(csv) => (status::StatusCode::OK, csv).into_response(),
            Err(e) => {
                tracing::error!(target: "runtime::http::v1::models", "Error converting to CSV: {e}");
                (status::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
            }
        },
    }
}

/// Each loaded chat model's token limits, by model name. A hosted model's come from the
/// copy of its provider's model listing kept since it loaded, so this calls no provider.
async fn chat_token_limits(rt: &Runtime) -> HashMap<String, llms::chat::TokenLimits> {
    let chat_models: Vec<(String, Arc<dyn llms::chat::Chat>)> = {
        let llms = rt.completion_llms();
        let llms = llms.read().await;
        llms.iter()
            .map(|(name, chat)| (name.clone(), Arc::clone(chat)))
            .collect()
    };
    token_limits_of(chat_models).await.into_iter().collect()
}

/// The token limits of each of `models`, read concurrently, in the order given.
pub(crate) async fn token_limits_of(
    models: Vec<(String, Arc<dyn llms::chat::Chat>)>,
) -> Vec<(String, llms::chat::TokenLimits)> {
    futures::future::join_all(models.into_iter().map(|(name, chat)| async move {
        let limits = chat.token_limits().await;
        (name, limits)
    }))
    .await
}

/// What `/v1/models` reports of `route`: its strategy, and its targets, each with its status
/// when `statuses` has one.
fn route_info(route: &ModelRoute, statuses: &HashMap<String, ComponentStatus>) -> ModelRouteInfo {
    ModelRouteInfo {
        strategy: route.strategy.as_str().to_string(),
        targets: route
            .targets
            .iter()
            .map(|target| ModelRouteTarget {
                model: target.model.clone(),
                weight: (route.strategy == RouteStrategy::Weighted).then(|| target.weight()),
                status: statuses.get(&target.model).cloned(),
            })
            .collect(),
    }
}

fn convert_details_to_csv(models: &[OpenAIModel]) -> Result<String, Box<dyn std::error::Error>> {
    let mut w = Writer::from_writer(vec![]);
    for d in models {
        // The token limits, the node rank and the route are reported in JSON only: CSV takes
        // its columns from the first row, so a field some models have and others lack would
        // misalign the rest.
        let mut row = d.clone();
        row.context_window = None;
        row.max_output_tokens = None;
        row.node_rank = None;
        row.route = None;
        let _ = w.serialize(row);
    }
    w.flush()?;
    Ok(String::from_utf8(w.into_inner()?)?)
}
