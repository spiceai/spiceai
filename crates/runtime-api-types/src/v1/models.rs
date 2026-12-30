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

//! Model API types for `/v1/models` endpoint.

use serde::{Deserialize, Serialize};

use super::status::{ComponentError, ComponentStatus};

/// Response wrapper for the `/v1/models` endpoint (OpenAI-compatible format).
#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct ModelListResponse {
    /// The type of the response (always `list`)
    pub object: String,

    /// The list of models
    pub data: Vec<ModelInfo>,
}

/// Model metadata fields that can be optionally requested.
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ModelMetadata {
    /// Whether this model supports the Responses API
    pub supports_responses_api: bool,
}

/// Model information returned in the `/v1/models` response (OpenAI-compatible format).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct ModelInfo {
    /// The name/identifier of the model
    pub id: String,

    /// The type of the object (always `model`)
    pub object: String,

    /// The source from which the model was loaded (e.g., `openai`, `spiceai`)
    pub owned_by: String,

    /// The datasets associated with this model, if any
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datasets: Option<Vec<String>>,

    /// The status of the model (e.g., `Ready`, `Initializing`, `Error`)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<ComponentStatus>,

    /// An optional error type/code for the model status.
    /// Only populated when `status=true` and the model status is `Error`.
    /// Example:
    /// `{ "category": "model", "type": "auth", "code": "model.auth" }`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ComponentError>,

    /// An optional error message describing why the model entered an error state.
    /// Only populated when `status=true`, the model status is `Error`, and an error message was recorded.
    /// This value is intended for user-visible display.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,

    /// Optional metadata fields, included when requested via query parameters
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<ModelMetadata>,

    /// The most tokens one request can hold, prompt and answer together: a local model's
    /// context size, or what a hosted model's provider reports. Absent when it is not known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,

    /// The most tokens one answer can hold, where the model's provider or engine enforces
    /// such a cap. Absent when there is none to report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,

    /// This node's rank in a model split across several nodes (`distributed_backend: ring`):
    /// `0` on the node that serves the model's requests, and the node's position in the
    /// model's `nodes` on each node that holds a share of it. Absent for a model that runs on
    /// one node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_rank: Option<u64>,

    /// On a cluster scheduler, with `status=true`: each rank of the placement of a model the
    /// executors run, with the executor that holds it and its state. Absent for a model this
    /// node runs itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<ModelPlacement>,

    /// For a model that routes each request to one of its targets: how it picks a target, and
    /// its targets. Absent for a model that is not a route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<ModelRouteInfo>,
}

/// Where a cluster's executors run a model, rank by rank. Rank 0 serves the model's requests.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct ModelPlacement {
    pub ranks: Vec<ModelRank>,
}

/// One rank of a model's placement.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct ModelRank {
    pub rank: u64,

    /// The executor that holds the rank. Absent when no executor reports holding it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<String>,

    /// `ready`, `initializing`, `error`, or `missing` when no executor reports holding the rank.
    pub status: String,
}

/// How a route picks a target, and its targets.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct ModelRouteInfo {
    /// The selection strategy is `fallback`, `weighted`, `round_robin` or `lowest_latency`.
    pub strategy: String,

    /// The route's targets, in the order the Spicepod lists them.
    pub targets: Vec<ModelRouteTarget>,
}

/// One model a route sends requests to.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct ModelRouteTarget {
    /// The name of the target model.
    pub model: String,

    /// The target's weight. Present for the `weighted` strategy only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u32>,

    /// The status of the target model. Present only when `status=true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ComponentStatus>,
}
