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
use model_capabilities::CapabilityStore;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::sync::RwLock;

mod chat;
mod embed;
pub mod evaluate;
pub(crate) mod messages;
pub mod messages_tool_history;
pub(crate) mod metrics;
mod model_context;
pub mod nsql;
pub mod params;
pub(crate) mod provider_models;
pub(crate) mod rate_limit;
pub mod rerank;
mod response_owners;
mod responses;
mod responses_tool_history;
mod responses_via_chat;
mod tool_trace;
mod tool_use;
mod tool_use_messages;
mod tool_use_responses;
mod util;
mod wrapper;

#[cfg(all(test, feature = "models"))]
pub(crate) use chat::sized_gguf_header;
pub(crate) use chat::try_to_route_chat_model;
#[cfg(feature = "models")]
pub(crate) use chat::{GgufFootprint, local_gguf_footprint, placed_on_executors};
pub use chat::{LLMChatCompletionsModelStore, LoadedChatModel, try_to_chat_model};
pub use embed::{EmbeddingModelStore, try_to_embedding};
pub use evaluate::{EvaluateModelStore, try_to_evaluate_model};
pub use messages::{LLMMessagesModelStore, try_to_messages_model};
pub use model_context::{
    ModelContextExtension, ModelContextLayer, add_tools_used, track_ai_inferences_with_spice_count,
};
pub use rerank::{RerankerModelStore, try_to_rerank_model};
pub use responses::{LLMResponsesModelStore, try_to_responses_model};
pub use responses_via_chat::ResponsesViaChat;
pub use tool_use::ToolUsingChat;
pub use tool_use_responses::ToolUsingResponses;

/// The app validates the retention declaration in zero mode. It is not a provider setting.
pub(crate) fn provider_params(
    params: &HashMap<String, serde_json::Value>,
) -> HashMap<String, String> {
    let mut provider = HashMap::with_capacity(params.len());
    for (key, value) in params {
        if key == "zero_data_retention" {
            continue;
        }
        let value = match value {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        provider.insert(key.clone(), value);
    }
    provider
}

#[derive(Clone)]
pub struct LlmRuntimeStores {
    completion_llms: Arc<RwLock<LLMChatCompletionsModelStore>>,
    /// Each chat model without its runtime tools, by name: what a route sends requests to.
    chat_models_without_tools: Arc<RwLock<LLMChatCompletionsModelStore>>,
    responses_llms: Arc<RwLock<LLMResponsesModelStore>>,
    messages_llms: Arc<RwLock<LLMMessagesModelStore>>,
    evaluate_models: Arc<RwLock<EvaluateModelStore>>,
    rate_controllers: Arc<RwLock<HashMap<String, Arc<runtime_rate_control::RateController>>>>,
    capabilities: Arc<RwLock<CapabilityStore>>,
    node_ranks: Arc<RwLock<HashMap<String, usize>>>,
    response_owners: Arc<response_owners::ResponseOwners>,
    forwarded: Arc<parking_lot::RwLock<HashSet<String>>>,
}

impl Default for LlmRuntimeStores {
    fn default() -> Self {
        Self {
            completion_llms: Arc::new(RwLock::new(HashMap::new())),
            chat_models_without_tools: Arc::new(RwLock::new(HashMap::new())),
            responses_llms: Arc::new(RwLock::new(HashMap::new())),
            messages_llms: Arc::new(RwLock::new(HashMap::new())),
            evaluate_models: Arc::new(RwLock::new(HashMap::new())),
            rate_controllers: Arc::new(RwLock::new(HashMap::new())),
            capabilities: Arc::new(RwLock::new(HashMap::new())),
            node_ranks: Arc::new(RwLock::new(HashMap::new())),
            response_owners: Arc::new(response_owners::ResponseOwners::default()),
            forwarded: Arc::default(),
        }
    }
}

impl LlmRuntimeStores {
    #[must_use]
    pub fn completion_llms(&self) -> Arc<RwLock<LLMChatCompletionsModelStore>> {
        Arc::clone(&self.completion_llms)
    }

    /// Each chat model without its runtime tools, by name. A route sends its requests to these,
    /// and runs its own tools above them.
    #[must_use]
    pub fn chat_models_without_tools(&self) -> Arc<RwLock<LLMChatCompletionsModelStore>> {
        Arc::clone(&self.chat_models_without_tools)
    }

    #[must_use]
    pub fn responses_llms(&self) -> Arc<RwLock<LLMResponsesModelStore>> {
        Arc::clone(&self.responses_llms)
    }

    /// The Messages API handlers built when a model loads, by model name (see
    /// [`LLMMessagesModelStore`]).
    #[must_use]
    pub fn messages_llms(&self) -> Arc<RwLock<LLMMessagesModelStore>> {
        Arc::clone(&self.messages_llms)
    }

    #[must_use]
    pub fn evaluate_models(&self) -> Arc<RwLock<EvaluateModelStore>> {
        Arc::clone(&self.evaluate_models)
    }

    #[must_use]
    pub fn rate_controllers(
        &self,
    ) -> Arc<RwLock<HashMap<String, Arc<runtime_rate_control::RateController>>>> {
        Arc::clone(&self.rate_controllers)
    }

    #[must_use]
    pub fn capabilities(&self) -> Arc<RwLock<CapabilityStore>> {
        Arc::clone(&self.capabilities)
    }

    /// This node's rank in each loaded model split across several nodes, by model name. A
    /// model that runs on one node has no entry.
    #[must_use]
    pub fn node_ranks(&self) -> Arc<RwLock<HashMap<String, usize>>> {
        Arc::clone(&self.node_ranks)
    }

    /// The caller each stored Responses API response and item was returned to, shared by every
    /// Responses model (see [`response_owners`]).
    pub(crate) fn response_owners(&self) -> Arc<response_owners::ResponseOwners> {
        Arc::clone(&self.response_owners)
    }

    /// The models a cluster scheduler forwards to the executor that holds them as rank 0, in
    /// place of loading their weights, by model name.
    #[must_use]
    pub fn forwarded(&self) -> Arc<parking_lot::RwLock<HashSet<String>>> {
        Arc::clone(&self.forwarded)
    }
}

pub static ENABLE_MODEL_SUPPORT_MESSAGE: &str = "To enable model support, either: \n  1) `spice install ai` \n  2) Build spiced binary with flag `--features models`.";
