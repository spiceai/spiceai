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
#![allow(clippy::implicit_hasher)]
use evaluate_chat::ChatEvaluator;
#[cfg(feature = "bedrock")]
use llms::bedrock::chat::{BedrockConverse, guardrail::GuardRail};
#[cfg(feature = "models")]
use llms::chat::DistributedBackendSetting;

use llms::evaluate::Evaluate;
use llms::workload_identity;
use llms::{
    HealthCheck,
    anthropic::Anthropic,
    chat::{Chat, Error as LlmError},
    google::Google,
    xai::Xai,
};
use llms::{config::GenericAuthMechanism, openai::DEFAULT_LLM_MODEL};
use runtime_rate_control::RateController;
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use snafu::ResultExt;
#[cfg(feature = "models")]
use spicepod::component::model::ModelFileType;
use spicepod::component::model::{Model, ModelSource};
use std::{collections::HashMap, sync::Arc};
use token_provider::registry::TokenProviderRegistry;
use tokio::sync::RwLock;

use super::params::anthropic::AnthropicModelParams;
use super::params::azure::AzureModelParams;
#[cfg(feature = "bedrock")]
use super::params::bedrock::{BedrockModelParams, GuardrailTraceMode};
use super::params::databricks::DatabricksModelParams;
#[cfg(feature = "models")]
use super::params::file::FileModelParams;
use super::params::google::GoogleModelParams;
#[cfg(feature = "models")]
use super::params::huggingface::HuggingFaceModelParams;
use super::params::openai::OpenAiModelParams;
use super::params::spiceai::SpiceAiModelParams;
use super::params::xai::XaiModelParams;
use super::wrapper::OPENAI_DEFAULT_PARAM_KEYS;
use super::wrapper::defaults::{RequestDefaults, ToolOffer};
use super::{tool_use::ToolUsingChat, wrapper::ChatWrapper};
use crate::token_providers::databricks::{
    DatabricksM2MTokenProvider, DatabricksU2MTokenProvider, get_workload_identity_token_provider,
    model_error,
};
use crate::{
    Runtime,
    tools::{
        registry::{TOOL_EMBEDDING_MODEL_PARAM, prepare_model_tools},
        utils::{create_table_allowlist, get_tools_with_allowlist},
    },
};
use runtime_parameters_typed::TypedParams;
use runtime_secrets::Secrets;
use runtime_tools::options::SpiceToolsOptions;
use tools::SpiceModelTool;

pub type LLMChatCompletionsModelStore = HashMap<String, Arc<dyn Chat>>;

/// A loaded chat model, as `/v1/chat/completions` serves it, as `/v1/decisions` uses it, and
/// as `/v1/messages` runs Spice's tools for it.
pub struct LoadedChatModel {
    /// The model with the runtime tools its Spicepod `tools` param enables.
    pub chat: Arc<dyn Chat>,
    /// The same model — same provider client, system prompt and parameter defaults — with
    /// no runtime tools.
    without_tools: Arc<dyn Chat>,
    /// The runtime tools its Spicepod `tools` param enables, and the most rounds of calls to
    /// them one request may run.
    tools: Vec<Arc<dyn SpiceModelTool>>,
    tool_recursion_limit: usize,
}

impl LoadedChatModel {
    /// The same model with no runtime tools.
    pub(crate) fn without_tools(&self) -> Arc<dyn Chat> {
        Arc::clone(&self.without_tools)
    }

    /// The runtime tools the model's Spicepod `tools` param enables, and the most rounds of
    /// calls to them one request may run.
    pub(crate) fn tools(&self) -> (&[Arc<dyn SpiceModelTool>], usize) {
        (&self.tools, self.tool_recursion_limit)
    }

    /// The evaluator decisions use for this model, which the Spicepod names `name`.
    ///
    /// It calls the model without runtime tools: an evaluation's `state` is untrusted
    /// input and must not be able to steer a tool call.
    #[must_use]
    pub fn evaluator(&self, name: &str, rate_controller: Arc<RateController>) -> Arc<dyn Evaluate> {
        Arc::new(
            ChatEvaluator::new(name, Arc::clone(&self.without_tools))
                .with_rate_controller(rate_controller),
        )
    }
}

// Default recursion limit for tool usage to prevent infinite loops.
// This limit can be adjusted using the `tool_recursion_limit` model parameter.
const DEFAULT_SPICE_TOOL_RECURSION_LIMIT: usize = 10;

/// Extract a secret from a hashmap of secrets, if it exists.
macro_rules! extract_secret {
    ($params:expr, $key:expr) => {
        $params.get($key).map(secrecy::ExposeSecret::expose_secret)
    };
}

/// The model's `tool_recursion_limit`, or the default, which stops circular tool calls.
///
/// # Errors
///
/// When the value is not a whole number.
pub(super) fn tool_recursion_limit(
    params: &HashMap<String, SecretString>,
) -> Result<usize, LlmError> {
    let Some(limit) = extract_secret!(params, "tool_recursion_limit") else {
        return Ok(DEFAULT_SPICE_TOOL_RECURSION_LIMIT);
    };
    limit.parse().map_err(|_| LlmError::InvalidParamValueError {
        param: "tool_recursion_limit".to_string(),
        message: format!(
            "Set it to a whole number, such as {DEFAULT_SPICE_TOOL_RECURSION_LIMIT} (the default)."
        ),
    })
}

/// Attempt to derive a runnable Chat model from a given component from the Spicepod definition.
pub async fn try_to_chat_model(
    component: &Model,
    params: &HashMap<String, SecretString>,
    rt: Arc<Runtime>,
) -> Result<LoadedChatModel, LlmError> {
    let secrets = rt.secrets();
    let topology = local_topology(&rt, &component.name);
    let model = if let Some(forwarded) = forwarded_chat(&rt, &component.name)? {
        forwarded
    } else {
        let model = construct_model(
            component,
            params,
            &secrets,
            rt.token_provider_registry(),
            &topology,
        )
        .await?;
        sent_to_rank_zero(&rt, &component.name, model)?
    };
    let defaults = request_defaults(component)?;
    with_tools_and_defaults(component, params, rt, model, defaults).await
}

/// The chat model of the route `component`: `router` with the route's system prompt, tools and
/// request defaults, so a client gets the same ones whichever target serves its request.
pub(crate) async fn try_to_route_chat_model(
    component: &Model,
    params: &HashMap<String, SecretString>,
    rt: Arc<Runtime>,
    router: Arc<dyn Chat>,
) -> Result<LoadedChatModel, LlmError> {
    let model = with_system_prompt(router, component)?;
    let defaults = get_openai_request_overrides(component, ModelSource::OpenAi.short_name());
    with_tools_and_defaults(component, params, rt, model, defaults).await
}

/// `model` with the runtime tools that `component`'s `tools` param enables, and with
/// `defaults`, the request defaults its params set.
async fn with_tools_and_defaults(
    component: &Model,
    params: &HashMap<String, SecretString>,
    rt: Arc<Runtime>,
    model: Arc<dyn Chat>,
    defaults: Vec<(String, Value)>,
) -> Result<LoadedChatModel, LlmError> {
    // Handle tool usage
    let spice_tool_opt: Option<SpiceToolsOptions> = extract_secret!(params, "tools")
        .or(extract_secret!(params, "spice_tools"))
        .map(str::parse)
        .transpose()
        .map_err(|_| unreachable!("SpiceToolsOptions::from_str has no error condition"))?;

    let recursion_limit = tool_recursion_limit(params)?;

    let tool_embedding_model = extract_secret!(params, TOOL_EMBEDDING_MODEL_PARAM);

    let zero_data_retention = rt.zero_data_retention().is_enabled();
    let (tool_model, tool_offer, tools) = match spice_tool_opt {
        Some(opts) if opts.can_use_tools() => {
            let table_allowlist = create_table_allowlist(&component.datasets).map_err(|e| {
                LlmError::ModelParameterFailed {
                    model: component.name.clone(),
                    source: e,
                }
            })?;
            let tools = get_tools_with_allowlist(Arc::clone(&rt), &opts, table_allowlist).await;
            let tools = prepare_model_tools(Arc::clone(&rt), &opts, tools, tool_embedding_model)
                .await
                .map_err(|e| LlmError::FailedToLoadModel { source: e })?;
            let mut tool_model =
                ToolUsingChat::new(Arc::clone(&model), tools.clone(), Some(recursion_limit));
            if zero_data_retention {
                tool_model = tool_model.keeping_no_tool_steps();
            }
            let tool_offer = tool_model.tool_offer();
            (Arc::new(tool_model) as Arc<dyn Chat>, tool_offer, tools)
        }
        Some(_) | None => (Arc::clone(&model), ToolOffer::RequestOnly, Vec::new()),
    };

    if zero_data_retention && sets_store(&defaults) {
        return Err(LlmError::FailedToLoadModel {
            source: format!(
                "Model '{}' sets store: true, and runtime.zero_data_retention is enabled. Remove the store param, or set it to false.",
                component.name
            )
            .into(),
        });
    }
    // The Spicepod's request defaults go above the tool loop, so they apply once to each client
    // request rather than again to each round of the loop.
    let mut without_tools =
        RequestDefaults::new(model, &component.name, defaults, ToolOffer::RequestOnly);
    if zero_data_retention {
        without_tools = without_tools.with_store_off();
    }
    Ok(LoadedChatModel {
        chat: Arc::new(without_tools.over(tool_model, tool_offer)),
        without_tools: Arc::new(without_tools),
        tools,
        tool_recursion_limit: recursion_limit,
    })
}

/// The model that forwards each request for `name`, on a cluster node that forwards it in place
/// of loading its weights: a scheduler sends each request to the executor that holds the model
/// as rank 0, and an executor the scheduler did not place it on sends each to the scheduler.
#[cfg(feature = "models")]
fn forwarded_chat(rt: &Runtime, name: &str) -> Result<Option<Arc<dyn Chat>>, LlmError> {
    if !rt.forwards_model(name) {
        return Ok(None);
    }
    if let Some(registry) = rt.scheduler_executor_registry() {
        return Ok(Some(Arc::new(
            crate::cluster::model_forward::ForwardedChat::new(name, registry),
        )));
    }
    Ok(Some(Arc::new(
        crate::cluster::model_forward::SchedulerChat::new(name, scheduler_link(rt, name)?),
    )))
}

#[cfg(not(feature = "models"))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the same signature as with models"
)]
fn forwarded_chat(_rt: &Runtime, _name: &str) -> Result<Option<Arc<dyn Chat>>, LlmError> {
    Ok(None)
}

/// `model` as a cluster executor serves it. One that holds it as a rank other than 0 sends each
/// request to the scheduler, which forwards it to rank 0, and keeps `model`, through which it
/// serves its GPU to rank 0. Every other node serves `model` itself.
#[cfg(feature = "models")]
fn sent_to_rank_zero(
    rt: &Runtime,
    name: &str,
    model: Arc<dyn Chat>,
) -> Result<Arc<dyn Chat>, LlmError> {
    if !rt
        .model_placement(name)
        .is_some_and(|placement| placement.is_placed() && placement.rank > 0)
    {
        return Ok(model);
    }
    Ok(Arc::new(
        crate::cluster::model_forward::SchedulerChat::new(name, scheduler_link(rt, name)?)
            .holding(model),
    ))
}

#[cfg(not(feature = "models"))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the same signature as with models"
)]
fn sent_to_rank_zero(
    _rt: &Runtime,
    _name: &str,
    model: Arc<dyn Chat>,
) -> Result<Arc<dyn Chat>, LlmError> {
    Ok(model)
}

/// The link this cluster executor sends its requests for model `name` to the scheduler over.
#[cfg(feature = "models")]
fn scheduler_link(
    rt: &Runtime,
    name: &str,
) -> Result<crate::cluster::model_placement::SchedulerLink, LlmError> {
    rt.model_placements()
        .and_then(crate::cluster::model_placement::ModelPlacements::scheduler_link)
        .ok_or_else(|| LlmError::FailedToLoadModel {
            source: format!(
                "Model '{name}' sends its requests to the scheduler, and this executor has no connection to the scheduler yet."
            )
            .into(),
        })
}

/// Whether the request defaults ask the provider to store each request.
fn sets_store(defaults: &[(String, Value)]) -> bool {
    defaults
        .iter()
        .any(|(key, value)| key == "store" && value.as_bool() == Some(true))
}

/// The request defaults that `component`'s params set, such as `temperature` or `tool_choice`.
fn request_defaults(component: &Model) -> Result<Vec<(String, Value)>, LlmError> {
    let source = component.get_source().ok_or(LlmError::UnknownModelSource {
        from: component.from.clone(),
    })?;
    Ok(get_openai_request_overrides(component, source.short_name()))
}

/// Deserializes the source's typed params from the (already secret-resolved)
/// spicepod params map, mapping a [`ParamsError`](runtime_parameters_typed::ParamsError)
/// to [`LlmError::ModelParameterFailed`].
pub(crate) async fn typed_params<P: TypedParams>(
    component: &Model,
    params: &HashMap<String, SecretString>,
    source: ModelSource,
    secrets: &Arc<RwLock<Secrets>>,
) -> Result<P, LlmError> {
    P::try_from_params(&format!("model {source}"), params.clone(), secrets)
        .await
        .map_err(|e| LlmError::ModelParameterFailed {
            model: component.name.clone(),
            source: Box::new(e),
        })
}

/// How this process runs a local model that can be split across nodes.
#[derive(Debug, Clone, Default)]
#[cfg_attr(
    not(feature = "models"),
    expect(
        dead_code,
        reason = "only a local model, which needs the `models` feature, is split across nodes"
    )
)]
pub struct LocalTopology {
    /// spiced's `--allow-insecure-connections`, which a local model split across nodes over
    /// unauthenticated connections needs.
    pub allow_insecure_connections: bool,
    /// Whether spiced runs in cluster mode, where the scheduler places local models and assigns
    /// their ranks in place of the `node_rank` and `nodes` params.
    pub cluster: bool,
    /// Where the scheduler placed the model on this executor.
    pub placement: Option<crate::cluster::model_placement::ModelPlacement>,
    /// What the model, as rank 0 of the split the scheduler placed, calls when it loses a rank.
    #[cfg(feature = "models")]
    pub on_lost_rank: Option<llms::chat::OnLostRank>,
}

#[cfg_attr(
    not(feature = "models"),
    expect(
        unused_variables,
        reason = "only a local model, which needs the `models` feature, is split across nodes"
    )
)]
pub async fn construct_model(
    component: &spicepod::component::model::Model,
    params: &HashMap<String, SecretString>,
    secrets: &Arc<RwLock<Secrets>>,
    token_registry: Arc<TokenProviderRegistry>,
    topology: &LocalTopology,
) -> Result<Arc<dyn Chat>, LlmError> {
    let model_id = component.get_model_id();
    let source = component.get_source().ok_or(LlmError::UnknownModelSource {
        from: component.from.clone(),
    })?;

    let model = match source {
        ModelSource::TypeSafe => Err(LlmError::EvaluateOnlyModel {
            model: component.name.clone(),
        }),
        #[cfg(feature = "models")]
        ModelSource::HuggingFace => {
            let p =
                typed_params::<HuggingFaceModelParams>(component, params, source.clone(), secrets)
                    .await?;
            huggingface(model_id, component, &p, topology).await
        }
        #[cfg(not(feature = "models"))]
        ModelSource::HuggingFace => Err(LlmError::UnknownModelSource {
            from: "huggingface".into(),
        }),
        #[cfg(feature = "models")]
        ModelSource::File => {
            let p =
                typed_params::<FileModelParams>(component, params, source.clone(), secrets).await?;
            file(component, &p, topology).await
        }
        #[cfg(not(feature = "models"))]
        ModelSource::File => Err(LlmError::UnknownModelSource {
            from: "file".into(),
        }),
        ModelSource::Anthropic => {
            let p =
                typed_params::<AnthropicModelParams>(component, params, source.clone(), secrets)
                    .await?;
            anthropic(&component.name, model_id.as_deref(), params, &p).await
        }
        ModelSource::Google => {
            let p = typed_params::<GoogleModelParams>(component, params, source.clone(), secrets)
                .await?;
            google(model_id.as_deref(), &p).await
        }
        ModelSource::Azure => {
            let p = typed_params::<AzureModelParams>(component, params, source.clone(), secrets)
                .await?;
            azure(model_id, component.name.as_str(), &p).await
        }
        ModelSource::Xai => {
            let p =
                typed_params::<XaiModelParams>(component, params, source.clone(), secrets).await?;
            xai(model_id.as_deref(), &p)
        }
        ModelSource::OpenAi => {
            let p = typed_params::<OpenAiModelParams>(component, params, source.clone(), secrets)
                .await?;
            openai(&component.name, model_id, params, &p).await
        }
        ModelSource::Databricks => {
            let p =
                typed_params::<DatabricksModelParams>(component, params, source.clone(), secrets)
                    .await?;
            let key_in_spicepod = workload_identity::key_in_spicepod(
                params,
                &["databricks_token", "databricks_client_secret"],
            );
            databricks(
                &component.name,
                model_id,
                params,
                &p,
                key_in_spicepod,
                Arc::clone(&token_registry),
            )
            .await
        }
        #[cfg(feature = "bedrock")]
        ModelSource::Bedrock => {
            let p = typed_params::<BedrockModelParams>(component, params, source.clone(), secrets)
                .await?;
            bedrock(&component.name, model_id, &p).await
        }
        #[cfg(not(feature = "bedrock"))]
        ModelSource::Bedrock => Err(LlmError::UnknownModelSource {
            from: "bedrock".into(),
        }),
        ModelSource::SpiceAI => {
            let p = typed_params::<SpiceAiModelParams>(component, params, source.clone(), secrets)
                .await?;
            spiceai(model_id, &p)
        }
    }?;

    with_system_prompt(model, component)
}

/// `model` under the name the Spicepod gives it, with the system prompt its params set.
fn with_system_prompt(model: Arc<dyn Chat>, component: &Model) -> Result<Arc<dyn Chat>, LlmError> {
    let system_prompt = match component.params.get("system_prompt") {
        Some(Value::String(s)) => Some(s.as_str()),
        Some(v) => {
            return Err(LlmError::InvalidParamValueError {
                param: "system_prompt".to_string(),
                message: format!("Expected a string, got: {v:?}"),
            });
        }
        None => None,
    };
    let mut wrapper = ChatWrapper::new(model, component.name.as_str(), system_prompt);

    if let Some(Value::String(s)) = component.params.get("parameterized_prompt")
        && matches!(s.as_str(), "enabled")
    {
        wrapper = wrapper.allowed_to_parameterise();
    }

    Ok(Arc::new(wrapper))
}

#[cfg(feature = "bedrock")]
async fn bedrock(
    model_name: &str,
    model_id: Option<String>,
    params: &BedrockModelParams,
) -> Result<Arc<dyn Chat>, LlmError> {
    let Some(model_id) = model_id else {
        return Err(LlmError::ModelNotProvided {
            model_source: "bedrock".to_string(),
        });
    };

    let client = super::util::create_bedrock_client(
        &format!("model '{model_name}' (bedrock)"),
        &params.runtime_params(),
        "bedrock-chat",
    )
    .await
    .map_err(super::util::bedrock_client_error)?;

    let id = params.guardrail_identifier.as_deref();
    let version = params.guardrail_version.as_deref();
    let trace = params.trace.map(GuardrailTraceMode::as_str);
    let mut converse = BedrockConverse::new(client.into(), model_id);

    // Add Guardrail if added by user.
    if let (Some(id), Some(version)) = (id, version) {
        let g = GuardRail::try_new(id, version, trace)
            .boxed()
            .map_err(|e| LlmError::FailedToLoadModel { source: e })?;
        converse = converse.with_guardrail(g);
    }

    Ok(Arc::new(converse) as Arc<dyn Chat>)
}

fn xai(model_id: Option<&str>, params: &XaiModelParams) -> Result<Arc<dyn Chat>, LlmError> {
    let Some(api_key) = params.api_key.as_ref().map(ExposeSecret::expose_secret) else {
        return Err(LlmError::FailedToLoadModel {
            source: "No `xai_api_key` provided for xAI model.".into(),
        });
    };
    Ok(Arc::new(Xai::new(model_id, api_key).map_err(client_error)?) as Arc<dyn Chat>)
}

async fn anthropic(
    model_name: &str,
    model_id: Option<&str>,
    raw_params: &HashMap<String, SecretString>,
    params: &AnthropicModelParams,
) -> Result<Arc<dyn Chat>, LlmError> {
    Ok(
        Arc::new(anthropic_client(model_name, model_id, raw_params, params).await?)
            as Arc<dyn Chat>,
    )
}

/// The Anthropic client of a `from: anthropic` model, which serves both its chat completions
/// and, natively, the Messages API.
pub(crate) async fn anthropic_client(
    model_name: &str,
    model_id: Option<&str>,
    raw_params: &HashMap<String, SecretString>,
    params: &AnthropicModelParams,
) -> Result<Anthropic, LlmError> {
    let api_base = params.endpoint.as_deref();
    let api_key = params.api_key.as_ref().map(ExposeSecret::expose_secret);
    let auth_token = params.auth_token.as_ref().map(ExposeSecret::expose_secret);

    let key_param = match (api_key, auth_token) {
        (Some(_), _) => Some("anthropic_api_key"),
        (None, Some(_)) => Some("anthropic_auth_token"),
        (None, None) => None,
    };
    // `ANTHROPIC_WORKSPACE_ID`, as the Anthropic SDKs read it, names the workspace of a federation
    // rule enabled for more than one; it never applies to an API key.
    let workspace_from_env = std::env::var("ANTHROPIC_WORKSPACE_ID")
        .ok()
        .filter(|workspace| !workspace.trim().is_empty());
    let federated = workload_identity::anthropic_token_provider(
        &format!("model '{model_name}' (anthropic)"),
        &params.federation(
            raw_params,
            key_param.is_some(),
            workspace_from_env.as_deref(),
        ),
        key_param,
    )
    .await
    .map_err(workload_identity::FederationError::into_llm_error)?;

    let auth = match (federated, api_key, auth_token) {
        (Some(token), _, _) => GenericAuthMechanism::from_bearer_token_provider(token),
        (None, Some(s), None) => GenericAuthMechanism::from_api_key(s),
        (None, None, Some(s)) => GenericAuthMechanism::from_bearer_token(s),
        // Not `FailedToLoadModel`, which presents the cause as a bug to report: this is a
        // credential the configuration does not give.
        (None, None, None) => return Err(LlmError::FailedToAuthenticate {
            source: workload_identity::anthropic_no_credential_message(&format!(
                "model '{model_name}' (anthropic)"
            ))
            .into(),
        }),
        (None, Some(_), Some(_)) => return Err(LlmError::FailedToLoadModel {
            source: "Only one of following `model.params` is allowed: `anthropic_api_key` or `anthropic_auth_token`.".into(),
        }),
    };

    let anthropic = Anthropic::new(auth, model_id, api_base, None)
        .map_err(|_| LlmError::FailedToLoadModel {
            source: format!("Unknown anthropic model: {:?}", model_id.clone()).into(),
        })?
        .with_workspace_id(params.workspace_id.as_deref())
        .map_err(|e| LlmError::FailedToLoadModel {
            source: format!("Invalid `anthropic_workspace_id`: {e}").into(),
        })?;

    Ok(anthropic)
}

async fn google(
    model_id: Option<&str>,
    params: &GoogleModelParams,
) -> Result<Arc<dyn Chat>, LlmError> {
    let Some(model_id) = model_id else {
        return Err(LlmError::ModelNotProvided {
            model_source: "google".to_string(),
        });
    };

    let client = llms::google::auth::build_client(
        llms::google::auth::VertexAuthParams {
            project: params.project.as_deref(),
            location: params.location.as_deref(),
            service_account_path: params.service_account_path.as_deref(),
            service_account_key: params.service_account_key.as_ref(),
            application_default_credentials: params
                .application_default_credentials
                .unwrap_or(false),
        },
        "model.params",
    )
    .await
    .map_err(|e| LlmError::FailedToLoadModel {
        source: e.to_string().into(),
    })?;

    Ok(Arc::new(Google::from_client(client, model_id)) as Arc<dyn Chat>)
}

/// The GGUF weight files of a `file:` model, as its Spicepod names them.
#[cfg(feature = "models")]
fn gguf_weight_paths(component: &Model) -> Vec<String> {
    component
        .find_all_file_path(ModelFileType::Weights)
        .into_iter()
        .filter(|path| {
            std::path::Path::new(path)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("gguf"))
        })
        .collect()
}

/// Whether the cluster scheduler places `component` on the executors: a model that loads GGUF
/// weights locally, the models [`local_gguf_bytes`] sizes. A `file:` model is told by its file
/// names, without reading the files; a Hugging Face model by the Hub's listing. A local model
/// that sets the multi-node params is refused first, as its load would refuse it.
///
/// # Errors
///
/// Returns an error if the params do not parse, set the multi-node params, or the Hub cannot be
/// read.
#[cfg(feature = "models")]
pub(crate) async fn placed_on_executors(
    component: &Model,
    params: &HashMap<String, SecretString>,
    secrets: &Arc<RwLock<Secrets>>,
) -> Result<bool, LlmError> {
    match component.get_source() {
        Some(ModelSource::File) => {
            let p = typed_params::<FileModelParams>(component, params, ModelSource::File, secrets)
                .await?;
            refuse_static_ranks(
                &component.name,
                p.distributed_backend,
                DistributedParams {
                    node_rank: p.node_rank.as_deref(),
                    nodes: p.nodes.as_deref(),
                    head_url: p.head_url.as_deref(),
                },
            )?;
            Ok(!gguf_weight_paths(component).is_empty())
        }
        Some(ModelSource::HuggingFace) => {
            let p = typed_params::<HuggingFaceModelParams>(
                component,
                params,
                ModelSource::HuggingFace,
                secrets,
            )
            .await?;
            refuse_static_ranks(
                &component.name,
                p.distributed_backend,
                DistributedParams {
                    node_rank: p.node_rank.as_deref(),
                    nodes: p.nodes.as_deref(),
                    head_url: p.head_url.as_deref(),
                },
            )?;
            local_gguf_bytes(component, params, secrets)
                .await
                .map(|bytes| bytes.is_some())
        }
        _ => Ok(false),
    }
}

/// The bytes the GGUF weights of `component` take, for the cluster scheduler to place it on the
/// executors' GPUs: `None` for a model that loads no GGUF weights on the executors, such as a
/// hosted model or one mistral.rs loads from safetensors. A Hugging Face model is sized from
/// the Hub's listing of the files every rank of a split loads (`Budget::Split`), without the
/// weights. A file model is sized from its GGUF files on this host, every shard of a series.
///
/// # Errors
///
/// Returns an error if the params do not parse, the Hub cannot be read, or a file cannot be
/// read.
#[cfg(feature = "models")]
pub(crate) async fn local_gguf_bytes(
    component: &Model,
    params: &HashMap<String, SecretString>,
    secrets: &Arc<RwLock<Secrets>>,
) -> Result<Option<u64>, LlmError> {
    let failed =
        |source: Box<dyn std::error::Error + Send + Sync>| LlmError::FailedToLoadModel { source };
    match component.get_source() {
        Some(ModelSource::HuggingFace) => {
            let Some(id) = component.get_model_id() else {
                return Ok(None);
            };
            let p = typed_params::<HuggingFaceModelParams>(
                component,
                params,
                ModelSource::HuggingFace,
                secrets,
            )
            .await?;
            let hub = llms::hf::HubParams {
                token: p.hf_token.as_ref(),
                token_in_spicepod: true,
                endpoint: p.hf_endpoint.as_deref(),
            };
            let files = component.gguf_selectors();
            let files: Vec<&str> = files.iter().map(String::as_str).collect();
            let resolved = llms::chat::hf_files::model_architecture(
                &id,
                &files,
                llms::chat::hf_files::Budget::Split,
                hub,
                &component.name,
            )
            .await
            .map_err(|e| failed(Box::new(e)))?;
            Ok((!resolved.gguf.is_empty()).then_some(resolved.bytes))
        }
        Some(ModelSource::File) => {
            let gguf = gguf_weight_paths(component);
            if gguf.is_empty() {
                return Ok(None);
            }
            // Two shards of one series each name the whole series.
            let mut series: Vec<String> = gguf
                .iter()
                .flat_map(|path| llms::chat::gguf_files::shard_series(path))
                .collect();
            series.sort_unstable();
            series.dedup();
            let mut bytes: u64 = 0;
            for path in series {
                let size = tokio::fs::metadata(&path)
                    .await
                    .map_err(|e| failed(format!("Could not read '{path}': {e}").into()))?
                    .len();
                bytes = bytes.saturating_add(size);
            }
            Ok(Some(bytes))
        }
        _ => Ok(None),
    }
}

/// What the GGUF weights of a model take in GPU memory, for the cluster scheduler to place it on
/// the executors' GPUs.
#[cfg(feature = "models")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GgufFootprint {
    /// The bytes of the weights every rank of a split loads.
    pub weights: u64,
    /// The bytes of the KV cache for `context` tokens; `None` when the model's header does not
    /// size it.
    pub kv_cache: Option<u64>,
    /// The tokens of context the model loads with: its `context_length`, else
    /// [`llms::chat::DEFAULT_CONTEXT_LENGTH`].
    pub context: u64,
    /// The next smaller quantization in the model's repository, and the bytes it takes with the
    /// same KV cache.
    pub smaller: Option<(String, u64)>,
}

#[cfg(feature = "models")]
impl GgufFootprint {
    /// The GPU memory the model needs: its weights and its KV cache.
    pub fn bytes(&self) -> u64 {
        self.weights.saturating_add(self.kv_cache.unwrap_or(0))
    }
}

/// What the GGUF weights of `component` take in GPU memory, with the KV cache of its context, for
/// the cluster scheduler to place it on the executors' GPUs: `None` for a model that loads no
/// GGUF weights on the executors ([`local_gguf_bytes`]). A Hugging Face model is read from the
/// Hub's listing and the first shard's header, without the weights, and loads with the default
/// context. A file model is read from its files on this host, and loads with its
/// `context_length`, else the default.
///
/// # Errors
///
/// Returns an error if the params do not parse, the Hub cannot be read, or a file cannot be
/// read.
#[cfg(feature = "models")]
pub(crate) async fn local_gguf_footprint(
    component: &Model,
    params: &HashMap<String, SecretString>,
    secrets: &Arc<RwLock<Secrets>>,
) -> Result<Option<GgufFootprint>, LlmError> {
    let default_context = u64::from(llms::chat::DEFAULT_CONTEXT_LENGTH);
    let kv_cache = |per_token: Option<u64>, context: u64| {
        per_token.map(|per_token| per_token.saturating_mul(context))
    };
    match component.get_source() {
        Some(ModelSource::HuggingFace) => {
            let Some(id) = component.get_model_id() else {
                return Ok(None);
            };
            let p = typed_params::<HuggingFaceModelParams>(
                component,
                params,
                ModelSource::HuggingFace,
                secrets,
            )
            .await?;
            let hub = llms::hf::HubParams {
                token: p.hf_token.as_ref(),
                token_in_spicepod: true,
                endpoint: p.hf_endpoint.as_deref(),
            };
            let files = component.gguf_selectors();
            let files: Vec<&str> = files.iter().map(String::as_str).collect();
            let footprint =
                llms::chat::hf_files::model_footprint(&id, &files, hub, &component.name)
                    .await
                    .map_err(|e| LlmError::FailedToLoadModel {
                        source: Box::new(e),
                    })?;
            if footprint.gguf.is_empty() {
                return Ok(None);
            }
            let kv_cache = kv_cache(footprint.kv_bytes_per_token, default_context);
            Ok(Some(GgufFootprint {
                weights: footprint.bytes,
                kv_cache,
                context: default_context,
                smaller: footprint.smaller.map(|q| {
                    (
                        llms::chat::gguf_files::printable(&q.name),
                        q.bytes.saturating_add(kv_cache.unwrap_or(0)),
                    )
                }),
            }))
        }
        Some(ModelSource::File) => {
            let Some(weights) = local_gguf_bytes(component, params, secrets).await? else {
                return Ok(None);
            };
            let p = typed_params::<FileModelParams>(component, params, ModelSource::File, secrets)
                .await?;
            let context = parse_context_length(&p)?
                .and_then(|length| u64::try_from(length).ok())
                .unwrap_or(default_context);
            let paths: Vec<std::path::PathBuf> = gguf_weight_paths(component)
                .iter()
                .map(std::path::PathBuf::from)
                .collect();
            let per_token = llms::chat::local_kv_bytes_per_token(&paths).await;
            Ok(Some(GgufFootprint {
                weights,
                kv_cache: kv_cache(per_token, context),
                context,
                smaller: None,
            }))
        }
        _ => Ok(None),
    }
}

#[cfg(feature = "models")]
async fn huggingface(
    model_id: Option<String>,
    component: &spicepod::component::model::Model,
    params: &HuggingFaceModelParams,
    topology: &LocalTopology,
) -> Result<Arc<dyn Chat>, LlmError> {
    let Some(id) = model_id else {
        return Err(LlmError::FailedToLoadModel {
            source: "No model id for Huggingface model".to_string().into(),
        });
    };

    let model_type = params.model_type.as_deref();
    let hub = llms::hf::HubParams {
        token: params.hf_token.as_ref(),
        // A chat model's `hf_token` is never loaded from a secret store.
        token_in_spicepod: true,
        endpoint: params.hf_endpoint.as_deref(),
    };

    // The model's GGUF files, or a GGUF quantization or its folder by name; the download
    // resolves them against the repository, and with none chooses a GGUF repository's
    // quantization.
    let files = component.gguf_selectors();
    let files: Vec<&str> = files.iter().map(String::as_str).collect();

    let chat_template_literal = params.chat_template.as_deref();
    let distributed = distributed_config(
        &component.name,
        params.distributed_backend,
        DistributedParams {
            node_rank: params.node_rank.as_deref(),
            nodes: params.nodes.as_deref(),
            head_url: params.head_url.as_deref(),
        },
        topology,
    )?;

    let default_reasoning_effort =
        default_reasoning_effort(component, ModelSource::HuggingFace.short_name());

    llms::chat::create_hf_model(
        &id,
        model_type,
        &files,
        hub,
        chat_template_literal,
        distributed,
        llms::chat::ReasoningDefault {
            model_name: &component.name,
            effort: default_reasoning_effort.as_ref(),
        },
    )
    .await
}

/// The model's `reasoning_effort` default from its `params`, in any accepted spelling, for
/// the loader to check against the chat template. A value that doesn't parse is left to the
/// request path, which reports it.
#[cfg(feature = "models")]
fn default_reasoning_effort(
    component: &spicepod::component::model::Model,
    prefix: &str,
) -> Option<async_openai::types::chat::ReasoningEffort> {
    get_openai_request_overrides(component, prefix)
        .into_iter()
        .find(|(key, _)| key == "reasoning_effort")
        .and_then(|(_, value)| serde_json::from_value(value).ok())
}

/// Where model `name` runs on this node: in cluster mode, where the scheduler placed it. As rank
/// 0 of a split, the model is told of a rank it loses ([`lost_rank_notice`]).
fn local_topology(rt: &Arc<Runtime>, name: &str) -> LocalTopology {
    let placement = rt.model_placement(name);
    LocalTopology {
        allow_insecure_connections: rt.df.cluster_config.allow_insecure_connections(),
        cluster: rt.df.cluster_config.effective_role().is_some(),
        #[cfg(feature = "models")]
        on_lost_rank: placement
            .as_ref()
            .filter(|placement| placement.rank == 0 && placement.world_size() > 1)
            .and_then(|_| lost_rank_notice(rt, name)),
        placement,
    }
}

/// What model `name` calls as rank 0 of a split on this executor when it loses a rank: it fails
/// the model and reports the loss to the schedulers ([`Runtime::lost_rank`]), under a new load
/// of the model. `None` on a process that is no cluster executor.
#[cfg(feature = "models")]
fn lost_rank_notice(rt: &Arc<Runtime>, name: &str) -> Option<llms::chat::OnLostRank> {
    let handle = tokio::runtime::Handle::try_current().ok()?;
    let generation = rt.model_placements()?.split_loading(name);
    let rt = Arc::downgrade(rt);
    let name = name.to_string();
    Some(llms::chat::OnLostRank::new(move |message| {
        let Some(rt) = rt.upgrade() else {
            return;
        };
        let name = name.clone();
        handle.spawn(async move { rt.lost_rank(&name, generation, message).await });
    }))
}

/// The multi-node topology params of a local model, as the Spicepod gives them.
#[cfg(feature = "models")]
#[derive(Clone, Copy, Default)]
struct DistributedParams<'a> {
    node_rank: Option<&'a str>,
    nodes: Option<&'a str>,
    head_url: Option<&'a str>,
}

/// How `model` is split across nodes: by the scheduler's placement in cluster mode, which refuses
/// the topology params, and by those params otherwise.
#[cfg(feature = "models")]
fn distributed_config(
    model: &str,
    distributed_backend: DistributedBackendSetting,
    params: DistributedParams<'_>,
    topology: &LocalTopology,
) -> Result<Option<llms::chat::DistributedConfig>, LlmError> {
    if !topology.cluster {
        return parse_distributed_config(
            distributed_backend,
            params,
            topology.allow_insecure_connections,
        );
    }
    refuse_static_ranks(model, distributed_backend, params)?;
    let Some(placement) = topology
        .placement
        .as_ref()
        .filter(|placement| placement.world_size() > 1)
    else {
        return Ok(None);
    };
    let config = llms::chat::DistributedConfig {
        backend: llms::chat::DistributedBackend::Ring,
        node_rank: placement.rank,
        nodes: placement.ranks.clone(),
        allow_insecure_connections: topology.allow_insecure_connections,
        head_url: None,
        on_lost_rank: topology.on_lost_rank.clone(),
    };
    config
        .validate()
        .map_err(|(param, message)| LlmError::InvalidParamValueError {
            param: param.to_string(),
            message,
        })?;
    Ok(Some(config))
}

/// Refuses, in cluster mode, a local model that sets the multi-node params that the scheduler's
/// placement takes the place of.
#[cfg(feature = "models")]
fn refuse_static_ranks(
    model: &str,
    distributed_backend: DistributedBackendSetting,
    params: DistributedParams<'_>,
) -> Result<(), LlmError> {
    let set = [
        ("node_rank", params.node_rank.is_some()),
        ("nodes", params.nodes.is_some()),
        ("head_url", params.head_url.is_some()),
        (
            "distributed_backend",
            distributed_backend != DistributedBackendSetting::None,
        ),
    ];
    match set.into_iter().find(|(_, set)| *set) {
        Some((param, _)) => Err(LlmError::ClusterAssignsRanks {
            model: model.to_string(),
            param,
        }),
        None => Ok(()),
    }
}

/// Parse the optional multi-node distributed-inference params (`distributed_backend`,
/// `node_rank`, `nodes`, `head_url`) of a local model into a
/// [`llms::chat::DistributedConfig`], with spiced's `--allow-insecure-connections`.
/// Returns `Ok(None)` when distributed mode is not requested.
#[cfg(feature = "models")]
fn parse_distributed_config(
    distributed_backend: DistributedBackendSetting,
    params: DistributedParams<'_>,
    allow_insecure_connections: bool,
) -> Result<Option<llms::chat::DistributedConfig>, LlmError> {
    let DistributedParams {
        node_rank,
        nodes,
        head_url,
    } = params;
    let backend = match distributed_backend {
        DistributedBackendSetting::None => {
            // Distributed is off: reject orphan topology params so forgetting (or
            // mistyping) `distributed_backend` doesn't silently run single-node
            // while `nodes`/`node_rank` look configured.
            if nodes.is_some() || node_rank.is_some() || head_url.is_some() {
                return Err(LlmError::InvalidParamValueError {
                    param: "distributed_backend".to_string(),
                    message: "`nodes`/`node_rank`/`head_url` are set but `distributed_backend` is not `ring`; set `distributed_backend: ring` to enable multi-node inference, or remove `nodes`/`node_rank`/`head_url`.".to_string(),
                });
            }
            return Ok(None);
        }
        DistributedBackendSetting::Ring => llms::chat::DistributedBackend::Ring,
    };

    let node_rank = match node_rank.map(str::trim) {
        None | Some("") => 0,
        Some(raw) => raw
            .parse::<usize>()
            .map_err(|_| LlmError::InvalidParamValueError {
                param: "node_rank".to_string(),
                message: format!("Must be a non-negative integer, got '{raw}'"),
            })?,
    };

    let nodes: Vec<String> = nodes.map_or_default(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect()
    });
    if nodes.is_empty() {
        return Err(LlmError::InvalidParamValueError {
            param: "nodes".to_string(),
            message:
                "`distributed_backend: ring` requires `nodes`: a comma-separated, rank-ordered list of node addresses (e.g. `10.0.0.1,10.0.0.2`)."
                    .to_string(),
        });
    }

    let head_url = head_url
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(parse_head_url)
        .transpose()?;

    let config = llms::chat::DistributedConfig {
        backend,
        node_rank,
        nodes,
        allow_insecure_connections,
        head_url,
        on_lost_rank: None,
    };
    config
        .validate()
        .map_err(|(param, message)| LlmError::InvalidParamValueError {
            param: param.to_string(),
            message,
        })?;
    Ok(Some(config))
}

/// `head_url`, checked to be an `http` or `https` URL with a host, so a refusal never names
/// something a client cannot request.
#[cfg(feature = "models")]
fn parse_head_url(raw: &str) -> Result<String, LlmError> {
    match url::Url::parse(raw) {
        Ok(url) if matches!(url.scheme(), "http" | "https") && url.host_str().is_some() => {
            Ok(raw.to_string())
        }
        _ => Err(LlmError::InvalidParamValueError {
            param: "head_url".to_string(),
            message: format!(
                "Must be the http or https URL clients reach the head at, such as 'http://192.168.1.100:8090', got '{raw}'"
            ),
        }),
    }
}

async fn databricks(
    model_name: &str,
    model_id: Option<String>,
    raw_params: &HashMap<String, SecretString>,
    params: &DatabricksModelParams,
    key_in_spicepod: Option<&str>,
    token_provider_registry: Arc<TokenProviderRegistry>,
) -> Result<Arc<dyn Chat>, LlmError> {
    // Required parameters
    let Some(endpoint) = params.endpoint.as_deref() else {
        return Err(LlmError::MissingParamError {
            param_key: "databricks_endpoint",
        });
    };
    let Some(model_id) = model_id else {
        return Err(LlmError::ModelNotProvided {
            model_source: "databricks".to_string(),
        });
    };

    // Optional parameters.
    let token_opt = params.token.as_ref().map(ExposeSecret::expose_secret);
    let client_id = crate::token_providers::databricks::component_client_id(
        raw_params,
        params.client_id.as_ref(),
        params.client_secret.as_ref(),
    );
    let client_secret = params
        .client_secret
        .as_ref()
        .map(ExposeSecret::expose_secret);

    #[cfg(feature = "databricks")]
    let user_agent = Some(data_components::databricks::user_agent());
    #[cfg(not(feature = "databricks"))]
    let user_agent: Option<&'static str> = None;

    if let Some(identity) = params
        .federation(
            raw_params,
            crate::token_providers::databricks::in_github_actions(),
        )
        .workload_identity(
            key_in_spicepod,
            params.token.is_some() || params.client_secret.is_some(),
        )
        .map_err(model_error)?
    {
        let token_provider = get_workload_identity_token_provider(
            &format!("model '{model_name}' (databricks)"),
            endpoint,
            identity,
        )
        .await
        .map_err(model_error)?;
        return Ok(Arc::new(
            llms::databricks::from_token_provider(
                endpoint,
                model_id.as_str(),
                token_provider,
                user_agent,
                HealthCheck::Required,
            )
            .map_err(client_error)?,
        ) as Arc<dyn Chat>);
    }

    match (token_opt, client_id, client_secret) {
        (Some(_), Some(_) | None, Some(_)) => {
            Err(LlmError::FailedToLoadModel {
                source: "Either `databricks_token` or `databricks_client_id` and `databricks_client_secret` should be provided, not both.".into(),
            })
        }
        (Some(_), Some(_), None) => {
            Err(LlmError::FailedToLoadModel {
                source: "Either `databricks_token` or `databricks_client_id` and `databricks_client_secret` should be provided.".into(),
            })
        }
        // Not `FailedToLoadModel`, which presents the cause as a bug to report.
        (None, None, None) => Err(LlmError::FailedToAuthenticate {
            source: format!(
                "Found no credential for model '{model_name}' (databricks). {}. See: https://spiceai.org/docs/components/models/databricks",
                crate::token_providers::databricks::NO_CREDENTIAL_MESSAGE
            )
            .into(),
        }),
        (None, None, Some(_client_secret)) => {
            Err(LlmError::FailedToLoadModel {
                source: "If `databricks_client_secret` is provided, `databricks_client_id` must also be provided.".into(),
            })
        }
        (Some(token), None, None) => Ok(Arc::new(
            llms::databricks::from_access_token(endpoint, model_id.as_str(), token, user_agent)
                .map_err(client_error)?,
        ) as Arc<dyn Chat>),
        (None, Some(client_id), Some(client_secret)) => {
            let token_provider = token_provider_registry
                .get_or_create_provider(format!("databricks_m2m_{endpoint}_{client_id}"), || async {
                    DatabricksM2MTokenProvider::try_new(
                        endpoint.to_string(),
                        client_id.to_string(),
                        client_secret.into(),
                    )
                    .await
                })
                .await
            .map_err(|e| LlmError::FailedToLoadModel {
                source: Box::from(format!(
                    "Could not retrieve M2M tokens from Databricks. Error: {e}"
                )),
            })?;
            Ok(Arc::new(
                llms::databricks::from_token_provider(
                    endpoint,
                    model_id.as_str(),
                    token_provider,
                    user_agent,
                    HealthCheck::Required,
                )
                .map_err(client_error)?,
            ) as Arc<dyn Chat>)
        }
        (None, Some(client_id), None) => {
            let token_provider = token_provider_registry
                .get_or_create_provider::<DatabricksU2MTokenProvider, std::convert::Infallible, _, _>(format!("databricks_u2m_{endpoint}_{client_id}"), || async {
                    Ok(DatabricksU2MTokenProvider::new(
                        endpoint.to_string(),
                        client_id.to_string(),
                    ))
                })
                .await.boxed().map_err(|e| LlmError::FailedToLoadModel {
                source: Box::from(format!(
                    "Could not retrieve U2M tokens from Databricks. Error: {e}"
                )),
            })?;

            Ok(Arc::new(
                llms::databricks::from_token_provider(
                    endpoint,
                    model_id.as_str(),
                    token_provider,
                    user_agent,
                    HealthCheck::Skip,
                )
                .map_err(client_error)?,
            ) as Arc<dyn Chat>)
        }
    }
}

/// The load error for a model whose HTTP client could not be built, which happens only when its
/// TLS backend cannot be initialized.
pub(crate) fn client_error(source: async_openai::error::OpenAIError) -> LlmError {
    LlmError::FailedToLoadModel {
        source: Box::new(source),
    }
}

/// Builds a chat model served by the Spice.ai Cloud Platform, or by another Spice runtime
/// (a Spice-to-Spice connection). Both expose an `OpenAI`-compatible API under `/v1`.
fn spiceai(
    model_id: Option<String>,
    params: &SpiceAiModelParams,
) -> Result<Arc<dyn Chat>, LlmError> {
    // Treat a blank id the same as a missing one: a client built with an empty model name fails
    // later with a far less obvious error.
    let Some(model_id) = model_id.filter(|id| !id.trim().is_empty()) else {
        return Err(LlmError::ModelNotProvided {
            model_source: "spiceai".to_string(),
        });
    };

    // The spec default guarantees `endpoint` is always set (the Spice.ai Cloud
    // Platform when the user leaves it unset).
    let endpoint = params.endpoint.as_str();
    let api_key = params.api_key.as_ref().map(ExposeSecret::expose_secret);

    // A self-hosted Spice runtime may not require authentication, but the Spice.ai Cloud Platform
    // always does — so an unset key there is a misconfiguration, not a valid anonymous setup.
    // A blank key is what a reference to an unset variable leaves, so there it is an unset one.
    if api_key.is_none_or(|key| key.trim().is_empty())
        && llms::spiceai::is_cloud_platform(Some(endpoint))
    {
        return Err(LlmError::FailedToAuthenticate {
            source: "Missing `spiceai_api_key`. Models served by the Spice.ai Cloud Platform require an API key. Set `spiceai_api_key`, or set `spiceai_endpoint` to the Spice runtime serving the model. See: https://spiceai.org/docs/components/models/spiceai".into(),
        });
    }

    Ok(Arc::new(llms::spiceai::new_spiceai_chat_client(
        model_id,
        Some(endpoint),
        api_key,
    )) as Arc<dyn Chat>)
}

async fn openai(
    model_name: &str,
    model_id: Option<String>,
    raw_params: &HashMap<String, SecretString>,
    params: &OpenAiModelParams,
) -> Result<Arc<dyn Chat>, LlmError> {
    let api_base = Some(params.endpoint.as_str());
    let api_key = params.api_key.as_ref().map(ExposeSecret::expose_secret);
    let org_id = params.org_id.as_deref();
    let project_id = params.project_id.as_deref();
    let usage_tier = Some(params.usage_tier);
    let chat_backend = params.responses_api;

    validate_temperature(raw_params, "openai")?;

    let model = model_id.unwrap_or(DEFAULT_LLM_MODEL.to_string());
    let label = format!("model '{model_name}' (openai)");
    if let Some(client) = workload_identity::openai_federated_client(
        &label,
        &model,
        &params.federation(),
        workload_identity::openai_api_key_in_spicepod(raw_params),
        chat_backend,
    )
    .await
    .map_err(workload_identity::FederationError::into_llm_error)?
    {
        return Ok(Arc::new(client) as Arc<dyn Chat>);
    }
    if let Some(message) =
        workload_identity::openai_missing_credential(&label, api_key, params.endpoint.as_str())
    {
        return Err(LlmError::FailedToAuthenticate {
            source: message.into(),
        });
    }

    Ok(Arc::new(
        llms::openai::new_openai_client_with_chat_backend(
            model,
            api_base,
            api_key,
            org_id,
            project_id,
            usage_tier,
            chat_backend,
        )
        .map_err(client_error)?,
    ) as Arc<dyn Chat>)
}

/// Rejects a negative or unparseable `temperature` override at load time rather
/// than deferring to a request-time provider error. The value is read from the
/// raw params map because overrides are passthrough (see [`super::params::common`]),
/// accepting the unprefixed, `{prefix}_`-prefixed, and legacy `openai_` forms.
fn validate_temperature(
    raw_params: &HashMap<String, SecretString>,
    prefix: &str,
) -> Result<(), LlmError> {
    let temperature = raw_params
        .get("temperature")
        .or_else(|| raw_params.get(&format!("{prefix}_temperature")))
        .or_else(|| raw_params.get("openai_temperature"))
        .map(ExposeSecret::expose_secret);

    if let Some(temperature_str) = temperature
        && !matches!(temperature_str.parse::<f64>(), Ok(t) if t >= 0.0)
    {
        return Err(LlmError::InvalidParamValueError {
            param: "openai_temperature".to_string(),
            message: "Ensure it is a non-negative number.".to_string(),
        });
    }
    Ok(())
}

/// An Azure model's client, for chat or responses: the one workload identity federation builds
/// when the model is configured for it, or else the one its `azure_api_key` or
/// `azure_entra_token` builds. `component_name` is the model's name in the Spicepod.
pub(crate) enum AzureClient {
    Federated(llms::openai::Openai<llms::openai::AzureTokenConfig>),
    Key(llms::openai::Openai<llms::openai::AzureConfig>),
}

pub(crate) async fn azure_client(
    model_id: Option<String>,
    component_name: &str,
    params: &AzureModelParams,
) -> Result<AzureClient, LlmError> {
    let Some(model_name) = model_id else {
        return Err(LlmError::FailedToLoadModel {
            source: format!(
    "Azure model '{component_name}' requires a model ID in the format `from:azure:<model_id>`. See https://spiceai.org/docs/components/models/azure for details."
).into(),
        });
    };
    let api_base = params.endpoint.as_deref();
    let api_key = params.api_key.as_ref().map(ExposeSecret::expose_secret);
    let entra_token = params.entra_token.as_ref().map(ExposeSecret::expose_secret);

    if api_base.is_none() {
        return Err(LlmError::FailedToLoadModel {
            source: format!(
    "Azure model '{model_name}' requires the 'endpoint' parameter. See https://spiceai.org/docs/components/models/azure for details."
).into(),
        });
    }

    if api_key.is_some() && entra_token.is_some() {
        return Err(LlmError::FailedToLoadModel {
            source: format!(
                "Azure model '{model_name}' allows only one of 'azure_api_key' or 'azure_entra_token'. See https://spiceai.org/docs/components/models/azure for details."
            )
            .into(),
        });
    }

    let key_param = params.key_param();
    if let Some(client) = workload_identity::azure_federated_client(
        &format!("model '{component_name}' (azure)"),
        &model_name,
        &params.federation(),
        key_param,
        key_param.is_some(),
        &workload_identity::AzureEnvironment::from_process(),
        params.responses_api,
    )
    .await
    .map_err(workload_identity::FederationError::into_llm_error)?
    {
        return Ok(AzureClient::Federated(client));
    }

    Ok(AzureClient::Key(
        llms::openai::new_azure_client_with_chat_backend(
            model_name,
            api_base,
            params.api_version.as_deref(),
            params.deployment_name.as_deref(),
            entra_token,
            api_key,
            params.responses_api,
        )
        .map_err(client_error)?,
    ))
}

async fn azure(
    model_id: Option<String>,
    component_name: &str,
    params: &AzureModelParams,
) -> Result<Arc<dyn Chat>, LlmError> {
    Ok(
        match azure_client(model_id, component_name, params).await? {
            AzureClient::Federated(client) => Arc::new(client) as Arc<dyn Chat>,
            AzureClient::Key(client) => Arc::new(client) as Arc<dyn Chat>,
        },
    )
}

#[cfg(feature = "models")]
async fn file(
    component: &spicepod::component::model::Model,
    params: &FileModelParams,
    topology: &LocalTopology,
) -> Result<Arc<dyn Chat>, LlmError> {
    let model_weights = component.find_all_file_path(ModelFileType::Weights);
    if model_weights.is_empty() {
        return Err(LlmError::FailedToLoadModel {
            source: "No 'weights_path' parameter provided".into(),
        });
    }

    llms::chat::reject_unsafe_weight_formats(
        model_weights.as_slice(),
        params.trust_pickle.is_trusted(),
    )
    .map_err(|source| LlmError::FailedToLoadModel {
        source: Box::new(source),
    })?;

    let tokenizer_path = component.find_any_file_path(ModelFileType::Tokenizer);
    let tokenizer_config_path = component.find_any_file_path(ModelFileType::TokenizerConfig);
    let config_path = component.find_any_file_path(ModelFileType::Config);
    let generation_config = component.find_any_file_path(ModelFileType::GenerationConfig);
    let distributed = distributed_config(
        &component.name,
        params.distributed_backend,
        DistributedParams {
            node_rank: params.node_rank.as_deref(),
            nodes: params.nodes.as_deref(),
            head_url: params.head_url.as_deref(),
        },
        topology,
    )?;
    let context_length = parse_context_length(params)?;
    let paged_attention = params.paged_attention;

    let chat_template_literal = params.chat_template.as_deref();
    let default_reasoning_effort =
        default_reasoning_effort(component, ModelSource::File.short_name());

    llms::chat::create_local_model(
        model_weights.as_slice(),
        config_path.as_deref(),
        tokenizer_path.as_deref(),
        tokenizer_config_path.as_deref(),
        generation_config.as_deref(),
        distributed,
        llms::chat::LocalModelOptions {
            chat_template_literal,
            context_length,
            paged_attention,
            reasoning: llms::chat::ReasoningDefault {
                model_name: &component.name,
                effort: default_reasoning_effort.as_ref(),
            },
            ..llms::chat::LocalModelOptions::default()
        },
    )
    .await
}

/// Parse the optional `context_length` model parameter (maximum sequence length,
/// in tokens) for locally served models. Returns `None` when unset or empty, so
/// the engine default applies. Rejects non-integer or zero values.
#[cfg(feature = "models")]
fn parse_context_length(params: &FileModelParams) -> Result<Option<usize>, LlmError> {
    let raw = params.context_length.as_deref().unwrap_or_default().trim();
    if raw.is_empty() {
        return Ok(None);
    }
    match raw.parse::<usize>() {
        Ok(n) if n > 0 => Ok(Some(n)),
        _ => Err(LlmError::InvalidParamValueError {
            param: "context_length".to_string(),
            message: format!("Must be a positive integer number of tokens, got '{raw}'"),
        }),
    }
}

// Get OpenAI compatible request parameter overrides.
// Prioritizes parameters without prefix, then model prefix (e.g., `hf_temperature`), then deprecated (e.g. `openai_temperature`) parameters.
/// The model's `params` value for the request default `key`, by the documented spelling
/// first: unprefixed for `OpenAI`, `{prefix}_` for every other provider. The other spellings
/// are deprecated aliases, read only when it is absent. Chat completions and the Responses
/// API both read their defaults through this, so the two agree on which value applies.
pub(crate) fn request_default<'a>(model: &'a Model, prefix: &str, key: &str) -> Option<&'a Value> {
    let prefixed = format!("{prefix}_{key}");
    let legacy = format!("openai_{key}");
    let spellings = if prefix == ModelSource::OpenAi.short_name() {
        [key, legacy.as_str(), legacy.as_str()]
    } else {
        [prefixed.as_str(), key, legacy.as_str()]
    };
    spellings.iter().find_map(|name| model.params.get(*name))
}

pub fn get_openai_request_overrides(model: &Model, prefix: &str) -> Vec<(String, Value)> {
    let mut request_overrides: HashMap<String, Value> = HashMap::new();
    for &key in OPENAI_DEFAULT_PARAM_KEYS.iter() {
        if let Some(v) = request_default(model, prefix, key) {
            request_overrides.insert(key.to_string(), v.clone());
        }
    }

    request_overrides.into_iter().collect()
}

#[cfg(all(test, feature = "models"))]
/// For tests: a GGUF header whose keys size its KV cache: `layers` layers of 8 KV heads, each key and
/// value 128 wide.
pub(crate) fn sized_gguf_header(layers: u32) -> Vec<u8> {
    let string = |bytes: &mut Vec<u8>, text: &str| {
        let len = u64::try_from(text.len()).unwrap_or(u64::MAX);
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
    };
    let counts = [
        ("qwen3.block_count", layers),
        ("qwen3.attention.head_count", 16),
        ("qwen3.attention.head_count_kv", 8),
        ("qwen3.attention.key_length", 128),
        ("qwen3.attention.value_length", 128),
    ];
    let mut bytes = b"GGUF".to_vec();
    bytes.extend_from_slice(&3u32.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&6u64.to_le_bytes());
    string(&mut bytes, "general.architecture");
    bytes.extend_from_slice(&8u32.to_le_bytes());
    string(&mut bytes, "qwen3");
    for (key, value) in counts {
        string(&mut bytes, key);
        bytes.extend_from_slice(&4u32.to_le_bytes());
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

#[cfg(test)]
mod test {
    use super::*;
    #[cfg(feature = "models")]
    use llms::chat::PagedAttentionMode;
    use serde_json::Number;
    use spicepod::component::model::Model;

    /// Builds a [`FileModelParams`] from key/value pairs for testing the local-model
    /// parsers in isolation from spicepod deserialization.
    #[cfg(feature = "models")]
    async fn file_params(pairs: &[(&str, &str)]) -> FileModelParams {
        let map: HashMap<String, SecretString> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), SecretString::from((*v).to_string())))
            .collect();
        FileModelParams::try_from_params("model file", map, &empty_secrets())
            .await
            .expect("file params should deserialize")
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn context_length_defaults_to_none() {
        assert_eq!(
            parse_context_length(&file_params(&[]).await).expect("absent context_length is valid"),
            None
        );
        // Whitespace-only is treated as unset rather than as a parse failure, so an empty
        // template value falls back to the engine default.
        assert_eq!(
            parse_context_length(&file_params(&[("context_length", "  ")]).await)
                .expect("blank context_length is valid"),
            None
        );
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn context_length_parses_positive_integers() {
        assert_eq!(
            parse_context_length(&file_params(&[("context_length", " 8192 ")]).await)
                .expect("positive context_length is valid"),
            Some(8192)
        );
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn context_length_rejects_zero_and_non_integers() {
        for bad in ["0", "-1", "4096.5", "many"] {
            let err = parse_context_length(&file_params(&[("context_length", bad)]).await)
                .expect_err("non-positive-integer context_length should be invalid");
            assert!(
                matches!(err, LlmError::InvalidParamValueError { ref param, .. } if param == "context_length"),
                "unexpected error for {bad:?}: {err}"
            );
        }
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn paged_attention_defaults_to_auto() {
        assert_eq!(
            file_params(&[]).await.paged_attention,
            PagedAttentionMode::Auto
        );
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn paged_attention_reads_the_configured_mode() {
        // The accepted vocabulary and its case-insensitivity are covered where `FromStr`
        // lives; what matters here is that the param reaches the struct at all.
        assert_eq!(
            file_params(&[("paged_attention", "disabled")])
                .await
                .paged_attention,
            PagedAttentionMode::Disabled
        );
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn paged_attention_rejects_values_outside_the_spec() {
        // A Spicepod that spells this `true`/`false` has to fail loudly, naming the values
        // it should have used, rather than have one of them quietly read as a mode.
        let map: HashMap<String, SecretString> =
            [("paged_attention".to_string(), SecretString::from("true"))].into();
        let err = FileModelParams::try_from_params("model file", map, &empty_secrets())
            .await
            .expect_err("a value outside the spec should be invalid");
        let message = err.to_string();
        assert!(message.contains("auto"), "{message}");
        assert!(message.contains("disabled"), "{message}");
    }

    #[test]
    fn test_get_openai_request_overrides_with_deprecated() {
        let mut model = Model::new("hf:test_model", "test_model");
        model.params.insert(
            "openai_temperature".to_string(),
            Value::Number(Number::from_f64(0.7).expect("valid number")),
        );
        let overrides = get_openai_request_overrides(&model, "hf");
        assert_eq!(overrides.len(), 1);
        assert!(overrides.iter().any(|(k, v)| k == "temperature"
            && v == &Value::Number(Number::from_f64(0.7).expect("valid number"))));
    }

    #[test]
    fn a_prefixed_override_takes_precedence_over_its_bare_alias() {
        let mut model = Model::new("hf:test_model", "test_model");
        model.params.insert(
            "reasoning_effort".to_string(),
            Value::String("high".to_string()),
        );
        model.params.insert(
            "hf_reasoning_effort".to_string(),
            Value::String("low".to_string()),
        );
        assert_eq!(
            get_openai_request_overrides(&model, "hf"),
            vec![(
                "reasoning_effort".to_string(),
                Value::String("low".to_string())
            )]
        );
    }

    #[test]
    fn a_bare_override_applies_when_its_prefixed_form_is_absent() {
        let mut model = Model::new("file:/models/qwen3.gguf", "test_model");
        model.params.insert(
            "reasoning_effort".to_string(),
            Value::String("none".to_string()),
        );
        assert_eq!(
            get_openai_request_overrides(&model, "file"),
            vec![(
                "reasoning_effort".to_string(),
                Value::String("none".to_string())
            )]
        );
    }

    #[test]
    fn openai_reads_the_bare_override_before_its_deprecated_prefixed_form() {
        let mut model = Model::new("openai:gpt-5", "test_model");
        model.params.insert(
            "reasoning_effort".to_string(),
            Value::String("high".to_string()),
        );
        model.params.insert(
            "openai_reasoning_effort".to_string(),
            Value::String("low".to_string()),
        );
        assert_eq!(
            get_openai_request_overrides(&model, "openai"),
            vec![(
                "reasoning_effort".to_string(),
                Value::String("high".to_string())
            )]
        );
    }

    #[test]
    fn test_get_openai_request_overrides_with_model_prefix() {
        let mut model = Model::new("hf:test_model", "test_model");
        model.params.insert(
            "hf_temperature".to_string(),
            Value::Number(Number::from_f64(0.7).expect("valid number")),
        );
        model.params.insert(
            "hf_max_completion_tokens".to_string(),
            Value::Number(1.into()),
        );
        let overrides = get_openai_request_overrides(&model, "hf");
        assert_eq!(overrides.len(), 2);
        assert!(overrides.iter().any(|(k, v)| k == "temperature"
            && v == &Value::Number(Number::from_f64(0.7).expect("valid number"))));
        assert!(
            overrides
                .iter()
                .any(|(k, v)| k == "max_completion_tokens" && v == &Value::Number(1.into()))
        );
    }

    #[test]
    fn test_get_openai_request_overrides_with_prompt_cache_key() {
        let mut model = Model::new("hf:test_model", "test_model");
        model.params.insert(
            "hf_prompt_cache_key".to_string(),
            Value::String("schema-context".to_string()),
        );

        let overrides = get_openai_request_overrides(&model, "hf");

        assert_eq!(overrides.len(), 1);
        assert!(
            overrides
                .iter()
                .any(|(key, value)| key == "prompt_cache_key"
                    && value == &Value::String("schema-context".to_string()))
        );
    }

    #[test]
    // Param with <model-prefix> takes precedence over the deprecated openai_ prefix.
    fn test_get_openai_request_overrides_with_model_prefix_and_deprecated() {
        let mut model = Model::new("hf:test_model", "test_model");
        model.params.insert(
            "hf_temperature".to_string(),
            Value::Number(Number::from_f64(0.7).expect("valid number")),
        );
        model.params.insert(
            "hf_reasoning_effort".to_string(),
            Value::String("low".into()),
        );
        model.params.insert(
            "hf_max_completion_tokens".to_string(),
            Value::Number(1.into()),
        );
        model.params.insert(
            "openai_temperature".to_string(),
            Value::Number(Number::from_f64(0.6).expect("valid number")),
        );
        model.params.insert(
            "openai_max_completion_tokens".to_string(),
            Value::Number(2.into()),
        );
        let overrides = get_openai_request_overrides(&model, "hf");
        assert_eq!(overrides.len(), 3);
        assert!(overrides.iter().any(|(k, v)| k == "temperature"
            && v == &Value::Number(Number::from_f64(0.7).expect("valid number"))));
        assert!(
            overrides
                .iter()
                .any(|(k, v)| k == "reasoning_effort" && v == &Value::String("low".into()))
        );
        assert!(
            overrides
                .iter()
                .any(|(k, v)| k == "max_completion_tokens" && v == &Value::Number(1.into()))
        );
    }

    /// Runs `parse_distributed_config` from an already-parsed backend plus
    /// `(key, value)` pairs for `node_rank`/`nodes`. The accepted vocabulary for
    /// `distributed_backend` itself, and its case-insensitivity, are covered where
    /// `DistributedBackendSetting`'s `FromStr` lives; this exercises the cross-field
    /// validation between the backend and the topology params.
    #[cfg(feature = "models")]
    fn parse_dist(
        backend: DistributedBackendSetting,
        pairs: &[(&str, &str)],
    ) -> Result<Option<llms::chat::DistributedConfig>, LlmError> {
        let get = |k: &str| pairs.iter().find(|(pk, _)| *pk == k).map(|(_, v)| *v);
        parse_distributed_config(
            backend,
            DistributedParams {
                node_rank: get("node_rank"),
                nodes: get("nodes"),
                head_url: get("head_url"),
            },
            false,
        )
    }

    #[cfg(feature = "models")]
    #[test]
    fn cluster_mode_splits_a_model_by_the_schedulers_placement_alone() {
        let placed = |rank: usize, ranks: &[&str]| LocalTopology {
            allow_insecure_connections: true,
            cluster: true,
            placement: Some(crate::cluster::model_placement::ModelPlacement {
                rank,
                ranks: ranks.iter().map(ToString::to_string).collect(),
                sequence: 1,
            }),
            on_lost_rank: None,
        };
        let unplaced = LocalTopology {
            cluster: true,
            ..placed(0, &[])
        };
        let topology_params = DistributedParams {
            node_rank: Some("1"),
            nodes: Some("10.0.0.1,10.0.0.2"),
            head_url: None,
        };

        let refused = distributed_config(
            "glm",
            DistributedBackendSetting::Ring,
            topology_params,
            &placed(0, &["10.0.0.1", "10.0.0.2"]),
        )
        .expect_err("cluster mode refuses node_rank");
        assert_eq!(
            refused.to_string(),
            "Model 'glm' sets params.node_rank, but spiced is running in cluster mode, where the scheduler assigns ranks. Remove distributed_backend, node_rank, nodes, and head_url from 'glm'."
        );
        assert!(refused.is_configuration_error());
        let backend_alone = distributed_config(
            "glm",
            DistributedBackendSetting::Ring,
            DistributedParams::default(),
            &unplaced,
        )
        .expect_err("cluster mode refuses distributed_backend");
        assert!(
            backend_alone
                .to_string()
                .starts_with("Model 'glm' sets params.distributed_backend, but"),
            "{backend_alone}"
        );

        let none = DistributedBackendSetting::None;
        let params = DistributedParams::default();
        assert!(
            distributed_config("glm", none, params, &unplaced)
                .expect("an unplaced model runs on one node")
                .is_none()
        );
        assert!(
            distributed_config("glm", none, params, &placed(0, &["10.0.0.1"]))
                .expect("a model placed on one executor runs on it")
                .is_none()
        );
        let split = distributed_config("glm", none, params, &placed(1, &["10.0.0.1", "10.0.0.2"]))
            .expect("a placement across two executors splits the model")
            .expect("split");
        assert_eq!(split.node_rank, 1);
        assert_eq!(split.nodes, vec!["10.0.0.1", "10.0.0.2"]);
        assert!(split.allow_insecure_connections);
        assert_eq!(split.head_url, None);
        assert!(
            split.on_lost_rank.is_none(),
            "a later rank is told of no lost rank"
        );
        let told = LocalTopology {
            on_lost_rank: Some(llms::chat::OnLostRank::new(|_| {})),
            ..placed(0, &["10.0.0.1", "10.0.0.2"])
        };
        assert!(
            distributed_config("glm", none, params, &told)
                .expect("a placement across two executors splits the model")
                .expect("split")
                .on_lost_rank
                .is_some(),
            "rank 0 passes on what it calls when it loses a rank"
        );

        let standalone = LocalTopology {
            cluster: false,
            ..placed(0, &[])
        };
        let configured = distributed_config(
            "glm",
            DistributedBackendSetting::Ring,
            topology_params,
            &standalone,
        )
        .expect("outside cluster mode the params split the model")
        .expect("split");
        assert_eq!(configured.node_rank, 1);
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_none_is_single_node() {
        assert!(
            parse_dist(DistributedBackendSetting::None, &[])
                .expect("`none` backend is valid")
                .is_none()
        );
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_ring_parses_topology() {
        let cfg = parse_dist(
            DistributedBackendSetting::Ring,
            &[("nodes", "10.0.0.1, 10.0.0.2"), ("node_rank", "1")],
        )
        .expect("valid ring config")
        .expect("ring config is Some");
        assert_eq!(cfg.backend, llms::chat::DistributedBackend::Ring);
        assert_eq!(cfg.node_rank, 1);
        assert_eq!(
            cfg.nodes,
            vec!["10.0.0.1".to_string(), "10.0.0.2".to_string()]
        );
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_ring_requires_nodes() {
        let err = parse_dist(DistributedBackendSetting::Ring, &[])
            .expect_err("ring without nodes is invalid");
        assert!(matches!(
            err,
            LlmError::InvalidParamValueError { ref param, .. } if param == "nodes"
        ));
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_rejects_rank_out_of_range() {
        let err = parse_dist(
            DistributedBackendSetting::Ring,
            &[("nodes", "10.0.0.1,10.0.0.2"), ("node_rank", "2")],
        )
        .expect_err("rank >= world size is invalid");
        assert!(matches!(
            err,
            LlmError::InvalidParamValueError { ref param, .. } if param == "node_rank"
        ));
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_ring_keeps_the_head_url_clients_reach() {
        let cfg = parse_dist(
            DistributedBackendSetting::Ring,
            &[
                ("nodes", "10.42.9.100,10.42.9.101"),
                ("node_rank", "1"),
                ("head_url", " http://192.168.1.100:8090 "),
            ],
        )
        .expect("valid ring config")
        .expect("ring config is Some");
        assert_eq!(cfg.head_url.as_deref(), Some("http://192.168.1.100:8090"));
        let unset = parse_dist(
            DistributedBackendSetting::Ring,
            &[("nodes", "10.42.9.100,10.42.9.101"), ("node_rank", "1")],
        )
        .expect("valid ring config")
        .expect("ring config is Some");
        assert_eq!(unset.head_url, None);
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_refuses_a_head_url_that_is_not_an_http_url() {
        for raw in ["192.168.1.100:8090", "ftp://192.168.1.100", "http://"] {
            let err = parse_dist(
                DistributedBackendSetting::Ring,
                &[("nodes", "10.0.0.1,10.0.0.2"), ("head_url", raw)],
            )
            .expect_err("not an http URL");
            let LlmError::InvalidParamValueError { param, message } = err else {
                panic!("expected an invalid param error for {raw}");
            };
            assert_eq!(param, "head_url");
            assert_eq!(
                message,
                format!(
                    "Must be the http or https URL clients reach the head at, such as 'http://192.168.1.100:8090', got '{raw}'"
                )
            );
        }
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_rejects_an_orphan_head_url_without_backend() {
        let err = parse_dist(
            DistributedBackendSetting::None,
            &[("head_url", "http://192.168.1.100:8090")],
        )
        .expect_err("head_url without the ring backend is invalid");
        assert!(matches!(
            err,
            LlmError::InvalidParamValueError { ref param, .. } if param == "distributed_backend"
        ));
    }

    #[cfg(feature = "models")]
    #[test]
    fn distributed_rejects_orphan_nodes_without_backend() {
        let err = parse_dist(
            DistributedBackendSetting::None,
            &[("nodes", "10.0.0.1,10.0.0.2")],
        )
        .expect_err("nodes without ring backend is invalid");
        assert!(matches!(
            err,
            LlmError::InvalidParamValueError { ref param, .. } if param == "distributed_backend"
        ));
    }

    fn empty_secrets() -> Arc<RwLock<Secrets>> {
        Arc::new(RwLock::new(Secrets::new()))
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn a_file_model_is_sized_by_each_file_of_its_gguf_series_once() {
        let dir = tempfile::tempdir().expect("temp dir");
        let first = dir.path().join("m-00001-of-00002.gguf");
        let second = dir.path().join("m-00002-of-00002.gguf");
        std::fs::write(&first, [0_u8; 3]).expect("write the first shard");
        std::fs::write(&second, [0_u8; 5]).expect("write the second shard");
        let mut model = Model::new(format!("file:{}", first.display()), "m");
        model
            .files
            .push(spicepod::component::model::ModelFile::from_path(&second));
        assert_eq!(
            local_gguf_bytes(&model, &HashMap::new(), &empty_secrets())
                .await
                .expect("sized"),
            Some(8),
            "both shards, each counted once, though each names the series"
        );

        let safetensors = dir.path().join("model.safetensors");
        std::fs::write(&safetensors, [0_u8; 7]).expect("write the safetensors");
        let model = Model::new(format!("file:{}", safetensors.display()), "s");
        assert_eq!(
            local_gguf_bytes(&model, &HashMap::new(), &empty_secrets())
                .await
                .expect("sized"),
            None,
            "a model without GGUF weights is not placed"
        );

        let model = Model::new(
            format!("file:{}", dir.path().join("gone-Q4_K_M.gguf").display()),
            "gone",
        );
        local_gguf_bytes(&model, &HashMap::new(), &empty_secrets())
            .await
            .expect_err("a GGUF file that cannot be read is an error, not a size of 0");
    }

    #[tokio::test]
    #[cfg(feature = "models")]
    async fn a_file_model_needs_its_weights_and_the_kv_cache_of_its_context() {
        let dir = tempfile::tempdir().expect("temp dir");
        let weights = dir.path().join("m-Q4_K_M.gguf");
        let header = super::sized_gguf_header(28);
        let size = u64::try_from(header.len()).expect("a short header");
        std::fs::write(&weights, &header).expect("write the weights");
        let model = Model::new(format!("file:{}", weights.display()), "m");
        let per_token = 28 * 8 * (128 + 128) * 2;

        let footprint = local_gguf_footprint(&model, &HashMap::new(), &empty_secrets())
            .await
            .expect("sized")
            .expect("a GGUF model");
        assert_eq!(
            footprint,
            GgufFootprint {
                weights: size,
                kv_cache: Some(per_token * 8192),
                context: 8192,
                smaller: None,
            },
            "the default context"
        );
        assert_eq!(footprint.bytes(), size + per_token * 8192);

        let params = HashMap::from([(
            "context_length".to_string(),
            SecretString::from("32768".to_string()),
        )]);
        let footprint = local_gguf_footprint(&model, &params, &empty_secrets())
            .await
            .expect("sized")
            .expect("a GGUF model");
        assert_eq!(
            (footprint.kv_cache, footprint.context),
            (Some(per_token * 32_768), 32_768)
        );

        let opaque = dir.path().join("o-Q4_K_M.gguf");
        std::fs::write(&opaque, b"GGUF").expect("write the weights");
        let model = Model::new(format!("file:{}", opaque.display()), "o");
        let footprint = local_gguf_footprint(&model, &HashMap::new(), &empty_secrets())
            .await
            .expect("sized")
            .expect("a GGUF model");
        assert_eq!(
            (footprint.kv_cache, footprint.bytes()),
            (None, 4),
            "a header that does not size the cache counts the weights alone"
        );
    }

    async fn spiceai_params(entries: &[(&str, &str)]) -> SpiceAiModelParams {
        let map: HashMap<String, SecretString> = entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), SecretString::from((*v).to_string())))
            .collect();
        SpiceAiModelParams::try_from_params("model spiceai", map, &empty_secrets())
            .await
            .expect("spiceai params should deserialize")
    }

    #[tokio::test]
    async fn spiceai_builds_a_cloud_platform_model() {
        let params = spiceai_params(&[("spiceai_api_key", "test-key")]).await;

        spiceai(Some("openai/gpt-4o".to_string()), &params)
            .expect("a Spice.ai Cloud Platform model with an API key should load");
    }

    #[tokio::test]
    async fn spiceai_builds_a_spice_to_spice_model_without_a_key() {
        let params = spiceai_params(&[("spiceai_endpoint", "http://localhost:8090")]).await;

        spiceai(Some("local-llm".to_string()), &params)
            .expect("a Spice runtime endpoint should not require an API key");
    }

    #[tokio::test]
    async fn spiceai_requires_a_model_id() {
        let params = spiceai_params(&[("spiceai_api_key", "test-key")]).await;

        let Err(err) = spiceai(None, &params) else {
            panic!("a model id is required");
        };
        assert!(matches!(
            err,
            LlmError::ModelNotProvided { ref model_source } if model_source == "spiceai"
        ));
    }

    #[tokio::test]
    async fn spiceai_rejects_a_blank_model_id() {
        let params = spiceai_params(&[("spiceai_api_key", "test-key")]).await;

        for blank in ["", "   "] {
            let Err(err) = spiceai(Some(blank.to_string()), &params) else {
                panic!("a blank model id should be rejected, got a client for {blank:?}");
            };
            assert!(matches!(
                err,
                LlmError::ModelNotProvided { ref model_source } if model_source == "spiceai"
            ));
        }
    }

    #[tokio::test]
    async fn spiceai_cloud_platform_requires_an_api_key() {
        let params = spiceai_params(&[]).await;

        let Err(err) = spiceai(Some("openai/gpt-4o".to_string()), &params) else {
            panic!("the Spice.ai Cloud Platform requires an API key");
        };
        assert!(matches!(err, LlmError::FailedToAuthenticate { .. }));
    }

    #[tokio::test]
    async fn spiceai_cloud_platform_refuses_a_blank_api_key() {
        for blank in ["", "  "] {
            let params = spiceai_params(&[("spiceai_api_key", blank)]).await;

            let Err(err) = spiceai(Some("openai/gpt-4o".to_string()), &params) else {
                panic!("a blank API key is a missing one, got a client for {blank:?}");
            };
            assert!(matches!(err, LlmError::FailedToAuthenticate { .. }));
        }
    }

    #[tokio::test]
    async fn spiceai_cloud_platform_requires_an_api_key_when_the_endpoint_is_spelled_out() {
        // The `endpoint` field default substitutes the Spice.ai Cloud Platform when unset, so
        // the API-key requirement has to hold for a present endpoint too, not just an absent one.
        let params = spiceai_params(&[("spiceai_endpoint", llms::spiceai::DEFAULT_ENDPOINT)]).await;

        let Err(err) = spiceai(Some("openai/gpt-4o".to_string()), &params) else {
            panic!("the Spice.ai Cloud Platform requires an API key");
        };
        assert!(matches!(err, LlmError::FailedToAuthenticate { .. }));
    }

    /// A rank's share of a model, healthy as `healthy` says. It is never asked to answer.
    #[cfg(feature = "models")]
    struct Share {
        healthy: bool,
    }

    #[cfg(feature = "models")]
    #[async_trait::async_trait]
    impl Chat for Share {
        fn as_sql(&self) -> Option<&dyn llms::chat::nsql::SqlGeneration> {
            None
        }

        async fn health(&self) -> llms::chat::Result<()> {
            if self.healthy {
                Ok(())
            } else {
                Err(LlmError::HealthCheckError {
                    source: "this executor's GPU server stopped".into(),
                })
            }
        }
    }

    /// A cluster executor, with `qwen` placed on it as `rank` of two when `rank` is given.
    #[cfg(feature = "models")]
    async fn executor(rank: Option<usize>) -> Runtime {
        use clap::Parser;
        let config = crate::config::ClusterConfig::try_parse_from([
            "spiced",
            "--role",
            "executor",
            "--scheduler-address",
            "http://127.0.0.1:9",
            "--node-advertise-address",
            "127.0.0.1",
            "--allow-insecure-connections",
        ])
        .expect("the arguments parse");
        let rt = Runtime::builder()
            .with_resolved_cluster_config(
                crate::cluster::ResolvedClusterConfig::try_new(config)
                    .expect("the executor starts"),
            )
            .build()
            .await;
        if let Some(rank) = rank {
            rt.model_placements()
                .expect("an executor has placements")
                .take(
                    "qwen",
                    crate::cluster::model_placement::ModelPlacement {
                        rank,
                        ranks: vec!["10.0.0.1".to_string(), "10.0.0.2".to_string()],
                        sequence: 1,
                    },
                );
        }
        rt
    }

    #[cfg(feature = "models")]
    #[tokio::test]
    async fn rank_zero_fails_on_a_lost_rank_and_reports_it_until_placed_again() {
        use runtime_proto::HeldModelState;

        for (rank, why) in [
            (Some(1), "a later rank serves no requests"),
            (None, "the model is not split across executors"),
        ] {
            let rt = Arc::new(executor(rank).await);
            assert!(local_topology(&rt, "qwen").on_lost_rank.is_none(), "{why}");
        }
        assert!(
            local_topology(&Arc::new(Runtime::builder().build().await), "qwen")
                .on_lost_rank
                .is_none(),
            "a process that is no cluster executor"
        );

        let rt = Arc::new(executor(Some(0)).await);
        let placements = rt.model_placements().expect("an executor has placements");
        let earlier = local_topology(&rt, "qwen")
            .on_lost_rank
            .expect("rank 0 of a split is told of a lost rank");
        let topology = local_topology(&rt, "qwen");
        let lost = "Model 'qwen' lost rank 1 at 10.0.0.2:50053, a node it is split across.";
        earlier.notify(format!("{lost} (told by an earlier load)"));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !placements.is_lost("qwen"),
            "a loss told by an earlier load of the model is ignored"
        );

        topology
            .on_lost_rank
            .expect("rank 0 of a split is told of a lost rank")
            .notify(lost.to_string());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !placements.is_lost("qwen") {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the executor records the lost rank");
        let held = rt.held_models(placements).await;
        assert_eq!(
            held.iter()
                .map(|held| (held.state(), held.lost_rank, held.error.as_str()))
                .collect::<Vec<_>>(),
            [(HeldModelState::Error, true, lost)],
            "the model fails with the error its requests get, and its report names the loss"
        );

        rt.place_model(runtime_proto::PlaceModel {
            model: "qwen".to_string(),
            rank: 0,
            ranks: vec!["10.0.0.1".to_string(), "10.0.0.2".to_string()],
            sequence: 2,
        })
        .await;
        assert!(
            !placements.is_lost("qwen"),
            "a placement on the same ranks loads the model again"
        );
        assert_eq!(
            rt.held_models(placements)
                .await
                .iter()
                .map(|held| (held.sequence, held.lost_rank))
                .collect::<Vec<_>>(),
            [(2, false)]
        );
    }

    /// Links `rt` to a scheduler that nothing listens at, so a request sent there fails.
    #[cfg(feature = "models")]
    fn link_unreachable_scheduler(rt: &Runtime) {
        let channel = tonic::transport::Channel::from_static("http://127.0.0.1:9").connect_lazy();
        rt.model_placements()
            .expect("an executor has placements")
            .link_scheduler(crate::cluster::model_placement::SchedulerLink {
                executor_id: "executor-1".to_string(),
                client: runtime_proto::cluster_service_client::ClusterServiceClient::new(channel),
            });
    }

    /// The message of the error `chat` answers a request with.
    #[cfg(feature = "models")]
    async fn refusal(chat: &Arc<dyn Chat>) -> String {
        let request = serde_json::from_value(serde_json::json!({
            "model": "qwen",
            "messages": [{"role": "user", "content": "What is 12 times 12?"}],
        }))
        .expect("a chat request");
        match chat.chat_request(request).await {
            Err(async_openai::error::OpenAIError::ApiError(error)) => error.message,
            other => panic!("expected an API error, got {other:?}"),
        }
    }

    #[cfg(feature = "models")]
    #[tokio::test]
    async fn an_executor_that_holds_a_later_rank_sends_its_requests_to_the_scheduler() {
        let rt = executor(Some(1)).await;
        let share: Arc<dyn Chat> = Arc::new(Share { healthy: false });
        let Err(unlinked) = sent_to_rank_zero(&rt, "qwen", Arc::clone(&share)) else {
            panic!("an executor with no link to the scheduler cannot send its requests there");
        };
        assert!(
            unlinked
                .to_string()
                .contains("this executor has no connection to the scheduler yet"),
            "{unlinked}"
        );

        link_unreachable_scheduler(&rt);
        let chat = sent_to_rank_zero(&rt, "qwen", share).expect("a linked executor sends");
        assert!(
            chat.health().await.is_err(),
            "the share of the model decides its health on this executor"
        );
        let message = refusal(&chat).await;
        assert!(
            message.starts_with("The scheduler did not run model 'qwen': "),
            "{message}"
        );
    }

    #[cfg(feature = "models")]
    #[tokio::test]
    async fn rank_zero_serves_its_own_model() {
        let rt = executor(Some(0)).await;
        link_unreachable_scheduler(&rt);
        let share: Arc<dyn Chat> = Arc::new(Share { healthy: true });
        let chat = sent_to_rank_zero(&rt, "qwen", Arc::clone(&share)).expect("rank 0 serves");
        assert!(std::ptr::addr_eq(Arc::as_ptr(&chat), Arc::as_ptr(&share)));
    }

    #[cfg(feature = "models")]
    #[tokio::test]
    async fn an_executor_without_the_model_sends_its_requests_to_the_scheduler() {
        let rt = executor(None).await;
        assert!(
            forwarded_chat(&rt, "qwen")
                .expect("a model this executor does not forward loads")
                .is_none()
        );

        rt.llm_runtime_stores
            .forwarded()
            .write()
            .insert("qwen".to_string());
        link_unreachable_scheduler(&rt);
        let chat = forwarded_chat(&rt, "qwen")
            .expect("a linked executor sends")
            .expect("the executor forwards the model");
        assert!(
            chat.health().await.is_ok(),
            "healthy without a request: the scheduler answers why rank 0 cannot serve"
        );
        let message = refusal(&chat).await;
        assert!(
            message.starts_with("The scheduler did not run model 'qwen': "),
            "{message}"
        );
    }
}
