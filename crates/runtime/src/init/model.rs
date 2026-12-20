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
    time::Duration,
};

use crate::model::try_to_evaluate_model;
use crate::{
    Runtime, model::ENABLE_MODEL_SUPPORT_MESSAGE,
    model::provider_models::get_available_models_hint, status,
};
use app::App;
use llms::chat::DistributedBackendSetting;
use llms::evaluate::Evaluate;
use model_capabilities::{Capability, DecisionsBackend, ModelCapabilities};
use opentelemetry::KeyValue;
use runtime_metrics as metrics;
use runtime_secrets::get_params_with_secrets;
use runtime_tools::options::SpiceToolsOptions;
use secrecy::{ExposeSecret, SecretString};
use snafu::prelude::*;
use spicepod::component::model::{Model as SpicepodModel, ModelSource};
use telemetry::timing::TimeMeasurement;
use tokio::{sync::oneshot, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use util::fibonacci_backoff::FibonacciBackoffBuilder;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to load LLM: {name}. {source}"))]
    FailedToLoadLLM {
        name: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Model {name} includes a non-existent path: {path}. Verify the model configuration and ensure all paths are correct. For details, visit https://spiceai.org/docs/components/models",
    ))]
    ReferencedPathDoesNotExist { name: String, path: String },

    #[snafu(display("{}", endpoint_redirect_message("model", name, param, source)))]
    EndpointRedirectRefused {
        name: String,
        param: &'static str,
        source: http_egress::RedirectRefused,
    },

    /// An `OpenAI` model whose endpoint refused, or failed to answer, the request the model
    /// sends when it loads. The message names the model, the reason, and what to change.
    #[snafu(display("{message}"))]
    OpenAiLoadFailed { message: String },
}

/// The `OpenAI` model documentation, which every load failure of an `OpenAI` model links.
const OPENAI_MODEL_DOCS: &str = "https://spiceai.org/docs/components/models/openai";

/// How an `OpenAI` model authenticates, which decides the setting a refused credential names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenAiCredential {
    /// `openai_api_key`, or the `OPENAI_API_KEY` secret it loads by default.
    ApiKey,
    /// Workload identity federation, set by `openai_identity_provider_id`.
    WorkloadIdentity,
}

impl OpenAiCredential {
    fn of(params: &HashMap<String, SecretString>) -> Self {
        if ["openai_identity_provider_id", "identity_provider_id"]
            .iter()
            .any(|key| params.contains_key(*key))
        {
            Self::WorkloadIdentity
        } else {
            Self::ApiKey
        }
    }

    fn fix(self) -> &'static str {
        match self {
            Self::ApiKey => "Set `openai_api_key` to a key the endpoint accepts",
            Self::WorkloadIdentity => {
                "Check `openai_identity_provider_id`, `openai_service_account_id` and `openai_identity_token_audience` against the workload identity provider"
            }
        }
    }
}

/// The message for `OpenAI` model `name`, serving `model_id`, whose endpoint refused or did not
/// answer the request the model sends when it loads. It states the reason once, and names the
/// setting to change. Spice keeps retrying a load that failed this way, so a refusal that clears
/// on its own, such as a rate limit or a server error, says so instead of naming a setting.
pub(crate) fn openai_load_failure_message(
    name: &str,
    model_id: &str,
    credential: OpenAiCredential,
    err: &async_openai::error::OpenAIError,
) -> String {
    use async_openai::error::OpenAIError;
    use llms::chat::ApiErrorKind;

    const RETRIED: &str = "Spice retries the load until the endpoint accepts it";
    let (reason, fix) = match err {
        OpenAIError::ApiError(api) => {
            let detail = api_error_detail(api);
            if api.code.as_deref() == Some("model_not_found")
                || ApiErrorKind::of(api) == Some(ApiErrorKind::NotFound)
            {
                (
                    format!("model '{model_id}' was not found at the endpoint: {detail}"),
                    "Set `from` to `openai:<model>`, naming a model the endpoint serves"
                        .to_string(),
                )
            } else {
                match ApiErrorKind::of(api) {
                    Some(ApiErrorKind::Authentication) => (
                        format!("the endpoint rejected the API key: {detail}"),
                        credential.fix().to_string(),
                    ),
                    Some(ApiErrorKind::PermissionDenied) => (
                        format!("the account may not use model '{model_id}': {detail}"),
                        format!(
                            "Grant the account access to the model, or set `from` to a model it can use. {}",
                            credential.fix()
                        ),
                    ),
                    Some(ApiErrorKind::InsufficientQuota) => (
                        format!("the account has no quota left: {detail}"),
                        format!("Add credits to the account. {RETRIED}"),
                    ),
                    Some(ApiErrorKind::RateLimited) => (
                        format!("the endpoint is limiting requests: {detail}"),
                        RETRIED.to_string(),
                    ),
                    Some(ApiErrorKind::InvalidRequest) | None => (
                        format!("the endpoint returned an error: {detail}"),
                        format!(
                            "{RETRIED}. If the error persists, check the endpoint and the model's `params`"
                        ),
                    ),
                }
            }
        }
        OpenAIError::Reqwest(e) => (
            format!("Spice could not reach the endpoint: {e}"),
            format!(
                "Check that {} is the URL of an OpenAI-compatible API, such as `https://api.openai.com/v1`, and that Spice can reach it. {RETRIED}",
                endpoint_param(Some(&ModelSource::OpenAi))
            ),
        ),
        other => (
            format!("the endpoint returned an error: {other}"),
            format!(
                "{RETRIED}. If the error persists, check the endpoint and the model's `params`"
            ),
        ),
    };
    let reason = reason.trim_end_matches('.');
    redact::redact_message_credentials(&format!(
        "Failed to load model '{name}' (openai): {reason}. {fix}. See: {OPENAI_MODEL_DOCS}"
    ))
}

/// The provider's own words for `api`. A server error reaches Spice as its raw body, so the
/// message inside an `{"error": {"message": ...}}` body is read out of it.
fn api_error_detail(api: &async_openai::error::ApiError) -> String {
    if api.r#type.is_none()
        && api.code.is_none()
        && let Ok(wrapped) =
            serde_json::from_str::<async_openai::error::WrappedError>(api.message.trim())
    {
        return wrapped.error.to_string();
    }
    api.to_string()
}

/// The `OpenAI` provider error that failed a load, when `err` is a chat health check refused
/// by the endpoint of an `OpenAI` model.
fn openai_health_check_error(err: &Error) -> Option<&async_openai::error::OpenAIError> {
    let Error::FailedToLoadLLM { source, .. } = err else {
        return None;
    };
    let llms::chat::Error::HealthCheckError { source } = model_error(source.as_ref())? else {
        return None;
    };
    source.downcast_ref()
}

/// `err`, or, when the endpoint of `OpenAI` model `m` refused its load, [`Error::OpenAiLoadFailed`],
/// which states why and what to change.
fn with_openai_cause(
    m: &SpicepodModel,
    params: &HashMap<String, SecretString>,
    err: Error,
) -> Error {
    if m.get_source() != Some(ModelSource::OpenAi) {
        return err;
    }
    let Some(cause) = openai_health_check_error(&err) else {
        return err;
    };
    Error::OpenAiLoadFailed {
        message: openai_load_failure_message(
            &m.name,
            &m.get_model_id().unwrap_or_default(),
            OpenAiCredential::of(params),
            cause,
        ),
    }
}

/// The message for a model or embedding model named `name` that failed to load because its
/// endpoint redirected where a model's client does not go: to another origin, or from HTTPS to
/// HTTP. `setting` names what sets the endpoint, such as `` `endpoint` ``.
pub(crate) fn endpoint_redirect_message(
    kind: &str,
    name: &str,
    setting: &str,
    refused: &http_egress::RedirectRefused,
) -> String {
    format!(
        "Failed to load {kind} '{name}': {refused}. Set {setting} to the URL the endpoint redirects to. See: https://spiceai.org/docs/components/models"
    )
}

/// What sets the endpoint of a model served from `source`: the parameter, or for a Google
/// model, whose own endpoint is fixed, the token endpoint its service account key names.
pub(crate) fn endpoint_param(source: Option<&ModelSource>) -> &'static str {
    match source {
        Some(ModelSource::SpiceAI) => "`spiceai_endpoint`",
        Some(ModelSource::Databricks) => "`databricks_endpoint`",
        Some(ModelSource::TypeSafe) => "`typesafe_endpoint`",
        Some(ModelSource::Google) => "the service account key's `token_uri`",
        _ => "`endpoint`",
    }
}

/// `err`, or, when the model failed to load because its client refused a redirect from its
/// endpoint, [`Error::EndpointRedirectRefused`], which names the model and the fix.
fn with_redirect_cause(name: &str, source: Option<&ModelSource>, err: Error) -> Error {
    let Error::FailedToLoadLLM { source: cause, .. } = &err else {
        return err;
    };
    match http_egress::refused_redirect(cause.as_ref()) {
        Some(refused) => Error::EndpointRedirectRefused {
            name: name.to_string(),
            param: endpoint_param(source),
            source: refused.clone(),
        },
        None => err,
    }
}

impl Runtime {
    pub async fn load_models(self: Arc<Self>) {
        // A copy, not the read guard: once a spicepod reload waits to swap the app, every later
        // read of it waits too, a load's own lookup of its tools included.
        let app = self.read_app().await;

        // Load tools before loading models.
        Arc::clone(&self).load_tools().await;

        if !cfg!(feature = "models") && app.as_ref().is_some_and(|s| !s.models.is_empty()) {
            tracing::error!(
                "Cannot load models without the 'models' feature enabled. {ENABLE_MODEL_SUPPORT_MESSAGE}"
            );
            return;
        }

        if let Some(app) = app.as_ref() {
            for model in &app.models {
                self.status
                    .update_model(&model.name, status::ComponentStatus::Initializing);
                self.load_model(model).await;
            }
        }
    }

    /// Loads `m`. A load that fails for a reason other than its Spicepod configuration is
    /// retried in the background with backoff until it succeeds, so the model, and the
    /// runtime's readiness, recover once the provider accepts it.
    ///
    /// The caller sets the model's status first; each attempt sets it to error or ready.
    /// Returns after the first attempt, or when a Spicepod change stops the load.
    async fn load_model(self: &Arc<Self>, m: &SpicepodModel) {
        self.model_loads.stop(&m.name).await;
        let (first_attempt_done, first_attempt) = oneshot::channel();
        self.model_loads.start(
            &m.name,
            Arc::clone(self).load_model_until_loaded(m.clone(), first_attempt_done),
        );
        // Dropped without a send when the load is stopped.
        let _ = first_attempt.await;
    }

    async fn load_model_until_loaded(
        self: Arc<Self>,
        m: SpicepodModel,
        first_attempt_done: oneshot::Sender<()>,
    ) {
        let shutdown = self.status.shutdown_token();
        let attempts = async {
            let mut retry = needs_retry(&self.try_load_model(&m).await);
            let _ = first_attempt_done.send(());
            let mut backoff = FibonacciBackoffBuilder::new().max_retries(None).build();
            while retry && let Some(delay) = backoff.next_duration() {
                tokio::time::sleep(delay).await;
                retry = needs_retry(&self.try_load_model(&m).await);
            }
        };
        tokio::select! {
            () = attempts => {}
            () = shutdown.cancelled() => {}
        }
    }

    /// One attempt to load `m`, reported in its status, metrics and logs.
    async fn try_load_model(&self, m: &SpicepodModel) -> Result<(), Error> {
        let source = m.get_source();
        let source_str = source.clone().map_or_default(|s| s.to_string());
        let model = m.clone();
        let _guard = TimeMeasurement::new(
            &metrics::models::LOAD_DURATION_MS,
            &[
                KeyValue::new("model", m.name.clone()),
                KeyValue::new("source", source_str.clone()),
            ],
        );

        tracing::info!(
            "Loading model [{}] from {}...",
            m.name,
            redact::redact_source_credentials(&m.from)
        );

        // TODO: Have downstream code using model parameters to accept `Hashmap<String, Value>`.
        // This will require handling secrets with `Value` type.
        let p = m
            .params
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
        let params = get_params_with_secrets(self.secrets(), &p).await;

        // A node other than the first of a distributed model never reads the weights: the first
        // reads them and sends each node its share, so the files need exist only there.
        if matches!(source, Some(ModelSource::File))
            && distributed_node_rank(&params).is_none_or(|rank| rank == 0)
        {
            // Verify all referenced local files exist before attempting to load the model and determine its type.
            // Otherwise, we will fail to determine the model type and the error will be confusing.
            if let Err(err) = verify_local_files_exist(m) {
                metrics::models::LOAD_ERROR.add(1, &[]);
                self.status.update_model(
                    &model.name,
                    status::ComponentStatus::error_with_message(err.to_string()),
                );
                tracing::warn!("{err}");
                return Err(err);
            }
        }

        let result = match ModelCapabilities::of(m) {
            Some(capabilities) => self.load_model_handlers(m, &params, capabilities).await,
            None => Err(Error::FailedToLoadLLM {
                name: m.name.clone(),
                source: Box::new(crate::Error::UnableToInitializeLlm {
                    source: Box::new(llms::chat::Error::UnknownModelSource {
                        from: m.from.clone(),
                    }),
                }),
            }),
        };
        match result {
            Ok(()) => {
                tracing::info!("Model [{}] deployed, ready for inferencing", m.name);
                metrics::models::COUNT.add(
                    1,
                    &[
                        KeyValue::new("model", m.name.clone()),
                        KeyValue::new("source", source_str),
                    ],
                );
                self.status
                    .update_model(&model.name, status::ComponentStatus::Ready);
                Ok(())
            }
            Err(e) => {
                let e =
                    with_openai_cause(m, &params, with_redirect_cause(&m.name, source.as_ref(), e));
                metrics::models::LOAD_ERROR.add(1, &[]);
                self.status.update_model(
                    &model.name,
                    status::ComponentStatus::error_with_message(e.to_string()),
                );

                // Try to fetch available models to help user debug the issue
                let error_msg = e.to_string();
                let is_model_not_found = error_msg.contains("not valid")
                    || error_msg.contains("not found")
                    || error_msg.contains("ModelNotFound");

                if is_model_not_found
                    && let Some(model_source) = &source
                    && let Some(hint) = get_available_models_hint(model_source, &params).await
                {
                    tracing::warn!("{e}{hint}");
                } else {
                    tracing::warn!("{e}");
                }
                Err(e)
            }
        }
    }

    /// Builds a handler for each capability the model has and registers them, then the
    /// capabilities themselves.
    async fn load_model_handlers(
        &self,
        m: &SpicepodModel,
        params: &HashMap<String, SecretString>,
        capabilities: ModelCapabilities,
    ) -> Result<(), Error> {
        let failed = |source: Box<dyn std::error::Error + Send + Sync>| Error::FailedToLoadLLM {
            name: m.name.clone(),
            source,
        };
        // Every request the model serves, chat or decisions, takes a permit from it.
        let rate_controller = crate::model::rate_limit::build_model_rate_controller(m, params);

        let (chat, responses, messages) = if capabilities.has(Capability::Chat) {
            let loaded = self
                .load_llm(m.clone(), params.clone(), &capabilities)
                .await
                .map_err(|e| failed(Box::new(e)))?;
            (Some(loaded.chat), loaded.responses, loaded.messages)
        } else {
            (None, None, None)
        };

        let evaluator = match capabilities.decisions() {
            Some(DecisionsBackend::Native) => {
                let evaluator =
                    try_to_evaluate_model(m, params, &self.secrets(), Arc::clone(&rate_controller))
                        .await
                        .map_err(|e| failed(Box::new(e)))?;
                // A model with chat was already probed through it.
                if chat.is_none() {
                    Evaluate::health(evaluator.as_ref())
                        .await
                        .map_err(|e| failed(Box::new(e)))?;
                }
                Some(evaluator)
            }
            Some(DecisionsBackend::ViaChat) => chat
                .as_ref()
                .map(|chat| chat.evaluator(&m.name, Arc::clone(&rate_controller))),
            None => None,
        };

        if let Some(chat) = chat {
            // Read before the model is ready, so the first `/v1/models` that lists it as
            // ready reports its limits too. A hosted model's come from its provider's model
            // API, read once per endpoint and kept, so `/v1/models` reads the kept copy.
            let _ = chat.chat.token_limits().await;
            let completion_llms = self.completion_llms();
            completion_llms
                .write()
                .await
                .insert(m.name.clone(), chat.chat);
        }
        if let Some(responses) = responses {
            let responses_llms = self.responses_llms();
            responses_llms
                .write()
                .await
                .insert(m.name.clone(), responses);
        }
        if let Some(messages) = messages {
            let messages_llms = self.messages_llms();
            messages_llms.write().await.insert(m.name.clone(), messages);
        }
        if let Some(evaluator) = evaluator {
            let evaluate_models = self.llm_runtime_stores.evaluate_models();
            evaluate_models
                .write()
                .await
                .insert(m.name.clone(), evaluator);
        }
        let model_rate_controllers = self.model_rate_controllers();
        model_rate_controllers
            .write()
            .await
            .insert(m.name.clone(), rate_controller);
        let node_ranks = self.model_node_ranks();
        let mut node_ranks = node_ranks.write().await;
        match distributed_node_rank(params) {
            Some(rank) => node_ranks.insert(m.name.clone(), rank),
            None => node_ranks.remove(&m.name),
        };
        drop(node_ranks);
        // Last, so a request never finds the capabilities without the handlers.
        let model_capabilities = self.model_capabilities();
        model_capabilities
            .write()
            .await
            .insert(m.name.clone(), capabilities);
        Ok(())
    }

    async fn remove_model(&self, m: &SpicepodModel) {
        // First, so a request never finds the capabilities without the handlers.
        let model_capabilities = self.model_capabilities();
        model_capabilities.write().await.remove(&m.name);

        let completion_llms = self.completion_llms();
        let mut llm_map = completion_llms.write().await;
        llm_map.remove(&m.name);
        drop(llm_map);

        let responses_llms = self.responses_llms();
        let mut responses_map = responses_llms.write().await;
        responses_map.remove(&m.name);
        drop(responses_map);

        let messages_llms = self.messages_llms();
        let mut messages_map = messages_llms.write().await;
        messages_map.remove(&m.name);
        drop(messages_map);

        let evaluate_models = self.llm_runtime_stores.evaluate_models();
        let mut evaluate_map = evaluate_models.write().await;
        evaluate_map.remove(&m.name);
        drop(evaluate_map);

        let model_rate_controllers = self.model_rate_controllers();
        let mut rc_map = model_rate_controllers.write().await;
        rc_map.remove(&m.name);
        drop(rc_map);

        self.model_node_ranks().write().await.remove(&m.name);

        tracing::info!("Model [{}] has been unloaded", m.name);
        let source_str = m.get_source().map_or_default(|s| s.to_string());
        metrics::models::COUNT.add(
            -1,
            &[
                KeyValue::new("model", m.name.clone()),
                KeyValue::new("source", source_str),
            ],
        );
    }

    async fn update_model(self: &Arc<Self>, m: &SpicepodModel) {
        // First, so a load of the old configuration cannot register after it is removed.
        self.model_loads.stop(&m.name).await;
        self.status
            .update_model(&m.name, status::ComponentStatus::Refreshing);
        self.remove_model(m).await;
        self.load_model(m).await;
    }

    /// Returns the names of the models it loaded or reloaded.
    pub(crate) async fn apply_model_diff(
        self: &Arc<Self>,
        current_app: &Arc<App>,
        new_app: &Arc<App>,
    ) -> HashSet<String> {
        let mut loaded = HashSet::new();
        for model in &new_app.models {
            if let Some(current_model) = current_app.models.iter().find(|m| m.name == model.name) {
                if current_model != model {
                    self.update_model(model).await;
                    loaded.insert(model.name.clone());
                }
            } else {
                self.status
                    .update_model(&model.name, status::ComponentStatus::Initializing);
                self.load_model(model).await;
                loaded.insert(model.name.clone());
            }
        }

        // Remove models that are no longer in the app
        for model in &current_app.models {
            if !new_app.models.iter().any(|m| m.name == model.name) {
                self.model_loads.stop(&model.name).await;
                self.status
                    .update_model(&model.name, status::ComponentStatus::Disabled);
                self.remove_model(model).await;
            }
        }
        loaded
    }

    /// Reloads each model of `app` that can use one of the changed Spicepod `tools` or
    /// `function_tools`, because a model gets its tools when it loads. Skips the models in
    /// `loaded`, except on a change to `tools` for those that use the installed app's `tools:`
    /// (`auto`, `all`, `search_registry`), which `loaded` got from the app before this change.
    /// That grouping never includes function tools.
    ///
    /// A change to `embeddings` reloads every model that uses tools, including those in
    /// `loaded`: its tool search embeds with a model chosen from the installed app's
    /// `embeddings:` when it loads.
    pub(crate) async fn reload_models_using_tools(
        self: &Arc<Self>,
        app: &App,
        tools: &HashSet<String>,
        function_tools: &HashSet<String>,
        embeddings: &HashSet<String>,
        loaded: &HashSet<String>,
    ) {
        if tools.is_empty() && function_tools.is_empty() && embeddings.is_empty() {
            return;
        }
        for model in &app.models {
            let names_changed = |names: &[String]| {
                !loaded.contains(&model.name)
                    && names.iter().any(|name| {
                        function_tools.contains(name)
                            || tools
                                .contains(name.split_once(':').map_or(name.as_str(), |(c, _)| c))
                    })
            };
            let reload = match model_tool_use(model) {
                ToolUse::None => false,
                ToolUse::Configured(names) => {
                    !tools.is_empty() || !embeddings.is_empty() || names_changed(&names)
                }
                ToolUse::Named(names) => !embeddings.is_empty() || names_changed(&names),
            };
            if reload {
                tracing::info!(
                    "Reloading model [{}] to apply a change to its tools",
                    model.name
                );
                self.update_model(model).await;
            }
        }
    }
}

/// Which tools a model's `tools` param selects.
enum ToolUse {
    None,
    /// The installed app's `tools:` and the built-in tools, plus any tools named beside them.
    Configured(Vec<String>),
    /// Tools and tool catalogs by name; `catalog:tool` names one tool of a catalog.
    Named(Vec<String>),
}

fn model_tool_use(model: &SpicepodModel) -> ToolUse {
    let Some(value) = model
        .params
        .get("tools")
        .or_else(|| model.params.get("spice_tools"))
    else {
        return ToolUse::None;
    };
    let spec = value
        .as_str()
        .map_or_else(|| value.to_string(), ToString::to_string);
    match spec.parse::<SpiceToolsOptions>() {
        Ok(
            SpiceToolsOptions::Auto | SpiceToolsOptions::All | SpiceToolsOptions::SearchRegistry,
        ) => ToolUse::Configured(vec![]),
        // A list can include a grouping, e.g. `auto, my_other_tool`.
        Ok(SpiceToolsOptions::Specific(names))
            if names.iter().any(|name| {
                name.parse::<SpiceToolsOptions>()
                    .is_ok_and(|o| o.includes_all_available_tools())
            }) =>
        {
            ToolUse::Configured(names)
        }
        Ok(SpiceToolsOptions::Specific(names)) => ToolUse::Named(names),
        Ok(SpiceToolsOptions::Nsql | SpiceToolsOptions::Disabled) | Err(_) => ToolUse::None,
    }
}

/// The loads in progress of one kind of component, keyed by name, from the first attempt
/// through its retries, so a Spicepod change can stop the load of a configuration it replaces
/// or removes.
#[derive(Default)]
pub(crate) struct LoadTasks {
    tasks: parking_lot::Mutex<HashMap<String, JoinHandle<()>>>,
}

impl LoadTasks {
    /// Runs `load` as the load of `name`. The task is tracked before it starts, so
    /// [`Self::stop`] cannot miss it.
    pub(crate) fn start(&self, name: &str, load: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock();
        if let Some(previous) = tasks.insert(name.to_string(), tokio::spawn(load)) {
            previous.abort();
        }
    }

    /// Whether a load of `name` is running.
    #[cfg(test)]
    pub(crate) fn is_running(&self, name: &str) -> bool {
        self.tasks
            .lock()
            .get(name)
            .is_some_and(|task| !task.is_finished())
    }

    /// Stops the load of `name`. When this returns, no attempt to load it is
    /// running and none will start.
    pub(crate) async fn stop(&self, name: &str) {
        let task = self.tasks.lock().remove(name);
        if let Some(task) = task {
            task.abort();
            // Waits until an attempt in progress is dropped.
            let _ = task.await;
        }
    }

    /// Runs `attempt` as the load of `name`, replacing any load of it in progress, and retries
    /// it with backoff while it returns `true`. The retries end when an attempt returns
    /// `false`, [`Self::stop`] stops the load, or `shutdown` is cancelled.
    ///
    /// Returns after the first attempt, when the load is stopped, or after `wait` with the load
    /// still running. Returns `false` only in that last case.
    pub(crate) async fn load_until_loaded<F, Fut>(
        &self,
        name: &str,
        shutdown: CancellationToken,
        wait: Option<Duration>,
        attempt: F,
    ) -> bool
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = bool> + Send + 'static,
    {
        self.stop(name).await;
        let (first_attempt_done, first_attempt) = oneshot::channel();
        self.start(name, async move {
            let attempts = async {
                let mut retry = attempt().await;
                let _ = first_attempt_done.send(());
                let mut backoff = FibonacciBackoffBuilder::new().max_retries(None).build();
                while retry && let Some(delay) = backoff.next_duration() {
                    tokio::time::sleep(delay).await;
                    retry = attempt().await;
                }
            };
            tokio::select! {
                () = attempts => {}
                () = shutdown.cancelled() => {}
            }
        });
        // Dropped without a send when the load is stopped.
        if let Some(wait) = wait {
            tokio::time::timeout(wait, first_attempt).await.is_ok()
        } else {
            let _ = first_attempt.await;
            true
        }
    }
}

fn needs_retry(attempt: &Result<(), Error>) -> bool {
    attempt
        .as_ref()
        .is_err_and(|err| !is_permanent_model_failure(err))
}

/// Returns `true` when a model load failure is a mistake in the Spicepod, which no retry
/// can clear. A Spicepod change loads the model again.
fn is_permanent_model_failure(err: &Error) -> bool {
    match err {
        // Only a new endpoint clears a refused redirect, and a Spicepod change loads the model
        // again.
        Error::ReferencedPathDoesNotExist { .. } | Error::EndpointRedirectRefused { .. } => true,
        // A refused health check can clear without a Spicepod change: a key rotated in the
        // secret store, credits added, or an endpoint that comes back.
        Error::OpenAiLoadFailed { .. } => false,
        Error::FailedToLoadLLM { source, .. } => {
            model_error(source.as_ref()).is_some_and(llms::chat::Error::is_configuration_error)
        }
    }
}

/// The model error a load failure wraps, directly or in [`crate::Error::UnableToInitializeLlm`].
fn model_error<'a>(
    source: &'a (dyn std::error::Error + Send + Sync + 'static),
) -> Option<&'a llms::chat::Error> {
    match source.downcast_ref::<crate::Error>() {
        Some(crate::Error::UnableToInitializeLlm { source }) => source.downcast_ref(),
        _ => source.downcast_ref(),
    }
}

/// This node's rank in a model split across several nodes (`distributed_backend: ring`), or
/// `None` for a model that runs on one node. Rank 0 serves the model; every other rank holds a
/// share of it for rank 0. It reads the params with their secrets and environment variables
/// resolved, and parses them as the model's loader does, so both agree on which node this is: a
/// missing or empty `node_rank` is rank 0, and one the loader refuses is `None`.
fn distributed_node_rank(params: &HashMap<String, SecretString>) -> Option<usize> {
    let ring = params.get("distributed_backend").is_some_and(|backend| {
        backend.expose_secret().parse::<DistributedBackendSetting>()
            == Ok(DistributedBackendSetting::Ring)
    });
    if !ring {
        return None;
    }
    match params
        .get("node_rank")
        .map(|rank| rank.expose_secret().trim())
    {
        None | Some("") => Some(0),
        Some(rank) => rank.parse::<usize>().ok(),
    }
}

fn verify_local_files_exist(m: &SpicepodModel) -> Result<(), Error> {
    for f in m.get_all_files() {
        if !std::path::Path::new(&f.path).exists() {
            return Err(Error::ReferencedPathDoesNotExist {
                name: m.name.clone(),
                path: f.path,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod openai_load_failure_tests {
    use async_openai::error::{ApiError, OpenAIError};
    use runtime_api_types::v1::status::{ComponentError, ComponentErrorCategory};

    use super::{OpenAiCredential, openai_load_failure_message};

    fn api_error(message: &str, r#type: Option<&str>, code: Option<&str>) -> OpenAIError {
        OpenAIError::ApiError(ApiError {
            message: message.to_string(),
            r#type: r#type.map(str::to_string),
            param: None,
            code: code.map(str::to_string),
        })
    }

    /// The `/v1/models` error type is read from the message text, so a reworded message must
    /// keep the type the message it replaces had.
    fn error_type(message: &str) -> String {
        ComponentError::from_status_message(ComponentErrorCategory::Model, Some(message)).code
    }

    /// Each case: the provider's error, the message before this wording (as `spiced` logged it
    /// against an endpoint returning that error), and the message now.
    #[test]
    fn a_refused_load_states_the_reason_once_and_the_setting_to_change() {
        let cases = [
            (
                api_error(
                    "Incorrect API key provided: test. You can find your API key at https://platform.openai.com/account/api-keys.",
                    Some("invalid_request_error"),
                    Some("invalid_api_key"),
                ),
                "Failed to load LLM: m. Failed to initialize LLM model: Failed to check the status of the model. An error occurred: invalid_request_error: Incorrect API key provided: test. You can find your API key at https://platform.openai.com/account/api-keys. (code: invalid_api_key) Verify the model configuration.",
                "Failed to load model 'm' (openai): the endpoint rejected the API key: invalid_request_error: Incorrect API key provided: test. You can find your API key at https://platform.openai.com/account/api-keys. (code: invalid_api_key). Set `openai_api_key` to a key the endpoint accepts. See: https://spiceai.org/docs/components/models/openai",
            ),
            (
                api_error(
                    "The model `gpt-nope` does not exist or you do not have access to it.",
                    Some("invalid_request_error"),
                    Some("model_not_found"),
                ),
                "Failed to load LLM: m. Failed to initialize LLM model: Failed to check the status of the model. An error occurred: invalid_request_error: The model `gpt-nope` does not exist or you do not have access to it. (code: model_not_found) Verify the model configuration.",
                "Failed to load model 'm' (openai): model 'gpt-nope' was not found at the endpoint: invalid_request_error: The model `gpt-nope` does not exist or you do not have access to it. (code: model_not_found). Set `from` to `openai:<model>`, naming a model the endpoint serves. See: https://spiceai.org/docs/components/models/openai",
            ),
            (
                api_error(
                    "You exceeded your current quota, please check your plan and billing details.",
                    Some("insufficient_quota"),
                    Some("insufficient_quota"),
                ),
                "Failed to load LLM: m. Failed to initialize LLM model: Failed to check the status of the model. An error occurred: insufficient_quota: You exceeded your current quota, please check your plan and billing details. (code: insufficient_quota) Verify the model configuration.",
                "Failed to load model 'm' (openai): the account has no quota left: insufficient_quota: You exceeded your current quota, please check your plan and billing details. (code: insufficient_quota). Add credits to the account. Spice retries the load until the endpoint accepts it. See: https://spiceai.org/docs/components/models/openai",
            ),
            (
                // A server error reaches Spice as its raw body.
                api_error(
                    r#"{"error": {"message": "The server had an error while processing your request.", "type": "server_error", "param": null, "code": null}}"#,
                    None,
                    None,
                ),
                r#"Failed to load LLM: m. Failed to initialize LLM model: Failed to check the status of the model. An error occurred: {"error": {"message": "The server had an error while processing your request.", "type": "server_error", "param": null, "code": null}} Verify the model configuration."#,
                "Failed to load model 'm' (openai): the endpoint returned an error: server_error: The server had an error while processing your request. Spice retries the load until the endpoint accepts it. If the error persists, check the endpoint and the model's `params`. See: https://spiceai.org/docs/components/models/openai",
            ),
        ];
        for (err, before, after) in cases {
            let message =
                openai_load_failure_message("m", "gpt-nope", OpenAiCredential::ApiKey, &err);
            assert_eq!(message, after);
            assert_eq!(
                error_type(&message),
                error_type(before),
                "the /v1/models error type changed for: {message}"
            );
        }
    }

    #[test]
    fn a_rejected_workload_identity_names_its_settings() {
        let err = api_error(
            "Invalid token",
            Some("invalid_request_error"),
            Some("invalid_api_key"),
        );
        assert_eq!(
            openai_load_failure_message("m", "gpt-4o", OpenAiCredential::WorkloadIdentity, &err),
            "Failed to load model 'm' (openai): the endpoint rejected the API key: invalid_request_error: Invalid token (code: invalid_api_key). Check `openai_identity_provider_id`, `openai_service_account_id` and `openai_identity_token_audience` against the workload identity provider. See: https://spiceai.org/docs/components/models/openai"
        );
    }

    /// A credential in a URL the provider quotes stays out of the message.
    #[test]
    fn a_quoted_url_loses_its_credentials() {
        let err = api_error(
            "bad gateway for http://127.0.0.1:1/v1?api_key=abc123",
            None,
            None,
        );
        let message = openai_load_failure_message("m", "gpt-4o", OpenAiCredential::ApiKey, &err);
        assert!(!message.contains("abc123"), "{message}");
        assert!(message.contains("api_key=***"), "{message}");
    }
}

#[cfg(test)]
mod redirect_message_tests {
    use spicepod::component::model::ModelSource;

    use super::{endpoint_param, endpoint_redirect_message};

    #[test]
    fn a_refused_endpoint_redirect_names_the_model_and_the_param_to_change() {
        let refused = http_egress::RedirectRefused::CrossOrigin {
            origin: "https://api.example.com".to_string(),
            target: "https://gateway.example.com".to_string(),
        };
        assert_eq!(
            endpoint_redirect_message(
                "model",
                "claude",
                endpoint_param(Some(&ModelSource::Anthropic)),
                &refused
            ),
            "Failed to load model 'claude': the server redirected to another origin, https://gateway.example.com, and this request carries a credential that is sent only to https://api.example.com. Set `endpoint` to the URL the endpoint redirects to. See: https://spiceai.org/docs/components/models"
        );
        assert_eq!(
            endpoint_param(Some(&ModelSource::SpiceAI)),
            "`spiceai_endpoint`"
        );
        assert_eq!(
            endpoint_param(Some(&ModelSource::Databricks)),
            "`databricks_endpoint`"
        );
        assert_eq!(
            endpoint_param(Some(&ModelSource::Google)),
            "the service account key's `token_uri`"
        );
        assert_eq!(endpoint_param(Some(&ModelSource::OpenAi)), "`endpoint`");
    }
}

#[cfg(test)]
#[cfg(feature = "models")]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use app::AppBuilder;
    use axum::{
        Json, Router,
        extract::State,
        http::StatusCode,
        response::{IntoResponse, Response},
        routing::post,
    };
    use serde_json::{Value, json};
    use tokio::sync::Semaphore;

    use super::*;

    /// An `OpenAI` provider that refuses every request, as an account without credits
    /// does, until `accepting` is set. A request is answered only once it takes a permit
    /// from `answering`, so a test can hold one open.
    struct Provider {
        accepting: AtomicBool,
        requests: AtomicUsize,
        answering: Semaphore,
    }

    impl Default for Provider {
        fn default() -> Self {
            Self {
                accepting: AtomicBool::new(false),
                requests: AtomicUsize::new(0),
                answering: Semaphore::new(Semaphore::MAX_PERMITS),
            }
        }
    }

    async fn chat(State(provider): State<Arc<Provider>>) -> Response {
        provider.requests.fetch_add(1, Ordering::SeqCst);
        let _answer = provider
            .answering
            .acquire()
            .await
            .expect("the provider's semaphore is never closed");
        if !provider.accepting.load(Ordering::SeqCst) {
            let refusal = json!({"error": {"message": "You exceeded your current quota.", "type": "insufficient_quota", "param": null, "code": "insufficient_quota"}});
            return (StatusCode::FORBIDDEN, Json(refusal)).into_response();
        }
        Json(json!({
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "created": 0,
            "model": "gpt-4o-mini",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        }))
        .into_response()
    }

    /// Starts `provider` and returns the model served by it.
    async fn model_served_by(provider: &Arc<Provider>) -> SpicepodModel {
        let routes = Router::new()
            .route("/v1/chat/completions", post(chat))
            .with_state(Arc::clone(provider));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the mock provider");
        let address = listener.local_addr().expect("mock provider address");
        tokio::spawn(async move { axum::serve(listener, routes).await });

        let mut model = SpicepodModel::new("openai:gpt-4o-mini", "flaky");
        for (key, value) in [
            ("endpoint", format!("http://{address}/v1")),
            ("openai_api_key", "test-key".to_string()),
        ] {
            model.params.insert(key.to_string(), Value::String(value));
        }
        model
    }

    async fn runtime_with(model: SpicepodModel) -> Arc<Runtime> {
        let app = AppBuilder::new("model_retry").with_model(model).build();
        Arc::new(Runtime::builder().with_app(app).build().await)
    }

    #[tokio::test]
    async fn a_model_its_provider_refused_loads_once_the_provider_accepts_it() {
        let provider = Arc::new(Provider::default());
        let rt = runtime_with(model_served_by(&provider).await).await;

        Arc::clone(&rt).load_models().await;
        let status = rt.status.get_model_status("flaky");
        assert!(
            matches!(&status, Some(status::ComponentStatus::Error(Some(message))) if message.contains("You exceeded your current quota.")),
            "the refused load must report the provider's reason, got {status:?}"
        );
        assert!(!rt.status.is_ready());

        provider.accepting.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let status = rt.status.get_model_status("flaky");
            if matches!(status, Some(status::ComponentStatus::Ready)) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the model never loaded after the provider accepted it: status {status:?}, {} provider requests",
                provider.requests.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(rt.status.is_ready());
        assert!(rt.completion_llms().read().await.contains_key("flaky"));
    }

    /// Loads a model with `tools` set to `tools` beside the tools `lookup` and `other`, applies
    /// a change to their versions, and returns whether the model was reloaded.
    async fn reloaded_by(tools: &str, lookup: &str, other: &str) -> bool {
        use crate::init::tool::tests::{register_versioned_tools, versioned_tool};

        let provider = Arc::new(Provider::default());
        provider.accepting.store(true, Ordering::SeqCst);
        let mut model = model_served_by(&provider).await;
        model
            .params
            .insert("tools".to_string(), Value::String(tools.to_string()));
        let app = |lookup: &str, other: &str| {
            Arc::new(
                AppBuilder::new("tool_reload")
                    .with_tool(versioned_tool("lookup", lookup))
                    .with_tool(versioned_tool("other", other))
                    .with_model(model.clone())
                    .build(),
            )
        };
        let rt = Arc::new(
            Runtime::builder()
                .with_app(app("1", "1").as_ref().clone())
                .build()
                .await,
        );
        register_versioned_tools(&rt).await;
        Arc::clone(&rt).load_models().await;
        let loads = provider.requests.load(Ordering::SeqCst);
        assert!(loads > 0, "the model never reached the provider");

        assert!(Arc::clone(&rt).apply_app(app(lookup, other)).await);
        provider.requests.load(Ordering::SeqCst) > loads
    }

    /// A model gets its tools when it loads, so a change to a tool it names reloads it, and a
    /// change to another tool does not.
    #[tokio::test]
    async fn a_model_reloads_when_a_tool_it_names_changes() {
        assert!(
            !reloaded_by("lookup", "1", "2").await,
            "a change to a tool the model does not use reloaded it"
        );
        assert!(
            reloaded_by("lookup", "2", "1").await,
            "a change to a tool the model names did not reload it"
        );
    }

    #[tokio::test]
    async fn a_model_with_auto_in_its_tool_list_reloads_when_any_tool_changes() {
        assert!(reloaded_by("auto, lookup", "1", "2").await);
    }

    /// A model's tool search embeds with a model it takes from the installed app when it loads,
    /// so a change to an embedding model reloads each model that uses tools, and no other model.
    #[tokio::test]
    async fn a_change_to_an_embedding_model_reloads_the_models_that_use_tools() {
        use crate::init::embedding::tests::{Provider as Embedder, embedding, serve};

        let url = serve(&Embedder::accepting()).await;
        let with_tools = Arc::new(Provider::default());
        let without_tools = Arc::new(Provider::default());
        with_tools.accepting.store(true, Ordering::SeqCst);
        without_tools.accepting.store(true, Ordering::SeqCst);
        let mut model = model_served_by(&with_tools).await;
        model
            .params
            .insert("tools".to_string(), Value::String("auto".to_string()));
        let mut plain = model_served_by(&without_tools).await;
        plain.name = "plain".to_string();
        let app = |key: &str| {
            let mut e = embedding("e", &url);
            e.params
                .insert("openai_api_key".to_string(), Value::String(key.to_string()));
            Arc::new(
                AppBuilder::new("embedding_tool_reload")
                    .with_embedding(e)
                    .with_model(model.clone())
                    .with_model(plain.clone())
                    .build(),
            )
        };
        let rt = Arc::new(
            Runtime::builder()
                .with_app(app("k1").as_ref().clone())
                .build()
                .await,
        );
        rt.load_embeddings().await;
        Arc::clone(&rt).load_models().await;
        let loads = (
            with_tools.requests.load(Ordering::SeqCst),
            without_tools.requests.load(Ordering::SeqCst),
        );
        assert!(
            loads.0 > 0 && loads.1 > 0,
            "a model never reached its provider"
        );

        assert!(Arc::clone(&rt).apply_app(app("k2")).await);
        assert!(
            with_tools.requests.load(Ordering::SeqCst) > loads.0,
            "a change to an embedding model did not reload the model that uses tools"
        );
        assert_eq!(
            without_tools.requests.load(Ordering::SeqCst),
            loads.1,
            "a change to an embedding model reloaded a model without tools"
        );
    }

    /// `auto` never includes function tools, so one named beside it reaches the model by name.
    #[tokio::test]
    async fn a_model_reloads_when_a_function_tool_it_names_beside_auto_changes() {
        let provider = Arc::new(Provider::default());
        provider.accepting.store(true, Ordering::SeqCst);
        let mut model = model_served_by(&provider).await;
        model.params.insert(
            "tools".to_string(),
            Value::String("auto, add_one".to_string()),
        );
        let mut runtime = spicepod::component::runtime::Runtime::default();
        runtime.functions.enabled = true;
        let app = |description: &str| {
            let function = serde_json::from_value(json!({
                "name": "add_one",
                "from": "sql",
                "description": description,
                "signature": {"args": [{"name": "x", "type": "int64"}], "returns": "int64"},
                "body": "x + 1",
                "as_tool": true,
            }))
            .expect("a valid function");
            Arc::new(
                AppBuilder::new("function_tool_reload")
                    .with_runtime(runtime.clone())
                    .with_function(function)
                    .with_model(model.clone())
                    .build(),
            )
        };
        let rt = Arc::new(
            Runtime::builder()
                .with_app(app("1").as_ref().clone())
                .build()
                .await,
        );
        Arc::clone(&rt).load_models().await;
        let loads = provider.requests.load(Ordering::SeqCst);
        assert!(loads > 0, "the model never reached the provider");

        assert!(Arc::clone(&rt).apply_app(app("2")).await);
        assert!(provider.requests.load(Ordering::SeqCst) > loads);
    }

    /// A model removed from the Spicepod while its first attempt waits on the provider is
    /// not retried, and does not register when the provider recovers.
    #[tokio::test]
    async fn a_model_removed_during_its_first_attempt_is_not_retried() {
        let provider = Arc::new(Provider {
            answering: Semaphore::new(0),
            ..Provider::default()
        });
        let model = model_served_by(&provider).await;
        let with_model = Arc::new(
            AppBuilder::new("model_retry")
                .with_model(model.clone())
                .build(),
        );
        let without_model = Arc::new(AppBuilder::new("model_retry").build());
        let rt = runtime_with(model).await;

        let initial_load = tokio::spawn(Arc::clone(&rt).load_models());
        let deadline = Instant::now() + Duration::from_secs(30);
        while provider.requests.load(Ordering::SeqCst) == 0 {
            assert!(
                Instant::now() < deadline,
                "the first attempt never reached the provider"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        rt.apply_model_diff(&with_model, &without_model).await;
        tokio::time::timeout(Duration::from_secs(10), initial_load)
            .await
            .expect("removing the model must end its first attempt")
            .expect("the initial load does not panic");

        provider.accepting.store(true, Ordering::SeqCst);
        provider.answering.add_permits(Semaphore::MAX_PERMITS);
        // A retry would run within 1.3 s: the first backoff is 1 s with 30% jitter.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(
            provider.requests.load(Ordering::SeqCst),
            1,
            "the removed model was retried"
        );
        assert!(!rt.completion_llms().read().await.contains_key("flaky"));
        let status = rt.status.get_model_status("flaky");
        assert!(
            matches!(status, Some(status::ComponentStatus::Disabled)),
            "{status:?}"
        );
    }

    /// The error each load attempt returns decides whether it is retried: a provider's
    /// refusal is, a Spicepod mistake is not.
    #[tokio::test]
    async fn only_a_spicepod_mistake_is_permanent() {
        let provider = Arc::new(Provider::default());
        let refused_model = model_served_by(&provider).await;
        let unknown_source = SpicepodModel::new("not_a_provider:model", "unknown");
        let rt = runtime_with(refused_model.clone()).await;

        let refused = rt
            .try_load_model(&refused_model)
            .await
            .expect_err("the provider refuses");
        assert!(!is_permanent_model_failure(&refused), "{refused}");

        let unknown = rt
            .try_load_model(&unknown_source)
            .await
            .expect_err("no such provider");
        assert!(is_permanent_model_failure(&unknown), "{unknown}");

        let dir = tempfile::tempdir().expect("a directory for the weights");
        let weights = dir.path().join("model.pth");
        std::fs::write(&weights, b"").expect("writes the pickle weights");
        let pickled = SpicepodModel::new(format!("file:{}", weights.display()), "pickled");
        let rejected = rt
            .try_load_model(&pickled)
            .await
            .expect_err("pickle weights are refused");
        assert!(
            rejected
                .to_string()
                .contains("Refusing to load model weight file"),
            "{rejected}"
        );
        assert!(is_permanent_model_failure(&rejected), "{rejected}");
    }

    /// The rank `/v1/models` reports, which also decides whether this node reads the weights,
    /// is the one the loader reads: `parse_distributed_config` takes a missing or empty
    /// `node_rank` as rank 0 and refuses one that is not a number, and a model without
    /// `distributed_backend: ring` runs on one node.
    #[test]
    fn a_models_node_rank_is_read_as_its_loader_reads_it() {
        let params = |pairs: &[(&str, &str)]| -> HashMap<String, SecretString> {
            pairs
                .iter()
                .map(|(key, value)| ((*key).to_string(), SecretString::from((*value).to_string())))
                .collect()
        };
        for (pairs, expected) in [
            (
                &[("distributed_backend", "ring"), ("node_rank", "2")][..],
                Some(2),
            ),
            (
                &[("distributed_backend", "Ring"), ("node_rank", " 1 ")][..],
                Some(1),
            ),
            (&[("distributed_backend", "ring")][..], Some(0)),
            (
                &[("distributed_backend", "ring"), ("node_rank", "")][..],
                Some(0),
            ),
            (
                &[("distributed_backend", "ring"), ("node_rank", "first")][..],
                None,
            ),
            (
                &[("distributed_backend", "none"), ("node_rank", "1")][..],
                None,
            ),
            (&[("node_rank", "1")][..], None),
            (&[][..], None),
        ] {
            assert_eq!(distributed_node_rank(&params(pairs)), expected, "{pairs:?}");
        }
    }
}
