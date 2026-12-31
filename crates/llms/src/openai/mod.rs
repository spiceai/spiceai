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
#![allow(clippy::missing_errors_doc)]

use std::num::NonZeroU32;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_openai::config::{AzureConfig, Config, OPENAI_API_BASE};
use async_openai::{Client, config::OpenAIConfig, error::OpenAIError};
use governor::Quota;
use runtime_rate_control::{JitterConfig, RateController};

pub mod chat;
pub mod decisions;
pub mod embed;
pub mod list_models;
mod reasoning;
pub mod responses;
mod responses_adapter;

pub use list_models::OpenAiModelLister;

pub const MAX_COMPLETION_TOKENS: u16 = 1024_u16; // Avoid accidentally using infinite tokens. Should think about this more.

pub(crate) const GPT_4O_MINI: &str = "gpt-4o-mini";
pub(crate) const TEXT_EMBED_3_SMALL: &str = "text-embedding-3-small";

pub const DEFAULT_LLM_MODEL: &str = GPT_4O_MINI;
pub const DEFAULT_EMBEDDING_MODEL: &str = TEXT_EMBED_3_SMALL;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChatBackend {
    #[default]
    ChatCompletions,
    Responses,
}

impl ChatBackend {
    /// The values accepted in a Spicepod. The parameter spec validates against this same
    /// slice, so the documented vocabulary and the parsed one cannot drift.
    pub const VALUES: &'static [&'static str] = &["enabled", "disabled"];
}

impl FromStr for ChatBackend {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "disabled" => Ok(Self::ChatCompletions),
            "enabled" => Ok(Self::Responses),
            _ => Err(format!("must be one of: {}", Self::VALUES.join(", "))),
        }
    }
}

/// The API a client talks to, for request parameters that not every server accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Endpoint {
    /// `OpenAI` itself, or a server compatible with it, told apart by the API base.
    OpenAiCompatible,
    /// An Azure `OpenAI` deployment, whose accepted parameters depend on the `api-version`.
    Azure(AzureApiVersion),
    /// The Spice.ai Cloud Platform or another Spice runtime, which reads both names of the reply
    /// limit and gives the model behind it the one that model takes.
    Spice,
}

/// The Azure `OpenAI` data-plane `api-version` a client sends.
///
/// The derived order is the release order: a dated version compares by its date, and an
/// undated one sorts after every dated one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum AzureApiVersion {
    /// `YYYY-MM-DD` or `YYYY-MM-DD-preview`.
    Dated { year: u16, month: u8, day: u8 },
    /// No date, such as `preview` or `latest`, or no version at all. These track the newest
    /// API, so they are taken to accept every parameter a dated version does.
    Undated,
}

impl AzureApiVersion {
    /// The first version whose chat completions request has `max_completion_tokens`.
    const MAX_COMPLETION_TOKENS: Self = Self::Dated {
        year: 2024,
        month: 9,
        day: 1,
    };

    /// The first version whose chat completions request has `reasoning_effort`.
    const REASONING_EFFORT: Self = Self::Dated {
        year: 2024,
        month: 12,
        day: 1,
    };

    fn parse(api_version: Option<&str>) -> Self {
        api_version.and_then(Self::dated).unwrap_or(Self::Undated)
    }

    fn dated(api_version: &str) -> Option<Self> {
        let date = api_version.get(..10)?;
        let (year, month_day) = date.split_once('-')?;
        let (month, day) = month_day.split_once('-')?;
        let all_digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        if ![year, month, day].into_iter().all(all_digits) {
            return None;
        }
        Some(Self::Dated {
            year: year.parse().ok()?,
            month: month.parse().ok()?,
            day: day.parse().ok()?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UsageTier {
    Free,
    #[default]
    Tier1,
    Tier2,
    Tier3,
    Tier4,
    Tier5,
}

impl FromStr for UsageTier {
    type Err = crate::embeddings::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "free" => Ok(UsageTier::Free),
            "tier1" => Ok(UsageTier::Tier1),
            "tier2" => Ok(UsageTier::Tier2),
            "tier3" => Ok(UsageTier::Tier3),
            "tier4" => Ok(UsageTier::Tier4),
            "tier5" => Ok(UsageTier::Tier5),
            _ => Err(crate::embeddings::Error::InvalidOpenAITier {
                tier: s.to_string(),
            }),
        }
    }
}

impl From<UsageTier> for Arc<RateController> {
    fn from(val: UsageTier) -> Self {
        let max_concurrent_requests = match &val {
            &UsageTier::Free => 1,
            &UsageTier::Tier1 => 35,
            &UsageTier::Tier2 | &UsageTier::Tier3 => 60,
            &UsageTier::Tier4 | &UsageTier::Tier5 => 125,
        };

        let per_minute_quota = match &val {
            &UsageTier::Free => 100,
            &UsageTier::Tier1 => 3000,
            &UsageTier::Tier2 | &UsageTier::Tier3 => 5000,
            &UsageTier::Tier4 | &UsageTier::Tier5 => 10000,
        };

        let Some(per_minute_quota) = NonZeroU32::new(per_minute_quota) else {
            unreachable!("per_minute_quota for usage tiers are non-zero");
        };

        RateController::builder()
            .with_max_concurrent_requests(max_concurrent_requests)
            .add_quota(Quota::per_minute(per_minute_quota))
            .build()
    }
}

#[derive(Debug, Clone)]
pub struct Openai<C: Config + Clone> {
    client: Client<C>,
    model: String,
    /// The name an Azure `OpenAI` resource serves the model under, when it is not `model`.
    deployment: Option<String>,

    rate_controller: Arc<RateController>,
    chat_backend: ChatBackend,
    endpoint: Endpoint,
    /// Set once the server refuses `max_tokens`, so that later requests do not ask with it again.
    refuses_max_tokens: Arc<AtomicBool>,
}

pub(crate) fn default_rate_controller() -> Arc<RateController> {
    let Some(default_per_minute_quota) = NonZeroU32::new(500) else {
        unreachable!("Default quota should always be non-zero");
    };

    RateController::builder()
        .with_jitter(JitterConfig::zero())
        .with_max_concurrent_requests(4)
        .add_quota(Quota::per_minute(default_per_minute_quota))
        .build()
}

/// The client of an `OpenAI` or Azure `OpenAI` model. A refusal keeps its HTTP status and message in
/// every shape [`crate::error_body::read_refusal`] lists, because a gateway, a proxy or another
/// server with the `OpenAI` API does not always send the `OpenAI` error body.
fn refusal_client<C: Config>(cfg: C) -> Client<C> {
    crate::error_body::client(cfg, crate::error_body::read_refusal)
}

/// An Azure `OpenAI` client.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]), or a credential cannot be sent in a header.
pub fn new_azure_client(
    model: String,
    api_base: Option<&str>,
    api_version: Option<&str>,
    deployment_name: Option<&str>,
    entra_token: Option<&str>,
    api_key: Option<&str>,
) -> Result<Openai<AzureKeyConfig>, OpenAIError> {
    new_azure_client_with_chat_backend(
        model,
        api_base,
        api_version,
        deployment_name,
        entra_token,
        api_key,
        ChatBackend::ChatCompletions,
    )
}

/// An Azure `OpenAI` client that serves chat through `chat_backend`.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]), or a credential cannot be sent in a header.
pub fn new_azure_client_with_chat_backend(
    model: String,
    api_base: Option<&str>,
    api_version: Option<&str>,
    deployment_name: Option<&str>,
    entra_token: Option<&str>,
    api_key: Option<&str>,
    chat_backend: ChatBackend,
) -> Result<Openai<AzureKeyConfig>, OpenAIError> {
    let mut azure = azure_config(&model, api_base, api_version, deployment_name);

    if let Some(api_key) = api_key {
        ensure_header_value("API key", api_key)?;
        azure = azure.with_api_key(api_key);
    }

    if let Some(entra_token) = entra_token {
        ensure_header_value("Microsoft Entra token", entra_token)?;
        azure = azure.with_entra_token(entra_token);
    }

    let credential = entra_token.or(api_key).unwrap_or_default();
    Ok(Openai {
        client: refusal_client(AzureKeyConfig {
            azure,
            credential: Arc::new(secrecy::SecretString::from(credential)),
        }),
        model,
        deployment: deployment_name.map(str::to_string),
        rate_controller: default_rate_controller(),
        chat_backend,
        endpoint: Endpoint::Azure(AzureApiVersion::parse(api_version)),
        refuses_max_tokens: Arc::default(),
    })
}

/// The deployment URL and `api-version` of an Azure `OpenAI` model, without credentials.
fn azure_config(
    model: &str,
    api_base: Option<&str>,
    api_version: Option<&str>,
    deployment_name: Option<&str>,
) -> AzureConfig {
    let mut cfg = AzureConfig::new().with_deployment_id(deployment_name.unwrap_or(model));
    if let Some(api_base) = api_base {
        cfg = cfg.with_api_base(api_base.trim_end_matches('/'));
    }
    if let Some(api_version) = api_version {
        cfg = cfg.with_api_version(api_version);
    }
    cfg
}

/// The URL of `path` on an Azure `OpenAI` resource. The Responses API belongs to the resource and
/// reads the deployment from the request's `model`, unlike the operations under
/// `/openai/deployments/{deployment}`.
/// <https://learn.microsoft.com/azure/ai-services/openai/how-to/responses>
fn azure_url(azure: &AzureConfig, path: &str) -> String {
    if path.starts_with("/responses") {
        format!("{}/openai{path}", azure.api_base())
    } else {
        azure.url(path)
    }
}

/// Refuses a credential that an HTTP header cannot carry, which the client would panic on.
fn ensure_header_value(name: &str, value: &str) -> Result<(), OpenAIError> {
    if reqwest::header::HeaderValue::from_str(value).is_ok() {
        return Ok(());
    }
    Err(OpenAIError::InvalidArgument(format!(
        "The {name} has a character that an HTTP header cannot carry, such as a line break at its end. Remove it from the parameter or secret that holds the {name}."
    )))
}

/// The config of an Azure `OpenAI` client that authenticates with an API key or a Microsoft Entra
/// token that does not change.
#[derive(Clone, Debug)]
pub struct AzureKeyConfig {
    azure: AzureConfig,
    credential: Arc<secrecy::SecretString>,
}

impl Config for AzureKeyConfig {
    fn headers(&self) -> reqwest::header::HeaderMap {
        self.azure.headers()
    }

    fn url(&self, path: &str) -> String {
        azure_url(&self.azure, path)
    }

    fn query(&self) -> Vec<(&str, &str)> {
        self.azure.query()
    }

    fn api_base(&self) -> &str {
        self.azure.api_base()
    }

    fn api_key(&self) -> Arc<secrecy::SecretString> {
        Arc::clone(&self.credential)
    }
}

/// The config of an Azure `OpenAI` client that authenticates every request with the current
/// Microsoft Entra token of `token`, a provider that refreshes it, such as a workload identity
/// federation token provider. The URL and `api-version` are the ones [`AzureConfig`] builds.
#[derive(Clone, Debug)]
pub struct AzureTokenConfig {
    azure: AzureConfig,
    token: Arc<dyn token_provider::TokenProvider>,
}

impl Config for AzureTokenConfig {
    fn headers(&self) -> reqwest::header::HeaderMap {
        let mut headers = reqwest::header::HeaderMap::new();
        match reqwest::header::HeaderValue::from_str(&format!("Bearer {}", self.token.get_token()))
        {
            Ok(mut value) => {
                value.set_sensitive(true);
                headers.insert(reqwest::header::AUTHORIZATION, value);
            }
            Err(_) => {
                tracing::warn!(
                    "The Microsoft Entra token of an Azure model is not a valid 'Authorization' header value, so requests are sent without it"
                );
            }
        }
        headers
    }

    fn url(&self, path: &str) -> String {
        azure_url(&self.azure, path)
    }

    fn query(&self) -> Vec<(&str, &str)> {
        self.azure.query()
    }

    fn api_base(&self) -> &str {
        self.azure.api_base()
    }

    fn api_key(&self) -> Arc<secrecy::SecretString> {
        Arc::new(secrecy::SecretString::from(self.token.get_token()))
    }
}

/// An Azure `OpenAI` client that authenticates with the current Microsoft Entra token of
/// `token` on every request.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]).
pub fn new_azure_client_with_token_provider(
    model: String,
    api_base: &str,
    api_version: Option<&str>,
    deployment_name: Option<&str>,
    token: Arc<dyn token_provider::TokenProvider>,
    chat_backend: ChatBackend,
) -> Result<Openai<AzureTokenConfig>, OpenAIError> {
    // The empty Entra token replaces the default credential `AzureConfig` reads from
    // `OPENAI_API_KEY`; `AzureTokenConfig` sends the provider's token instead.
    let azure = azure_config(&model, Some(api_base), api_version, deployment_name)
        .with_entra_token(String::new());
    Ok(Openai {
        client: refusal_client(AzureTokenConfig { azure, token }),
        model,
        deployment: deployment_name.map(str::to_string),
        rate_controller: default_rate_controller(),
        chat_backend,
        endpoint: Endpoint::Azure(AzureApiVersion::parse(api_version)),
        refuses_max_tokens: Arc::default(),
    })
}

/// An `OpenAI` (or OpenAI-compatible) client.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]).
pub fn new_openai_client(
    model: String,
    api_base: Option<&str>,
    api_key: Option<&str>,
    org_id: Option<&str>,
    project_id: Option<&str>,
    usage_tier: Option<UsageTier>,
) -> Result<Openai<OpenAIConfig>, OpenAIError> {
    new_openai_client_with_chat_backend(
        model,
        api_base,
        api_key,
        org_id,
        project_id,
        usage_tier,
        ChatBackend::ChatCompletions,
    )
}

/// An `OpenAI` (or OpenAI-compatible) client that serves chat through `chat_backend`.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]), or a credential cannot be sent in a header.
pub fn new_openai_client_with_chat_backend(
    model: String,
    api_base: Option<&str>,
    api_key: Option<&str>,
    org_id: Option<&str>,
    project_id: Option<&str>,
    usage_tier: Option<UsageTier>,
    chat_backend: ChatBackend,
) -> Result<Openai<OpenAIConfig>, OpenAIError> {
    // Default to empty API key to avoid picking up ENV variable in downstream library.
    let mut cfg = OpenAIConfig::new().with_api_key("");

    if let Some(org_id) = org_id {
        ensure_header_value("organization ID", org_id)?;
        cfg = cfg.with_org_id(org_id);
    }

    if let Some(project_id) = project_id {
        ensure_header_value("project ID", project_id)?;
        cfg = cfg.with_project_id(project_id);
    }

    if let Some(api_key) = api_key {
        ensure_header_value("API key", api_key)?;
        cfg = cfg.with_api_key(api_key);
    }
    if let Some(api_base) = api_base {
        cfg = cfg.with_api_base(api_base);
    }

    Ok(Openai {
        client: refusal_client(cfg),
        model,
        deployment: None,
        rate_controller: usage_tier.map_or_else(default_rate_controller, Into::into),
        chat_backend,
        endpoint: Endpoint::OpenAiCompatible,
        refuses_max_tokens: Arc::default(),
    })
}

/// An `OpenAI` client that authenticates every request with the current token of `token`, a
/// provider that refreshes it, such as a workload identity federation token provider. The
/// organization and project headers are the ones [`OpenAIConfig`] would send.
///
/// # Errors
///
/// When `org_id` or `project_id` is not a valid header value, or the HTTP client cannot be
/// built.
pub fn new_openai_client_with_token_provider(
    model: String,
    api_base: &str,
    token: Arc<dyn token_provider::TokenProvider>,
    org_id: Option<&str>,
    project_id: Option<&str>,
    usage_tier: Option<UsageTier>,
    chat_backend: ChatBackend,
) -> Result<Openai<crate::config::HostedModelConfig>, async_openai::error::OpenAIError> {
    let mut cfg = crate::config::HostedModelConfig::from_url(api_base)
        .with_auth(crate::config::GenericAuthMechanism::from_bearer_token_provider(token));
    for (header, value) in [
        ("openai-organization", org_id),
        ("openai-project", project_id),
    ] {
        if let Some(value) = value {
            let value = reqwest::header::HeaderValue::from_str(value).map_err(|e| {
                async_openai::error::OpenAIError::InvalidArgument(format!("{header}: {e}"))
            })?;
            cfg = cfg.with_header_value(header, value);
        }
    }
    Ok(Openai {
        client: refusal_client(cfg),
        model,
        deployment: None,
        rate_controller: usage_tier.map_or_else(default_rate_controller, Into::into),
        chat_backend,
        endpoint: Endpoint::OpenAiCompatible,
        refuses_max_tokens: Arc::default(),
    })
}

/// An OpenAI-compatible client with its own `cfg`.
///
/// # Errors
///
/// Returns an error when the HTTP client cannot be built (see
/// [`crate::provider::client_without_retry`]).
pub fn new_openai_client_with_config<C: async_openai::config::Config + Clone>(
    model: String,
    cfg: C,
) -> Result<Openai<C>, OpenAIError> {
    Ok(openai_with_client(
        model,
        crate::provider::client_without_retry(cfg)?,
    ))
}

/// A model of the Spice.ai Cloud Platform or another Spice runtime, reached through `client`.
pub(crate) fn spice_with_client<C: Config + Clone>(model: String, client: Client<C>) -> Openai<C> {
    Openai {
        endpoint: Endpoint::Spice,
        ..openai_with_client(model, client)
    }
}

/// An OpenAI-compatible model reached through `client`.
fn openai_with_client<C: Config + Clone>(model: String, client: Client<C>) -> Openai<C> {
    Openai {
        client,
        model,
        deployment: None,
        rate_controller: default_rate_controller(),
        chat_backend: ChatBackend::ChatCompletions,
        endpoint: Endpoint::OpenAiCompatible,
        refuses_max_tokens: Arc::default(),
    }
}

impl<C: Config + Clone> Openai<C> {
    /// The `model` of a Responses API request: on Azure `OpenAI`, the deployment.
    fn responses_model(&self) -> &str {
        self.deployment.as_deref().unwrap_or(&self.model)
    }

    /// Returns true if the `OpenAI` compatible model supports [structured outputs](https://platform.openai.com/docs/guides/structured-outputs/).
    /// This is only supported for GPT-4o models from `OpenAI` (i.e not any other compatible servers).
    fn supports_structured_output(&self) -> bool {
        self.client.config().api_base() == OPENAI_API_BASE && self.model.starts_with("gpt-4o")
    }

    /// Returns true if the request should limit tokens with `max_completion_tokens` in
    /// [`CreateChatCompletionRequest`] instead of the deprecated `max_tokens`.
    ///
    /// Reasoning models refuse `max_tokens` wherever they are served, so `max_completion_tokens`
    /// is their only chance, even on an old Azure `api-version` and behind a gateway or proxy
    /// with a custom `endpoint`.
    fn supports_max_completion_tokens(&self) -> bool {
        match self.endpoint {
            Endpoint::Azure(version) => {
                version >= AzureApiVersion::MAX_COMPLETION_TOKENS || self.is_reasoning_model()
            }
            Endpoint::OpenAiCompatible => {
                self.client.config().api_base() == OPENAI_API_BASE || self.is_reasoning_model()
            }
            Endpoint::Spice => self.is_reasoning_model(),
        }
    }

    /// Returns true if a request's `max_completion_tokens` should reach the endpoint as the older
    /// `max_tokens`. Many servers compatible with `OpenAI` know only that name, and some, such as
    /// `DeepSeek`, ignore the newer one and send the whole reply.
    fn limits_with_max_tokens(&self) -> bool {
        self.endpoint != Endpoint::Spice
            && !self.supports_max_completion_tokens()
            && !self.refuses_max_tokens.load(Ordering::Relaxed)
    }

    /// Returns true if the model accepts `reasoning_effort`: a reasoning model served by `OpenAI`,
    /// or by an Azure `api-version` that has the parameter (not any other compatible server).
    /// <https://platform.openai.com/docs/api-reference/chat/create#chat-create-reasoning_effort>
    fn supports_reasoning_effort(&self) -> bool {
        let endpoint_accepts = match self.endpoint {
            Endpoint::Azure(version) => version >= AzureApiVersion::REASONING_EFFORT,
            Endpoint::OpenAiCompatible => self.client.config().api_base() == OPENAI_API_BASE,
            Endpoint::Spice => false,
        };
        endpoint_accepts && self.is_reasoning_model()
    }

    /// Returns true if the model name is a GPT-5 or o-series (o3, o4) reasoning model.
    fn is_reasoning_model(&self) -> bool {
        self.model.starts_with("gpt-5")
            || self.model.starts_with("o3")
            || self.model.starts_with("o4")
    }
}

#[cfg(test)]
mod chat_backend_tests {
    use super::ChatBackend;

    #[test]
    fn parses_the_documented_values_case_insensitively() {
        for (raw, expected) in [
            ("disabled", ChatBackend::ChatCompletions),
            ("Disabled", ChatBackend::ChatCompletions),
            ("  disabled ", ChatBackend::ChatCompletions),
            ("enabled", ChatBackend::Responses),
            ("ENABLED", ChatBackend::Responses),
        ] {
            assert_eq!(
                raw.parse::<ChatBackend>()
                    .unwrap_or_else(|e| panic!("{raw:?} should parse: {e}")),
                expected,
                "{raw:?}"
            );
        }
    }

    #[test]
    fn rejects_values_outside_the_spec() {
        for raw in ["", "legacy", "true", "false"] {
            assert_eq!(
                raw.parse::<ChatBackend>(),
                Err("must be one of: enabled, disabled".to_string()),
                "{raw:?} should be rejected"
            );
        }
    }

    /// The parameter spec advertises `VALUES`, so every entry has to parse — otherwise
    /// config validation accepts a value the parser then rejects.
    #[test]
    fn every_advertised_value_parses() {
        for value in ChatBackend::VALUES {
            value
                .parse::<ChatBackend>()
                .unwrap_or_else(|e| panic!("{value:?} is advertised but does not parse: {e}"));
        }
    }
}

/// Guards the `async-openai` fork patch that only sends `Authorization` when there
/// is a key to send.
///
/// Upstream inserts the header unconditionally. Spice builds every `OpenAI` client
/// through [`new_openai_client_with_chat_backend`], which starts from
/// `with_api_key("")` on purpose — so the downstream library cannot pick a key up
/// from the environment — and overrides it only when a key was configured. Without
/// the patch, a dataset or model with no `api_key` therefore sends
/// `Authorization: Bearer ` with an empty value to every request, and an
/// OpenAI-compatible endpoint that needs no key rejects the malformed credential
/// instead of serving the request.
///
/// Both halves are asserted, because the first alone would pass on a client that
/// had stopped sending the header at all: with no key there must be no
/// `Authorization` header, and with a key it must carry it as a bearer token.
#[cfg(test)]
pub(crate) mod authorization_header_tests {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::{ChatBackend, new_openai_client_with_chat_backend};
    use crate::chat::Chat as _;

    /// Stand a one-shot HTTP server up and hand back its base URL together with a
    /// channel carrying the request headers it receives.
    pub(crate) fn capture_one_request() -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind a local port");
        let port = listener
            .local_addr()
            .expect("read the bound address")
            .port();
        let (tx, rx) = mpsc::channel();

        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            // Read to the end of the headers, which is all that is under assertion.
            let mut seen = Vec::new();
            let mut byte = [0_u8; 1];
            while stream.read(&mut byte).unwrap_or(0) == 1 {
                seen.push(byte[0]);
                if seen.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            let _ = tx.send(String::from_utf8_lossy(&seen).into_owned());

            // Any answer will do: the request that arrived is the observation, not
            // what the client makes of the reply.
            let body = "{}";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        });

        (format!("http://127.0.0.1:{port}/v1"), rx)
    }

    /// Drive a health check through a client built the way the runtime builds one,
    /// and return the request headers the endpoint saw.
    async fn request_headers_for(api_key: Option<&str>) -> String {
        let (api_base, rx) = capture_one_request();
        let client = new_openai_client_with_chat_backend(
            "gpt-4o-mini".to_string(),
            Some(&api_base),
            api_key,
            None,
            None,
            None,
            ChatBackend::ChatCompletions,
        )
        .expect("the client builds");
        // The reply is not a chat completion, so this fails; the request it sent
        // first is what the assertions read.
        let _ = tokio::time::timeout(Duration::from_secs(20), client.health()).await;
        rx.recv_timeout(Duration::from_secs(20))
            .expect("the endpoint received a request")
    }

    #[tokio::test]
    async fn a_client_with_no_api_key_sends_no_authorization_header() {
        let headers = request_headers_for(None).await;
        assert!(
            !headers.to_ascii_lowercase().contains("authorization:"),
            "a model configured with no api_key sent an Authorization header, which carries an \
             empty bearer token and is refused by an endpoint that needs no key:\n{headers}"
        );
    }

    #[tokio::test]
    async fn a_client_with_an_api_key_sends_it_as_a_bearer_token() {
        let headers = request_headers_for(Some("sk-guard-token")).await;
        assert!(
            headers.contains("Bearer sk-guard-token"),
            "the control: a configured api_key has to reach the endpoint as a bearer token, \
             otherwise the assertion above passes on a client that sends no credential at \
             all:\n{headers}"
        );
    }
}

/// Guards the `async-openai` fork patch that models `tool_choice` `allowed_tools` as
/// the single `{mode, tools}` object the Chat Completions API defines.
///
/// Upstream models it as a list. A request in `OpenAI`'s shape then fails to
/// deserialize, so `/v1/chat/completions` refuses it with a 422, and the list shape it
/// does accept reaches `OpenAI` as a list, which `OpenAI` refuses with a 400. The
/// request is read in `OpenAI`'s shape and sent through a client built the way the
/// runtime builds one, and the body the endpoint receives must carry the same object.
#[cfg(test)]
mod allowed_tools_wire_tests {
    use std::io::{Read as _, Write as _};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::time::Duration;

    use async_openai::types::chat::CreateChatCompletionRequest;

    use super::{ChatBackend, new_openai_client_with_chat_backend};
    use crate::chat::Chat as _;

    /// Stand a one-shot HTTP server up and hand back its base URL together with a
    /// channel carrying the body of the request it receives.
    pub(super) fn capture_one_request_body() -> (String, mpsc::Receiver<Vec<u8>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind a local port");
        let port = listener
            .local_addr()
            .expect("read the bound address")
            .port();
        let (tx, rx) = mpsc::channel();

        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut head = Vec::new();
            let mut byte = [0_u8; 1];
            while stream.read(&mut byte).unwrap_or(0) == 1 {
                head.push(byte[0]);
                if head.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            let content_length = String::from_utf8_lossy(&head)
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            let mut body = vec![0_u8; content_length];
            let _ = stream.read_exact(&mut body);
            let _ = tx.send(body);

            // Any answer will do: the request that arrived is the observation.
            let reply = "{}";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        });

        (format!("http://127.0.0.1:{port}/v1"), rx)
    }

    #[tokio::test]
    async fn an_allowed_tools_choice_reaches_the_provider_as_one_object() {
        let tool_choice = serde_json::json!({
            "type": "allowed_tools",
            "allowed_tools": {
                "mode": "required",
                "tools": [{ "type": "function", "function": { "name": "get_weather" } }]
            }
        });
        let request: CreateChatCompletionRequest = serde_json::from_value(serde_json::json!({
            "model": "gpt-4o-mini",
            "messages": [{ "role": "user", "content": "What is the weather in Paris?" }],
            "tools": [{
                "type": "function",
                "function": { "name": "get_weather", "parameters": { "type": "object" } }
            }],
            "tool_choice": tool_choice
        }))
        .expect("a request in OpenAI's allowed_tools shape deserializes");

        let (api_base, rx) = capture_one_request_body();
        let client = new_openai_client_with_chat_backend(
            "gpt-4o-mini".to_string(),
            Some(&api_base),
            Some("sk-test"),
            None,
            None,
            None,
            ChatBackend::ChatCompletions,
        )
        .expect("the client builds");
        // The reply is not a chat completion, so this fails; the request it sent
        // first is what the assertion reads.
        let _ = tokio::time::timeout(Duration::from_secs(20), client.chat_request(request)).await;
        let body = rx
            .recv_timeout(Duration::from_secs(20))
            .expect("the endpoint received a request");
        let sent: serde_json::Value =
            serde_json::from_slice(&body).expect("the request body is JSON");

        assert_eq!(sent["tool_choice"], tool_choice, "{sent}");
    }

    /// The `OpenAI` API reference lists no `reasoning_content` on an assistant message, so the
    /// reasoning a client sends back on an earlier turn does not reach the provider. The
    /// message's text does.
    #[tokio::test]
    async fn an_earlier_turns_reasoning_does_not_reach_the_provider() {
        let request: CreateChatCompletionRequest = serde_json::from_value(serde_json::json!({
            "model": "gpt-4o-mini",
            "messages": [
                { "role": "user", "content": "What is the capital of France?" },
                {
                    "role": "assistant",
                    "content": "Paris.",
                    "reasoning_content": "The user asks for a capital."
                },
                { "role": "user", "content": "And of Spain?" }
            ]
        }))
        .expect("a request with an earlier turn's reasoning deserializes");

        let (api_base, rx) = capture_one_request_body();
        let client = new_openai_client_with_chat_backend(
            "gpt-4o-mini".to_string(),
            Some(&api_base),
            Some("sk-test"),
            None,
            None,
            None,
            ChatBackend::ChatCompletions,
        )
        .expect("the client builds");
        // The reply is not a chat completion, so this fails; the request it sent
        // first is what the assertion reads.
        let _ = tokio::time::timeout(Duration::from_secs(20), client.chat_request(request)).await;
        let body = rx
            .recv_timeout(Duration::from_secs(20))
            .expect("the endpoint received a request");
        let sent: serde_json::Value =
            serde_json::from_slice(&body).expect("the request body is JSON");

        assert_eq!(sent["messages"][1]["content"], "Paris.", "{sent}");
        assert!(
            !String::from_utf8_lossy(&body).contains("reasoning_content"),
            "{sent}"
        );
    }
}

#[cfg(test)]
mod azure_token_config_tests {
    use super::*;
    use reqwest::header::AUTHORIZATION;

    /// A token provider whose token the test replaces, as a refresh does.
    #[derive(Debug)]
    struct Rotating(std::sync::Mutex<String>);

    impl token_provider::TokenProvider for Rotating {
        fn get_token(&self) -> String {
            self.0.lock().expect("lock").clone()
        }

        fn dyn_hash(&self) -> String {
            "rotating".to_string()
        }
    }

    #[test]
    fn an_azure_client_sends_the_current_token_to_the_deployment_url() {
        let token = Arc::new(Rotating(std::sync::Mutex::new("tok-1".to_string())));
        let client = new_azure_client_with_token_provider(
            "gpt-4o-mini".to_string(),
            "https://my-resource.openai.azure.com",
            Some("2024-10-21"),
            Some("chat"),
            Arc::clone(&token) as Arc<dyn token_provider::TokenProvider>,
            ChatBackend::ChatCompletions,
        )
        .expect("the client builds");
        let config = client.client.config();
        let authorization = |config: &AzureTokenConfig| {
            let headers = config.headers();
            assert_eq!(headers.len(), 1, "only the bearer token: {headers:?}");
            headers
                .get(AUTHORIZATION)
                .map(|value| value.to_str().expect("ASCII").to_string())
        };

        assert_eq!(
            (
                config.url("/chat/completions"),
                config.query(),
                authorization(config)
            ),
            (
                "https://my-resource.openai.azure.com/openai/deployments/chat/chat/completions"
                    .to_string(),
                vec![("api-version", "2024-10-21")],
                Some("Bearer tok-1".to_string())
            )
        );
        *token.0.lock().expect("lock") = "tok-2".to_string();
        assert_eq!(
            authorization(config),
            Some("Bearer tok-2".to_string()),
            "every request reads the provider's current token"
        );
    }
}

#[cfg(test)]
mod azure_api_version_tests {
    use super::AzureApiVersion;

    #[test]
    fn parses_dated_versions_and_falls_back_to_undated() {
        for (raw, expected) in [
            (
                Some("2024-10-21"),
                AzureApiVersion::Dated {
                    year: 2024,
                    month: 10,
                    day: 21,
                },
            ),
            (
                Some("2025-04-01-preview"),
                AzureApiVersion::Dated {
                    year: 2025,
                    month: 4,
                    day: 1,
                },
            ),
            (Some("preview"), AzureApiVersion::Undated),
            (Some("latest"), AzureApiVersion::Undated),
            (Some(""), AzureApiVersion::Undated),
            (Some("2024-9-1-preview"), AzureApiVersion::Undated),
            (None, AzureApiVersion::Undated),
        ] {
            assert_eq!(AzureApiVersion::parse(raw), expected, "{raw:?}");
        }
    }

    #[test]
    fn orders_versions_by_release() {
        let parse = |raw| AzureApiVersion::parse(Some(raw));
        assert!(parse("2024-08-01-preview") < AzureApiVersion::MAX_COMPLETION_TOKENS);
        assert!(parse("2024-09-01-preview") >= AzureApiVersion::MAX_COMPLETION_TOKENS);
        assert!(parse("2024-10-21") >= AzureApiVersion::MAX_COMPLETION_TOKENS);
        assert!(parse("2024-10-21") < AzureApiVersion::REASONING_EFFORT);
        assert!(parse("2024-12-01-preview") >= AzureApiVersion::REASONING_EFFORT);
        assert!(parse("preview") > parse("2099-12-31"));
    }
}

/// The health check runs when a model loads, and a failed one fails the load, so its request
/// must carry only parameters the Azure deployment accepts. Reasoning models refuse
/// `max_tokens`; `api-version`s before `2024-09-01-preview` do not define
/// `max_completion_tokens`.
#[cfg(test)]
mod azure_health_check_tests {
    use std::time::Duration;

    use super::allowed_tools_wire_tests::capture_one_request_body;
    use super::new_azure_client;
    use crate::chat::Chat as _;

    /// The JSON body of the health check request an Azure client sends.
    async fn health_check_body(model: &str, api_version: &str) -> serde_json::Value {
        let (api_base, rx) = capture_one_request_body();
        let client = new_azure_client(
            model.to_string(),
            Some(&api_base),
            Some(api_version),
            None,
            None,
            Some("test-key"),
        )
        .expect("the client builds");
        // The reply is not a chat completion, so this fails; the request it sent first is
        // what the assertions read.
        let _ = tokio::time::timeout(Duration::from_secs(20), client.health()).await;
        let body = rx
            .recv_timeout(Duration::from_secs(20))
            .expect("the endpoint received a request");
        serde_json::from_slice(&body).expect("the request body is JSON")
    }

    #[tokio::test]
    async fn a_current_api_version_limits_tokens_with_max_completion_tokens() {
        let sent = health_check_body("gpt-5-mini", "2025-04-01-preview").await;
        assert_eq!(sent["max_completion_tokens"], 300, "{sent}");
        assert!(sent.get("max_tokens").is_none(), "{sent}");
        assert_eq!(sent["reasoning_effort"], "low", "{sent}");
    }

    #[tokio::test]
    async fn a_non_reasoning_model_gets_no_reasoning_effort() {
        let sent = health_check_body("gpt-4.1-mini", "2024-10-21").await;
        assert_eq!(sent["max_completion_tokens"], 300, "{sent}");
        assert!(sent.get("max_tokens").is_none(), "{sent}");
        assert!(sent.get("reasoning_effort").is_none(), "{sent}");
    }

    #[tokio::test]
    async fn a_reasoning_model_on_an_old_api_version_still_gets_max_completion_tokens() {
        let sent = health_check_body("gpt-5-mini", "2024-08-01-preview").await;
        assert_eq!(sent["max_completion_tokens"], 300, "{sent}");
        assert!(sent.get("max_tokens").is_none(), "{sent}");
        assert!(sent.get("reasoning_effort").is_none(), "{sent}");
    }

    #[tokio::test]
    async fn an_api_version_without_max_completion_tokens_gets_max_tokens() {
        let sent = health_check_body("gpt-4o-mini", "2024-06-01").await;
        assert_eq!(sent["max_tokens"], 300, "{sent}");
        assert!(sent.get("max_completion_tokens").is_none(), "{sent}");
        assert!(sent.get("reasoning_effort").is_none(), "{sent}");
    }
}
