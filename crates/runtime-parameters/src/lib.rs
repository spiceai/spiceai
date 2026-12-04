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

pub mod gcs;

use itertools::Itertools;
use runtime_secrets::Secrets;
use secrecy::{ExposeSecret, SecretString};
use snafu::prelude::*;
use std::{collections::HashMap, fmt::Display, sync::Arc};
use tokio::sync::RwLock;

pub type AnyErrorResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Parameter names whose values name a method or location, not a credential,
/// even when the spec is `.secret()` so they can be autoloaded.
fn is_non_credential_secret_param(name: &str) -> bool {
    matches!(name, "auth" | "region" | "endpoint" | "url_style")
}

const AWS_PREFIXED_FRAGMENT_PARAMS: &[(&str, &str); 6] = &[
    ("aws_access_key_id", "key"),
    ("aws_secret_access_key", "secret"),
    ("aws_region", "region"),
    ("aws_session_token", "session_token"),
    ("aws_endpoint", "endpoint"),
    ("aws_allow_http", "allow_http"),
];

/// Maps Azure-prefixed parameter names (used by Delta Lake and other connectors)
/// to the names expected by `SpiceObjectStoreRegistry.prepare_azure_object_store()`.
///
/// See `object_store::azure::AzureConfigKey` for the full list of supported keys.
const AZURE_PREFIXED_FRAGMENT_PARAMS: &[(&str, &str); 7] = &[
    ("azure_storage_account_name", "account"),
    ("azure_storage_account_key", "access_key"),
    ("azure_storage_client_id", "client_id"),
    ("azure_storage_client_secret", "client_secret"),
    ("azure_storage_sas_key", "sas_string"),
    ("azure_storage_tenant_id", "tenant_id"),
    ("azure_storage_endpoint", "endpoint"),
];

/// Maps GCS-prefixed parameter names (used by Delta Lake and other connectors)
/// to the names expected by the object store registry.
///
/// Note: GCS is not currently fully supported in `SpiceObjectStoreRegistry`,
/// but this canonicalization is added for forward compatibility.
const GCS_PREFIXED_FRAGMENT_PARAMS: &[(&str, &str); 1] =
    &[("google_service_account", "service_account")];

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Invalid configuration for {component}. {message}"))]
    InvalidConfigurationNoSource { component: String, message: String },
}

/// Whether building [`Parameters`] warns about the user's parameters it ignores or that
/// are deprecated.
///
/// A component's parameters are reported once, where the component is created; code
/// that re-resolves the same parameters later (an accelerator's sidecar, say) suppresses
/// the warnings rather than repeat them each time it resolves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Diagnostics {
    Report,
    Suppress,
}

impl Parameters {
    fn validate_and_format_key(
        all_params: &[ParameterSpec],
        prefix: &'static str,
        key: &str,
        component_name: &str,
        diagnostics: Diagnostics,
    ) -> Option<String> {
        let report = diagnostics == Diagnostics::Report;
        let full_prefix = format!("{prefix}_");
        let mut key_to_use = key;
        let mut prefix_removed = false;
        if key.starts_with(&full_prefix) {
            prefix_removed = true;
            key_to_use = &key[full_prefix.len()..];
        }

        // A retired key is dropped here, in its prefixed and unprefixed spelling, and
        // reported by the component that owns it, so the generic "not supported"
        // warning does not repeat it.
        if all_params
            .iter()
            .any(|p| p.is_retired() && (p.display_name(prefix) == key || p.name == key))
        {
            return None;
        }

        // Find the non-deprecated spec matching the unprefixed key name
        let spec = all_params
            .iter()
            .find(|p| p.name == key_to_use && p.deprecation_message.is_none() && !p.is_retired());

        // Find deprecated spec matching the unprefixed key name (for backwards compat)
        // e.g., component("tools").deprecated(...) allows "openai_tools" to work
        let deprecated_spec = all_params
            .iter()
            .find(|p| p.name == key_to_use && p.deprecation_message.is_some());

        // If no match found for unprefixed key, check for exact match on full key
        if spec.is_none() && all_params.iter().any(|p| p.name == key) {
            return Some(key.to_string());
        }

        let Some(spec) = spec else {
            if report {
                let suggestion = closest_param_suggestion(all_params, prefix, key);
                if let Some(candidate) = suggestion {
                    tracing::warn!(
                        "Ignoring parameter `{key}`: not supported for {component_name}. Did you mean `{candidate}`?"
                    );
                } else {
                    tracing::warn!(
                        "Ignoring parameter `{key}`: not supported for {component_name}."
                    );
                }
            }
            return None;
        };

        if !prefix_removed && spec.r#type.is_prefixed() {
            if report {
                tracing::warn!(
                    "Ignoring parameter {key}: must be prefixed with `{full_prefix}` for {component_name}."
                );
            }
            return None;
        }

        if prefix_removed && !spec.r#type.is_prefixed() {
            // Allow if there's a deprecated spec for backwards compat
            if deprecated_spec.is_some() {
                return Some(key_to_use.to_string());
            }
            if report {
                tracing::warn!(
                    "Ignoring parameter {key}: must not be prefixed with `{full_prefix}` for {component_name}."
                );
            }
            return None;
        }

        Some(key_to_use.to_string())
    }

    /// # Errors
    ///
    /// Returns an error when supplied parameters do not satisfy the provided `ParameterSpec`.
    pub async fn try_new(
        component_name: &str,
        params: Vec<(String, SecretString)>,
        prefix: &'static str,
        secrets: Arc<RwLock<Secrets>>,
        all_params: &'static [ParameterSpec],
    ) -> AnyErrorResult<Self> {
        Self::try_new_with_diagnostics(
            component_name,
            params,
            prefix,
            secrets,
            all_params,
            Diagnostics::Report,
        )
        .await
    }

    /// [`Self::try_new`], choosing whether ignored and deprecated parameters are warned
    /// about.
    ///
    /// # Errors
    ///
    /// Returns an error when supplied parameters do not satisfy the provided `ParameterSpec`.
    pub async fn try_new_with_diagnostics(
        component_name: &str,
        params: Vec<(String, SecretString)>,
        prefix: &'static str,
        secrets: Arc<RwLock<Secrets>>,
        all_params: &'static [ParameterSpec],
        diagnostics: Diagnostics,
    ) -> AnyErrorResult<Self> {
        Self::try_new_with_secret_sources(
            component_name,
            params,
            prefix,
            secrets,
            all_params,
            diagnostics,
            None,
        )
        .await
    }

    /// [`Self::try_new_with_diagnostics`], recording which parameter values
    /// came from a `${ store:key }` template so validation errors can name
    /// the reference instead of the resolved secret.
    ///
    /// Pass `Some(map)` when the caller tracked secret-reference templates
    /// (an empty map means every supplied value is a literal and is safe to
    /// show). Successfully autoloaded `.secret()` params are recorded on that
    /// map as `${ secrets:<lookup key> }`. Pass `None` when provenance is
    /// unknown — `Found` clauses then never interpolate the raw value,
    /// including autoloaded secrets.
    ///
    /// # Errors
    ///
    /// Returns an error when supplied parameters do not satisfy the provided `ParameterSpec`.
    pub async fn try_new_with_secret_sources(
        component_name: &str,
        params: Vec<(String, SecretString)>,
        prefix: &'static str,
        secrets: Arc<RwLock<Secrets>>,
        all_params: &'static [ParameterSpec],
        diagnostics: Diagnostics,
        secret_sources: Option<HashMap<String, String>>,
    ) -> AnyErrorResult<Self> {
        // Check for deprecated parameters using the original user-provided keys
        // before normalization strips prefixes.
        if diagnostics == Diagnostics::Report {
            let original_keys: Vec<&str> = params.iter().map(|(k, _)| k.as_str()).collect();
            for parameter in all_params {
                if let Some(deprecation_message) = parameter.deprecation_message {
                    let user_key = parameter.display_name(prefix);
                    if original_keys.contains(&user_key.as_str()) {
                        tracing::warn!(
                            "Parameter '{user_key}' is deprecated for {component_name}: {deprecation_message}",
                        );
                    }
                }
            }
        }

        // Convert the user-provided parameters into the format expected by the component
        let mut params: Vec<(String, SecretString)> = params
            .into_iter()
            .filter_map(|(key, value)| {
                Self::validate_and_format_key(all_params, prefix, &key, component_name, diagnostics)
                    .map(|k| (k, value))
            })
            .collect();

        // Resolve against a snapshot rather than under the read guard: the
        // autoload lookups below are network round trips for the remote
        // stores, and a guard held across them stalls a registry swap — see
        // `Secrets::snapshot`.
        let secrets = Secrets::snapshot(&secrets).await;

        // Remap supplied origins before autoload so a successfully
        // autoloaded secret can be recorded on the same map validation
        // consults. `None` stays conservative.
        let mut secret_sources = secret_sources
            .map(|sources| remap_secret_sources(all_params, prefix, component_name, sources));

        // Try to autoload secrets that might be missing from params.
        let mut autoloaded = Vec::new();
        for secret_key in all_params.iter().filter(|p| p.secret) {
            let secret_key_with_prefix = if secret_key.name.starts_with(prefix) {
                secret_key.name.to_string()
            } else {
                format!("{prefix}_{}", secret_key.name)
            };

            tracing::debug!(
                "Attempting to autoload secret for {component_name}: {secret_key_with_prefix}",
            );
            if params.iter().any(|p| p.0 == secret_key.name) {
                continue;
            }
            let secret = secrets.get_secret(&secret_key_with_prefix).await;
            if let Ok(Some(secret)) = secret {
                tracing::debug!(
                    "Autoloading secret for {component_name}: {secret_key_with_prefix}",
                );
                // Insert without the prefix into the params
                params.push((secret_key.name.to_string(), secret));
                autoloaded.push(secret_key.name.to_string());
                if let Some(sources) = secret_sources.as_mut() {
                    sources.insert(
                        secret_key.name.to_string(),
                        format!("${{ secrets:{secret_key_with_prefix} }}"),
                    );
                }
            }
        }

        // If `ParameterSpec` requires the value to one of a set list, verify it is.
        for parameter in all_params {
            let Some(one_of) = parameter.one_of else {
                continue;
            };
            if let Some((_, value_secret)) = params.iter().find(|p| p.0 == parameter.name) {
                let value = value_secret.expose_secret();
                let value_is_allowed = if parameter.one_of_ignore_ascii_case {
                    one_of
                        .iter()
                        .any(|option| option.eq_ignore_ascii_case(value))
                } else {
                    one_of.contains(&value)
                };
                if !value_is_allowed {
                    let found = found_clause(secret_sources.as_ref(), parameter.name, value);
                    return Err(Box::new(Error::InvalidConfigurationNoSource {
                        component: component_name.to_string(),
                        message: format!(
                            "'{}' parameter must be one of: {}. Found {found}.",
                            parameter.display_name(prefix),
                            one_of.iter().join(", ")
                        ),
                    }));
                }
            }
        }

        // Check if all required parameters are present
        for parameter in all_params {
            // If the parameter is missing and has a default value, add it to the params
            let missing = !params.iter().any(|p| p.0 == parameter.name);
            if missing && let Some(default_value) = parameter.default {
                params.push((parameter.name.to_string(), default_value.to_string().into()));
                continue;
            }

            if parameter.required && missing {
                return Err(Box::new(Error::InvalidConfigurationNoSource {
                    component: component_name.to_string(),
                    message: format!(
                        "Missing required parameter: {}{}",
                        parameter.display_name(prefix),
                        describe_missing_parameter(parameter),
                    ),
                }));
            }
        }

        Ok(Parameters {
            params,
            prefix,
            all_params,
            secret_sources,
            autoloaded,
        })
    }

    #[must_use]
    pub fn new(
        params: Vec<(String, SecretString)>,
        prefix: &'static str,
        all_params: &'static [ParameterSpec],
    ) -> Self {
        Self {
            params,
            prefix,
            all_params,
            secret_sources: None,
            autoloaded: Vec::new(),
        }
    }

    /// Whether the parameter `name` was loaded from a secret store because the component did
    /// not set it, rather than set by the component.
    #[must_use]
    pub fn is_autoloaded(&self, name: &str) -> bool {
        self.autoloaded.iter().any(|loaded| loaded == name)
    }

    /// Record secret-reference templates for these parameters.
    ///
    /// An empty map means every value is a known literal and is safe to show
    /// in validation errors.
    #[must_use]
    pub fn with_secret_sources(mut self, sources: HashMap<String, String>) -> Self {
        self.secret_sources = Some(sources);
        self
    }

    /// Mark origins as tracked with no secret-derived values.
    #[must_use]
    pub fn with_tracked_origins(mut self) -> Self {
        self.secret_sources = Some(HashMap::new());
        self
    }

    /// Whether the caller recorded secret-reference templates for these
    /// parameters. When `false`, validation errors must not interpolate raw
    /// values.
    #[must_use]
    pub fn origins_tracked(&self) -> bool {
        self.secret_sources.is_some()
    }

    /// The `${ store:key }` template this parameter was built from, if any.
    #[must_use]
    pub fn secret_source(&self, name: &str) -> Option<&str> {
        self.secret_sources
            .as_ref()
            .and_then(|sources| sources.get(name))
            .map(String::as_str)
    }

    /// How a parameter value should appear in a validation error.
    ///
    /// Secret-derived values become `a value from ${store:key}`. Tracked
    /// literals are shown as-is. Untracked values become `an invalid value`
    /// so a missed provenance path cannot leak a secret.
    #[must_use]
    pub fn display_value(&self, name: &str, value: &str) -> String {
        found_clause(self.secret_sources.as_ref(), name, value)
    }

    /// Resolved secret values that must not appear in an error: values that
    /// came from a `${ store:key }` template, values autoloaded from a secret
    /// store, and values of credential-named parameters (`key`, `secret`,
    /// `password`, `connection_string`, …), each at least
    /// [`redact::MIN_UNBOUNDED_SECRET_LEN`] characters. Method and location
    /// parameters (`auth`, `region`, `endpoint`) are never collected, even
    /// when they were loaded from a secret store — replacing `iam_role` or
    /// `us-east-1` would mangle the message without hiding a credential.
    #[must_use]
    pub fn resolved_secret_values(&self) -> Vec<String> {
        redact::collect_secret_values(self.params.iter().filter_map(|(name, value)| {
            let exposed = ExposeSecret::expose_secret(value);
            if exposed.len() < redact::MIN_UNBOUNDED_SECRET_LEN
                || is_non_credential_secret_param(name)
            {
                return None;
            }
            (self.secret_source(name).is_some()
                || self.is_autoloaded(name)
                || redact::is_credential_param_name(name))
            .then_some(exposed)
        }))
    }

    /// `message` with this component's resolved secret values, URL credentials,
    /// and S3 error-body credential fields replaced by `***`. Dataset and
    /// catalog errors that reach the status API, logs, or task history go
    /// through this (or [`redact_error_source`]) so secret-derived values are
    /// never interpolated into the text a user can read.
    #[must_use]
    pub fn redact_error_message(&self, message: &str) -> String {
        redact::redact_error_message(message, &self.resolved_secret_values())
    }

    /// `source` with its displayed text passed through [`Self::redact_error_message`].
    /// When the text does not change, the original error is kept so typed
    /// matching on it still works.
    #[must_use]
    pub fn redact_error_source(
        &self,
        source: Box<dyn std::error::Error + Send + Sync>,
    ) -> Box<dyn std::error::Error + Send + Sync> {
        let text = source.to_string();
        let redacted = self.redact_error_message(&text);
        if redacted == text {
            source
        } else {
            redacted.into()
        }
    }

    #[must_use]
    pub fn to_secret_map(&self) -> HashMap<String, SecretString> {
        self.params.iter().cloned().collect()
    }

    /// Returns the `SecretString` for the given parameter, or the user-facing parameter name of the missing parameter.
    #[must_use]
    pub fn get<'a>(&'a self, name: &str) -> ParamLookup<'a> {
        if let Some(param_value) = self.params.iter().find(|p| p.0 == name) {
            ParamLookup::Present(&param_value.1)
        } else {
            ParamLookup::Absent(self.user_param(name))
        }
    }

    /// Gets the `ParameterSpec` for the given parameter name.
    ///
    /// # Panics
    ///
    /// Panics if the parameter is not found in the `all_params` list, as this is a programming error.
    #[must_use]
    pub fn describe(&self, name: &str) -> &ParameterSpec {
        if let Some(spec) = self.all_params.iter().find(|p| p.name == name) {
            spec
        } else {
            panic!(
                "Parameter `{name}` not found in parameters list. Add it to the parameters() list on the DataConnectorFactory or DataAccelerator."
            );
        }
    }

    /// Retrieves the user-facing parameter name for the given parameter.
    #[must_use]
    pub fn user_param(&self, name: &str) -> UserParam {
        let spec = self.describe(name);

        if self.prefix.is_empty() || !spec.r#type.is_prefixed() {
            UserParam(spec.name.to_string())
        } else {
            UserParam(format!("{}_{}", self.prefix, spec.name))
        }
    }

    pub fn insert(&mut self, key: String, value: SecretString) {
        // A value set here is the component's own, whatever was loaded before.
        self.autoloaded.retain(|loaded| *loaded != key);
        if let Some(param) = self.params.iter_mut().find(|p| p.0 == key) {
            param.1 = value;
        } else {
            self.params.push((key, value));
        }
    }

    /// Returns an iterator over the parameter key-value pairs
    pub fn iter(&self) -> std::slice::Iter<'_, (String, SecretString)> {
        self.params.iter()
    }

    #[must_use]
    pub fn get_runtime_params(&self) -> HashMap<String, SecretString> {
        self.params
            .iter()
            .filter(|p| !self.describe(&p.0).r#type.is_prefixed())
            .cloned()
            .collect()
    }

    #[must_use]
    pub fn get_component_params(&self) -> HashMap<String, SecretString> {
        self.params
            .iter()
            .filter(|p| self.describe(&p.0).r#type.is_prefixed())
            .cloned()
            .collect()
    }

    #[must_use]
    pub fn prefix(&self) -> &'static str {
        self.prefix
    }

    /// `delta_lake` manually initializes an object store not via the registry, and it uses
    /// `aws_` prefixed parameters. But after serialization, `ParquetExec` et al. have S3 URI schemes
    /// so they initialize using the registry.
    pub fn canonicalize_s3_fragments(&mut self) {
        let mut params = self.params.iter().cloned().collect::<HashMap<_, _>>();

        for (prefixed_key, registry_key) in AWS_PREFIXED_FRAGMENT_PARAMS {
            if let Some(value) = params.remove(*prefixed_key) {
                params.insert((*registry_key).to_string(), value);
            }
        }

        self.params = params.into_iter().collect();
    }

    /// Canonicalizes Azure-prefixed parameter names to the names expected by the object store registry.
    ///
    /// `delta_lake` and other connectors use `azure_storage_*` prefixed parameters, but
    /// `SpiceObjectStoreRegistry.prepare_azure_object_store()` expects shorter names like
    /// `account`, `access_key`, etc. This method maps the prefixed names to the expected names.
    pub fn canonicalize_azure_fragments(&mut self) {
        let mut params = self.params.iter().cloned().collect::<HashMap<_, _>>();

        for (prefixed_key, registry_key) in AZURE_PREFIXED_FRAGMENT_PARAMS {
            if let Some(value) = params.remove(*prefixed_key) {
                params.insert((*registry_key).to_string(), value);
            }
        }

        self.params = params.into_iter().collect();
    }

    /// Canonicalizes GCS-prefixed parameter names to the names expected by the object store registry.
    ///
    /// `delta_lake` and other connectors use `google_*` prefixed parameters, but the object store
    /// registry may expect different names. This method maps the prefixed names to the expected names.
    pub fn canonicalize_gcs_fragments(&mut self) {
        let mut params = self.params.iter().cloned().collect::<HashMap<_, _>>();

        for (prefixed_key, registry_key) in GCS_PREFIXED_FRAGMENT_PARAMS {
            if let Some(value) = params.remove(*prefixed_key) {
                params.insert((*registry_key).to_string(), value);
            }
        }

        self.params = params.into_iter().collect();
    }

    /// Returns the subset of params that map to `SpiceObjectStoreRegistry`
    /// configuration keys, with the prefixed names (`aws_*`, `azure_storage_*`,
    /// `google_*`) rewritten to the registry-facing names (`key`, `secret`,
    /// `account`, etc.).
    ///
    /// Connector-internal params that aren't part of an object store mapping
    /// (e.g. a Databricks workspace `endpoint`/`token`) are excluded, so this
    /// is safe to encode directly into an object-store URL fragment.
    #[must_use]
    pub fn storage_registry_params(&self) -> Vec<(String, SecretString)> {
        let map: HashMap<_, _> = self.params.iter().cloned().collect();
        let mut out = Vec::new();
        for (prefixed_key, registry_key) in AWS_PREFIXED_FRAGMENT_PARAMS
            .iter()
            .chain(AZURE_PREFIXED_FRAGMENT_PARAMS.iter())
            .chain(GCS_PREFIXED_FRAGMENT_PARAMS.iter())
        {
            if let Some(value) = map.get(*prefixed_key) {
                out.push(((*registry_key).to_string(), value.clone()));
            }
        }
        out
    }
}

#[derive(Clone)]
pub struct Parameters {
    params: Vec<(String, SecretString)>,
    pub(crate) prefix: &'static str,
    all_params: &'static [ParameterSpec],
    secret_sources: Option<HashMap<String, String>>,
    /// The secret parameters loaded from a secret store because the component did not set
    /// them.
    autoloaded: Vec<String>,
}

impl std::fmt::Debug for Parameters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parameters")
            .field(
                "params",
                &self.params.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            )
            .field("prefix", &self.prefix)
            .field("all_params", &self.all_params)
            .field(
                "secret_sources",
                &self.secret_sources.as_ref().map(|sources| {
                    sources
                        .iter()
                        .map(|(key, source)| (key.as_str(), source.as_str()))
                        .collect::<Vec<_>>()
                }),
            )
            .finish_non_exhaustive()
    }
}

impl<'a> IntoIterator for &'a Parameters {
    type Item = &'a (String, SecretString);
    type IntoIter = std::slice::Iter<'a, (String, SecretString)>;

    fn into_iter(self) -> Self::IntoIter {
        self.params.iter()
    }
}

#[derive(Debug, Clone)]
pub struct UserParam(pub String);

impl Display for UserParam {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

pub enum ParamLookup<'a> {
    Present(&'a SecretString),
    Absent(UserParam),
}

impl<'a> ParamLookup<'a> {
    #[must_use]
    pub fn ok(&self) -> Option<&'a SecretString> {
        match self {
            ParamLookup::Present(s) => Some(*s),
            ParamLookup::Absent(_) => None,
        }
    }

    #[must_use]
    pub fn expose(self) -> ExposedParamLookup<'a> {
        match self {
            ParamLookup::Present(s) => ExposedParamLookup::Present(ExposeSecret::expose_secret(s)),
            ParamLookup::Absent(s) => ExposedParamLookup::Absent(s),
        }
    }

    /// # Errors
    ///
    /// Returns the error produced by `f` when the parameter is absent.
    pub fn ok_or_else<E>(self, f: impl FnOnce(UserParam) -> E) -> Result<&'a SecretString, E> {
        match self {
            ParamLookup::Present(s) => Ok(s),
            ParamLookup::Absent(s) => Err(f(s)),
        }
    }
}

pub enum ExposedParamLookup<'a> {
    Present(&'a str),
    Absent(UserParam),
}

impl<'a> ExposedParamLookup<'a> {
    #[must_use]
    pub fn ok(self) -> Option<&'a str> {
        match self {
            ExposedParamLookup::Present(s) => Some(s),
            ExposedParamLookup::Absent(_) => None,
        }
    }

    /// # Errors
    ///
    /// Returns the error produced by `f` when the parameter is absent.
    pub fn ok_or_else<E>(self, f: impl FnOnce(UserParam) -> E) -> Result<&'a str, E> {
        match self {
            ExposedParamLookup::Present(s) => Ok(s),
            ExposedParamLookup::Absent(s) => Err(f(s)),
        }
    }

    pub fn unwrap_or_else(self, f: impl FnOnce(UserParam) -> &'a str) -> &'a str {
        match self {
            ExposedParamLookup::Present(s) => s,
            ExposedParamLookup::Absent(s) => f(s),
        }
    }
}

pub use runtime_parameter_spec::{ParameterSpec, ParameterType};

pub use runtime_parameters_derive::TypedParams;

/// Suggest the closest valid parameter name for a user-typo'd key.
///
/// Compares against the user-facing form of every non-deprecated spec
/// (including prefix where relevant) using the shared
/// [`util::levenshtein::closest_match`] helper so the "did you mean" UX is
/// the same as for runtime tunables and connector names.
fn closest_param_suggestion(
    all_params: &[ParameterSpec],
    prefix: &str,
    typo: &str,
) -> Option<String> {
    let candidates: Vec<String> = all_params
        .iter()
        .filter(|p| p.deprecation_message.is_none() && !p.is_retired())
        .map(|p| p.display_name(prefix))
        .collect();
    util::levenshtein::closest_match(typo, &candidates)
}

/// Build the suffix appended to "Missing required parameter: <name>" when a required
/// parameter is absent. Renders whatever the spec carries (description, first example,
/// doc link) as a single trailing sentence — joined with `. ` separators so reading
/// stays natural regardless of which subset of fields is populated.
fn describe_missing_parameter(parameter: &ParameterSpec) -> String {
    let mut parts = Vec::<String>::new();
    if !parameter.description.is_empty() {
        // Strip an author-supplied trailing period so we don't produce `..` when
        // concatenating with the next section.
        parts.push(parameter.description.trim_end_matches('.').to_string());
    }
    if let Some(first_example) = parameter.examples.first() {
        parts.push(format!("Example: `{first_example}`"));
    }
    if !parameter.help_link.is_empty() {
        parts.push(format!("Docs: {}", parameter.help_link));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(". {}.", parts.join(". "))
    }
}

/// How a rejected parameter value appears after `Found` in a validation error.
///
/// Secret-derived values name the `${ store:key }` template. Tracked literals
/// are shown as-is. Untracked values become `an invalid value` so a missed
/// provenance path cannot leak a secret.
fn found_clause(
    secret_sources: Option<&HashMap<String, String>>,
    name: &str,
    value: &str,
) -> String {
    match secret_sources.and_then(|sources| sources.get(name)) {
        Some(source) => format!("a value from {source}"),
        None if secret_sources.is_some() => value.to_string(),
        None => "an invalid value".to_string(),
    }
}

fn remap_secret_sources(
    all_params: &[ParameterSpec],
    prefix: &'static str,
    component_name: &str,
    secret_sources: HashMap<String, String>,
) -> HashMap<String, String> {
    let mut remapped = HashMap::new();
    for (key, source) in secret_sources {
        if let Some(formatted) = Parameters::validate_and_format_key(
            all_params,
            prefix,
            &key,
            component_name,
            Diagnostics::Suppress,
        ) {
            remapped.insert(formatted, source);
        }
    }
    remapped
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_closest_param_suggestion_close_typo_matches() {
        let specs = [
            ParameterSpec::component("host"),
            ParameterSpec::component("port"),
            ParameterSpec::component("user"),
        ];
        // Single-char typo against the longest match wins.
        assert_eq!(
            closest_param_suggestion(&specs, "pg", "pg_hots"),
            Some("pg_host".to_string())
        );
    }

    #[test]
    fn test_closest_param_suggestion_distant_typo_returns_none() {
        let specs = [
            ParameterSpec::component("host"),
            ParameterSpec::component("port"),
        ];
        // Genuinely unrelated key should not suggest anything.
        assert_eq!(
            closest_param_suggestion(&specs, "pg", "totally_unrelated"),
            None
        );
    }

    #[test]
    fn test_closest_param_suggestion_ignores_deprecated() {
        let specs = [
            ParameterSpec::component("host"),
            ParameterSpec::component("hostname").deprecated("use host"),
        ];
        // The close-but-deprecated `hostname` shouldn't win over the canonical `host`.
        assert_eq!(
            closest_param_suggestion(&specs, "pg", "pg_hostnam"),
            Some("pg_host".to_string())
        );
    }

    #[test]
    fn test_retired_param_is_dropped_and_not_suggested() {
        let specs = [
            ParameterSpec::component("tuning").moved_to("runtime.adaptive_tuning"),
            ParameterSpec::component("host"),
        ];
        let format = |key| {
            Parameters::validate_and_format_key(&specs, "pg", key, "dataset", Diagnostics::Suppress)
        };
        assert_eq!(
            format("pg_tuning"),
            None,
            "a retired key must not be applied"
        );
        assert_eq!(
            format("tuning"),
            None,
            "the unprefixed spelling of a retired key must not be applied either"
        );
        assert_eq!(format("pg_host"), Some("host".to_string()));
        assert_ne!(
            closest_param_suggestion(&specs, "pg", "pg_tunin"),
            Some("pg_tuning".to_string()),
            "a retired key must not be offered as a suggestion"
        );
    }

    #[test]
    fn test_describe_missing_parameter_empty_spec_is_empty_suffix() {
        let spec = ParameterSpec::component("host");
        assert_eq!(describe_missing_parameter(&spec), "");
    }

    #[test]
    fn test_describe_missing_parameter_with_description() {
        let spec = ParameterSpec::component("host").description("The DB host.");
        assert_eq!(describe_missing_parameter(&spec), ". The DB host.");
    }

    #[test]
    fn test_describe_missing_parameter_description_without_trailing_period() {
        // Author-supplied descriptions without a trailing period should still
        // render cleanly (no dangling `..`).
        let spec = ParameterSpec::component("host").description("The DB host");
        assert_eq!(describe_missing_parameter(&spec), ". The DB host.");
    }

    #[test]
    fn test_describe_missing_parameter_full_suffix() {
        let spec = ParameterSpec::component("host")
            .description("The DB host.")
            .examples(&["db.example.com"])
            .help_link("https://docs.example/host");
        assert_eq!(
            describe_missing_parameter(&spec),
            ". The DB host. Example: `db.example.com`. Docs: https://docs.example/host."
        );
    }

    #[test]
    fn test_describe_missing_parameter_example_without_description() {
        // Previously this produced a dangling leading-space ` Example: ...`; the
        // message should start with a proper `. ` sentence boundary regardless of
        // which subset of fields the spec carries.
        let spec = ParameterSpec::component("host").examples(&["db.example.com"]);
        assert_eq!(
            describe_missing_parameter(&spec),
            ". Example: `db.example.com`."
        );
    }

    #[test]
    fn test_describe_missing_parameter_help_link_only() {
        let spec = ParameterSpec::component("host").help_link("https://docs.example/host");
        assert_eq!(
            describe_missing_parameter(&spec),
            ". Docs: https://docs.example/host."
        );
    }

    #[test]
    fn test_validate_and_format_key_combined() {
        // key with prefix, parameter expects prefix.
        assert_eq!(
            Parameters::validate_and_format_key(
                &[ParameterSpec::component("endpoint")],
                "databricks",
                "databricks_endpoint",
                "connector databricks",
                Diagnostics::Report
            ),
            Some("endpoint".to_string())
        );

        // key with wrong prefix, parameter expects prefix.
        assert_eq!(
            Parameters::validate_and_format_key(
                &[ParameterSpec::component("endpoint")],
                "not_databricks",
                "databricks_endpoint",
                "connector databricks",
                Diagnostics::Report
            ),
            None
        );

        // key with prefix, parameter does not expect prefix.
        assert_eq!(
            Parameters::validate_and_format_key(
                &[ParameterSpec::runtime("endpoint")], // deliberately `runtime` not `component`.
                "databricks",
                "databricks_endpoint",
                "connector databricks",
                Diagnostics::Report
            ),
            None
        );

        // key with prefix, parameter does not expect prefix. Prefix not stripped from key
        assert_eq!(
            Parameters::validate_and_format_key(
                &[ParameterSpec::runtime("file_format")],
                "file",
                "file_format",
                "connector file",
                Diagnostics::Report
            ),
            Some("file_format".to_string())
        );

        // key with prefix, parameter expects prefix. Prefix not stripped from key
        assert_eq!(
            Parameters::validate_and_format_key(
                &[ParameterSpec::component("file_format")],
                "file",
                "file_format",
                "connector file",
                Diagnostics::Report
            ),
            Some("file_format".to_string())
        );

        // key with prefix, parameter expects prefix. Prefix stripped from key
        assert_eq!(
            Parameters::validate_and_format_key(
                &[ParameterSpec::component("format")],
                "file",
                "file_format",
                "connector file",
                Diagnostics::Report
            ),
            Some("format".to_string())
        );

        assert_eq!(
            Parameters::validate_and_format_key(
                &[ParameterSpec::runtime("file_format")],
                "not_file",
                "file_format",
                "accelerator not_file",
                Diagnostics::Report
            ),
            Some("file_format".to_string())
        );
    }

    /// Suppressing diagnostics silences the warnings only: the parameters a component
    /// resolves are the same either way, so a sidecar that suppresses them still sees
    /// exactly what the component was created with.
    #[tokio::test]
    async fn suppressed_diagnostics_resolve_the_same_parameters() {
        static SPECS: &[ParameterSpec] = &[
            ParameterSpec::component("host"),
            ParameterSpec::runtime("pool_size").default("10"),
        ];
        async fn resolve(diagnostics: Diagnostics) -> Vec<(String, String)> {
            let params = Parameters::try_new_with_diagnostics(
                "accelerator test",
                vec![
                    ("test_host".to_string(), SecretString::from("db.internal")),
                    ("test_unknown".to_string(), SecretString::from("ignored")),
                ],
                "test",
                Arc::new(RwLock::new(Secrets::new())),
                SPECS,
                diagnostics,
            )
            .await
            .expect("parameters resolve");
            let mut pairs: Vec<(String, String)> = params
                .to_secret_map()
                .into_iter()
                .map(|(k, v)| (k, v.expose_secret().to_string()))
                .collect();
            pairs.sort();
            pairs
        }

        let reported = resolve(Diagnostics::Report).await;
        assert_eq!(
            reported,
            vec![
                ("host".to_string(), "db.internal".to_string()),
                ("pool_size".to_string(), "10".to_string()),
            ]
        );
        assert_eq!(resolve(Diagnostics::Suppress).await, reported);
    }

    #[tokio::test]
    async fn test_one_of_is_case_sensitive_by_default() {
        static SPECS: &[ParameterSpec] =
            &[ParameterSpec::component("mode").one_of(&["enabled", "disabled"])];
        let err = Parameters::try_new(
            "connector test",
            vec![(
                "test_mode".to_string(),
                SecretString::new("ENABLED".to_string().into()),
            )],
            "test",
            Arc::new(RwLock::new(Secrets::new())),
            SPECS,
        )
        .await
        .expect_err("case-sensitive one_of should reject differently-cased values");

        assert!(
            err.to_string().contains(
                "'test_mode' parameter must be one of: enabled, disabled. Found an invalid value."
            ),
            "untracked one_of errors must not interpolate the raw value: {err}"
        );
        assert!(
            !err.to_string().contains("ENABLED"),
            "untracked one_of errors must not echo the rejected value: {err}"
        );
    }

    #[tokio::test]
    async fn test_one_of_tracked_literal_still_names_the_value() {
        static SPECS: &[ParameterSpec] =
            &[ParameterSpec::component("mode").one_of(&["enabled", "disabled"])];
        let err = Parameters::try_new_with_secret_sources(
            "connector test",
            vec![(
                "test_mode".to_string(),
                SecretString::new("ENABLED".to_string().into()),
            )],
            "test",
            Arc::new(RwLock::new(Secrets::new())),
            SPECS,
            Diagnostics::Report,
            Some(HashMap::new()),
        )
        .await
        .expect_err("case-sensitive one_of should reject differently-cased values");

        assert!(
            err.to_string().contains(
                "'test_mode' parameter must be one of: enabled, disabled. Found ENABLED."
            ),
            "tracked literals are safe to name: {err}"
        );
    }

    #[tokio::test]
    async fn test_one_of_secret_source_masks_canary_and_names_the_reference() {
        static SPECS: &[ParameterSpec] = &[ParameterSpec::runtime("csv_has_header").is_boolean()];
        const CANARY: &str = "CANARYPGPW7731";
        const REFERENCE: &str = "${ env:PG_PW }";
        let err = Parameters::try_new_with_secret_sources(
            "connector file",
            vec![(
                "csv_has_header".to_string(),
                SecretString::new(CANARY.to_string().into()),
            )],
            "file",
            Arc::new(RwLock::new(Secrets::new())),
            SPECS,
            Diagnostics::Report,
            Some(HashMap::from([(
                "csv_has_header".to_string(),
                REFERENCE.to_string(),
            )])),
        )
        .await
        .expect_err("a secret-derived bool must fail one_of");

        let message = err.to_string();
        assert!(
            !message.contains(CANARY),
            "validation errors must not echo a resolved secret: {message}"
        );
        assert!(
            message.contains("csv_has_header"),
            "the error must name the parameter: {message}"
        );
        assert!(
            message.contains(REFERENCE),
            "the error must name the secret reference: {message}"
        );
        assert!(
            message.contains("Found a value from ${ env:PG_PW }."),
            "unexpected found-clause: {message}"
        );
    }

    struct MapStore(HashMap<String, String>);

    #[async_trait::async_trait]
    impl runtime_secrets::SecretStore for MapStore {
        async fn get_secret(&self, key: &str) -> AnyErrorResult<Option<SecretString>> {
            Ok(self
                .0
                .get(key)
                .map(|value| SecretString::from(value.clone())))
        }
    }

    fn secrets_with_map(entries: &[(&str, &str)]) -> Arc<RwLock<Secrets>> {
        let mut secrets = Secrets::new();
        secrets.register_store(
            "fake",
            Arc::new(MapStore(
                entries
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                    .collect(),
            )),
        );
        Arc::new(RwLock::new(secrets))
    }

    /// Autoload fills a missing `.secret()` + `.one_of()` param. An empty
    /// template map used to send that value through `found_clause`'s raw-value
    /// branch. Record the autoload as `${ secrets:<lookup key> }` so the
    /// canary never appears.
    #[tokio::test]
    async fn test_one_of_autoloaded_secret_masks_canary_and_names_the_lookup() {
        static SPECS: &[ParameterSpec] = &[ParameterSpec::component("auth")
            .one_of(&["iam_role", "key"])
            .secret()];
        const CANARY: &str = "CANARYPGPW7731";
        const REFERENCE: &str = "${ secrets:test_auth }";
        let err = Parameters::try_new_with_secret_sources(
            "S3 state location",
            vec![],
            "test",
            secrets_with_map(&[("test_auth", CANARY)]),
            SPECS,
            Diagnostics::Report,
            Some(HashMap::new()),
        )
        .await
        .expect_err("an autoloaded one_of reject must fail validation");

        let message = err.to_string();
        assert!(
            !message.contains(CANARY),
            "autoloaded secrets must not echo through Found: {message}"
        );
        assert!(
            message.contains("'test_auth' parameter must be one of: iam_role, key."),
            "the error must name the parameter: {message}"
        );
        assert!(
            message.contains(REFERENCE),
            "the error must name the autoload lookup: {message}"
        );
        assert!(
            message.contains("Found a value from ${ secrets:test_auth }."),
            "unexpected found-clause: {message}"
        );
    }

    #[tokio::test]
    async fn test_one_of_autoloaded_secret_none_provenance_stays_conservative() {
        static SPECS: &[ParameterSpec] = &[ParameterSpec::component("auth")
            .one_of(&["iam_role", "key"])
            .secret()];
        const CANARY: &str = "CANARYPGPW7731";
        let err = Parameters::try_new_with_secret_sources(
            "S3 state location",
            vec![],
            "test",
            secrets_with_map(&[("test_auth", CANARY)]),
            SPECS,
            Diagnostics::Report,
            None,
        )
        .await
        .expect_err("an autoloaded one_of reject must fail validation");

        let message = err.to_string();
        assert!(
            !message.contains(CANARY),
            "None provenance must stay conservative for autoload: {message}"
        );
        assert!(
            message.contains("Found an invalid value."),
            "unexpected found-clause: {message}"
        );
    }

    #[tokio::test]
    async fn test_one_of_ignore_ascii_case_accepts_different_case() {
        static SPECS: &[ParameterSpec] = &[ParameterSpec::component("security_protocol")
            .one_of_ignore_ascii_case(&["plaintext", "ssl", "sasl_plaintext", "sasl_ssl"])];
        let params = Parameters::try_new(
            "connector kafka",
            vec![(
                "kafka_security_protocol".to_string(),
                SecretString::new("SASL_PLAINTEXT".to_string().into()),
            )],
            "kafka",
            Arc::new(RwLock::new(Secrets::new())),
            SPECS,
        )
        .await
        .expect("case-insensitive one_of should accept differently-cased values");

        assert_eq!(
            params.get("security_protocol").expose().ok(),
            Some("SASL_PLAINTEXT")
        );
    }

    /// Helper to create Parameters for testing canonicalization.
    /// Uses a generic prefix and accepts any parameter names.
    fn create_test_params(params: Vec<(&str, &str)>) -> Parameters {
        Parameters::new(
            params
                .into_iter()
                .map(|(k, v)| (k.to_string(), SecretString::new(v.to_string().into())))
                .collect(),
            "test",
            &[], // No specs needed for canonicalization tests
        )
    }

    /// Helper to extract params as a `HashMap` for assertion.
    fn params_to_map(params: &Parameters) -> HashMap<String, String> {
        params
            .params
            .iter()
            .map(|(k, v)| (k.clone(), v.expose_secret().to_string()))
            .collect()
    }

    #[test]
    fn test_canonicalize_azure_fragments() {
        let mut params = create_test_params(vec![
            ("azure_storage_account_name", "mystorageaccount"),
            ("azure_storage_account_key", "secret_key_123"),
            ("azure_storage_client_id", "client_id_456"),
            ("azure_storage_client_secret", "client_secret_789"),
            ("azure_storage_sas_key", "sas_token_xyz"),
            ("azure_storage_tenant_id", "tenant_abc"),
            (
                "azure_storage_endpoint",
                "https://mystorageaccount.blob.core.windows.net",
            ),
            ("unrelated_param", "some_value"),
        ]);

        params.canonicalize_azure_fragments();
        let result = params_to_map(&params);

        // Verify Azure params were renamed
        assert_eq!(result.get("account"), Some(&"mystorageaccount".to_string()));
        assert_eq!(
            result.get("access_key"),
            Some(&"secret_key_123".to_string())
        );
        assert_eq!(result.get("client_id"), Some(&"client_id_456".to_string()));
        assert_eq!(
            result.get("client_secret"),
            Some(&"client_secret_789".to_string())
        );
        assert_eq!(result.get("sas_string"), Some(&"sas_token_xyz".to_string()));
        assert_eq!(result.get("tenant_id"), Some(&"tenant_abc".to_string()));
        assert_eq!(
            result.get("endpoint"),
            Some(&"https://mystorageaccount.blob.core.windows.net".to_string())
        );

        // Verify old names are removed
        assert!(!result.contains_key("azure_storage_account_name"));
        assert!(!result.contains_key("azure_storage_account_key"));

        // Verify unrelated params are preserved
        assert_eq!(
            result.get("unrelated_param"),
            Some(&"some_value".to_string())
        );
    }

    #[test]
    fn test_canonicalize_azure_fragments_partial() {
        // Test with only some Azure params present
        let mut params = create_test_params(vec![
            ("azure_storage_account_name", "mystorageaccount"),
            ("azure_storage_account_key", "secret_key_123"),
        ]);

        params.canonicalize_azure_fragments();
        let result = params_to_map(&params);

        assert_eq!(result.get("account"), Some(&"mystorageaccount".to_string()));
        assert_eq!(
            result.get("access_key"),
            Some(&"secret_key_123".to_string())
        );
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_canonicalize_gcs_fragments() {
        let mut params = create_test_params(vec![
            ("google_service_account", "/path/to/service_account.json"),
            ("unrelated_param", "some_value"),
        ]);

        params.canonicalize_gcs_fragments();
        let result = params_to_map(&params);

        // Verify GCS params were renamed
        assert_eq!(
            result.get("service_account"),
            Some(&"/path/to/service_account.json".to_string())
        );

        // Verify old names are removed
        assert!(!result.contains_key("google_service_account"));

        // Verify unrelated params are preserved
        assert_eq!(
            result.get("unrelated_param"),
            Some(&"some_value".to_string())
        );
    }

    #[test]
    fn test_canonicalize_all_cloud_fragments() {
        // Test that all three canonicalization methods can be chained
        let mut params = create_test_params(vec![
            ("aws_access_key_id", "aws_key"),
            ("aws_secret_access_key", "aws_secret"),
            ("azure_storage_account_name", "azure_account"),
            ("azure_storage_account_key", "azure_key"),
            ("google_service_account", "/path/to/sa.json"),
        ]);

        params.canonicalize_s3_fragments();
        params.canonicalize_azure_fragments();
        params.canonicalize_gcs_fragments();
        let result = params_to_map(&params);

        // All should be canonicalized
        assert_eq!(result.get("key"), Some(&"aws_key".to_string()));
        assert_eq!(result.get("secret"), Some(&"aws_secret".to_string()));
        assert_eq!(result.get("account"), Some(&"azure_account".to_string()));
        assert_eq!(result.get("access_key"), Some(&"azure_key".to_string()));
        assert_eq!(
            result.get("service_account"),
            Some(&"/path/to/sa.json".to_string())
        );
    }

    /// A store holding one secret, as the environment store holds `HF_TOKEN`.
    struct OneSecret(&'static str);

    #[async_trait::async_trait]
    impl runtime_secrets::SecretStore for OneSecret {
        async fn get_secret(&self, key: &str) -> AnyErrorResult<Option<SecretString>> {
            Ok((key == self.0).then(|| SecretString::from("loaded")))
        }
    }

    /// Where a secret parameter came from decides where a component may send it: a value the
    /// component sets is never reported as loaded, and a loaded one is until the component sets
    /// it.
    #[tokio::test]
    async fn test_is_autoloaded_only_for_a_value_a_secret_store_supplied() {
        static SPECS: &[ParameterSpec] = &[ParameterSpec::component("token").secret()];
        let secrets = || {
            let mut registry = Secrets::new();
            registry.register_store("env", Arc::new(OneSecret("test_token")));
            Arc::new(RwLock::new(registry))
        };

        let mut loaded = Parameters::try_new("test component", vec![], "test", secrets(), SPECS)
            .await
            .expect("parameters should build");
        assert_eq!(loaded.get("token").expose().ok(), Some("loaded"));
        assert!(loaded.is_autoloaded("token"));
        loaded.insert("token".to_string(), SecretString::from("set"));
        assert_eq!(loaded.get("token").expose().ok(), Some("set"));
        assert!(!loaded.is_autoloaded("token"));

        let set = Parameters::try_new(
            "test component",
            vec![("test_token".to_string(), SecretString::from("set"))],
            "test",
            secrets(),
            SPECS,
        )
        .await
        .expect("parameters should build");
        assert_eq!(set.get("token").expose().ok(), Some("set"));
        assert!(!set.is_autoloaded("token"));
    }

    /// A store whose lookup parks until it is released, standing in for the
    /// network round trip a remote secret store makes on a miss.
    struct ParkedStore {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl runtime_secrets::SecretStore for ParkedStore {
        async fn get_secret(&self, _key: &str) -> AnyErrorResult<Option<SecretString>> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(Some(SecretString::from("autoloaded")))
        }
    }

    /// `try_new`'s autoload pass must not stall a registry swap, and — since
    /// callers reach it while resolving their own params through the same lock
    /// — must not take a second read guard that a queued writer would trap
    /// (tokio's `RwLock` is write-preferring).
    #[tokio::test]
    async fn test_try_new_autoload_does_not_block_a_registry_swap() {
        static SPECS: &[ParameterSpec] = &[ParameterSpec::component("api_key").secret()];

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());

        let mut registry = Secrets::new();
        registry.register_store(
            "env",
            Arc::new(ParkedStore {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            }),
        );
        let secrets = Arc::new(RwLock::new(registry));

        let creation = tokio::spawn({
            let secrets = Arc::clone(&secrets);
            async move { Parameters::try_new("test component", vec![], "test", secrets, SPECS).await }
        });

        entered.notified().await;

        drop(
            tokio::time::timeout(std::time::Duration::from_secs(5), secrets.write())
                .await
                .expect("a registry swap must not wait for an in-flight autoload"),
        );

        release.notify_one();
        let params = creation
            .await
            .expect("parameter task should not panic")
            .expect("parameters should build");
        assert_eq!(
            Some("autoloaded"),
            params.get("api_key").expose().ok(),
            "the parked store should still have served the autoloaded secret"
        );
    }

    #[test]
    fn redact_error_message_scrubs_a_connection_string_parse_echo() {
        static SPECS: &[ParameterSpec] = &[ParameterSpec::component("connection_string").secret()];
        const CANARY: &str = "CANARY_CONN_SECRET";
        let connection_string =
            format!("Driver={{PostgreSQL}};Server=db.example.com;Uid=user;Pwd={CANARY}");
        let params = Parameters::new(
            vec![(
                "connection_string".to_string(),
                SecretString::from(connection_string.clone()),
            )],
            "odbc",
            SPECS,
        )
        .with_secret_sources(HashMap::from([(
            "connection_string".to_string(),
            "${secrets:ODBC_CONN}".to_string(),
        )]));
        let echoed =
            format!("invalid connection string `{connection_string}`: keyword not supported");
        let redacted = params.redact_error_message(&echoed);
        assert!(
            !redacted.contains(CANARY),
            "resolved connection-string secret leaked: {redacted}"
        );
        assert!(
            redacted.contains("***"),
            "connection string should be replaced with ***: {redacted}"
        );
        assert!(redacted.contains("invalid connection string"), "{redacted}");
    }

    #[test]
    fn redact_error_message_scrubs_a_gcs_401_service_account_key_echo() {
        static SPECS: &[ParameterSpec] =
            &[ParameterSpec::component("service_account_key").secret()];
        const KEY: &str = concat!(
            r#"{"type":"service_account","private_key_id":"gcs-repro-key-id-0001","#,
            r#""private_key":"-----BEGIN PRIVATE KEY-----\nGCSREPROCANARY0001\n-----END PRIVATE KEY-----\n"}"#
        );
        let params = Parameters::new(
            vec![(
                "service_account_key".to_string(),
                SecretString::from(KEY.to_string()),
            )],
            "gcs",
            SPECS,
        )
        .with_secret_sources(HashMap::from([(
            "service_account_key".to_string(),
            "${secrets:GCS_SA_KEY}".to_string(),
        )]));
        let echoed = format!(
            "Client error with status 401 Unauthorized: Invalid Credentials invalid jwt {KEY}"
        );
        let redacted = params.redact_error_message(&echoed);
        assert!(
            !redacted.contains(KEY),
            "resolved GCS service account key leaked: {redacted}"
        );
        assert!(
            !redacted.contains("GCSREPROCANARY0001"),
            "GCS private key canary leaked: {redacted}"
        );
        assert!(redacted.contains("401 Unauthorized"), "{redacted}");
    }

    #[test]
    fn redact_error_message_keeps_auth_method_and_region() {
        static SPECS: &[ParameterSpec] = &[
            ParameterSpec::component("auth").secret(),
            ParameterSpec::component("region").secret(),
            ParameterSpec::component("key").secret(),
        ];
        const KEY: &str = "AKIAMINREPRO0000TEST";
        let params = Parameters::new(
            vec![
                ("auth".to_string(), SecretString::from("iam_role")),
                ("region".to_string(), SecretString::from("us-east-1")),
                ("key".to_string(), SecretString::from(KEY)),
            ],
            "s3",
            SPECS,
        )
        .with_secret_sources(HashMap::from([
            ("auth".to_string(), "${secrets:S3_AUTH}".to_string()),
            ("region".to_string(), "${secrets:S3_REGION}".to_string()),
            ("key".to_string(), "${secrets:MIN_S3_KEY}".to_string()),
        ]));
        let message = "IAM role authentication failed in us-east-1 with auth iam_role; key AKIAMINREPRO0000TEST";
        let redacted = params.redact_error_message(message);
        assert!(!redacted.contains(KEY), "{redacted}");
        assert!(redacted.contains("iam_role"), "{redacted}");
        assert!(redacted.contains("us-east-1"), "{redacted}");
    }
}
