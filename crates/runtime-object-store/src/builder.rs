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

//! Standalone builders for cloud object stores (Azure ADLS, GCS).
//!
//! These helpers centralize the logic for constructing `object_store`
//! clients from a URL plus a parameter map. Callers can reuse them without
//! going through [`crate::registry::SpiceObjectStoreRegistry`], which is
//! important for code paths (like acceleration snapshots) that construct
//! object stores outside the `DataFusion` registry flow.
//!
//! Both builders:
//! * Seed the underlying builder from environment variables
//!   (`MicrosoftAzureBuilder::from_env` / `GoogleCloudStorageBuilder::from_env`),
//!   so standard credentials (`AZURE_STORAGE_ACCOUNT_KEY`,
//!   `AZURE_CLIENT_ID`/`AZURE_TENANT_ID`/`AZURE_FEDERATED_TOKEN_FILE`,
//!   `GOOGLE_APPLICATION_CREDENTIALS`, Workload Identity, etc.) work by default.
//! * Wire an [`SpawnedReqwestConnector`] onto the shared IO runtime to avoid
//!   blocking the main Tokio runtime on HTTP traffic.
//! * Apply optional configuration from a `params` map (auth overrides,
//!   retry/backoff tuning, proxy settings, etc.).

use std::{collections::HashMap, ffi::OsString, ops::Range, sync::Arc};

use bytes::Bytes;
use datafusion::error::DataFusionError;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{
    ClientConfigKey, ClientOptions, CopyOptions, GetOptions, GetResult, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, RetryConfig,
    azure::{AzureConfigKey, MicrosoftAzureBuilder},
    gcp::{GoogleCloudStorageBuilder, GoogleConfigKey},
    path::Path,
};
use object_store_spawn::SpawnedReqwestConnector;
use tokio::runtime::Handle;
use url::Url;

/// Build a Microsoft Azure ADLS Gen2 object store from a URL and params.
///
/// Accepted URL shapes:
/// * Fully-qualified ADLS Gen2: `abfss://<container>@<account>.dfs.core.windows.net/<path>`
/// * Simplified container-only form (used by the Azurite emulator and some
///   connector tests): `abfs://<container>/<path>` together with
///   `use_emulator=true` and/or an explicit `account` param.
///
/// Any `#key=value` URL fragment is **not** read by this function; callers
/// that encode params in the URL fragment must parse it themselves and pass
/// the result via `params`.
///
/// Credentials come from `params` (`access_key`, `bearer_token`, `sas_string`,
/// `client_id`/`client_secret`/`tenant_id`, `federated_token_file`, ...) and from
/// environment variables via [`MicrosoftAzureBuilder::from_env`]
/// (`AZURE_STORAGE_ACCOUNT_KEY`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
/// `AZURE_FEDERATED_TOKEN_FILE`, ...). When several are set, from either source,
/// `object_store` uses the first of: a bearer token, an access key, workload identity,
/// a client secret, a SAS, the Azure CLI. Azure Managed Identity (IMDS) answers when
/// none is set. With `use_emulator`, the order is an access key, a bearer token, a SAS,
/// then the emulator's key.
///
/// The store's errors pass through credential redaction: `object_store` prints the
/// URL of a delete request, SAS included.
///
/// # Errors
///
/// Returns a `DataFusionError::Configuration` if any boolean/duration param
/// fails to parse, or `DataFusionError::ObjectStore` if the underlying
/// builder rejects the resulting configuration.
pub fn build_azure_object_store<S: ::std::hash::BuildHasher>(
    url: &Url,
    params: &HashMap<String, String, S>,
    io_runtime: Handle,
) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
    let mut builder = MicrosoftAzureBuilder::from_env()
        .with_http_connector(SpawnedReqwestConnector::new(io_runtime));

    // A blank SAS would sign nothing: object_store sends every request without a credential.
    if let Some(sas) = params
        .get("sas_string")
        .filter(|sas| !sas.trim().is_empty())
    {
        builder = builder.with_config(AzureConfigKey::SasKey, sas);
    }

    if let Some(use_emulator) = params.get("use_emulator") {
        let as_bool = use_emulator.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{use_emulator} is not a valid boolean for use_emulator"
            ))
        })?;
        builder = builder.with_use_emulator(as_bool);
    }

    // Always seed the builder with the URL so it can extract account /
    // container / path. The Azure builder tolerates this even when
    // `with_use_emulator(true)` is set — emulator mode is what callers like
    // the Azurite-based ABFS integration tests rely on.
    builder = builder.with_url(url.to_string());

    if let Some(account) = params.get("account") {
        builder = builder.with_account(account);
    }
    if let Some(container_name) = params.get("container_name") {
        builder = builder.with_container_name(container_name);
    }
    if let Some(access_key) = params.get("access_key") {
        builder = builder.with_access_key(access_key);
    }
    if let Some(bearer_token) = params.get("bearer_token") {
        builder = builder.with_bearer_token_authorization(bearer_token);
    }
    if let Some(client_id) = params.get("client_id") {
        builder = builder.with_client_id(client_id);
    }
    if let Some(client_secret) = params.get("client_secret") {
        builder = builder.with_client_secret(client_secret);
    }
    if let Some(tenant_id) = params.get("tenant_id") {
        builder = builder.with_tenant_id(tenant_id);
    }
    if let Some(endpoint) = params.get("endpoint") {
        builder = builder.with_endpoint(endpoint.clone());
    }

    if let Some(use_fabric_endpoint) = params.get("use_fabric_endpoint") {
        let as_bool = use_fabric_endpoint.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{use_fabric_endpoint} is not a valid boolean for use_fabric_endpoint"
            ))
        })?;
        builder = builder.with_use_fabric_endpoint(as_bool);
    }
    if let Some(allow_http) = params.get("allow_http") {
        let as_bool = allow_http.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{allow_http} is not a valid boolean for allow_http"
            ))
        })?;
        builder = builder.with_allow_http(as_bool);
    }
    if let Some(timeout) = params.get("client_timeout") {
        let timeout = fundu::parse_duration(timeout).map_err(|_| {
            DataFusionError::Configuration(format!("Unable to parse timeout: {timeout}"))
        })?;
        // One key, not `with_client_options`, which would drop the proxy and `allow_http` settings.
        builder = builder.with_config(
            AzureConfigKey::Client(ClientConfigKey::Timeout),
            format!("{}ns", timeout.as_nanos()),
        );
    }
    if let Some(authority_host) = params.get("authority_host") {
        builder = builder.with_authority_host(authority_host);
    }

    builder = builder.with_retry(parse_retry_config(params)?);

    if let Some(proxy_url) = params.get("proxy_url") {
        builder = builder.with_proxy_url(proxy_url);
    }
    if let Some(proxy_ca_certificate) = params.get("proxy_ca_certificate") {
        builder = builder.with_proxy_ca_certificate(proxy_ca_certificate);
    }
    if let Some(proxy_excludes) = params.get("proxy_excludes") {
        builder = builder.with_proxy_excludes(proxy_excludes);
    }
    if let Some(msi_endpoint) = params.get("msi_endpoint") {
        builder = builder.with_msi_endpoint(msi_endpoint);
    }
    if let Some(federated_token_file) = params.get("federated_token_file") {
        builder = builder.with_federated_token_file(federated_token_file);
    }
    if let Some(use_cli) = params.get("use_cli") {
        let as_bool = use_cli.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!("{use_cli} is not a valid boolean for use_cli"))
        })?;
        builder = builder.with_use_azure_cli(as_bool);
    }
    if let Some(skip_signature) = params.get("skip_signature") {
        let as_bool = skip_signature.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{skip_signature} is not a valid boolean for skip_signature"
            ))
        })?;
        builder = builder.with_skip_signature(as_bool);
    }
    if let Some(disable_tagging) = params.get("disable_tagging") {
        let as_bool = disable_tagging.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{disable_tagging} is not a valid boolean for disable_tagging"
            ))
        })?;
        builder = builder.with_disable_tagging(as_bool);
    }

    let azure_store = builder
        .build()
        .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;

    Ok(wrap_redacted(azure_store, params))
}

/// Wrap `store` so its errors have URL credentials, S3 error-body credential
/// fields (`AWSAccessKeyId`, `StringToSign`, `CanonicalRequest`,
/// `SignatureProvided`, and their `Bytes` variants), and credential-named
/// param values (`key`, `secret`, `service_account_key`, `sas_string`, …)
/// replaced with `***`. Dataset and catalog construction still run
/// value-based replacement of every resolved secret as a second pass.
pub(crate) fn wrap_redacted<S: ::std::hash::BuildHasher>(
    store: impl ObjectStore,
    params: &HashMap<String, String, S>,
) -> Arc<dyn ObjectStore> {
    Arc::new(RedactedErrors {
        inner: store,
        secrets: redact::collect_secret_values(
            params
                .iter()
                .filter(|(key, _)| redact::is_credential_param_name(key))
                .map(|(_, value)| value.as_str()),
        ),
    })
}

/// A store whose errors pass through credential redaction.
struct RedactedErrors<T> {
    inner: T,
    secrets: Vec<String>,
}

impl<T: std::fmt::Debug> std::fmt::Debug for RedactedErrors<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedactedErrors")
            .field("inner", &self.inner)
            .field("secrets", &format_args!("{} redacted", self.secrets.len()))
            .finish()
    }
}

impl<T> RedactedErrors<T> {
    fn redact(&self, error: object_store::Error) -> object_store::Error {
        redact_error(error, &self.secrets)
    }
}

/// The error with its source replaced by masked text when that text holds a credential.
/// The kind and path stay; the original source goes, since it would print the credential again.
fn redact_error(error: object_store::Error, secrets: &[String]) -> object_store::Error {
    use object_store::Error;

    type Source = Box<dyn std::error::Error + Send + Sync + 'static>;
    fn masked(source: Source, secrets: &[String]) -> Source {
        let text = source.to_string();
        let redacted = redact::redact_error_message(&text, secrets);
        if redacted == text {
            source
        } else {
            redacted.into()
        }
    }

    match error {
        Error::Generic { store, source } => Error::Generic {
            store,
            source: masked(source, secrets),
        },
        Error::NotFound { path, source } => Error::NotFound {
            path,
            source: masked(source, secrets),
        },
        Error::NotSupported { source } => Error::NotSupported {
            source: masked(source, secrets),
        },
        Error::AlreadyExists { path, source } => Error::AlreadyExists {
            path,
            source: masked(source, secrets),
        },
        Error::Precondition { path, source } => Error::Precondition {
            path,
            source: masked(source, secrets),
        },
        Error::NotModified { path, source } => Error::NotModified {
            path,
            source: masked(source, secrets),
        },
        Error::PermissionDenied { path, source } => Error::PermissionDenied {
            path,
            source: masked(source, secrets),
        },
        Error::Unauthenticated { path, source } => Error::Unauthenticated {
            path,
            source: masked(source, secrets),
        },
        other => other,
    }
}

impl<T: ObjectStore> std::fmt::Display for RedactedErrors<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.inner, f)
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait::async_trait]
impl<T: ObjectStore> ObjectStore for RedactedErrors<T> {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner
            .put_opts(location, payload, opts)
            .await
            .map_err(|error| self.redact(error))
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner
            .put_multipart_opts(location, opts)
            .await
            .map_err(|error| self.redact(error))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner
            .get_opts(location, options)
            .await
            .map_err(|error| self.redact(error))
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner
            .get_ranges(location, ranges)
            .await
            .map_err(|error| self.redact(error))
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let secrets = self.secrets.clone();
        self.inner
            .delete_stream(locations)
            .map_err(move |error| redact_error(error, &secrets))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let secrets = self.secrets.clone();
        self.inner
            .list(prefix)
            .map_err(move |error| redact_error(error, &secrets))
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let secrets = self.secrets.clone();
        self.inner
            .list_with_offset(prefix, offset)
            .map_err(move |error| redact_error(error, &secrets))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner
            .list_with_delimiter(prefix)
            .await
            .map_err(|error| self.redact(error))
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner
            .copy_opts(from, to, options)
            .await
            .map_err(|error| self.redact(error))
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner
            .rename_opts(from, to, options)
            .await
            .map_err(|error| self.redact(error))
    }
}

/// Build a Google Cloud Storage object store.
///
/// `bucket_name` is the GCS bucket; callers should extract it from their URL
/// (typically `url.host_str()`). Params follow the same conventions as the
/// registry fragment keys: `service_account_path` / `service_account_key`,
/// `application_default_credentials`, plus retry and client-option tuning.
///
/// Credentials are sourced from:
/// 1. `params` (explicit overrides).
/// 2. Environment variables via [`GoogleCloudStorageBuilder::from_env`]
///    (`GOOGLE_SERVICE_ACCOUNT`, `GOOGLE_APPLICATION_CREDENTIALS`, ...), unless
///    `params` sets a service account.
///
/// When `skip_signature=true` is set, credential loading is disabled
/// (equivalent to anonymous access).
///
/// # Errors
///
/// Returns a `DataFusionError::Configuration` if any boolean/duration param
/// fails to parse, or `DataFusionError::ObjectStore` if the underlying
/// builder rejects the resulting configuration.
pub fn build_gcs_object_store<S: ::std::hash::BuildHasher>(
    bucket_name: &str,
    params: &HashMap<String, String, S>,
    io_runtime: Handle,
) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
    // Check skip_signature first - if true, use new() instead of from_env() to avoid
    // automatic credential loading attempts
    let skip_signature = match params.get("skip_signature") {
        Some(value) => value.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{value} is not a valid boolean for skip_signature"
            ))
        })?,
        None => false,
    };

    let mut builder = if skip_signature {
        GoogleCloudStorageBuilder::new()
            .with_skip_signature(true)
            .with_bucket_name(bucket_name)
            .with_http_connector(SpawnedReqwestConnector::new(io_runtime))
    } else {
        let sets_service_account = [
            "service_account_path",
            "service_account",
            "google_service_account",
            "service_account_key",
        ]
        .iter()
        .any(|name| params.contains_key(*name));
        let builder = if sets_service_account {
            gcs_builder_without_env_credentials(std::env::vars_os())
        } else {
            GoogleCloudStorageBuilder::from_env()
        };
        builder
            .with_bucket_name(bucket_name)
            .with_http_connector(SpawnedReqwestConnector::new(io_runtime))
    };

    let mut client_options = ClientOptions::default();

    // Service account authentication (only if not skip_signature)
    if !skip_signature {
        // Prefer explicit service_account_path, but also accept legacy aliases:
        // - service_account (canonicalized from google_service_account by Parameters::canonicalize_gcs_fragments)
        // - google_service_account (for direct compatibility if not canonicalized)
        if let Some(service_account_path) = params
            .get("service_account_path")
            .or_else(|| params.get("service_account"))
            .or_else(|| params.get("google_service_account"))
        {
            builder = builder.with_service_account_path(service_account_path);
        }
        if let Some(service_account_key) = params.get("service_account_key") {
            builder = builder.with_service_account_key(service_account_key);
        }

        // Application default credentials - use GOOGLE_APPLICATION_CREDENTIALS env var path
        // with_application_credentials takes a path to the credentials file
        if let Some(application_default_credentials) = params.get("application_default_credentials")
        {
            let as_bool = application_default_credentials.parse::<bool>().map_err(|_| {
                DataFusionError::Configuration(format!(
                    "{application_default_credentials} is not a valid boolean for application_default_credentials"
                ))
            })?;
            if as_bool {
                // Use GOOGLE_APPLICATION_CREDENTIALS environment variable if set
                if let Ok(creds_path) = std::env::var("GOOGLE_APPLICATION_CREDENTIALS") {
                    builder = builder.with_application_credentials(creds_path);
                }
                // If not set, the builder will attempt to use default credentials automatically
            }
        }
    }

    // Client options
    if let Some(timeout) = params.get("client_timeout") {
        client_options =
            client_options.with_timeout(fundu::parse_duration(timeout).map_err(|_| {
                DataFusionError::Configuration(format!("Unable to parse timeout: {timeout}"))
            })?);
    }

    if let Some(allow_http) = params.get("allow_http") {
        let as_bool = allow_http.parse::<bool>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{allow_http} is not a valid boolean for allow_http"
            ))
        })?;
        client_options = client_options.with_allow_http(as_bool);
    }

    builder = builder.with_retry(parse_retry_config(params)?);
    builder = builder.with_client_options(client_options);

    let gcs_store = builder
        .build()
        .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;

    Ok(wrap_redacted(gcs_store, params))
}

/// The settings of `vars` that [`GoogleCloudStorageBuilder::from_env`] reads, less the
/// credentials: the builder refuses a service account path from one place and a key from another.
fn gcs_builder_without_env_credentials(
    vars: impl IntoIterator<Item = (OsString, OsString)>,
) -> GoogleCloudStorageBuilder {
    vars.into_iter()
        .filter_map(|(name, value)| {
            let name = name.to_str()?;
            if !name.starts_with("GOOGLE_") {
                return None;
            }
            let key = name.to_ascii_lowercase().parse::<GoogleConfigKey>().ok()?;
            Some((key, value.to_str()?.to_string()))
        })
        .filter(|(key, _)| {
            !matches!(
                key,
                GoogleConfigKey::ServiceAccount
                    | GoogleConfigKey::ServiceAccountKey
                    | GoogleConfigKey::ApplicationCredentials
                    | GoogleConfigKey::SkipSignature
            )
        })
        .fold(GoogleCloudStorageBuilder::new(), |builder, (key, value)| {
            builder.with_config(key, value)
        })
}

/// Parse the common retry/backoff params that both Azure and GCS builders
/// accept. Unknown keys are ignored; recognized keys with values that fail
/// to parse return `DataFusionError::Configuration`.
fn parse_retry_config<S: ::std::hash::BuildHasher>(
    params: &HashMap<String, String, S>,
) -> datafusion::error::Result<RetryConfig> {
    let mut retry_config = RetryConfig::default();

    if let Some(retry_timeout) = params.get("retry_timeout") {
        let as_duration = fundu::parse_duration(retry_timeout).map_err(|_| {
            DataFusionError::Configuration(format!(
                "{retry_timeout} is not a valid duration for retry_timeout"
            ))
        })?;
        retry_config.retry_timeout = as_duration;
    }
    if let Some(max_retries) = params.get("max_retries") {
        let as_usize = max_retries.parse::<usize>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{max_retries} is not a valid usize for max_retries"
            ))
        })?;
        retry_config.max_retries = as_usize;
    }
    if let Some(backoff_initial_duration) = params.get("backoff_initial_duration") {
        let as_duration = fundu::parse_duration(backoff_initial_duration).map_err(|_| {
            DataFusionError::Configuration(format!(
                "{backoff_initial_duration} is not a valid duration for backoff_initial_duration"
            ))
        })?;
        retry_config.backoff.init_backoff = as_duration;
    }
    if let Some(backoff_max_duration) = params.get("backoff_max_duration") {
        let as_duration = fundu::parse_duration(backoff_max_duration).map_err(|_| {
            DataFusionError::Configuration(format!(
                "{backoff_max_duration} is not a valid duration for backoff_max_duration"
            ))
        })?;
        retry_config.backoff.max_backoff = as_duration;
    }
    if let Some(backoff_base) = params.get("backoff_base") {
        let as_f64 = backoff_base.parse::<f64>().map_err(|_| {
            DataFusionError::Configuration(format!(
                "{backoff_base} is not a valid f64 for backoff_base"
            ))
        })?;
        retry_config.backoff.base = as_f64;
    }

    Ok(retry_config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn handle() -> Handle {
        // Tests run inside a tokio runtime via #[tokio::test], so a Handle is available.
        Handle::current()
    }

    #[tokio::test]
    async fn azure_builder_accepts_abfss_url_with_explicit_account_key() {
        let url = Url::parse("abfss://container@account.dfs.core.windows.net/prefix/")
            .expect("valid url");
        let mut params = HashMap::new();
        params.insert("account".to_string(), "account".to_string());
        params.insert(
            "access_key".to_string(),
            // base64 of "dummykey" — just needs to be valid base64 for the builder to accept it.
            "ZHVtbXlrZXk=".to_string(),
        );

        let store = build_azure_object_store(&url, &params, handle())
            .expect("azure object store should build with explicit credentials");
        // The container and the account are the ones the abfss URL names.
        assert_eq!(
            store.to_string(),
            "MicrosoftAzure { account: account, container: container }"
        );
    }

    #[tokio::test]
    async fn azure_builder_accepts_emulator_url_without_account() {
        // Mirrors the connector emulator pattern: `abfs://testcontainer/...` +
        // `use_emulator=true`, no explicit account.
        let url = Url::parse("abfs://testcontainer/path/").expect("valid url");
        let mut params = HashMap::new();
        params.insert("use_emulator".to_string(), "true".to_string());

        let store = build_azure_object_store(&url, &params, handle())
            .expect("azure emulator object store should build without explicit account");
        // The abfs host is the container, and the emulator supplies its
        // well-known account.
        assert_eq!(
            store.to_string(),
            "MicrosoftAzure { account: devstoreaccount1, container: testcontainer }"
        );
    }

    /// Serves 404 to every request on a loopback port and records each request's query.
    async fn query_recording_server() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use axum::{Router, body::Body, extract::State, http::Request, response::Response};

        async fn handler(
            State(seen): State<Arc<std::sync::Mutex<Vec<String>>>>,
            request: Request<Body>,
        ) -> Response<Body> {
            seen.lock()
                .expect("the request log is not poisoned")
                .push(request.uri().query().unwrap_or_default().to_string());
            Response::builder()
                .status(404)
                .body(Body::empty())
                .expect("a 404 response builds")
        }

        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = Router::new()
            .fallback(axum::routing::any(handler))
            .with_state(Arc::clone(&seen));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the server binds a loopback port");
        let address = listener.local_addr().expect("the server has an address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{address}/account"), seen)
    }

    /// Params for an Azure store at `endpoint` that signs its requests with a SAS.
    fn sas_params(endpoint: String) -> HashMap<String, String> {
        HashMap::from([
            ("account".to_string(), "account".to_string()),
            ("endpoint".to_string(), endpoint),
            ("allow_http".to_string(), "true".to_string()),
            ("max_retries".to_string(), "0".to_string()),
            (
                "sas_string".to_string(),
                "sv=2019-12-12&sp=r&sig=sas-signature".to_string(),
            ),
        ])
    }

    #[tokio::test]
    async fn azure_builder_authorizes_requests_with_the_sas() {
        use object_store::ObjectStoreExt;

        let (endpoint, seen) = query_recording_server().await;
        let url = Url::parse("abfss://container@account.dfs.core.windows.net/").expect("valid url");

        let store = build_azure_object_store(&url, &sas_params(endpoint), handle())
            .expect("azure object store should build with a SAS");
        let err = store
            .head(&object_store::path::Path::from("items.csv"))
            .await
            .expect_err("the server answers 404");
        assert!(
            matches!(err, object_store::Error::NotFound { .. }),
            "an error with nothing to mask keeps its kind: {err}"
        );
        let seen = seen.lock().expect("the request log is not poisoned");
        assert_eq!(seen.as_slice(), ["sv=2019-12-12&sp=r&sig=sas-signature"]);
    }

    #[tokio::test]
    async fn azure_builder_applies_client_timeout() {
        use object_store::ObjectStoreExt;

        // Accepts connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the server binds a loopback port");
        let address = listener.local_addr().expect("the server has an address");
        tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                open.push(stream);
            }
        });
        let url = Url::parse("abfss://container@account.dfs.core.windows.net/").expect("valid url");
        let mut params = sas_params(format!("http://{address}/account"));
        params.insert("client_timeout".to_string(), "200ms".to_string());

        let store = build_azure_object_store(&url, &params, handle())
            .expect("azure object store should build with a client timeout");
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            store.head(&Path::from("items.csv")),
        )
        .await
        .expect("the request ends before object_store's own 30 second limit")
        .expect_err("the server never answers");
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        let mut kind = None;
        while let Some(current) = source {
            if let Some(http) = current.downcast_ref::<object_store::client::HttpError>() {
                kind = Some(http.kind());
            }
            source = current.source();
        }
        assert_eq!(
            kind,
            Some(object_store::client::HttpErrorKind::Timeout),
            "{error}"
        );
    }

    #[tokio::test]
    async fn azure_builder_rejects_an_unreadable_client_timeout() {
        let url = Url::parse("abfss://container@account.dfs.core.windows.net/").expect("valid url");
        let mut params = sas_params("http://127.0.0.1:1/account".to_string());
        params.insert("client_timeout".to_string(), "soon".to_string());

        let error = build_azure_object_store(&url, &params, handle())
            .expect_err("'soon' is not a duration");
        assert!(
            matches!(&error, DataFusionError::Configuration(message) if message == "Unable to parse timeout: soon"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn azure_builder_ignores_a_blank_sas() {
        use object_store::ObjectStoreExt;

        let (endpoint, seen) = query_recording_server().await;
        let msi_endpoint = endpoint.replace("/account", "/msi-token");
        let url = Url::parse("abfss://container@account.dfs.core.windows.net/").expect("valid url");
        let mut params = sas_params(endpoint);
        params.insert("sas_string".to_string(), " ".to_string());
        params.insert("msi_endpoint".to_string(), msi_endpoint);

        let store = build_azure_object_store(&url, &params, handle())
            .expect("azure object store should build with a blank SAS");
        let _ = store
            .head(&object_store::path::Path::from("items.csv"))
            .await
            .expect_err("the managed identity endpoint answers 404");
        let seen = seen.lock().expect("the request log is not poisoned");
        assert!(
            !seen.is_empty() && seen.iter().all(|query| query.contains("api-version")),
            "only a managed identity token request is sent, no unsigned request: {seen:?}"
        );
    }

    #[tokio::test]
    async fn azure_delete_error_leaves_out_the_sas() {
        use object_store::ObjectStoreExt;

        let (endpoint, seen) = query_recording_server().await;
        let url = Url::parse("abfss://container@account.dfs.core.windows.net/").expect("valid url");

        let store = build_azure_object_store(&url, &sas_params(endpoint), handle())
            .expect("azure object store should build with a SAS");
        let err = store
            .delete(&object_store::path::Path::from("items.csv"))
            .await
            .expect_err("the server answers 404")
            .to_string();
        assert_eq!(
            seen.lock()
                .expect("the request log is not poisoned")
                .as_slice(),
            ["restype=container&comp=batch&sv=2019-12-12&sp=r&sig=sas-signature"],
            "the delete is sent as a batch request signed with the SAS"
        );
        assert!(
            err.starts_with("Generic MicrosoftAzure error: Error performing bulk delete request: ")
                && !err.contains("sas-signature"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn azure_builder_error_leaves_out_the_sas() {
        let url = Url::parse("abfss://container@account.dfs.core.usgovcloudapi.net/prefix/")
            .expect("valid url");
        let params = HashMap::from([(
            "sas_string".to_string(),
            "sv=2019-12-12&sig=sas-signature".to_string(),
        )]);

        let err = build_azure_object_store(&url, &params, handle())
            .expect_err("object_store has no pattern for this host")
            .to_string();
        assert!(
            err.ends_with(
                "URL did not match any known pattern for scheme: abfss://container@account.dfs.core.usgovcloudapi.net/prefix/"
            ),
            "{err}"
        );
    }

    #[tokio::test]
    async fn azure_builder_rejects_invalid_bool_param() {
        let url = Url::parse("abfss://container@account.dfs.core.windows.net/prefix/")
            .expect("valid url");
        let mut params = HashMap::new();
        params.insert("use_emulator".to_string(), "not-a-bool".to_string());

        let err = build_azure_object_store(&url, &params, handle())
            .expect_err("invalid bool should fail");
        assert!(
            matches!(err, DataFusionError::Configuration(_)),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn gcs_builder_with_skip_signature_anonymous() {
        // A service account file that does not exist fails the build whenever
        // credentials are loaded, so building with it proves `skip_signature`
        // never loads them.
        let mut params = HashMap::new();
        params.insert(
            "service_account_path".to_string(),
            "/nonexistent/spice-test-service-account.json".to_string(),
        );
        let err = build_gcs_object_store("my-bucket", &params, handle())
            .expect_err("a missing service account file must fail a signed build");
        assert!(
            matches!(err, DataFusionError::ObjectStore(_)),
            "unexpected error: {err}"
        );

        params.insert("skip_signature".to_string(), "true".to_string());
        let store = build_gcs_object_store("my-bucket", &params, handle())
            .expect("gcs object store should build with skip_signature");
        assert_eq!(store.to_string(), "GoogleCloudStorage(my-bucket)");
        assert!(
            format!("{store:?}").contains("RedactedErrors"),
            "GCS store must wrap errors so they are redacted: {store:?}"
        );
    }

    #[test]
    fn a_dataset_service_account_replaces_the_credentials_of_the_environment() {
        let builder = gcs_builder_without_env_credentials(
            [
                ("SERVICE_ACCOUNT", "/env.json"),
                ("GOOGLE_SERVICE_ACCOUNT", "/env.json"),
                ("GOOGLE_SERVICE_ACCOUNT_KEY", "{}"),
                ("GOOGLE_APPLICATION_CREDENTIALS", "/adc.json"),
                ("GOOGLE_SKIP_SIGNATURE", "true"),
                ("GOOGLE_BASE_URL", "http://127.0.0.1:1"),
            ]
            .map(|(name, value)| (OsString::from(name), OsString::from(value))),
        );
        for (key, expected) in [
            (GoogleConfigKey::ServiceAccount, None),
            (GoogleConfigKey::ServiceAccountKey, None),
            (GoogleConfigKey::ApplicationCredentials, None),
            (GoogleConfigKey::SkipSignature, Some("false")),
            (GoogleConfigKey::BaseUrl, Some("http://127.0.0.1:1")),
        ] {
            let value = builder.get_config_value(&key);
            assert_eq!(value.as_deref(), expected, "{key:?}");
        }
    }

    #[tokio::test]
    async fn gcs_builder_rejects_invalid_bool_param() {
        let mut params = HashMap::new();
        params.insert(
            "application_default_credentials".to_string(),
            "not-a-bool".to_string(),
        );

        let err = build_gcs_object_store("my-bucket", &params, handle())
            .expect_err("invalid bool should fail");
        assert!(
            matches!(err, DataFusionError::Configuration(_)),
            "unexpected error: {err}"
        );
    }

    fn credential_secrets(params: &HashMap<String, String>) -> Vec<String> {
        redact::collect_secret_values(
            params
                .iter()
                .filter(|(key, _)| redact::is_credential_param_name(key))
                .map(|(_, value)| value.as_str()),
        )
    }

    fn generic_store_error(store: &'static str, body: String) -> object_store::Error {
        object_store::Error::Generic {
            store,
            source: body.into(),
        }
    }

    fn assert_log_line_hides(shown: &str, leaks: &[&str]) {
        for leak in leaks {
            assert!(
                !shown.contains(leak),
                "secret {leak:?} survived in the object-store error (the log line): {shown}"
            );
        }
    }

    /// Real-shaped S3 `InvalidAccessKeyId` XML, the body `object_store` interpolates
    /// after `Server returned non-2xx status code: 403 Forbidden:`.
    fn s3_invalid_access_key_id_xml(key: &str) -> String {
        format!(
            "Server returned non-2xx status code: 403 Forbidden: \
             <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error>\
             <Code>InvalidAccessKeyId</Code>\
             <Message>The AWS Access Key Id you provided does not exist in our records.</Message>\
             <AWSAccessKeyId>{key}</AWSAccessKeyId>\
             <RequestId>EXAMPLEREQUESTID</RequestId>\
             <HostId>ePyh1examplehostid</HostId>\
             </Error>"
        )
    }

    fn s3_signature_does_not_match_xml(key: &str, signature: &str) -> String {
        format!(
            "Server returned non-2xx status code: 403 Forbidden: \
             <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error>\
             <Code>SignatureDoesNotMatch</Code>\
             <Message>The request signature we calculated does not match the signature you provided. Check your key and signing method.</Message>\
             <AWSAccessKeyId>{key}</AWSAccessKeyId>\
             <StringToSign>AWS4-HMAC-SHA256\n20261130T031900Z\n20261130/us-east-1/s3/aws4_request\ncanonical-hash</StringToSign>\
             <StringToSignBytes>41 57 53 34 2d 48 4d 41 43 2d 53 48 41 32 35 36</StringToSignBytes>\
             <CanonicalRequest>GET\n/tpch/nation/\n\nhost:spice-datasets-gjezag77s0hu.s3.amazonaws.com\nx-amz-content-sha256:UNSIGNED-PAYLOAD\nx-amz-date:20261130T031900Z\n\nhost;x-amz-content-sha256;x-amz-date\nUNSIGNED-PAYLOAD</CanonicalRequest>\
             <CanonicalRequestBytes>47 45 54 0a 2f 74 70 63 68</CanonicalRequestBytes>\
             <SignatureProvided>{signature}</SignatureProvided>\
             <RequestId>EXAMPLEREQUESTID</RequestId>\
             <HostId>ePyh1examplehostid</HostId>\
             </Error>"
        )
    }

    #[test]
    fn redact_error_strips_s3_invalid_access_key_id_xml_from_the_log_line() {
        const KEY: &str = "AKIAMINREPRO0000TEST";
        let params = HashMap::from([
            ("key".to_string(), KEY.to_string()),
            (
                "secret".to_string(),
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            ),
        ]);
        let shown = redact_error(
            generic_store_error("S3", s3_invalid_access_key_id_xml(KEY)),
            &credential_secrets(&params),
        )
        .to_string();
        assert_log_line_hides(&shown, &[KEY, "wJalrXUtnFEMI"]);
        assert!(
            shown.contains("<AWSAccessKeyId>***</AWSAccessKeyId>"),
            "{shown}"
        );
        assert!(shown.contains("InvalidAccessKeyId"), "{shown}");
    }

    /// XML stripping is the primary path: even without collecting the key as a
    /// secret (IAM role, or a key that never entered the fragment), the access
    /// key id and `SignatureProvided` must not survive in the log line.
    #[test]
    fn redact_error_strips_s3_signature_does_not_match_xml_without_collected_secrets() {
        const KEY: &str = "AKIAMINREPRO0000TEST";
        const SIGNATURE: &str = "7a9c3e1f0b2d4e6a8c0e1f3b5d7a9c1e2f4b6d8a";
        let shown = redact_error(
            generic_store_error("S3", s3_signature_does_not_match_xml(KEY, SIGNATURE)),
            &[],
        )
        .to_string();
        assert_log_line_hides(&shown, &[KEY, SIGNATURE, "AWS4-HMAC-SHA256"]);
        assert!(
            shown.contains("<SignatureProvided>***</SignatureProvided>"),
            "{shown}"
        );
        assert!(shown.contains("SignatureDoesNotMatch"), "{shown}");
    }

    #[test]
    fn redact_error_strips_gcs_401_echoed_service_account_key() {
        const KEY: &str = concat!(
            r#"{"type":"service_account","private_key_id":"gcs-repro-key-id-0001","#,
            r#""private_key":"-----BEGIN PRIVATE KEY-----\nGCSREPROCANARY0001\n-----END PRIVATE KEY-----\n"}"#
        );
        let params = HashMap::from([("service_account_key".to_string(), KEY.to_string())]);
        let body = format!(
            "Error performing GET https://storage.googleapis.com/bucket/path: \
             Client error with status 401 Unauthorized: \
             {{\"error\":{{\"code\":401,\"message\":\"Invalid Credentials\",\"status\":\"UNAUTHENTICATED\"}}}} \
             invalid jwt {KEY}"
        );
        let shown = redact_error(
            generic_store_error("GCS", body),
            &credential_secrets(&params),
        )
        .to_string();
        assert_log_line_hides(
            &shown,
            &[KEY, "GCSREPROCANARY0001", "gcs-repro-key-id-0001"],
        );
        assert!(
            shown.contains("401") || shown.contains("Unauthorized"),
            "{shown}"
        );
    }

    #[test]
    fn redact_error_strips_http_401_echoed_token() {
        const TOKEN: &str = "tok-secret-1-CANARY";
        const PASSWORD: &str = "hunter2-CANARY-PW";
        let params = HashMap::from([
            ("token".to_string(), TOKEN.to_string()),
            ("password".to_string(), PASSWORD.to_string()),
        ]);
        let body = format!(
            "Server returned non-2xx status code: 401 Unauthorized: \
             invalid token {TOKEN} for user (password={PASSWORD})"
        );
        let shown = redact_error(
            generic_store_error("HTTP", body),
            &credential_secrets(&params),
        )
        .to_string();
        assert_log_line_hides(&shown, &[TOKEN, PASSWORD]);
        assert!(
            shown.contains("401") || shown.contains("Unauthorized"),
            "{shown}"
        );
    }
}
