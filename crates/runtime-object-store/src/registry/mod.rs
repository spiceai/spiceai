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
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt::Write as _,
    net::IpAddr,
    sync::{Arc, LazyLock, Mutex, Weak},
};

use aws_sdk_credential_bridge::S3CredentialProvider;
use dashmap::{DashMap, mapref::entry::Entry};
use datafusion::{
    error::DataFusionError,
    execution::{
        object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry},
        runtime_env::{RuntimeEnv, RuntimeEnvBuilder},
    },
};
use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use object_store::{ClientOptions, ObjectStore, aws::AmazonS3Builder, http::HttpBuilder};
use object_store_spawn::{DestinationGuard, SpawnedReqwestConnector};
use tokio::runtime::Handle;
use url::{
    Url,
    form_urlencoded::{self, parse},
};

use crate::{http_auth, ssrf, url_table};

/// Records how a cached object store entry was built so fragment-aware lookups
/// can repair a poisoned (env-default) entry without clobbering deliberate
/// external registrations.
///
/// Non-empty fragments are stored as a blake3 digest so credential fields that
/// travel in the URL fragment (`key`, `secret`, `session_token`, …) are not
/// retained in the registry.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StoreConfig {
    /// Built from a bare URL (empty fragment / env-default).
    Bare,
    /// Built from a non-empty URL fragment; blake3 of the raw fragment bytes.
    Fragment([u8; 32]),
    /// Registered via [`ObjectStoreRegistry::register_store`] by outside code.
    External,
}

impl StoreConfig {
    fn from_fragment(fragment: &str) -> Self {
        if fragment.is_empty() {
            Self::Bare
        } else {
            Self::Fragment(*blake3::hash(fragment.as_bytes()).as_bytes())
        }
    }
}

#[cfg(feature = "ftp")]
use crate::store::ftp::FTPObjectStore;
#[cfg(feature = "nfs")]
use crate::store::nfs::NFSObjectStore;
#[cfg(feature = "sftp")]
use crate::store::sftp::SFTPObjectStore;
#[cfg(feature = "smb")]
use crate::store::smb::SMBObjectStore;

/// S3 URL addressing style.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum S3UrlStyle {
    /// Virtual-hosted style: `<bucket>.endpoint`.
    VirtualHosted,
    /// Path style: `endpoint/<bucket>`.
    Path,
}

impl S3UrlStyle {
    /// Returns `true` if this is virtual-hosted style.
    fn is_virtual_hosted(self) -> bool {
        matches!(self, Self::VirtualHosted)
    }
}

impl std::fmt::Display for S3UrlStyle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::VirtualHosted => f.write_str("vhost"),
            Self::Path => f.write_str("path"),
        }
    }
}

/// Internal state for S3 URL style auto-detection.
#[derive(Debug, Default)]
struct S3StyleState {
    /// Cache of definitively detected S3 URL styles per endpoint. Only positive
    /// DNS results ([`S3UrlStyle::VirtualHosted`]) are cached because they are
    /// conclusive. [`S3UrlStyle::Path`] results (from DNS lookup failure) are
    /// *not* cached because the failure may be transient (e.g. temporary
    /// resolver outage) — a later probe may succeed and correctly detect vhost.
    cache: HashMap<String, S3UrlStyle>,

    /// Endpoints for which auto-detection has already been logged, so repeated
    /// probes for the same endpoint don't produce duplicate log lines.
    logged: HashSet<String>,
}

/// Process-wide state for S3 URL style auto-detection. Shared across every
/// [`SpiceObjectStoreRegistry`] instance so the dedup `logged` set (and any
/// cached `VirtualHosted` detections) survive registry creation — otherwise
/// per-dataset registries (created via [`default_runtime_env`] and similar)
/// each re-emit the same auto-detection log on first lookup.
static S3_STYLE_STATE: LazyLock<Mutex<S3StyleState>> =
    LazyLock::new(|| Mutex::new(S3StyleState::default()));

/// The storage scheme carried by a dataset-specific registry key.
#[must_use]
pub fn source_scheme(scheme: &str) -> &str {
    scoped_parts(scheme).map_or(scheme, |(source, _)| source)
}

fn scoped_parts(scheme: &str) -> Option<(&str, &str)> {
    let (source, suffix) = scheme.split_once("+spice-")?;
    let (name, route) = suffix.split_once('-')?;
    (matches!(
        source,
        "s3" | "abfs" | "abfss" | "gs" | "gcs" | "ftp" | "sftp" | "smb"
    ) && !name.is_empty()
        && name.len().is_multiple_of(2)
        && !route.is_empty()
        && name
            .bytes()
            .chain(route.bytes())
            .all(|byte| byte.is_ascii_hexdigit()))
    .then_some((source, name))
}

fn scoped_dataset_name(scoped: &str) -> Option<String> {
    let (_, encoded) = scoped_parts(scoped)?;
    let bytes = encoded
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|digits| {
            let digits = std::str::from_utf8(digits).ok()?;
            u8::from_str_radix(digits, 16).ok()
        })
        .collect::<Option<Vec<_>>>()?;
    let parts: Vec<String> = serde_json::from_slice(&bytes).ok()?;
    match parts.as_slice() {
        [kind, table] if kind == "bare" => Some(table.clone()),
        [kind, schema, table] if kind == "partial" => Some(format!("{schema}.{table}")),
        [kind, catalog, schema, table] if kind == "full" => {
            Some(format!("{catalog}.{schema}.{table}"))
        }
        _ => None,
    }
}

/// Return the same URL under another scheme, including schemes that the URL
/// parser treats specially and cannot change through `Url::set_scheme`.
///
/// # Errors
///
/// Returns a URL parse error when the requested scheme cannot represent the URL.
pub fn replace_scheme(url: &Url, scheme: &str) -> Result<Url, url::ParseError> {
    Url::parse(&format!("{scheme}{}", &url.as_str()[url.scheme().len()..]))
}

/// An object-store URL safe for user-facing diagnostics.
#[must_use]
pub fn redacted_source_url(url: &Url) -> Url {
    let source = source_scheme(url.scheme());
    let mut shown = replace_scheme(url, source).unwrap_or_else(|_| url.clone());
    shown.set_fragment(None);
    shown.set_query(None);
    let _ = shown.set_password(None);
    shown
}

#[derive(Debug)]
struct DatasetStore {
    key: String,
    config: StoreConfig,
    store: Arc<dyn ObjectStore>,
}

fn missing_dataset_store(url: &Url) -> DataFusionError {
    let name = scoped_dataset_name(url.scheme()).unwrap_or_else(|| "unknown".to_string());
    DataFusionError::Execution(format!(
        "Failed to read dataset '{name}' because its object storage settings are missing or have changed. Reload the dataset on all nodes and retry. See https://spiceai.org/docs/features/distributed-query#version-compatibility"
    ))
}

#[derive(Debug)]
pub struct SpiceObjectStoreRegistry {
    inner: DefaultObjectStoreRegistry,
    io_runtime: Handle,
    /// Per-key fingerprint of the configuration that built the cached store.
    /// Key matches `DataFusion`'s private `get_url_key` (`scheme://host:port`).
    configs: DashMap<String, StoreConfig>,
    /// Scoped S3/GCS datasets on the same bucket and settings can share a
    /// client while keeping independent `DataFusion` registry keys.
    shared_scoped_stores: DashMap<(String, [u8; 32]), Weak<dyn ObjectStore>>,
    /// A single binding per structured dataset name. Replacing it leaves
    /// the previous client alive only while existing readers hold it.
    scoped_routes: DashMap<String, DatasetStore>,
}

impl SpiceObjectStoreRegistry {
    #[must_use]
    pub fn new(io_runtime: Handle) -> Self {
        Self {
            inner: DefaultObjectStoreRegistry::new(),
            io_runtime,
            configs: DashMap::new(),
            shared_scoped_stores: DashMap::new(),
            scoped_routes: DashMap::new(),
        }
    }

    fn share_client(&self, url: &Url, store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        let source = source_scheme(url.scheme());
        if !matches!(source, "s3" | "gs" | "gcs") || url.fragment().is_none() {
            return store;
        }
        let origin = format!(
            "{source}://{}",
            &url[url::Position::BeforeHost..url::Position::AfterPort]
        );
        let fingerprint = *blake3::hash(url.fragment().unwrap_or_default().as_bytes()).as_bytes();
        let slot = self.shared_scoped_stores.entry((origin, fingerprint));
        let mut slot = match slot {
            Entry::Occupied(entry) => entry.into_ref(),
            Entry::Vacant(entry) => {
                entry.insert(Arc::downgrade(&store));
                return store;
            }
        };
        if let Some(existing) = slot.upgrade() {
            return existing;
        }
        *slot = Arc::downgrade(&store);
        store
    }

    // Only provider publication or executor binding can replace a live route.
    // Inference also uses temporary registries, which can lazily install their
    // first client from the connector URL. A plan never contains that fragment.
    fn dataset_store(
        &self,
        name: &str,
        url: &Url,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let key = Self::url_key(url);
        let lookup = |entry: &DatasetStore| {
            if entry.key == key
                && url
                    .fragment()
                    .is_none_or(|fragment| entry.config == StoreConfig::from_fragment(fragment))
            {
                Ok(Arc::clone(&entry.store))
            } else {
                Err(missing_dataset_store(url))
            }
        };
        if let Some(entry) = self.scoped_routes.get(name) {
            return lookup(&entry);
        }
        if url.fragment().is_none() {
            return Err(missing_dataset_store(url));
        }
        let store = self.get_feature_store(url)?;
        match self.scoped_routes.entry(name.to_owned()) {
            Entry::Occupied(entry) => lookup(entry.get()),
            Entry::Vacant(entry) => {
                let store = self.share_client(url, store);
                entry.insert(DatasetStore {
                    key,
                    config: StoreConfig::from_fragment(url.fragment().unwrap_or_default()),
                    store: Arc::clone(&store),
                });
                Ok(store)
            }
        }
    }

    /// Registry key: `DataFusion`'s private `get_url_key` (`BeforeHost..AfterPort`) of
    /// [`Self::slot`]. The fragment and user information are left out, so
    /// `s3://bucket#region=...` and bare `s3://bucket` share one slot.
    fn url_key(url: &Url) -> String {
        let url = Self::slot(url);
        format!(
            "{}://{}",
            url.scheme(),
            &url[url::Position::BeforeHost..url::Position::AfterPort],
        )
    }

    /// The URL `inner` keeps the store of `url` under. `inner` keys by scheme and host, and the
    /// container of `abfs[s]://<container>@<account>.<host>/` is in neither, so the containers of
    /// one account would share a store. Their scheme gets the container's name, hex-encoded.
    fn slot(url: &Url) -> Cow<'_, Url> {
        if !matches!(url.scheme(), "abfs" | "abfss") || url.username().is_empty() {
            return Cow::Borrowed(url);
        }
        let container = url.username().bytes().fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        });
        let authority = &url[url::Position::BeforeHost..url::Position::AfterPort];
        Url::parse(&format!("{}+{container}://{authority}/", url.scheme()))
            .map_or(Cow::Borrowed(url), Cow::Owned)
    }

    /// Parse `url_style` parameter. Returns `Some(VirtualHosted)` for vhost, `Some(Path)` for path,
    /// `None` when not explicitly set (auto-detect).
    fn parse_s3_url_style(
        params: &HashMap<String, String>,
    ) -> datafusion::error::Result<Option<S3UrlStyle>> {
        match params.get("url_style").map(String::as_str) {
            Some("path") => Ok(Some(S3UrlStyle::Path)),
            Some("vhost") => Ok(Some(S3UrlStyle::VirtualHosted)),
            None => Ok(None),
            Some(value) => Err(DataFusionError::Configuration(format!(
                "{value} is not a valid value for url_style"
            ))),
        }
    }

    fn endpoint_for_s3_url_style(
        endpoint: &str,
        bucket_name: &str,
        url_style: S3UrlStyle,
    ) -> datafusion::error::Result<String> {
        if url_style == S3UrlStyle::Path {
            return Ok(endpoint.to_string());
        }

        let mut endpoint_url = Url::parse(endpoint).map_err(|e| {
            DataFusionError::Configuration(format!(
                "Unable to parse endpoint '{endpoint}' as URL: {e}"
            ))
        })?;

        let Some(host) = endpoint_url.host_str() else {
            return Err(DataFusionError::Configuration(format!(
                "No host found in endpoint URL: {endpoint}"
            )));
        };

        let virtual_hosted = format!("{bucket_name}.{host}");
        endpoint_url.set_host(Some(&virtual_hosted)).map_err(|e| {
            DataFusionError::Configuration(format!(
                "Unable to set virtual-hosted endpoint host to {virtual_hosted}: {e}"
            ))
        })?;

        Ok(endpoint_url.to_string().trim_end_matches('/').to_string())
    }

    /// Returns `true` if the endpoint host is an IP address.
    fn endpoint_is_ip(endpoint: &str) -> bool {
        Url::parse(endpoint)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.parse::<IpAddr>().is_ok()))
            .unwrap_or(false)
    }

    fn prepare_s3_object_store(
        &self,
        url: &Url,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let Some(bucket_name) = url.host_str() else {
            return Err(DataFusionError::Configuration(
                "No bucket name provided".to_string(),
            ));
        };

        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();

        let explicit_url_style = Self::parse_s3_url_style(&params)?;
        let endpoint = params.get("endpoint");

        let url_style = match explicit_url_style {
            Some(v) => v,
            None => {
                // Auto-detect: IP endpoints must use path-style.
                if endpoint.is_some_and(|e| Self::endpoint_is_ip(e)) {
                    tracing::debug!("s3_url_style not set; using path style for IP endpoint");
                    S3UrlStyle::Path
                } else if let Some(ep) = endpoint {
                    // Non-IP custom endpoint — cached result or DNS probe.
                    Self::resolve_s3_url_style(bucket_name, ep)
                } else {
                    // No custom endpoint (standard AWS).
                    Self::default_aws_url_style(bucket_name)
                }
            }
        };

        self.build_s3_object_store(bucket_name, &params, url_style)
    }

    /// Default URL style for standard AWS S3 (no custom endpoint) when the user
    /// did not set `s3_url_style`.
    ///
    /// Virtual-hosted style is AWS's default, but a bucket name containing dots
    /// cannot use it over HTTPS: the wildcard certificate
    /// (`*.s3.<region>.amazonaws.com`) only matches a single label, so the
    /// multi-label virtual-hosted host (`my.dotted.bucket.s3.<region>...`) fails
    /// TLS validation. AWS recommends path style for dotted bucket names, so fall
    /// back to it automatically. An explicit `s3_url_style` always takes
    /// precedence over this default.
    fn default_aws_url_style(bucket_name: &str) -> S3UrlStyle {
        if bucket_name.contains('.') {
            tracing::debug!(
                "s3_url_style not set and bucket '{bucket_name}' contains dots; using path style to avoid the virtual-hosted TLS certificate mismatch on standard AWS"
            );
            S3UrlStyle::Path
        } else {
            S3UrlStyle::VirtualHosted
        }
    }

    /// Resolve the S3 URL style for a non-IP custom endpoint, using the cache
    /// when available. Uses a double-checked pattern so the lock is *not* held
    /// during the (potentially slow) DNS probe.
    ///
    /// Only definitive results ([`S3UrlStyle::VirtualHosted`], from a successful
    /// DNS resolution) are cached. [`S3UrlStyle::Path`] results are not cached
    /// because a DNS failure may be transient — a later probe could succeed.
    fn resolve_s3_url_style(bucket_name: &str, endpoint: &str) -> S3UrlStyle {
        // Fast path: return cached result without doing any I/O.
        {
            let state = S3_STYLE_STATE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(&cached) = state.cache.get(endpoint) {
                return cached;
            }
        }
        // Lock released — perform DNS probe.

        let detected = match Self::detect_s3_url_style(bucket_name, endpoint) {
            Ok(style) => style,
            Err(e) => {
                tracing::warn!("s3_url_style detection failed ({e:#}), defaulting to vhost");
                return S3UrlStyle::VirtualHosted;
            }
        };

        // Re-acquire lock for double-check and state update.
        let mut state = S3_STYLE_STATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        // Another thread may have completed detection while we were probing.
        if let Some(&cached) = state.cache.get(endpoint) {
            return cached;
        }

        // Only cache definitive (VirtualHosted) results. Path results come from
        // DNS lookup failure, which may be a transient resolver/network issue.
        if detected == S3UrlStyle::VirtualHosted {
            state.cache.insert(endpoint.to_string(), detected);
        }

        if state.logged.insert(endpoint.to_string()) {
            tracing::info!("Auto-detected s3_url_style={detected} for endpoint '{endpoint}'");
        }

        detected
    }

    /// Detect whether vhost or path style should be used by performing a DNS
    /// lookup on `<bucket>.<endpoint_host>`. If the name resolves the endpoint
    /// supports virtual-hosted style; NXDOMAIN means path style is required.
    fn detect_s3_url_style(
        bucket_name: &str,
        endpoint: &str,
    ) -> datafusion::error::Result<S3UrlStyle> {
        use std::net::ToSocketAddrs;

        let endpoint_url = Url::parse(endpoint).map_err(|e| {
            DataFusionError::Configuration(format!(
                "Unable to parse endpoint '{endpoint}' as URL: {e}"
            ))
        })?;

        let Some(host) = endpoint_url.host_str() else {
            return Err(DataFusionError::Configuration(format!(
                "No host found in endpoint URL: {endpoint}"
            )));
        };

        let port = endpoint_url.port().unwrap_or(match endpoint_url.scheme() {
            "https" => 443,
            _ => 80,
        });

        let vhost_host = format!("{bucket_name}.{host}:{port}");

        tracing::debug!(
            "s3_url_style not set for endpoint '{endpoint}'; resolving '{vhost_host}' to detect URL style..."
        );

        if vhost_host.to_socket_addrs().is_ok() {
            Ok(S3UrlStyle::VirtualHosted)
        } else {
            Ok(S3UrlStyle::Path)
        }
    }

    fn build_s3_object_store(
        &self,
        bucket_name: &str,
        params: &HashMap<String, String>,
        url_style: S3UrlStyle,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let mut s3_builder = AmazonS3Builder::from_env()
            .with_bucket_name(bucket_name)
            .with_http_connector(SpawnedReqwestConnector::new(self.io_runtime.clone()))
            .with_allow_http(true);
        let mut client_options = ClientOptions::default();

        s3_builder = s3_builder.with_virtual_hosted_style_request(url_style.is_virtual_hosted());

        if let Some(region) = params.get("region") {
            s3_builder = s3_builder.with_region(region);
        } else if std::env::var_os("AWS_REGION").is_none()
            && std::env::var_os("AWS_DEFAULT_REGION").is_none()
        {
            // AmazonS3Builder::from_env() falls back to the object_store crate
            // default (us-east-1) when neither a fragment region nor AWS_* env
            // is set. Log so a later redirect/wrong-endpoint failure has a
            // smoking gun in the executor logs.
            tracing::debug!(
                bucket = %bucket_name,
                "Building S3 object store with no region param and no AWS_REGION/AWS_DEFAULT_REGION; falling back to object_store default (us-east-1)"
            );
        }
        if let Some(endpoint) = params.get("endpoint") {
            let endpoint = Self::endpoint_for_s3_url_style(endpoint, bucket_name, url_style)?;
            s3_builder = s3_builder.with_endpoint(endpoint);
        }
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

        // Determine credential configuration using common utility
        let credential_config = aws_sdk_credential_bridge::determine_s3_credential_config(
            params.get("key").map(String::as_str),
            params.get("secret").map(String::as_str),
            params.get("auth").map(String::as_str),
            params.get("iam_role_source").map(String::as_str),
        )
        .map_err(DataFusionError::Configuration)?;

        // Apply explicit credentials if provided
        if !credential_config.load_from_environment
            && !credential_config.skip_signature
            && let (Some(key), Some(secret)) = (params.get("key"), params.get("secret"))
        {
            s3_builder = s3_builder.with_access_key_id(key);
            s3_builder = s3_builder.with_secret_access_key(secret);
            // An unset session-token secret resolves to an empty string; static keys need no token.
            if let Some(token) = params
                .get("session_token")
                .filter(|token| !token.is_empty())
            {
                s3_builder = s3_builder.with_token(token);
            }
        }

        // Configure skip signature for public access
        if credential_config.skip_signature {
            s3_builder = s3_builder.with_skip_signature(true);
        }

        s3_builder = s3_builder.with_client_options(client_options);

        // Load credentials from AWS SDK environment if needed
        if credential_config.load_from_environment {
            tracing::trace!("Loading S3 credentials from environment");

            let use_restricted_source = credential_config
                .iam_role_source
                .as_deref()
                .is_some_and(|s| s == "metadata" || s == "env");

            if use_restricted_source {
                // For restricted IAM role sources (metadata/env), build a fresh config
                // with the restricted credential chain instead of using the global cache.
                let iam_source = credential_config
                    .iam_role_source
                    .as_deref()
                    .unwrap_or("auto");
                let region = params.get("region").cloned();
                let restricted_config = self.io_runtime.block_on(
                    aws_sdk_credential_bridge::build_restricted_sdk_config(iam_source, region),
                );
                match restricted_config {
                    Ok(sdk_config) => {
                        if sdk_config.credentials_provider().is_some() {
                            tracing::trace!(
                                "Using S3 credentials provider with restricted IAM role source: {iam_source}"
                            );
                            s3_builder = s3_builder.with_credentials(Arc::new(
                                S3CredentialProvider::from_config(&sdk_config).map_err(|e| {
                                    object_store::Error::Generic {
                                        store: "S3",
                                        source: e.into(),
                                    }
                                })?,
                            ));
                        } else {
                            tracing::trace!(
                                "No S3 credentials provider found from restricted IAM source, assuming public access"
                            );
                            s3_builder = s3_builder.with_skip_signature(true);
                        }
                    }
                    Err(err) => {
                        tracing::warn!("Failed to build restricted AWS SDK config for S3: {err}");
                        s3_builder = s3_builder.with_skip_signature(true);
                    }
                }
            } else if let Some(sdk_config) = aws_sdk_credential_bridge::get_sdk_config() {
                if sdk_config.credentials_provider().is_some() {
                    tracing::trace!("Using S3 credentials provider from SDK config");
                    s3_builder = s3_builder.with_credentials(Arc::new(
                        S3CredentialProvider::from_config(sdk_config.as_ref()).map_err(|e| {
                            object_store::Error::Generic {
                                store: "S3",
                                source: e.into(),
                            }
                        })?,
                    ));
                } else {
                    tracing::trace!(
                        "No S3 credentials provider found from AWS SDK, assuming public access"
                    );
                    s3_builder = s3_builder.with_skip_signature(true);
                }
            } else {
                tracing::trace!(
                    "No AWS SDK credentials provider available, assuming public access"
                );
                s3_builder = s3_builder.with_skip_signature(true);
            }
        }

        Ok(crate::builder::wrap_redacted(s3_builder.build()?, params))
    }

    /// Builds the store a URL table reads `target` through. Unless `allow_private` is set, it
    /// refuses `target` when its host is internal, and refuses every redirect to and every
    /// resolved address of an internal destination.
    fn prepare_url_table_http_object_store(
        &self,
        target: &Url,
        allow_private: bool,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        if allow_private {
            return self.prepare_https_object_store(target, None);
        }
        // An IP literal is never resolved, so the guard's address check would not see it.
        if ssrf::redirect_target_is_internal(target) {
            let origin = &target[..url::Position::BeforePath];
            return Err(DataFusionError::Plan(format!(
                "URL table {origin:?} targets a private, loopback, or link-local address, which is not allowed for SSRF protection. If this runtime intentionally queries an internal HTTP endpoint, set {}=true.",
                ssrf::ALLOW_PRIVATE_HOSTS_ENV
            )));
        }
        self.prepare_https_object_store(target, Some(ssrf::url_table_destination_guard()))
    }

    /// Builds the store an `http`/`https` dataset reads `url` through. The dataset's own host is
    /// allowed whatever it resolves to; unless `allow_private` is set, a redirect to another host
    /// is refused when that host is internal.
    fn prepare_dataset_http_object_store(
        &self,
        url: &Url,
        allow_private: bool,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let guard = (!allow_private).then(|| ssrf::redirect_destination_guard().redirects_only());
        self.prepare_https_object_store(url, guard)
    }

    fn prepare_https_object_store(
        &self,
        url: &Url,
        guard: Option<DestinationGuard>,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        // Host and port only: object_store does not send URL user information, and
        // its errors print the base URL.
        let host_and_port = &url[url::Position::BeforeHost..url::Position::AfterPort];
        let base_url = if url.scheme() == "https" {
            format!("https://{host_and_port}/")
        } else {
            format!("http://{host_and_port}/")
        };

        // `allow_http` is the operator's setting, carried in the URL fragment
        // the way the S3 store reads it. The default is HTTPS-only, so reqwest
        // refuses an `http://` target — including one a redirect `Location`
        // names. The HTTP connector sets the fragment when the dataset URL
        // itself is `http://`.
        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
        let mut client_options = ClientOptions::new();
        if let Some(allow_http) = params.get("allow_http") {
            let as_bool = allow_http.parse::<bool>().map_err(|_| {
                DataFusionError::Configuration(format!(
                    "{allow_http} is not a valid boolean for allow_http"
                ))
            })?;
            client_options = client_options.with_allow_http(as_bool);
        }
        if let Some(timeout) = params.get("client_timeout") {
            client_options =
                client_options.with_timeout(fundu::parse_duration(timeout).map_err(|_| {
                    DataFusionError::Configuration(format!("Unable to parse timeout: {timeout}"))
                })?);
        }
        if let Some(authorization) = params
            .get(http_auth::FRAGMENT_KEY)
            .and_then(|token| http_auth::authorization(url, token))
        {
            client_options = client_options
                .with_default_headers(HeaderMap::from_iter([(AUTHORIZATION, authorization)]));
        }

        let mut connector = SpawnedReqwestConnector::new(self.io_runtime.clone());
        if let Some(guard) = guard {
            // A guarded connector cannot read `object_store`'s private default user agent.
            let user_agent = HeaderValue::from_str(&util::spiceai_user_agent())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            client_options = client_options.with_user_agent(user_agent);
            connector = connector.with_destination_guard(guard);
        }
        let builder = HttpBuilder::new()
            .with_url(base_url)
            .with_http_connector(connector)
            .with_client_options(client_options);

        Ok(crate::builder::wrap_redacted(builder.build()?, &params))
    }

    #[cfg(feature = "ftp")]
    fn prepare_ftp_object_store(url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let Some(host) = url.host() else {
            return Err(DataFusionError::Configuration(
                "No host provided for FTP".to_string(),
            ));
        };
        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();

        let port = params
            .get("port")
            .map_or("21".to_string(), ToOwned::to_owned);
        let user = params.get("user").map(ToOwned::to_owned).ok_or_else(|| {
            DataFusionError::Configuration("No user provided for FTP".to_string())
        })?;
        let password = params.get("pass").map(ToOwned::to_owned).ok_or_else(|| {
            DataFusionError::Configuration("No password provided for FTP".to_string())
        })?;

        let client_timeout = params
            .get("client_timeout")
            .map(|timeout| fundu::parse_duration(timeout))
            .transpose()
            .map_err(|_| {
                DataFusionError::Configuration(format!(
                    "Unable to parse timeout: {}",
                    params["client_timeout"]
                ))
            })?;

        Ok(Arc::new(FTPObjectStore::new(
            user,
            password,
            host.to_string(),
            port,
            client_timeout,
        )) as Arc<dyn ObjectStore>)
    }

    #[cfg(feature = "sftp")]
    fn prepare_sftp_object_store(url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let Some(host) = url.host() else {
            return Err(DataFusionError::Configuration(
                "No host provided for SFTP".to_string(),
            ));
        };
        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();

        let port = params
            .get("port")
            .map_or("22".to_string(), ToOwned::to_owned);
        let user = params.get("user").map(ToOwned::to_owned).ok_or_else(|| {
            DataFusionError::Configuration("No user provided for SFTP".to_string())
        })?;
        let password = params.get("pass").map(ToOwned::to_owned).ok_or_else(|| {
            DataFusionError::Configuration("No password provided for SFTP".to_string())
        })?;
        let client_timeout = params
            .get("client_timeout")
            .map(|timeout| fundu::parse_duration(timeout))
            .transpose()
            .map_err(|_| {
                DataFusionError::Configuration(format!(
                    "Unable to parse timeout: {}",
                    params["client_timeout"]
                ))
            })?;

        Ok(Arc::new(SFTPObjectStore::new(
            user,
            password,
            host.to_string(),
            port,
            client_timeout,
        )) as Arc<dyn ObjectStore>)
    }

    #[cfg(feature = "smb")]
    fn prepare_smb_object_store(url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let Some(host) = url.host() else {
            return Err(DataFusionError::Configuration(
                "No host provided for SMB".to_string(),
            ));
        };

        // Extract share name from the first path segment
        let path = url.path();
        let share = path
            .trim_start_matches('/')
            .split('/')
            .next()
            .ok_or_else(|| {
                DataFusionError::Configuration("No share name provided for SMB".to_string())
            })?
            .to_string();

        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();

        let user = params.get("user").map(ToOwned::to_owned).ok_or_else(|| {
            DataFusionError::Configuration("No user provided for SMB".to_string())
        })?;
        let password = params.get("pass").map(ToOwned::to_owned).ok_or_else(|| {
            DataFusionError::Configuration("No password provided for SMB".to_string())
        })?;
        let param_port = params
            .get("port")
            .map(|p| {
                p.parse::<u16>()
                    .map_err(|_| DataFusionError::Configuration(format!("Invalid SMB port: {p}")))
            })
            .transpose()?;
        let port = match (url.port(), param_port) {
            (Some(url_port), Some(param_port)) if url_port != param_port => {
                return Err(DataFusionError::Configuration(format!(
                    "The SMB URL port {url_port} conflicts with the port parameter {param_port}. Set the port in one place."
                )));
            }
            (url_port, param_port) => url_port.or(param_port),
        };
        let client_timeout = params
            .get("client_timeout")
            .map(|timeout| fundu::parse_duration(timeout))
            .transpose()
            .map_err(|_| {
                DataFusionError::Configuration(format!(
                    "Unable to parse timeout: {}",
                    params["client_timeout"]
                ))
            })?;

        Ok(Arc::new(SMBObjectStore::new(
            host.to_string(),
            port,
            share,
            user,
            password,
            client_timeout,
        )) as Arc<dyn ObjectStore>)
    }

    #[cfg(feature = "nfs")]
    fn prepare_nfs_object_store(url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let Some(host) = url.host() else {
            return Err(DataFusionError::Configuration(
                "No host provided for NFS".to_string(),
            ));
        };

        // The path is the export path
        let export_path = url.path().to_string();
        if export_path.is_empty() || export_path == "/" {
            return Err(DataFusionError::Configuration(
                "No export path provided for NFS".to_string(),
            ));
        }

        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();

        let client_timeout = params
            .get("client_timeout")
            .map(|timeout| fundu::parse_duration(timeout))
            .transpose()
            .map_err(|_| {
                DataFusionError::Configuration(format!(
                    "Unable to parse timeout: {}",
                    params["client_timeout"]
                ))
            })?;

        Ok(Arc::new(NFSObjectStore::new(
            host.to_string(),
            export_path,
            client_timeout,
        )) as Arc<dyn ObjectStore>)
    }

    // Splitting up this function wouldn't make much sense as it's all used to create the ObjectStore
    fn prepare_azure_object_store(
        &self,
        url: &Url,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let mut url = url.clone();

        // Rewrite the URL Scheme
        url.set_scheme("abfss").map_err(|()| {
            DataFusionError::Configuration(format!(
                "Unable to set scheme to abfss for URL: {}",
                shown_url(&url)
            ))
        })?;

        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
        url.set_fragment(None);

        crate::builder::build_azure_object_store(&url, &params, self.io_runtime.clone())
    }

    fn prepare_gcs_object_store(
        &self,
        url: &Url,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let Some(bucket_name) = url.host_str() else {
            return Err(DataFusionError::Configuration(
                "No bucket name provided".to_string(),
            ));
        };

        let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();

        crate::builder::build_gcs_object_store(bucket_name, &params, self.io_runtime.clone())
    }

    /// Builds the store for `url` without registering it.
    ///
    /// # Errors
    ///
    /// Returns an error when no store serves `url`'s scheme, or the store's settings in the URL
    /// fragment are invalid.
    pub fn build_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        self.get_feature_store(url)
    }

    /// Builds the store a URL table reads an object-store location through when no dataset
    /// covers it: the location's store with no credentials at all, so it reads only what is
    /// public. Of the URL's settings, only those a query may choose are kept.
    fn prepare_url_table_anonymous_object_store(
        &self,
        target: &Url,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let mut unsigned = target.clone();
        let mut fragment = form_urlencoded::Serializer::new(String::new());
        for (key, value) in parse(target.fragment().unwrap_or_default().as_bytes()) {
            if url_table::ANONYMOUS_FRAGMENT_KEYS.contains(&key.as_ref()) {
                fragment.append_pair(&key, &value);
            }
        }
        match url_table::StoreFamily::of_scheme(target.scheme()) {
            Some(url_table::StoreFamily::S3) => fragment.append_pair("auth", "public"),
            Some(url_table::StoreFamily::Azure | url_table::StoreFamily::Gcs) => {
                fragment.append_pair("skip_signature", "true")
            }
            None => {
                return Err(DataFusionError::Execution(format!(
                    "No object store available for: {target:?}"
                )));
            }
        };
        unsigned.set_fragment(Some(&fragment.finish()));
        self.get_feature_store(&unsigned)
    }

    fn get_feature_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let base = source_scheme(url.scheme());
        if base != url.scheme() {
            let source = replace_scheme(url, base).map_err(|_| {
                DataFusionError::Execution(format!(
                    "Failed to resolve object storage for scheme '{base}'"
                ))
            })?;
            return self.get_feature_store(&source);
        }
        if url.as_str().starts_with(ssrf::URL_TABLE_SCHEME_PREFIX) {
            if let Some(target) = url_table::anonymous_target(url) {
                return self.prepare_url_table_anonymous_object_store(&target);
            }
            let target = ssrf::url_table_target(url).ok_or_else(|| {
                DataFusionError::Execution(format!("No object store available for: {url:?}"))
            })?;
            return self.prepare_url_table_http_object_store(&target, ssrf::allow_private_hosts());
        }
        if url.as_str().starts_with("https://") || url.as_str().starts_with("http://") {
            return self.prepare_dataset_http_object_store(url, ssrf::allow_private_hosts());
        }
        if url.as_str().starts_with("s3://") {
            return self.prepare_s3_object_store(url);
        }

        if url.as_str().starts_with("abfs://") || url.as_str().starts_with("abfss://") {
            return self.prepare_azure_object_store(url);
        }

        if url.as_str().starts_with("gs://") || url.as_str().starts_with("gcs://") {
            return self.prepare_gcs_object_store(url);
        }

        #[cfg(feature = "ftp")]
        if url.as_str().starts_with("ftp://") {
            return Self::prepare_ftp_object_store(url);
        }

        #[cfg(feature = "sftp")]
        if url.as_str().starts_with("sftp://") {
            return Self::prepare_sftp_object_store(url);
        }

        #[cfg(feature = "smb")]
        if url.as_str().starts_with("smb://") {
            return Self::prepare_smb_object_store(url);
        }

        #[cfg(feature = "nfs")]
        if url.as_str().starts_with("nfs://") {
            return Self::prepare_nfs_object_store(url);
        }

        Err(DataFusionError::Execution(format!(
            "No object store available for: {}",
            shown_url(url)
        )))
    }
}

#[deny(clippy::missing_trait_methods)]
impl ObjectStoreRegistry for SpiceObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        let key = Self::url_key(url);
        if let Some((_, name)) = scoped_parts(url.scheme()) {
            let store = self.share_client(url, store);
            let replaced = self.scoped_routes.insert(
                name.to_owned(),
                DatasetStore {
                    key,
                    config: StoreConfig::from_fragment(url.fragment().unwrap_or_default()),
                    store,
                },
            );
            if replaced.is_some() {
                self.shared_scoped_stores
                    .retain(|_, client| client.strong_count() != 0);
            }
            return replaced.map(|old| old.store);
        }
        // Hold the configs entry while updating the inner store so concurrent
        // rebuilds can't leave the two maps disagreeing.
        let entry = self.configs.entry(key);
        let previous = self.inner.register_store(&Self::slot(url), store);
        entry.insert(StoreConfig::External);
        previous
    }

    fn get_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        if let Some((_, name)) = scoped_parts(url.scheme()) {
            return self.dataset_store(name, url);
        }
        let fragment = url.fragment().unwrap_or("");

        if fragment.is_empty() {
            // Bare URL: return cached entry if present; never evict a configured store.
            // Defer `url_key` until a miss so the common cache-hit path allocates nothing.
            if let Ok(store) = self.inner.get_store(&Self::slot(url)) {
                return Ok(store);
            }
            let key = Self::url_key(url);
            let store = self.get_feature_store(url)?;
            return Ok(self.register_built_store(url, key, StoreConfig::Bare, store));
        }

        let key = Self::url_key(url);
        let wanted = StoreConfig::from_fragment(fragment);

        // Fragment-bearing URL: reuse only when fingerprint matches or the
        // entry was deliberately registered externally. Re-check the
        // fingerprint after `inner.get_store` so a concurrent rebuild cannot
        // hand us a store for a different config. Hash the fragment once and
        // reuse `wanted` for both checks + registration.
        if self.should_reuse_cached(&key, &wanted)
            && let Ok(store) = self.inner.get_store(&Self::slot(url))
            && self.should_reuse_cached(&key, &wanted)
        {
            return Ok(store);
        }

        let store = self.get_feature_store(url)?;
        Ok(self.register_built_store(url, key, wanted, store))
    }

    fn deregister_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        let key = Self::url_key(url);
        if let Some((_, name)) = scoped_parts(url.scheme()) {
            return self
                .scoped_routes
                .remove_if(name, |_, active| active.key == key)
                .map(|(_, active)| active.store)
                .ok_or_else(|| missing_dataset_store(url));
        }
        // Hold the configs entry while updating the inner store so the lock
        // order matches `register_store` / `register_built_store`.
        let entry = self.configs.entry(key);
        let store = self.inner.deregister_store(&Self::slot(url))?;
        if let Entry::Occupied(occupied) = entry {
            occupied.remove();
        }
        Ok(store)
    }
}

/// The URL for an error message: without its fragment, query and password, which can hold
/// the store's credentials.
fn shown_url(url: &Url) -> Url {
    redacted_source_url(url)
}

/// True when the fragment sets `allow_http` to false, after the same form
/// decoding the registry uses to build the store. A missing key is not a refusal.
fn plaintext_is_forbidden(url: &Url) -> datafusion::error::Result<bool> {
    let params: HashMap<String, String> = parse(url.fragment().unwrap_or_default().as_bytes())
        .into_owned()
        .collect();
    let Some(value) = params.get("allow_http") else {
        return Ok(false);
    };
    let allowed = value.parse::<bool>().map_err(|_| {
        DataFusionError::Configuration(format!("{value} is not a valid boolean for `allow_http`"))
    })?;
    Ok(!allowed)
}

impl SpiceObjectStoreRegistry {
    /// Keep a store this origin already has. Build a plaintext one only when
    /// the origin has no fragment-built or externally registered store.
    ///
    /// A SQL `http://` URL asks for `allow_http=true` and nothing else.
    /// Replacing a dataset store with that URL would drop credentials and
    /// timeouts already configured for the origin. A bare HTTPS-only entry
    /// cannot fetch the URL, so that entry is replaced. An explicit
    /// `allow_http=false` is refused here, before a lookup: the listing table
    /// passes the fragment through, and building that URL would replace the
    /// configured store.
    ///
    /// # Errors
    ///
    /// Returns a plan error when the fragment sets `allow_http` to false, a
    /// configuration error when that value is not a boolean, or the store
    /// builder's error when this origin has no store yet and one cannot be
    /// created.
    pub fn ensure_plaintext_http_store(
        &self,
        url: &Url,
    ) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        if plaintext_is_forbidden(url)? {
            let shown = ssrf::url_table_target(url).unwrap_or_else(|| url.clone());
            let host = &shown[url::Position::BeforeHost..url::Position::AfterPort];
            return Err(DataFusionError::Plan(format!(
                "Failed to read '{}://{host}{}'. `allow_http` is false, so this plaintext address is not fetched.",
                shown.scheme(),
                shown.path(),
            )));
        }
        let key = Self::url_key(url);
        if let Some(config) = self.configs.get(&key)
            && matches!(
                config.value(),
                StoreConfig::Fragment(_) | StoreConfig::External
            )
            && let Ok(store) = self.inner.get_store(&Self::slot(url))
        {
            return Ok(store);
        }
        self.get_store(url)
    }

    fn should_reuse_cached(&self, key: &str, wanted: &StoreConfig) -> bool {
        self.configs
            .get(key)
            .is_some_and(|config| match (config.value(), wanted) {
                (StoreConfig::External, _) | (StoreConfig::Bare, StoreConfig::Bare) => true,
                (StoreConfig::Fragment(cached), StoreConfig::Fragment(wanted_hash)) => {
                    cached == wanted_hash
                }
                _ => false,
            })
    }

    #[cfg(test)]
    fn store_config_for(&self, url: &Url) -> Option<StoreConfig> {
        self.configs
            .get(&Self::url_key(url))
            .map(|c| c.value().clone())
    }

    /// Register a freshly built store under `key`, unless another thread already
    /// installed a reusable entry while we were building.
    fn register_built_store(
        &self,
        url: &Url,
        key: String,
        config: StoreConfig,
        store: Arc<dyn ObjectStore>,
    ) -> Arc<dyn ObjectStore> {
        let entry = self.configs.entry(key);
        if let Entry::Occupied(occupied) = &entry {
            match (occupied.get(), &config) {
                // Deliberate external registration always wins.
                (StoreConfig::External, _) => {
                    if let Ok(existing) = self.inner.get_store(&Self::slot(url)) {
                        return existing;
                    }
                    // External marker without a store — do not clobber the marker
                    // with a fragment-built store.
                    return store;
                }
                // Identical fingerprint: reuse or re-install after a store-map miss.
                (StoreConfig::Bare, StoreConfig::Bare)
                | (StoreConfig::Fragment(_), StoreConfig::Fragment(_))
                    if occupied.get() == &config =>
                {
                    if let Ok(existing) = self.inner.get_store(&Self::slot(url)) {
                        return existing;
                    }
                    // Fall through to re-register the same fingerprint.
                }
                // Bare must never evict a configured fingerprint.
                (StoreConfig::Fragment(_), StoreConfig::Bare) => {
                    if let Ok(existing) = self.inner.get_store(&Self::slot(url)) {
                        return existing;
                    }
                    return store;
                }
                // Different fragment (or External wanted): overwrite below.
                _ => {}
            }
        }
        self.inner
            .register_store(&Self::slot(url), Arc::clone(&store));
        entry.insert(config);
        store
    }
}

// This method uses unwrap_or_default, however it should never fail on the initialization. See
// RuntimeEnv::default()
/// A `DataFusion` runtime whose object-store registry is `registry`.
#[must_use]
pub fn runtime_env_with_registry(registry: Arc<SpiceObjectStoreRegistry>) -> Arc<RuntimeEnv> {
    match RuntimeEnvBuilder::default()
        .with_object_store_registry(registry)
        .build_arc()
    {
        Ok(runtime_env) => runtime_env,
        Err(e) => {
            unreachable!("Tests ensure this should never fail: {e}");
        }
    }
}

#[must_use]
pub fn default_runtime_env(io_runtime: Handle) -> Arc<RuntimeEnv> {
    runtime_env_with_registry(Arc::new(SpiceObjectStoreRegistry::new(io_runtime)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serves 404 to every request on a loopback port and records each request's
    /// `Authorization` header.
    async fn header_recording_server() -> (Url, Arc<Mutex<Vec<Option<String>>>>) {
        use axum::{Router, body::Body, extract::State, http::Request, response::Response};

        async fn handler(
            State(seen): State<Arc<Mutex<Vec<Option<String>>>>>,
            request: Request<Body>,
        ) -> Response<Body> {
            let authorization = request
                .headers()
                .get(AUTHORIZATION)
                .map(|value| value.to_str().unwrap_or_default().to_string());
            seen.lock()
                .expect("the request log is not poisoned")
                .push(authorization);
            Response::builder()
                .status(404)
                .body(Body::empty())
                .expect("a 404 response builds")
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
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
        (
            Url::parse(&format!("http://{address}/")).expect("valid URL"),
            seen,
        )
    }

    async fn head_through_registry(url: &Url) -> String {
        use object_store::ObjectStoreExt;

        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .get_store(url)
            .expect("the registry builds an HTTP store");
        store
            .head(&object_store::path::Path::from("items.csv"))
            .await
            .expect_err("the server answers 404")
            .to_string()
    }

    #[tokio::test]
    async fn s3_store_wraps_errors_for_redaction() {
        let url = Url::parse("s3://spice-datasets-gjezag77s0hu/tpch/nation/#auth=public")
            .expect("valid URL");
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .get_store(&url)
            .expect("a public S3 store builds without credentials");
        assert!(
            format!("{store:?}").contains("RedactedErrors"),
            "S3 store must wrap errors so they are redacted: {store:?}"
        );
    }

    #[tokio::test]
    async fn an_unsupported_store_error_leaves_out_the_url_credentials() {
        let url = Url::parse(
            "s3a://user:url-password@bucket/tables/t/?sig=query-secret#key=AKIAEXAMPLE&secret=fragment-secret",
        )
        .expect("valid URL");
        let err = SpiceObjectStoreRegistry::new(Handle::current())
            .get_store(&url)
            .expect_err("the registry has no s3a store")
            .to_string();
        assert!(
            err.ends_with("No object store available for: s3a://user@bucket/tables/t/"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn http_store_sends_a_stored_credential_only_to_its_origin() {
        let (origin, origin_seen) = header_recording_server().await;
        let (other, other_seen) = header_recording_server().await;
        let token = http_auth::register(
            &origin,
            "registry_user",
            secrecy::SecretString::from("registry-pass"),
        );
        let with_token = |base: &Url| {
            let mut url = base.join("items.csv").expect("valid path");
            url.set_fragment(Some(&format!(
                "allow_http=true&{}={token}",
                http_auth::FRAGMENT_KEY
            )));
            url
        };

        let origin_error = head_through_registry(&with_token(&origin)).await;
        let other_error = head_through_registry(&with_token(&other)).await;

        assert_eq!(
            origin_seen.lock().expect("not poisoned").as_slice(),
            [Some(
                "Basic cmVnaXN0cnlfdXNlcjpyZWdpc3RyeS1wYXNz".to_string()
            )]
        );
        assert_eq!(other_seen.lock().expect("not poisoned").as_slice(), [None]);
        for error in [origin_error, other_error] {
            assert!(
                !error.contains("registry-pass") && !error.contains(&token),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn http_store_without_allow_http_does_not_connect() {
        use object_store::ObjectStoreExt;

        let (origin, seen) = header_recording_server().await;
        let url = origin.join("items.csv").expect("valid path");
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .get_store(&url)
            .expect("the registry builds an HTTP store");
        let err = store
            .head(&object_store::path::Path::from("items.csv"))
            .await
            .expect_err("plaintext is refused without allow_http")
            .to_string();
        assert!(
            seen.lock().expect("not poisoned").is_empty(),
            "the store fetched {url} without allow_http: {err}"
        );
        assert!(
            err.contains("builder error") || err.to_ascii_lowercase().contains("scheme"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn http_redirect_is_followed_only_when_allow_http_is_set() {
        use axum::{Router, body::Body, http::Request, response::Response};
        use object_store::ObjectStoreExt;

        // One origin that redirects `/items.csv` to `/secret` on itself, so the redirect stays
        // on the dataset's origin and only `allow_http` decides whether it is followed.
        let origin_seen = Arc::new(Mutex::new(Vec::new()));
        let target_seen = Arc::new(Mutex::new(Vec::new()));
        let (origin_log, target_log) = (Arc::clone(&origin_seen), Arc::clone(&target_seen));
        let origin = Router::new().fallback(axum::routing::any(move |request: Request<Body>| {
            let (origin_log, target_log) = (Arc::clone(&origin_log), Arc::clone(&target_log));
            async move {
                let path = request.uri().path().to_string();
                if path == "/secret" {
                    target_log
                        .lock()
                        .expect("the request log is not poisoned")
                        .push(path);
                    return Response::builder()
                        .status(404)
                        .body(Body::empty())
                        .expect("a 404 response builds");
                }
                origin_log
                    .lock()
                    .expect("the request log is not poisoned")
                    .push(path);
                Response::builder()
                    .status(302)
                    .header("location", "/secret")
                    .body(Body::empty())
                    .expect("a redirect response builds")
            }
        }));
        let origin_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the redirect origin binds");
        let origin_addr = origin_listener
            .local_addr()
            .expect("the redirect origin has an address");
        tokio::spawn(async move {
            let _ = axum::serve(origin_listener, origin).await;
        });

        let mut blocked =
            Url::parse(&format!("http://{origin_addr}/items.csv")).expect("valid URL");
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .get_store(&blocked)
            .expect("the registry builds an HTTP store");
        let blocked_err = store
            .head(&object_store::path::Path::from("items.csv"))
            .await
            .expect_err("plaintext is refused")
            .to_string();
        assert!(
            origin_seen.lock().expect("not poisoned").is_empty(),
            "refused store still connected: {blocked_err}"
        );
        assert!(
            target_seen.lock().expect("not poisoned").is_empty(),
            "refused store followed the redirect: {blocked_err}"
        );

        blocked.set_fragment(Some("allow_http=true"));
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .get_store(&blocked)
            .expect("allow_http builds an HTTP store");
        let _ = store
            .head(&object_store::path::Path::from("items.csv"))
            .await
            .expect_err("the redirect target answers 404");
        assert_eq!(
            origin_seen.lock().expect("not poisoned").as_slice(),
            ["/items.csv"]
        );
        assert_eq!(
            target_seen.lock().expect("not poisoned").as_slice(),
            ["/secret"],
            "allow_http follows an http redirect"
        );
    }

    #[tokio::test]
    async fn http_store_errors_do_not_show_url_user_information() {
        let (origin, seen) = header_recording_server().await;
        let mut url = origin.join("items.csv").expect("valid path");
        url.set_username("url_user").expect("http URL takes a user");
        url.set_password(Some("url-pass"))
            .expect("http URL takes a password");
        url.set_fragment(Some("allow_http=true"));

        let error = head_through_registry(&url).await;

        assert!(!error.contains("url-pass"), "{error}");
        assert!(
            error.contains(&format!("HEAD {origin}items.csv")),
            "{error}"
        );
        assert_eq!(seen.lock().expect("not poisoned").as_slice(), [None]);
    }

    /// A loopback origin that redirects every request to a loopback target serving a CSV body;
    /// returns the origin URL, with `allow_http=true` set the way an `http` dataset or URL table
    /// sets it, and the number of requests the target received.
    async fn redirect_to_loopback_target() -> (Url, Arc<std::sync::atomic::AtomicUsize>) {
        redirect_to_loopback_target_named("127.0.0.1").await
    }

    /// As [`redirect_to_loopback_target`], with the redirect naming the target as `target_host`.
    async fn redirect_to_loopback_target_named(
        target_host: &'static str,
    ) -> (Url, Arc<std::sync::atomic::AtomicUsize>) {
        use axum::{Router, http::StatusCode, response::IntoResponse};
        use std::sync::atomic::{AtomicUsize, Ordering};

        async fn serve(router: Router) -> std::net::SocketAddr {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("the server binds a loopback port");
            let address = listener.local_addr().expect("the server has an address");
            tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            });
            address
        }

        let target_hits = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&target_hits);
        let target = serve(Router::new().fallback(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async { "id\n1\n" }
        }))
        .await;
        let location = format!("http://{target_host}:{}/items.csv", target.port());
        let origin =
            serve(
                Router::new().fallback(move || {
                    let location = location.clone();
                    async move {
                        (StatusCode::FOUND, [(http::header::LOCATION, location)]).into_response()
                    }
                }),
            )
            .await;
        (
            Url::parse(&format!("http://{origin}/#allow_http=true")).expect("valid URL"),
            target_hits,
        )
    }

    async fn get_items(store: &Arc<dyn ObjectStore>) -> object_store::Result<String> {
        use object_store::ObjectStoreExt;

        let bytes = store
            .get(&object_store::path::Path::from("items.csv"))
            .await?
            .bytes()
            .await?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    fn url_table_store_url(target: &Url) -> Url {
        Url::parse(&format!("{}{target}", ssrf::URL_TABLE_SCHEME_PREFIX))
            .expect("valid URL table store URL")
    }

    #[tokio::test]
    async fn url_table_store_refuses_a_redirect_to_an_internal_address() {
        use std::sync::atomic::Ordering;

        let (origin, target_hits) = redirect_to_loopback_target().await;
        // The origin is an IP literal, which the guard does not resolve, so only the redirect
        // check stands between the request and the loopback target.
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .prepare_https_object_store(&origin, Some(ssrf::url_table_destination_guard()))
            .expect("the guarded store builds");

        let error = get_items(&store)
            .await
            .expect_err("the redirect is refused")
            .to_string();

        assert!(
            error.contains("Refused to connect to http://127.0.0.1:")
                && error.contains(
                    "URL tables cannot read from private, loopback, or link-local addresses, including a proxy host that resolves to one. If this runtime intentionally queries an internal HTTP endpoint or uses a private proxy, set SPICE_URL_TABLE_ALLOW_PRIVATE_HOSTS=true"
                ),
            "{error}"
        );
        assert_eq!(target_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn url_table_store_follows_redirects_when_private_hosts_are_allowed() {
        use std::sync::atomic::Ordering;

        let (origin, target_hits) = redirect_to_loopback_target().await;
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .prepare_url_table_http_object_store(&origin, true)
            .expect("the store builds");

        assert_eq!(
            get_items(&store).await.expect("the redirect is followed"),
            "id\n1\n"
        );
        assert_eq!(target_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn url_table_store_refuses_an_internal_origin() {
        let (origin, _) = redirect_to_loopback_target().await;
        let error = SpiceObjectStoreRegistry::new(Handle::current())
            .prepare_url_table_http_object_store(&origin, false)
            .expect_err("a loopback origin is refused")
            .to_string();

        let origin = &origin[..url::Position::BeforePath];
        assert_eq!(
            error,
            format!(
                "Error during planning: URL table {origin:?} targets a private, loopback, or link-local address, which is not allowed for SSRF protection. If this runtime intentionally queries an internal HTTP endpoint, set SPICE_URL_TABLE_ALLOW_PRIVATE_HOSTS=true."
            )
        );
    }

    /// A dataset's HTTP store for a host must not be served to a URL table for the same host,
    /// and the dataset's store follows a redirect that stays on its own origin.
    #[tokio::test]
    async fn url_table_and_dataset_stores_for_one_host_are_separate() {
        let origin = same_host_redirecting_origin("127.0.0.1").await;
        let registry = SpiceObjectStoreRegistry::new(Handle::current());

        let dataset_store = registry
            .get_store(&origin)
            .expect("the dataset store builds");
        assert_eq!(
            get_items(&dataset_store)
                .await
                .expect("a dataset store reads its own loopback origin, redirect included"),
            "id\n1\n"
        );

        assert!(
            !ssrf::allow_private_hosts(),
            "this test needs {} unset",
            ssrf::ALLOW_PRIVATE_HOSTS_ENV
        );
        let error = registry
            .get_store(&url_table_store_url(&origin))
            .expect_err("the URL table store for a loopback origin is refused")
            .to_string();
        assert!(
            error.contains("targets a private, loopback, or link-local address"),
            "{error}"
        );
    }

    /// A loopback origin that serves a CSV body at `/moved/items.csv` and redirects every other
    /// path there; returns the origin as a dataset URL on `host`.
    async fn same_host_redirecting_origin(host: &str) -> Url {
        use axum::{Router, http::StatusCode, response::IntoResponse, routing::get};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the server binds a loopback port");
        let port = listener
            .local_addr()
            .expect("the server has an address")
            .port();
        let router = Router::new()
            .route("/moved/items.csv", get(|| async { "id\n1\n" }))
            .fallback(|| async {
                (
                    StatusCode::FOUND,
                    [(http::header::LOCATION, "/moved/items.csv")],
                )
                    .into_response()
            });
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Url::parse(&format!("http://{host}:{port}/#allow_http=true")).expect("valid URL")
    }

    /// A dataset on a loopback host still loads, including through a redirect that stays on
    /// that host.
    #[tokio::test]
    async fn dataset_store_reads_its_own_loopback_host() {
        for host in ["127.0.0.1", "localhost"] {
            let origin = same_host_redirecting_origin(host).await;
            let store = SpiceObjectStoreRegistry::new(Handle::current())
                .prepare_dataset_http_object_store(&origin, false)
                .expect("the dataset store builds");
            assert_eq!(
                get_items(&store)
                    .await
                    .unwrap_or_else(|e| panic!("a dataset on {host} loads: {e}")),
                "id\n1\n"
            );
        }
    }

    /// A dataset whose origin redirects to another host that is internal is refused before the
    /// redirect target is reached, whether that host is an address or a name that resolves to
    /// one.
    #[tokio::test]
    async fn dataset_store_refuses_a_redirect_to_another_internal_host() {
        use std::sync::atomic::Ordering;

        // The origin is reached as `localhost` and redirects to the `127.0.0.1` address.
        let (origin, target_hits) = redirect_to_loopback_target().await;
        let mut origin_by_name = origin.clone();
        origin_by_name
            .set_host(Some("localhost"))
            .expect("http URL takes a host");
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .prepare_dataset_http_object_store(&origin_by_name, false)
            .expect("the dataset store builds");
        let error = get_items(&store)
            .await
            .expect_err("the redirect is refused")
            .to_string();
        assert!(
            error.contains("Refused to connect to http://127.0.0.1:")
                && error.contains("the HTTPS data connector does not follow a redirect to a private, loopback, or link-local address"),
            "{error}"
        );
        assert_eq!(target_hits.load(Ordering::SeqCst), 0);

        // The origin redirects to `localhost.`, a name only the resolver finds internal.
        let (origin, target_hits) = redirect_to_loopback_target_named("localhost.").await;
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .prepare_dataset_http_object_store(&origin, false)
            .expect("the dataset store builds");
        let error = get_items(&store)
            .await
            .expect_err("the redirect is refused")
            .to_string();
        assert!(
            error.contains("Refused to connect to localhost")
                && error.contains("the HTTPS data connector does not follow a redirect to a private, loopback, or link-local address"),
            "{error}"
        );
        assert_eq!(target_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn dataset_store_follows_a_redirect_to_another_internal_host_when_private_hosts_are_allowed()
     {
        use std::sync::atomic::Ordering;

        let (origin, target_hits) = redirect_to_loopback_target().await;
        let mut origin_by_name = origin.clone();
        origin_by_name
            .set_host(Some("localhost"))
            .expect("http URL takes a host");
        let store = SpiceObjectStoreRegistry::new(Handle::current())
            .prepare_dataset_http_object_store(&origin_by_name, true)
            .expect("the dataset store builds");

        assert_eq!(
            get_items(&store).await.expect("the redirect is followed"),
            "id\n1\n"
        );
        assert_eq!(target_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_default_runtime_env() {
        let _ = default_runtime_env(Handle::current());
    }

    #[test]
    fn test_parse_s3_url_style_not_set_returns_none() {
        let params = HashMap::new();
        assert_eq!(
            SpiceObjectStoreRegistry::parse_s3_url_style(&params).ok(),
            Some(None)
        );
    }

    #[test]
    fn test_parse_s3_url_style_path() {
        let params = HashMap::from([("url_style".to_string(), "path".to_string())]);
        assert_eq!(
            SpiceObjectStoreRegistry::parse_s3_url_style(&params).ok(),
            Some(Some(S3UrlStyle::Path))
        );
    }

    #[test]
    fn test_parse_s3_url_style_vhost() {
        let params = HashMap::from([("url_style".to_string(), "vhost".to_string())]);
        assert_eq!(
            SpiceObjectStoreRegistry::parse_s3_url_style(&params).ok(),
            Some(Some(S3UrlStyle::VirtualHosted))
        );
    }

    #[test]
    fn test_parse_s3_url_style_invalid_value() {
        let params = HashMap::from([("url_style".to_string(), "invalid".to_string())]);
        let err = SpiceObjectStoreRegistry::parse_s3_url_style(&params)
            .expect_err("invalid url_style should error");
        assert!(
            matches!(
                &err,
                DataFusionError::Configuration(message)
                    if message == "invalid is not a valid value for url_style"
            ),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn test_default_aws_url_style_plain_bucket_is_vhost() {
        assert_eq!(
            SpiceObjectStoreRegistry::default_aws_url_style("my-bucket"),
            S3UrlStyle::VirtualHosted
        );
    }

    #[test]
    fn test_default_aws_url_style_dotted_bucket_falls_back_to_path() {
        // A dotted bucket name cannot use virtual-hosted style over HTTPS on
        // standard AWS (wildcard TLS cert matches a single label only), so it
        // must default to path style.
        assert_eq!(
            SpiceObjectStoreRegistry::default_aws_url_style(
                "com.twilio.dev.us-east-1.amazonaws.com"
            ),
            S3UrlStyle::Path
        );
        assert_eq!(
            SpiceObjectStoreRegistry::default_aws_url_style("a.b"),
            S3UrlStyle::Path
        );
    }

    #[test]
    fn test_endpoint_for_s3_url_style_path_keeps_endpoint() {
        let endpoint = SpiceObjectStoreRegistry::endpoint_for_s3_url_style(
            "https://t3.storage.dev",
            "spice-datasets-gjezag77s0hu",
            S3UrlStyle::Path,
        )
        .expect("path-style endpoint should parse");

        assert_eq!(endpoint, "https://t3.storage.dev");
    }

    #[test]
    fn test_endpoint_for_s3_url_style_vhost_adds_bucket_prefix() {
        let endpoint = SpiceObjectStoreRegistry::endpoint_for_s3_url_style(
            "https://t3.storage.dev",
            "spice-datasets-gjezag77s0hu",
            S3UrlStyle::VirtualHosted,
        )
        .expect("virtual-hosted endpoint should parse");

        assert_eq!(
            endpoint,
            "https://spice-datasets-gjezag77s0hu.t3.storage.dev"
        );
    }

    #[test]
    fn test_endpoint_for_s3_url_style_vhost_always_prepends_bucket() {
        // Even when bucket name matches the start of the host, always prepend.
        let endpoint = SpiceObjectStoreRegistry::endpoint_for_s3_url_style(
            "https://spice-datasets-gjezag77s0hu.t3.storage.dev",
            "spice-datasets-gjezag77s0hu",
            S3UrlStyle::VirtualHosted,
        )
        .expect("virtual-hosted endpoint should parse");

        assert_eq!(
            endpoint,
            "https://spice-datasets-gjezag77s0hu.spice-datasets-gjezag77s0hu.t3.storage.dev"
        );
    }

    #[test]
    fn test_endpoint_for_s3_url_style_vhost_with_port_preserves_port() {
        let endpoint = SpiceObjectStoreRegistry::endpoint_for_s3_url_style(
            "http://minio:9000",
            "bucket",
            S3UrlStyle::VirtualHosted,
        )
        .expect("virtual-hosted endpoint with port should parse");

        assert_eq!(endpoint, "http://bucket.minio:9000");
    }

    #[test]
    fn test_endpoint_for_s3_url_style_vhost_bucket_matches_host_prefix() {
        // Bucket "t3" with endpoint "t3.storage.dev" — must still prepend.
        let endpoint = SpiceObjectStoreRegistry::endpoint_for_s3_url_style(
            "https://t3.storage.dev",
            "t3",
            S3UrlStyle::VirtualHosted,
        )
        .expect("virtual-hosted endpoint should parse");

        assert_eq!(endpoint, "https://t3.t3.storage.dev");
    }

    #[test]
    fn test_endpoint_is_ip() {
        assert!(SpiceObjectStoreRegistry::endpoint_is_ip(
            "http://192.168.1.100:9000"
        ));
        assert!(SpiceObjectStoreRegistry::endpoint_is_ip(
            "http://127.0.0.1:9000"
        ));
        assert!(!SpiceObjectStoreRegistry::endpoint_is_ip(
            "https://t3.storage.dev"
        ));
        assert!(!SpiceObjectStoreRegistry::endpoint_is_ip(
            "http://minio:9000"
        ));
    }

    fn s3_url(bucket: &str, fragment: Option<&str>) -> Url {
        let mut url = Url::parse(&format!("s3://{bucket}")).expect("valid s3 url");
        if let Some(fragment) = fragment {
            url.set_fragment(Some(fragment));
        }
        url
    }

    /// Public-auth fragment so builds don't need AWS credentials / SDK config.
    fn region_fragment(region: &str) -> String {
        format!("region={region}&auth=public")
    }

    #[tokio::test]
    async fn test_poison_then_repair_replaces_env_default_store() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let bare = s3_url("poison-repair-bucket", None);
        let configured = s3_url("poison-repair-bucket", Some(&region_fragment("us-west-2")));

        let poisoned = registry
            .get_store(&bare)
            .expect("bare lookup should build env-default store");
        let repaired = registry
            .get_store(&configured)
            .expect("fragment lookup should rebuild with region");

        assert!(
            !Arc::ptr_eq(&poisoned, &repaired),
            "configured lookup must replace the poisoned store"
        );
        assert_eq!(
            registry.store_config_for(&configured),
            Some(StoreConfig::from_fragment(&region_fragment("us-west-2"))),
            "repair must record the configured fragment fingerprint"
        );

        let bare_after = registry
            .get_store(&bare)
            .expect("bare lookup after repair should hit cache");
        assert!(
            Arc::ptr_eq(&repaired, &bare_after),
            "bare lookup must return the repaired store"
        );
        assert_eq!(
            registry.store_config_for(&bare),
            Some(StoreConfig::from_fragment(&region_fragment("us-west-2"))),
            "bare lookup after repair must keep the configured fingerprint"
        );
    }

    #[tokio::test]
    async fn test_identical_fragment_is_idempotent() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let fragment = region_fragment("us-west-2");
        let url = s3_url("idempotent-bucket", Some(&fragment));

        let first = registry.get_store(&url).expect("first get_store");
        let second = registry.get_store(&url).expect("second get_store");
        assert!(
            Arc::ptr_eq(&first, &second),
            "identical fragment must reuse the cached Arc"
        );
    }

    /// The scan finds its store by the URL without the fragment, so each container needs a slot
    /// of its own: with one slot, the second dataset would read the first one's container.
    #[tokio::test]
    async fn containers_of_one_azure_account_have_separate_stores() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let url = |container: &str, scheme: &str, fragment: &str| {
            Url::parse(&format!(
                "{scheme}://{container}@acct.dfs.core.windows.net/data/{fragment}"
            ))
            .expect("valid URL")
        };
        let fragment = "#account=acct&access_key=ZHVtbXlrZXk%3D";
        for scheme in ["abfs", "abfss"] {
            for container in ["sales", "hr"] {
                registry
                    .get_store(&url(container, scheme, fragment))
                    .expect("the dataset's store builds");
            }
            for container in ["sales", "hr"] {
                let scanned = registry
                    .get_store(&url(container, scheme, ""))
                    .expect("the scan finds the store");
                assert_eq!(
                    scanned.to_string(),
                    format!("MicrosoftAzure {{ account: acct, container: {container} }}")
                );
                let planned = registry
                    .get_store(&url(container, scheme, fragment))
                    .expect("the store is still registered");
                assert!(Arc::ptr_eq(&scanned, &planned), "{scheme}: {container}");
            }
        }
        registry
            .deregister_store(&url("sales", "abfs", ""))
            .expect("the store is registered");
        let kept = registry
            .get_store(&url("hr", "abfs", ""))
            .expect("the other container keeps its store");
        assert_eq!(
            kept.to_string(),
            "MicrosoftAzure { account: acct, container: hr }"
        );
    }

    #[tokio::test]
    async fn same_bucket_keeps_each_datasets_store() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let mut first = s3_url("shared-bucket", Some(&region_fragment("us-west-2")));
        let mut second = s3_url("shared-bucket", Some(&region_fragment("eu-central-1")));
        first
            .set_scheme("s3+spice-5b2262617265222c2261225d-aa")
            .expect("first scoped scheme");
        second
            .set_scheme("s3+spice-5b2262617265222c2262225d-aa")
            .expect("second scoped scheme");
        let first_store = registry.get_store(&first).expect("first dataset store");
        let second_store = registry.get_store(&second).expect("second dataset store");
        assert!(!Arc::ptr_eq(&first_store, &second_store));
        first.set_fragment(None);
        second.set_fragment(None);
        assert!(Arc::ptr_eq(
            &first_store,
            &registry.get_store(&first).expect("first execution store")
        ));
        assert!(Arc::ptr_eq(
            &second_store,
            &registry.get_store(&second).expect("second execution store")
        ));
        assert_eq!(scoped_dataset_name(first.scheme()).as_deref(), Some("a"));
        assert_eq!(scoped_dataset_name(second.scheme()).as_deref(), Some("b"));
    }

    #[test]
    fn scoped_url_diagnostics_hide_the_internal_key_and_credentials() {
        let scoped = Url::parse(
            "s3+spice-5b2262617265222c2261225d-aa://user:password@bucket/rows/?token=secret#key=secret",
        )
        .expect("scoped S3 URL");
        assert_eq!(
            redacted_source_url(&scoped).as_str(),
            "s3://user@bucket/rows/"
        );
    }

    #[tokio::test]
    async fn a_late_provider_cannot_restore_rotated_settings() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let mut original = s3_url(
            "shared-bucket",
            Some("region=us-west-2&auth=key&key=original&secret=first"),
        );
        original
            .set_scheme("s3+spice-5b2262617265222c2261225d-aa")
            .expect("scoped key");
        let mut rotated = original.clone();
        rotated.set_fragment(Some("region=us-west-2&auth=key&key=rotated&secret=second"));
        let first = registry.get_store(&original).expect("first client");
        let replacement = registry.build_store(&rotated).expect("rotated client");
        registry.register_store(&rotated, Arc::clone(&replacement));
        assert!(!Arc::ptr_eq(&first, &replacement));
        let error = registry
            .get_store(&original)
            .expect_err("stale credentials cannot restore an old binding");
        assert!(error.to_string().contains("Failed to read dataset 'a'"));
        rotated.set_fragment(None);
        assert!(Arc::ptr_eq(
            &registry.get_store(&rotated).expect("active binding"),
            &replacement
        ));
    }

    #[tokio::test]
    async fn reload_retires_the_old_route_without_invalidating_open_readers() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let mut previous = s3_url("shared-bucket", Some(&region_fragment("us-west-2")));
        previous
            .set_scheme("s3+spice-5b2262617265222c2261225d-aa")
            .expect("first route");
        let reader = registry.get_store(&previous).expect("original client");
        let weak = Arc::downgrade(&reader);
        let mut replacement = s3_url("shared-bucket", Some(&region_fragment("eu-central-1")));
        replacement
            .set_scheme("s3+spice-5b2262617265222c2261225d-bb")
            .expect("new route");
        let new = registry
            .build_store(&replacement)
            .expect("replacement client");
        registry.register_store(&replacement, Arc::clone(&new));
        let stale = registry
            .get_store(&previous)
            .expect_err("a stale provider cannot rebind a retired route");
        assert!(stale.to_string().contains("Failed to read dataset 'a'"));
        previous.set_fragment(None);
        replacement.set_fragment(None);
        let error = registry
            .get_store(&previous)
            .expect_err("old route must fail closed");
        assert!(error.to_string().contains("Failed to read dataset 'a'"));
        assert!(!Arc::ptr_eq(&reader, &new));
        assert!(Arc::ptr_eq(
            &new,
            &registry.get_store(&replacement).expect("active route")
        ));
        drop(reader);
        assert!(
            weak.upgrade().is_none(),
            "the retired client must be released"
        );
    }

    #[tokio::test]
    async fn bare_and_scoped_stores_can_share_a_bucket() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let bare = s3_url("shared-bucket", None);
        let bare_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        registry.register_store(&bare, Arc::clone(&bare_store));
        let fragment = region_fragment("us-west-2");
        let mut first = s3_url("shared-bucket", Some(&fragment));
        let mut second = first.clone();
        first
            .set_scheme("s3+spice-5b2262617265222c2261225d-aa")
            .expect("first key");
        second
            .set_scheme("s3+spice-5b2262617265222c2262225d-aa")
            .expect("second key");
        registry.get_store(&first).expect("first dataset store");
        registry.get_store(&second).expect("second dataset store");
        assert!(Arc::ptr_eq(
            &bare_store,
            &registry
                .get_store(&bare)
                .expect("bare store alongside scoped stores")
        ));
        assert!(Arc::ptr_eq(
            &registry.get_store(&first).expect("first scoped store"),
            &registry.get_store(&second).expect("second scoped store")
        ));
        assert!(!Arc::ptr_eq(
            &bare_store,
            &registry.get_store(&first).expect("first scoped store")
        ));
    }

    #[tokio::test]
    async fn test_config_change_rebuilds_store() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let west = s3_url("config-change-bucket", Some(&region_fragment("us-west-2")));
        let eu = s3_url(
            "config-change-bucket",
            Some(&region_fragment("eu-central-1")),
        );

        let first = registry.get_store(&west).expect("us-west-2 store");
        let second = registry.get_store(&eu).expect("eu-central-1 store");
        assert!(
            !Arc::ptr_eq(&first, &second),
            "different fragment must rebuild"
        );
        assert_eq!(
            registry.store_config_for(&eu),
            Some(StoreConfig::from_fragment(&region_fragment("eu-central-1"))),
            "config change must update the fragment fingerprint"
        );

        let bare = registry
            .get_store(&s3_url("config-change-bucket", None))
            .expect("bare follows latest");
        assert!(
            Arc::ptr_eq(&second, &bare),
            "bare lookup must follow the latest configured store"
        );
        assert_eq!(
            registry.store_config_for(&s3_url("config-change-bucket", None)),
            Some(StoreConfig::from_fragment(&region_fragment("eu-central-1"))),
            "bare lookup must keep the latest configured fingerprint"
        );
    }

    #[tokio::test]
    async fn test_external_registration_is_not_clobbered() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let bare = s3_url("external-bucket", None);
        let custom: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());

        registry.register_store(&bare, Arc::clone(&custom));

        let configured = s3_url("external-bucket", Some(&region_fragment("us-west-2")));
        let got = registry
            .get_store(&configured)
            .expect("fragment lookup after external register");
        assert!(
            Arc::ptr_eq(&custom, &got),
            "external registration must win over fragment rebuild"
        );
    }

    #[tokio::test]
    async fn test_deregister_clears_config_fingerprint() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let configured = s3_url("deregister-bucket", Some(&region_fragment("us-west-2")));
        let configured_store = registry.get_store(&configured).expect("configured store");
        assert_eq!(
            registry.store_config_for(&configured),
            Some(StoreConfig::from_fragment(&region_fragment("us-west-2"))),
            "precondition: configured fingerprint is recorded"
        );

        registry
            .deregister_store(&configured)
            .expect("deregister should succeed");

        assert!(
            registry.store_config_for(&configured).is_none(),
            "deregister must clear the configs fingerprint"
        );

        let bare = s3_url("deregister-bucket", None);
        let rebuilt = registry
            .get_store(&bare)
            .expect("bare lookup after deregister rebuilds from env");
        assert!(
            !Arc::ptr_eq(&configured_store, &rebuilt),
            "deregister must clear the fingerprint so bare rebuilds"
        );
        assert_eq!(
            registry.store_config_for(&bare),
            Some(StoreConfig::Bare),
            "bare rebuild after deregister must record empty fragment fingerprint"
        );
    }

    #[tokio::test]
    async fn test_bare_lookup_does_not_evict_configured_store() {
        let registry = SpiceObjectStoreRegistry::new(Handle::current());
        let configured = s3_url("no-evict-bucket", Some(&region_fragment("eu-west-1")));
        let configured_store = registry.get_store(&configured).expect("configured store");

        // A second bare miss path (inner already populated) must keep the
        // configured Arc and fingerprint.
        let bare = s3_url("no-evict-bucket", None);
        let bare_store = registry.get_store(&bare).expect("bare after configured");
        assert!(
            Arc::ptr_eq(&configured_store, &bare_store),
            "bare lookup must not replace a configured store"
        );
        assert_eq!(
            registry.store_config_for(&bare),
            Some(StoreConfig::from_fragment(&region_fragment("eu-west-1"))),
            "configured fingerprint must remain after bare lookup"
        );
    }

    #[cfg(feature = "smb")]
    mod smb_tests {
        use super::*;

        /// Not a real secret; bound to a `const` so `CodeQL` does not flag it.
        const TEST_PASSWORD: &str = "fixture-only-not-a-secret";

        fn smb_url(authority: &str, extra_params: &[(&str, &str)]) -> Url {
            let mut fragment = url::form_urlencoded::Serializer::new(String::new());
            fragment.append_pair("user", "user");
            fragment.append_pair("pass", TEST_PASSWORD);
            fragment.extend_pairs(extra_params);
            Url::parse(&format!(
                "smb://{authority}/share/data.csv#{}",
                fragment.finish()
            ))
            .expect("valid SMB URL")
        }

        /// The store connects to the port named in `smb://host:port/`, not to 445.
        #[tokio::test]
        async fn test_smb_store_connects_to_url_port() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("the listener binds a loopback port");
            let address = listener.local_addr().expect("the listener has an address");
            let store = SpiceObjectStoreRegistry::prepare_smb_object_store(&smb_url(
                &address.to_string(),
                &[("client_timeout", "2s")],
            ))
            .expect("the SMB store builds");

            // The listener closes each connection, so the request fails either
            // way; what matters is where it connected.
            let request = tokio::spawn(async move {
                let _ = object_store::ObjectStoreExt::head(
                    store.as_ref(),
                    &object_store::path::Path::from("share/data.csv"),
                )
                .await;
            });
            let accepted =
                tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept()).await;
            request.abort();
            assert!(
                matches!(accepted, Ok(Ok(_))),
                "the SMB store must connect to the port in the URL ({address})"
            );
        }

        #[test]
        fn test_smb_url_port_and_port_param() {
            SpiceObjectStoreRegistry::prepare_smb_object_store(&smb_url(
                "localhost:4450",
                &[("port", "4450")],
            ))
            .expect("the same port in the URL and the parameter is accepted");

            let err = SpiceObjectStoreRegistry::prepare_smb_object_store(&smb_url(
                "localhost:4450",
                &[("port", "445")],
            ))
            .expect_err("conflicting SMB ports must be rejected");
            assert_eq!(
                err.to_string(),
                "Invalid or Unsupported Configuration: The SMB URL port 4450 conflicts with the port parameter 445. Set the port in one place."
            );
        }
    }
}
