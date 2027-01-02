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

use std::{collections::HashMap, fmt::Write, sync::Arc};

use datafusion::common::TableReference;
use runtime_rate_control::RateController;
use serde::Deserialize;
use snafu::prelude::*;
use tokio::sync::Semaphore;
use url::Url;

use token_provider::TokenProvider;
use tracing::Instrument;

use crate::resilient_http::{
    RetryConfig, configure_client_builder, read_bounded_error_body,
    send_request_with_retry_and_concurrency_limit,
};

pub mod credential_vending;
pub mod provider;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Missing required parameter: {parameter}. Specify a value. For details, visit: https://spiceai.org/docs/components/catalogs/unity-catalog#configuration"
    ))]
    MissingParameter { parameter: String },

    #[snafu(display(
        "Failed to connect to the Unity Catalog API. Check the Unity Catalog API endpoint is valid and accessible. The following connection error occurred: {source}"
    ))]
    ConnectionError { source: reqwest::Error },

    #[snafu(display(
        "Failed to connect to the Unity Catalog API: {source}. A Unity Catalog request is sent only to the configured endpoint's origin, so it does not follow this redirect. Configure the endpoint the server redirects to. For details, visit: https://spiceai.org/docs/components/catalogs/unity-catalog#configuration"
    ))]
    EndpointRedirected {
        source: http_egress::RedirectRefused,
    },

    #[snafu(display("Failed to read a response from the Unity Catalog API: {source}"))]
    ResponseBody { source: http_body_limit::Error },

    #[snafu(display(
        "Failed to connect to the Unity Catalog API. Check the Unity Catalog API endpoint is valid and accessible. The following HTTP status code was received when connecting: {status}"
    ))]
    UnexpectedStatusCode { status: reqwest::StatusCode },

    #[snafu(display(
        "Expected a valid URL, but '{url}' was provided. For details, visit: https://spiceai.org/docs/components/catalogs/unity-catalog#configuration"
    ))]
    URLParseError {
        url: String,
        source: url::ParseError,
    },

    #[snafu(display(
        "An invalid catalog URL was provided: '{url}'. Expected a catalog URL in the format of: 'https://<host>/api/2.1/unity-catalog/catalogs/<catalog_id>'",
    ))]
    InvalidCatalogURL { url: String },

    #[snafu(display(
        "Failed to find the catalog with ID '{catalog_id}'. Verify the catalog exists, and try again."
    ))]
    CatalogDoesntExist { catalog_id: String },

    #[snafu(display(
        "Failed to find the schema '{schema}' in the catalog '{catalog_id}'. Verify the schema and catalog exist, and try again."
    ))]
    SchemaDoesntExist { schema: String, catalog_id: String },

    #[snafu(display("Failed to get token. {source}"))]
    UnableToGetToken { source: token_provider::Error },

    #[snafu(display("Failed to create HTTP client for Unity Catalog: {source}"))]
    UnableToCreateHttpClient { source: reqwest::Error },

    #[snafu(display("Failed to acquire Unity Catalog rate-control permit: {source}"))]
    RateControl { source: runtime_rate_control::Error },

    #[snafu(display(
        "Unity Catalog denied the temporary credentials request for table ID '{table_id}' (HTTP {status}). Verify credential vending is available: on Databricks, the metastore must have external data access enabled, the calling principal needs the EXTERNAL USE SCHEMA privilege, and the table must support reads by external engines. Response: {message}"
    ))]
    CredentialVendingDenied {
        table_id: String,
        status: reqwest::StatusCode,
        message: String,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A failed request: [`Error::EndpointRedirected`] when the server redirected it to another
/// origin, which names the fix.
fn request_failed(source: reqwest::Error) -> Error {
    if let Some(refused) = http_egress::refused_redirect(&source).cloned() {
        return Error::EndpointRedirected { source: refused };
    }
    Error::ConnectionError { source }
}

/// An ergonomic wrapper around calling Unity Catalog APIs.
///
/// Could be replaced once <https://crates.io/crates/unitycatalog-client> is available.
#[derive(Debug)]
pub struct UnityCatalog {
    endpoint: String,
    token_provider: Option<Arc<dyn TokenProvider>>,
    client: reqwest::Client,
    user_agent: Option<String>,
    request_semaphore: Option<Arc<Semaphore>>,
    rate_controller: Option<Arc<RateController>>,
}

#[derive(Debug, Clone)]
pub struct Endpoint(pub String);

#[derive(Debug, Clone)]
pub struct CatalogId(pub String);

impl UnityCatalog {
    pub fn new(
        endpoint: Endpoint,
        token_provider: Option<Arc<dyn TokenProvider>>,
        request_semaphore: Option<Arc<Semaphore>>,
    ) -> Result<Self> {
        Self::new_with_rate_controller(endpoint, token_provider, request_semaphore, None)
    }

    pub fn new_with_rate_controller(
        endpoint: Endpoint,
        token_provider: Option<Arc<dyn TokenProvider>>,
        request_semaphore: Option<Arc<Semaphore>>,
        rate_controller: Option<Arc<RateController>>,
    ) -> Result<Self> {
        let Endpoint(endpoint) = endpoint;
        let mut endpoint_str = endpoint.trim_end_matches('/').to_string();
        if !endpoint_str.starts_with("http") {
            endpoint_str = format!("https://{endpoint_str}");
        }

        let user_agent: Option<String>;
        #[cfg(not(feature = "databricks"))]
        {
            user_agent = None;
        }
        #[cfg(feature = "databricks")]
        // Include user_agent, if connects to Databricks instance
        {
            user_agent = if endpoint.contains("databricks") {
                Some(crate::databricks::user_agent().to_string())
            } else {
                None
            };
        }

        // Every body is read through `read_json` or `read_bounded_error_body`, which decode
        // it while refusing decompression amplification. Requests carry the catalog's token, so
        // they follow a redirect only within the endpoint's origin: one to another host, port
        // or scheme fails the request instead of reaching that destination.
        let client =
            http_body_limit::decode_manually(configure_client_builder(http_egress::origin_bound(
                reqwest::Client::builder(),
                "a Unity Catalog request follows a redirect only within its endpoint's origin",
            )))
            .user_agent(util::spiceai_user_agent())
            .build()
            .context(UnableToCreateHttpClientSnafu)?;

        Ok(Self {
            endpoint: endpoint_str,
            token_provider,
            client,
            user_agent,
            request_semaphore,
            rate_controller,
        })
    }

    /// Parses a catalog url into the endpoint and catalog id.
    ///
    /// Example:
    ///
    /// `https://dbc-f34ee0b7-90f2.cloud.databricks.com/api/2.1/unity-catalog/catalogs/spiceai_sandbox`
    ///
    /// Returns `("https://dbc-f34ee0b7-90f2.cloud.databricks.com", "spiceai_sandbox")`
    pub fn parse_catalog_url(url: &str) -> Result<(Endpoint, CatalogId)> {
        let url = url.trim_end_matches('/');
        let parsed_url = url.parse::<Url>().context(URLParseSnafu {
            url: url.to_string(),
        })?;

        // Extract the endpoint
        let mut endpoint = format!(
            "{}://{}",
            parsed_url.scheme(),
            parsed_url
                .host_str()
                .map(|s| s.trim_end_matches('/'))
                .context(InvalidCatalogURLSnafu {
                    url: url.to_string()
                })?
        );

        if let Some(port) = parsed_url.port() {
            let _ = write!(endpoint, ":{port}");
        }

        tracing::debug!("parse_catalog_url: endpoint: {}", endpoint);

        // Extract the catalog id from the path segments
        let mut path_segments = parsed_url.path_segments().context(InvalidCatalogURLSnafu {
            url: url.to_string(),
        })?;

        let mut parse_expected_segment = |expected_segment: &str| {
            ensure!(
                path_segments.next() == Some(expected_segment),
                InvalidCatalogURLSnafu {
                    url: url.to_string()
                }
            );
            Ok(())
        };

        parse_expected_segment("api")?;
        parse_expected_segment("2.1")?;
        parse_expected_segment("unity-catalog")?;
        parse_expected_segment("catalogs")?;

        // The catalog ID is the last segment in the path
        let catalog_id = path_segments.next().context(InvalidCatalogURLSnafu {
            url: url.to_string(),
        })?;

        Ok((Endpoint(endpoint), CatalogId(catalog_id.to_string())))
    }

    pub async fn get_table(&self, table_reference: &TableReference) -> Result<Option<UCTable>> {
        let table_name = table_reference.to_string();
        let encoded = Self::encode_uc_name(&table_name);
        let path = format!("/api/2.1/unity-catalog/tables/{encoded}");
        async {
            let response = self.send_get_with_retry("get table", &path).await?;

            if response.status().is_success() {
                let api_response: UCTable = Self::read_json(response).await?;
                Ok(Some(api_response))
            } else if response.status().as_u16() == 404 {
                Ok(None)
            } else {
                UnexpectedStatusCodeSnafu {
                    status: response.status(),
                }
                .fail()
            }
        }
        .instrument(tracing::info_span!(
            target: "task_history",
            "uc_get_table",
            input = %table_name,
        ))
        .await
    }

    pub async fn get_catalog(&self, catalog_id: &str) -> Result<Option<UCCatalog>> {
        let path = format!("/api/2.1/unity-catalog/catalogs/{catalog_id}");
        async {
            let response = self.send_get_with_retry("get catalog", &path).await?;

            tracing::debug!("get_catalog: Response status: {}", response.status());

            if response.status().is_success() {
                let api_response: UCCatalog = Self::read_json(response).await?;
                Ok(Some(api_response))
            } else if response.status().as_u16() == 404 {
                Ok(None)
            } else {
                UnexpectedStatusCodeSnafu {
                    status: response.status(),
                }
                .fail()
            }
        }
        .instrument(tracing::info_span!(
            target: "task_history",
            "uc_get_catalog",
            input = catalog_id,
        ))
        .await
    }

    pub async fn list_schemas(&self, catalog_id: &str) -> Result<Option<Vec<UCSchema>>> {
        let encoded_catalog =
            percent_encoding::utf8_percent_encode(catalog_id, percent_encoding::NON_ALPHANUMERIC);
        let path = format!("/api/2.1/unity-catalog/schemas?catalog_name={encoded_catalog}");
        async {
            let response = self.send_get_with_retry("list schemas", &path).await?;

            tracing::debug!("list_schemas: Response status: {}", response.status());

            if response.status().is_success() {
                let api_response: UCSchemaEnvelope = Self::read_json(response).await?;
                Ok(Some(api_response.schemas))
            } else if response.status().as_u16() == 404 {
                Ok(None)
            } else {
                UnexpectedStatusCodeSnafu {
                    status: response.status(),
                }
                .fail()
            }
        }
        .instrument(tracing::info_span!(
            target: "task_history",
            "uc_list_schemas",
            input = catalog_id,
        ))
        .await
    }

    pub async fn list_tables(
        &self,
        catalog_id: &str,
        schema_name: &str,
    ) -> Result<Option<Vec<UCTable>>> {
        let encoded_catalog =
            percent_encoding::utf8_percent_encode(catalog_id, percent_encoding::NON_ALPHANUMERIC);
        let encoded_schema =
            percent_encoding::utf8_percent_encode(schema_name, percent_encoding::NON_ALPHANUMERIC);
        let path = format!(
            "/api/2.1/unity-catalog/tables?catalog_name={encoded_catalog}&schema_name={encoded_schema}"
        );
        async {
            let response = self.send_get_with_retry("list tables", &path).await?;

            tracing::debug!("list_tables: Response status: {}", response.status());

            if response.status().is_success() {
                let api_response: UCTableEnvelope = Self::read_json(response).await?;
                Ok(Some(api_response.tables))
            } else if response.status().as_u16() == 404 {
                Ok(None)
            } else {
                UnexpectedStatusCodeSnafu {
                    status: response.status(),
                }
                .fail()
            }
        }
        .instrument(tracing::info_span!(
            target: "task_history",
            "uc_list_tables",
            input = %format!("{catalog_id}.{schema_name}"),
        ))
        .await
    }

    /// Fetches the effective permissions for a table from the UC API.
    ///
    /// Returns `Ok(None)` if the table is not found (404).
    /// The `full_name` should be in `catalog.schema.table` format.
    pub async fn get_effective_permissions(
        &self,
        full_name: &str,
    ) -> Result<Option<UCPermissionsEnvelope>> {
        let encoded = Self::encode_uc_name(full_name);
        let path = format!("/api/2.1/unity-catalog/effective-permissions/table/{encoded}");
        async {
            let response = self
                .send_get_with_retry("get effective permissions", &path)
                .await?;

            if response.status().is_success() {
                let envelope: UCPermissionsEnvelope = Self::read_json(response).await?;
                Ok(Some(envelope))
            } else if response.status().as_u16() == 404 {
                Ok(None)
            } else {
                UnexpectedStatusCodeSnafu {
                    status: response.status(),
                }
                .fail()
            }
        }
        .instrument(tracing::info_span!(
            target: "task_history",
            "uc_get_effective_permissions",
            input = full_name,
        ))
        .await
    }

    /// Requests short-lived, downscoped storage credentials for a table from
    /// the Unity Catalog credential vending API.
    ///
    /// On Databricks, credential vending requires the metastore to have
    /// external data access enabled and the calling principal to hold the
    /// `EXTERNAL USE SCHEMA` privilege on the table's schema.
    pub async fn temporary_table_credentials(
        &self,
        table_id: &str,
        operation: TableOperation,
    ) -> Result<TemporaryTableCredentials> {
        let path = "/api/2.1/unity-catalog/temporary-table-credentials";
        let body = serde_json::json!({
            "table_id": table_id,
            "operation": operation.as_str(),
        });
        async {
            let response = self
                .send_post_with_retry("generate temporary table credentials", path, &body)
                .await?;

            let status = response.status();
            if status.is_success() {
                Self::read_json(response).await
            } else if matches!(status.as_u16(), 400 | 401 | 403 | 404) {
                let message =
                    Self::sanitize_response_body(&read_bounded_error_body(response, 1024).await);
                CredentialVendingDeniedSnafu {
                    table_id: table_id.to_string(),
                    status,
                    message,
                }
                .fail()
            } else {
                UnexpectedStatusCodeSnafu { status }.fail()
            }
        }
        .instrument(tracing::info_span!(
            target: "task_history",
            "uc_temporary_table_credentials",
            input = table_id,
        ))
        .await
    }

    fn get_req(&self, path: &str) -> reqwest::RequestBuilder {
        let full_url = format!("{}{path}", self.endpoint);
        tracing::debug!("Sending request to {full_url}");
        let mut builder = self.client.get(full_url);

        if let Some(token_provider) = &self.token_provider {
            tracing::debug!("Adding bearer token to request");
            builder = builder.bearer_auth(token_provider.get_token());
        }
        if let Some(user_agent) = &self.user_agent {
            builder = builder.header("User-Agent", user_agent);
        }

        builder
    }

    fn post_req(&self, path: &str) -> reqwest::RequestBuilder {
        let full_url = format!("{}{path}", self.endpoint);
        tracing::debug!("Sending POST request to {full_url}");
        let mut builder = self.client.post(full_url);

        if let Some(token_provider) = &self.token_provider {
            builder = builder.bearer_auth(token_provider.get_token());
        }
        if let Some(user_agent) = &self.user_agent {
            builder = builder.header("User-Agent", user_agent);
        }

        builder
    }

    async fn send_get_with_retry(&self, operation: &str, path: &str) -> Result<reqwest::Response> {
        let rate_controller_permit = self.acquire_rate_controller_permit().await?;
        let response = send_request_with_retry_and_concurrency_limit(
            "Unity Catalog",
            operation,
            || self.get_req(path),
            &RetryConfig {
                concurrency_limit: self.request_semaphore.as_deref(),
                ..RetryConfig::default()
            },
        )
        .await
        .map_err(request_failed)?;
        drop(rate_controller_permit);
        Ok(response)
    }

    async fn send_post_with_retry(
        &self,
        operation: &str,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<reqwest::Response> {
        let rate_controller_permit = self.acquire_rate_controller_permit().await?;
        let response = send_request_with_retry_and_concurrency_limit(
            "Unity Catalog",
            operation,
            || self.post_req(path).json(body),
            &RetryConfig {
                concurrency_limit: self.request_semaphore.as_deref(),
                ..RetryConfig::default()
            },
        )
        .await
        .map_err(request_failed)?;
        drop(rate_controller_permit);
        Ok(response)
    }

    async fn acquire_rate_controller_permit(&self) -> Result<Option<runtime_rate_control::Permit>> {
        let Some(rate_controller) = &self.rate_controller else {
            return Ok(None);
        };

        rate_controller
            .acquire()
            .await
            .context(RateControlSnafu)
            .map(Some)
    }

    /// Decode a JSON response body read under
    /// [`http_body_limit::Limit::METADATA`].
    async fn read_json<T: serde::de::DeserializeOwned>(response: reqwest::Response) -> Result<T> {
        http_body_limit::buffer(response, http_body_limit::Limit::METADATA)
            .await
            .context(ResponseBodySnafu)?
            .json()
            .await
            .context(ConnectionSnafu)
    }

    /// Collapses whitespace (including newlines) and truncates an HTTP
    /// response body so it can be embedded in single-line error messages and
    /// logs without inflating them.
    fn sanitize_response_body(body: &str) -> String {
        const MAX_CHARS: usize = 512;
        let collapsed = body.split_whitespace().collect::<Vec<_>>().join(" ");
        if collapsed.chars().count() > MAX_CHARS {
            let mut truncated: String = collapsed.chars().take(MAX_CHARS).collect();
            truncated.push_str("… (truncated)");
            truncated
        } else {
            collapsed
        }
    }

    /// Percent-encodes each dot-separated segment of a UC name individually.
    ///
    /// UC table names are `catalog.schema.table` where dots are separators.
    /// Each segment is encoded but dots are preserved so the API receives
    /// the correct path structure.
    fn encode_uc_name(name: &str) -> String {
        name.split('.')
            .map(|segment| {
                percent_encoding::utf8_percent_encode(segment, percent_encoding::NON_ALPHANUMERIC)
                    .to_string()
            })
            .collect::<Vec<_>>()
            .join(".")
    }

    /// Runs an advisory permission check and logs the result.
    ///
    /// This never blocks initialization or filters tables — it only produces
    /// diagnostic log output so operators can identify likely access issues
    /// before queries hit Databricks at runtime.
    pub async fn log_advisory_permission_check(&self, table_name: &str, context: &str) {
        match self.get_effective_permissions(table_name).await {
            Ok(Some(perms)) => {
                if perms.has_read_permission() {
                    tracing::debug!(
                        table = %table_name,
                        principals = ?perms.principals(),
                        "Unity Catalog permission check passed"
                    );
                } else {
                    tracing::warn!(
                        table = %table_name,
                        "Unity Catalog effective-permissions did not report a read-compatible privilege during {context}; proceeding and deferring to Databricks query-time validation"
                    );
                    tracing::debug!(
                        table = %table_name,
                        principals = ?perms.principals(),
                        privileges = ?perms.all_privileges(),
                        "Permission denial details"
                    );
                }
            }
            Ok(None) => {
                tracing::debug!(
                    table = %table_name,
                    "Table not found when checking permissions; proceeding"
                );
            }
            Err(e) => {
                tracing::warn!(
                    table = %table_name,
                    error = %e,
                    "Failed to check Unity Catalog permissions; proceeding without validation"
                );
            }
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct UCTableEnvelope {
    #[serde(default)]
    pub tables: Vec<UCTable>,
}

/// URL schemes a catalog table's storage location may use when Spice reads the table directly
/// from storage: the object stores [`credential_vending::vended_object_store`] can build.
pub const SUPPORTED_STORAGE_SCHEMES: &[&str] = &[
    "s3", "s3a", "abfss", "abfs", "az", "azure", "wasbs", "wasb", "gs",
];

/// Response from `/api/2.1/unity-catalog/tables/{table_name}`
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct UCTable {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    #[serde(default)]
    pub table_type: String,
    #[serde(default)]
    pub data_source_format: String,
    #[serde(default)]
    pub columns: Vec<UCColumn>,
    #[serde(default)]
    pub storage_location: Option<String>,
    /// Unique table identifier, used for credential vending.
    #[serde(default)]
    pub table_id: Option<String>,
    /// Table properties, e.g. `delta.feature.catalogManaged`.
    #[serde(default)]
    pub properties: HashMap<String, String>,
}

impl UCTable {
    /// Returns `true` for a catalog-managed Delta table, whose valid commits
    /// are decided by Unity Catalog rather than by `_delta_log` in storage.
    #[must_use]
    pub fn is_catalog_managed(&self) -> bool {
        self.properties.keys().any(|key| {
            key.starts_with("delta.feature.catalogManaged")
                || key.starts_with("delta.feature.catalogOwned")
        })
    }

    /// Warning for a catalog-managed table skipped in `delta_lake` mode.
    #[must_use]
    pub fn catalog_managed_skip_warning(&self) -> String {
        format!(
            "Table '{}' is a catalog-managed Delta table and is not registered, so queries against it will not resolve. Databricks does not allow reading it directly from storage; use a catalog `mode` other than `delta_lake`. See: https://spiceai.org/docs/components/catalogs/databricks",
            self.full_name()
        )
    }

    /// The table's storage location, when Spice can read it directly from object storage.
    ///
    /// Returns `None` when the table has no storage location, and refuses (with a warning) a
    /// location whose scheme is not in [`SUPPORTED_STORAGE_SCHEMES`]. The location comes from the
    /// catalog, not from the Spicepod, so it must not reach the host filesystem or arbitrary URLs.
    #[must_use]
    pub fn object_storage_location(&self) -> Option<&str> {
        let location = self.storage_location.as_deref()?;
        if let Some(warning) = self.unsupported_storage_location_warning() {
            tracing::warn!("{warning}");
            return None;
        }
        Some(location)
    }

    /// Warning for a table whose storage location is refused by
    /// [`UCTable::object_storage_location`], or `None` when the location is accepted or absent.
    #[must_use]
    pub fn unsupported_storage_location_warning(&self) -> Option<String> {
        let reason = self.unsupported_storage_location_reason()?;
        Some(format!(
            "Table '{}' is not registered, so queries against it will not resolve: {reason}. See: https://spiceai.org/docs/components/catalogs",
            self.full_name(),
        ))
    }

    /// Why the table's storage location is refused, worded as a cause clause, or `None` when the
    /// location is accepted or absent.
    #[must_use]
    pub fn unsupported_storage_location_reason(&self) -> Option<String> {
        let location = self.storage_location.as_deref()?;
        let reason = match Url::parse(location) {
            Ok(url) if SUPPORTED_STORAGE_SCHEMES.contains(&url.scheme()) => return None,
            Ok(url) => format!("its storage location uses the '{}' scheme", url.scheme()),
            Err(_) => "its storage location is not a URL".to_string(),
        };
        Some(format!(
            "{reason}, and catalog tables are only read from object storage ({})",
            SUPPORTED_STORAGE_SCHEMES.join(", ")
        ))
    }

    /// Returns the fully qualified name of the table: `catalog.schema.table`.
    #[must_use]
    pub fn full_name(&self) -> String {
        format!("{}.{}.{}", self.catalog_name, self.schema_name, self.name)
    }

    /// Returns the parsed [`UCTableType`] for this table.
    #[must_use]
    pub fn parsed_table_type(&self) -> UCTableType {
        UCTableType::from(self.table_type.as_str())
    }

    /// Returns `true` if the table type can be queried through the Databricks
    /// connectors. Views and streaming tables are plain `SELECT` targets on a
    /// SQL warehouse or Spark cluster; in `delta_lake` mode they still fail
    /// later because they expose no storage location to read from.
    ///
    /// Unrecognised types are rejected.
    #[must_use]
    pub fn is_queryable(&self) -> bool {
        self.parsed_table_type().is_queryable()
    }

    /// Returns `true` when the table should be rejected up front if UC does
    /// not report a read-compatible privilege.
    #[must_use]
    pub fn requires_read_permission_validation(&self) -> bool {
        self.parsed_table_type()
            .requires_read_permission_validation()
    }
}

/// Databricks Unity Catalog table types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UCTableType {
    Managed,
    External,
    Foreign,
    View,
    MaterializedView,
    StreamingTable,
    /// An unrecognised value from the API.
    Unknown,
}

impl UCTableType {
    /// Returns `true` if tables of this type can be queried directly.
    #[must_use]
    pub const fn is_queryable(self) -> bool {
        matches!(
            self,
            Self::Managed
                | Self::External
                | Self::Foreign
                | Self::View
                | Self::MaterializedView
                | Self::StreamingTable
        )
    }

    /// Returns `true` when UC effective-permissions is authoritative enough to
    /// reject access up front.
    #[must_use]
    pub const fn requires_read_permission_validation(self) -> bool {
        !matches!(self, Self::Foreign)
    }
}

impl From<&str> for UCTableType {
    fn from(s: &str) -> Self {
        match s {
            "MANAGED" => Self::Managed,
            "EXTERNAL" => Self::External,
            "FOREIGN" => Self::Foreign,
            "VIEW" => Self::View,
            "MATERIALIZED_VIEW" => Self::MaterializedView,
            "STREAMING_TABLE" => Self::StreamingTable,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct UCColumn {
    pub name: String,
    pub type_text: String,
    pub type_name: String,
    #[serde(default)]
    pub position: Option<i64>,
    #[serde(default)]
    pub type_precision: Option<i64>,
    #[serde(default)]
    pub type_scale: Option<i64>,
    #[serde(default)]
    pub type_json: Option<String>,
    pub nullable: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UCCatalog {
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UCSchemaEnvelope {
    #[serde(default)]
    pub schemas: Vec<UCSchema>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UCSchema {
    pub name: String,
    pub catalog_name: String,
}

// ============================================================================
// Credential vending
// ============================================================================

/// The operation that vended credentials will be used for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableOperation {
    Read,
    ReadWrite,
}

impl TableOperation {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "READ",
            Self::ReadWrite => "READ_WRITE",
        }
    }
}

/// Response from `POST /api/2.1/unity-catalog/temporary-table-credentials`.
///
/// Exactly one of the cloud-specific credential fields is expected to be set,
/// matching the table's storage location.
#[derive(Clone, Deserialize)]
pub struct TemporaryTableCredentials {
    #[serde(default)]
    pub aws_temp_credentials: Option<AwsTempCredentials>,
    #[serde(default)]
    pub azure_user_delegation_sas: Option<AzureUserDelegationSas>,
    #[serde(default)]
    pub gcp_oauth_token: Option<GcpOauthToken>,
    #[serde(default)]
    pub r2_temp_credentials: Option<R2TempCredentials>,
    /// Whether the answer holds a Microsoft Entra ID token. Spice reads no storage with one,
    /// so the token itself is not kept.
    #[serde(default)]
    pub azure_aad: Option<serde::de::IgnoredAny>,
    /// Expiration of the credentials as epoch milliseconds.
    #[serde(default)]
    pub expiration_time: i64,
    /// The storage URL the credentials are scoped to.
    #[serde(default)]
    pub url: Option<String>,
}

impl TemporaryTableCredentials {
    /// Whether the answer holds a credential of any kind. Unity Catalog gives one to a
    /// principal it lets read the table's storage.
    #[must_use]
    pub fn holds_a_credential(&self) -> bool {
        self.aws_temp_credentials.is_some()
            || self.azure_user_delegation_sas.is_some()
            || self.gcp_oauth_token.is_some()
            || self.r2_temp_credentials.is_some()
            || self.azure_aad.is_some()
    }
}

// Manual `Debug` so credential material can never leak into logs.
impl std::fmt::Debug for TemporaryTableCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TemporaryTableCredentials")
            .field("aws_temp_credentials", &self.aws_temp_credentials.is_some())
            .field(
                "azure_user_delegation_sas",
                &self.azure_user_delegation_sas.is_some(),
            )
            .field("gcp_oauth_token", &self.gcp_oauth_token.is_some())
            .field("r2_temp_credentials", &self.r2_temp_credentials.is_some())
            .field("azure_aad", &self.azure_aad.is_some())
            .field("expiration_time", &self.expiration_time)
            .field("url", &self.url)
            .finish()
    }
}

/// Temporary AWS STS credentials vended by Unity Catalog.
#[derive(Clone, Deserialize)]
pub struct AwsTempCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default)]
    pub session_token: Option<String>,
}

/// Azure user-delegation SAS token vended by Unity Catalog.
#[derive(Clone, Deserialize)]
pub struct AzureUserDelegationSas {
    pub sas_token: String,
}

/// GCP OAuth token vended by Unity Catalog.
#[derive(Clone, Deserialize)]
pub struct GcpOauthToken {
    pub oauth_token: String,
}

/// Temporary Cloudflare R2 credentials vended by Unity Catalog.
#[derive(Clone, Deserialize)]
pub struct R2TempCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default)]
    pub session_token: Option<String>,
}

// ============================================================================
// Permissions
// ============================================================================

/// Response from `/api/2.1/unity-catalog/effective-permissions/table/{full_name}`.
#[derive(Debug, Clone, Deserialize)]
pub struct UCPermissionsEnvelope {
    #[serde(default)]
    pub privilege_assignments: Vec<UCPrivilegeAssignment>,
}

/// A single privilege assignment returned by the UC permissions endpoint.
#[derive(Debug, Clone, Deserialize)]
pub struct UCPrivilegeAssignment {
    pub principal: String,
    #[serde(default)]
    pub privileges: Vec<UCPrivilege>,
}

/// A single privilege entry.
#[derive(Debug, Clone, Deserialize)]
pub struct UCPrivilege {
    pub privilege: String,
}

/// The subset of UC privileges relevant to read operations.
const READ_PRIVILEGES: &[&str] = &[
    "SELECT",
    "ALL_PRIVILEGES",
    "ALL PRIVILEGES",
    "OWNER",
    "OWNERSHIP",
];

impl UCPermissionsEnvelope {
    /// Returns `true` if the current caller has a read-compatible privilege
    /// (`SELECT` or `ALL_PRIVILEGES`).
    ///
    /// This checks the response from the UC **effective-permissions** endpoint,
    /// which already scopes results to the authenticated principal.
    #[must_use]
    pub fn has_read_permission(&self) -> bool {
        self.privilege_assignments.iter().any(|pa| {
            pa.privileges
                .iter()
                .any(|p| READ_PRIVILEGES.contains(&p.privilege.as_str()))
        })
    }

    /// Returns the principal identifiers from the privilege assignments.
    #[must_use]
    pub fn principals(&self) -> Vec<&str> {
        self.privilege_assignments
            .iter()
            .map(|pa| pa.principal.as_str())
            .collect()
    }

    /// Returns all privilege names across all principal assignments.
    #[must_use]
    pub fn all_privileges(&self) -> Vec<&str> {
        self.privilege_assignments
            .iter()
            .flat_map(|pa| pa.privileges.iter().map(|p| p.privilege.as_str()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{
        SUPPORTED_STORAGE_SCHEMES, TableOperation, TemporaryTableCredentials, UCColumn,
        UCPermissionsEnvelope, UCPrivilege, UCPrivilegeAssignment, UCTable, UCTableType,
    };

    fn make_table(table_type: &str) -> UCTable {
        UCTable {
            name: "table".to_string(),
            catalog_name: "catalog".to_string(),
            schema_name: "schema".to_string(),
            table_type: table_type.to_string(),
            data_source_format: "DELTA".to_string(),
            columns: Vec::<UCColumn>::new(),
            storage_location: None,
            table_id: None,
            properties: HashMap::new(),
        }
    }

    #[test]
    fn catalog_managed_detected_from_properties() {
        let mut table = make_table("MANAGED");
        assert!(!table.is_catalog_managed());
        table
            .properties
            .insert("delta.feature.catalogManaged".into(), "supported".into());
        assert!(table.is_catalog_managed());

        let mut owned = make_table("MANAGED");
        owned.properties.insert(
            "delta.feature.catalogOwned-preview".into(),
            "supported".into(),
        );
        assert!(owned.is_catalog_managed());
    }

    #[test]
    fn catalog_managed_skip_warning_text() {
        assert_eq!(
            make_table("MANAGED").catalog_managed_skip_warning(),
            "Table 'catalog.schema.table' is a catalog-managed Delta table and is not registered, so queries against it will not resolve. Databricks does not allow reading it directly from storage; use a catalog `mode` other than `delta_lake`. See: https://spiceai.org/docs/components/catalogs/databricks"
        );
    }

    fn table_at(location: Option<&str>) -> UCTable {
        UCTable {
            storage_location: location.map(ToString::to_string),
            ..make_table("EXTERNAL")
        }
    }

    #[test]
    fn object_storage_location_accepts_only_object_store_schemes() {
        for scheme in SUPPORTED_STORAGE_SCHEMES {
            let location = format!("{scheme}://container/path/to/table/");
            let table = table_at(Some(&location));
            assert_eq!(table.object_storage_location(), Some(location.as_str()));
            assert_eq!(table.unsupported_storage_location_warning(), None);
        }
        let table = table_at(None);
        assert_eq!(table.object_storage_location(), None);
        assert_eq!(table.unsupported_storage_location_warning(), None);

        for (location, reason) in [
            (
                "file:///tmp/table/",
                "its storage location uses the 'file' scheme",
            ),
            (
                "FILE:///tmp/table/",
                "its storage location uses the 'file' scheme",
            ),
            (
                "https://example.com/table/",
                "its storage location uses the 'https' scheme",
            ),
            (
                "memory:///table/",
                "its storage location uses the 'memory' scheme",
            ),
            ("/tmp/table/", "its storage location is not a URL"),
            ("", "its storage location is not a URL"),
        ] {
            let table = table_at(Some(location));
            assert_eq!(table.object_storage_location(), None, "{location}");
            assert_eq!(
                table.unsupported_storage_location_warning().as_deref(),
                Some(format!(
                    "Table 'catalog.schema.table' is not registered, so queries against it will not resolve: {reason}, and catalog tables are only read from object storage (s3, s3a, abfss, abfs, az, azure, wasbs, wasb, gs). See: https://spiceai.org/docs/components/catalogs"
                ).as_str()),
                "{location}"
            );
        }
    }

    fn make_permissions(privileges: &[&str]) -> UCPermissionsEnvelope {
        UCPermissionsEnvelope {
            privilege_assignments: vec![UCPrivilegeAssignment {
                principal: "test_user".to_string(),
                privileges: privileges
                    .iter()
                    .map(|p| UCPrivilege {
                        privilege: (*p).to_string(),
                    })
                    .collect(),
            }],
        }
    }

    // ----------------------------------------------------------------
    // UCTableType parsing
    // ----------------------------------------------------------------

    #[test]
    fn test_uc_table_type_from_string() {
        assert_eq!(UCTableType::from("MANAGED"), UCTableType::Managed);
        assert_eq!(UCTableType::from("EXTERNAL"), UCTableType::External);
        assert_eq!(UCTableType::from("FOREIGN"), UCTableType::Foreign);
        assert_eq!(UCTableType::from("VIEW"), UCTableType::View);
        assert_eq!(
            UCTableType::from("MATERIALIZED_VIEW"),
            UCTableType::MaterializedView
        );
        assert_eq!(
            UCTableType::from("STREAMING_TABLE"),
            UCTableType::StreamingTable
        );
        assert_eq!(UCTableType::from("SOMETHING_NEW"), UCTableType::Unknown);
        assert_eq!(UCTableType::from(""), UCTableType::Unknown);
    }

    // ----------------------------------------------------------------
    // is_queryable
    // ----------------------------------------------------------------

    #[test]
    fn test_queryable_table_types() {
        assert!(make_table("MANAGED").is_queryable());
        assert!(make_table("EXTERNAL").is_queryable());
        assert!(make_table("FOREIGN").is_queryable());
        assert!(make_table("MATERIALIZED_VIEW").is_queryable());
        assert!(make_table("VIEW").is_queryable());
        assert!(make_table("STREAMING_TABLE").is_queryable());
    }

    #[test]
    fn test_unrecognised_table_types_are_not_queryable() {
        assert!(!make_table("METRIC_VIEW").is_queryable());
        assert!(!make_table("UNKNOWN_TYPE").is_queryable());
    }

    // ----------------------------------------------------------------
    // requires_read_permission_validation
    // ----------------------------------------------------------------

    #[test]
    fn test_foreign_tables_skip_strict_permission_validation() {
        let table = make_table("FOREIGN");

        assert!(table.is_queryable());
        assert!(!table.requires_read_permission_validation());
    }

    #[test]
    fn test_managed_tables_keep_permission_validation() {
        let table = make_table("MANAGED");

        assert!(table.is_queryable());
        assert!(table.requires_read_permission_validation());
    }

    #[test]
    fn test_external_tables_keep_permission_validation() {
        assert!(make_table("EXTERNAL").requires_read_permission_validation());
    }

    #[test]
    fn test_materialized_view_keeps_permission_validation() {
        assert!(make_table("MATERIALIZED_VIEW").requires_read_permission_validation());
    }

    #[test]
    fn test_views_and_streaming_tables_require_permission_validation() {
        assert!(make_table("VIEW").requires_read_permission_validation());
        assert!(make_table("STREAMING_TABLE").requires_read_permission_validation());
    }

    // ----------------------------------------------------------------
    // UCPermissionsEnvelope::has_read_permission
    // ----------------------------------------------------------------

    #[test]
    fn test_has_read_permission_with_select() {
        assert!(make_permissions(&["SELECT"]).has_read_permission());
    }

    #[test]
    fn test_has_read_permission_with_all_privileges() {
        assert!(make_permissions(&["ALL_PRIVILEGES"]).has_read_permission());
    }

    #[test]
    fn test_has_read_permission_with_all_privileges_space() {
        assert!(make_permissions(&["ALL PRIVILEGES"]).has_read_permission());
    }

    #[test]
    fn test_has_read_permission_with_owner() {
        assert!(make_permissions(&["OWNER"]).has_read_permission());
    }

    #[test]
    fn test_has_read_permission_with_ownership() {
        assert!(make_permissions(&["OWNERSHIP"]).has_read_permission());
    }

    #[test]
    fn test_no_read_permission_with_only_modify() {
        assert!(!make_permissions(&["MODIFY"]).has_read_permission());
    }

    #[test]
    fn test_no_read_permission_with_only_create() {
        assert!(!make_permissions(&["CREATE"]).has_read_permission());
    }

    #[test]
    fn test_no_read_permission_empty_assignments() {
        let perms = UCPermissionsEnvelope {
            privilege_assignments: vec![],
        };
        assert!(!perms.has_read_permission());
    }

    #[test]
    fn test_no_read_permission_empty_privileges() {
        let perms = UCPermissionsEnvelope {
            privilege_assignments: vec![UCPrivilegeAssignment {
                principal: "test_user".to_string(),
                privileges: vec![],
            }],
        };
        assert!(!perms.has_read_permission());
    }

    #[test]
    fn test_has_read_permission_mixed_privileges() {
        assert!(make_permissions(&["MODIFY", "CREATE", "SELECT"]).has_read_permission());
    }

    #[test]
    fn test_has_read_permission_multiple_principals() {
        let perms = UCPermissionsEnvelope {
            privilege_assignments: vec![
                UCPrivilegeAssignment {
                    principal: "user_no_access".to_string(),
                    privileges: vec![UCPrivilege {
                        privilege: "MODIFY".to_string(),
                    }],
                },
                UCPrivilegeAssignment {
                    principal: "user_with_access".to_string(),
                    privileges: vec![UCPrivilege {
                        privilege: "SELECT".to_string(),
                    }],
                },
            ],
        };
        assert!(perms.has_read_permission());
    }

    // ----------------------------------------------------------------
    // UCTable::full_name
    // ----------------------------------------------------------------

    #[test]
    fn test_full_name() {
        let table = make_table("MANAGED");
        assert_eq!(table.full_name(), "catalog.schema.table");
    }

    // ----------------------------------------------------------------
    // UCPermissionsEnvelope helpers
    // ----------------------------------------------------------------

    #[test]
    fn test_principals_returns_all_principal_names() {
        let perms = UCPermissionsEnvelope {
            privilege_assignments: vec![
                UCPrivilegeAssignment {
                    principal: "alice".to_string(),
                    privileges: vec![],
                },
                UCPrivilegeAssignment {
                    principal: "bob".to_string(),
                    privileges: vec![],
                },
            ],
        };
        assert_eq!(perms.principals(), vec!["alice", "bob"]);
    }

    #[test]
    fn test_all_privileges_returns_flattened_privileges() {
        let perms = UCPermissionsEnvelope {
            privilege_assignments: vec![
                UCPrivilegeAssignment {
                    principal: "alice".to_string(),
                    privileges: vec![
                        UCPrivilege {
                            privilege: "SELECT".to_string(),
                        },
                        UCPrivilege {
                            privilege: "MODIFY".to_string(),
                        },
                    ],
                },
                UCPrivilegeAssignment {
                    principal: "bob".to_string(),
                    privileges: vec![UCPrivilege {
                        privilege: "CREATE".to_string(),
                    }],
                },
            ],
        };
        assert_eq!(perms.all_privileges(), vec!["SELECT", "MODIFY", "CREATE"]);
    }

    // ----------------------------------------------------------------
    // Credential vending
    // ----------------------------------------------------------------

    #[test]
    fn test_table_operation_as_str() {
        assert_eq!(TableOperation::Read.as_str(), "READ");
        assert_eq!(TableOperation::ReadWrite.as_str(), "READ_WRITE");
    }

    #[test]
    fn test_uc_table_deserializes_table_id() {
        let json = r#"{
            "name": "my_table",
            "catalog_name": "my_catalog",
            "schema_name": "my_schema",
            "table_type": "MANAGED",
            "table_id": "1234-abcd"
        }"#;
        let table: UCTable = serde_json::from_str(json).expect("valid UCTable JSON");
        assert_eq!(table.table_id.as_deref(), Some("1234-abcd"));
    }

    #[test]
    fn test_temporary_table_credentials_deserialize_aws() {
        let json = r#"{
            "aws_temp_credentials": {
                "access_key_id": "AKIA123",
                "secret_access_key": "SECRET",
                "session_token": "TOKEN"
            },
            "expiration_time": 1716397620000,
            "url": "s3://bucket/path"
        }"#;
        let creds: TemporaryTableCredentials =
            serde_json::from_str(json).expect("valid AWS credentials JSON");
        let aws = creds.aws_temp_credentials.expect("aws credentials present");
        assert_eq!(aws.access_key_id, "AKIA123");
        assert_eq!(aws.secret_access_key, "SECRET");
        assert_eq!(aws.session_token.as_deref(), Some("TOKEN"));
        assert_eq!(creds.expiration_time, 1_716_397_620_000);
        assert_eq!(creds.url.as_deref(), Some("s3://bucket/path"));
        assert!(creds.azure_user_delegation_sas.is_none());
        assert!(creds.gcp_oauth_token.is_none());
        assert!(creds.r2_temp_credentials.is_none());
    }

    /// A Microsoft Entra ID token counts as a credential, and the token is not kept.
    #[test]
    fn test_temporary_table_credentials_note_an_entra_id_token_without_keeping_it() {
        let entra: TemporaryTableCredentials = serde_json::from_str(
            r#"{"azure_aad": {"aad_token": "CANARY-TOKEN"}, "expiration_time": 1}"#,
        )
        .expect("valid Entra ID credentials JSON");
        assert!(entra.holds_a_credential());
        assert!(entra.azure_user_delegation_sas.is_none());
        assert!(
            !format!("{entra:?}").contains("CANARY"),
            "the token is not kept: {entra:?}"
        );

        for none in [
            r#"{"expiration_time": 1}"#,
            r#"{"azure_aad": null, "aws_temp_credentials": null, "expiration_time": 1}"#,
        ] {
            let creds: TemporaryTableCredentials =
                serde_json::from_str(none).expect("valid JSON without a credential");
            assert!(!creds.holds_a_credential(), "{none}");
        }
    }

    #[test]
    fn test_temporary_table_credentials_deserialize_azure_and_gcp() {
        let azure: TemporaryTableCredentials = serde_json::from_str(
            r#"{"azure_user_delegation_sas": {"sas_token": "sv=2024&sig=abc"}, "expiration_time": 1}"#,
        )
        .expect("valid Azure credentials JSON");
        assert_eq!(
            azure
                .azure_user_delegation_sas
                .expect("sas present")
                .sas_token,
            "sv=2024&sig=abc"
        );

        let gcp: TemporaryTableCredentials = serde_json::from_str(
            r#"{"gcp_oauth_token": {"oauth_token": "ya29.token"}, "expiration_time": 1}"#,
        )
        .expect("valid GCP credentials JSON");
        assert_eq!(
            gcp.gcp_oauth_token.expect("token present").oauth_token,
            "ya29.token"
        );
    }

    #[test]
    fn test_sanitize_response_body_collapses_whitespace() {
        let body = "{\n  \"error_code\": \"PERMISSION_DENIED\",\n\t\"message\":   \"denied\"\n}";
        assert_eq!(
            super::UnityCatalog::sanitize_response_body(body),
            "{ \"error_code\": \"PERMISSION_DENIED\", \"message\": \"denied\" }"
        );
    }

    #[test]
    fn test_sanitize_response_body_truncates_large_bodies() {
        let body = "x".repeat(10_000);
        let sanitized = super::UnityCatalog::sanitize_response_body(&body);
        assert!(sanitized.ends_with("… (truncated)"));
        assert!(sanitized.chars().count() < 600);
    }

    #[test]
    fn test_temporary_table_credentials_debug_redacts_secrets() {
        let creds: TemporaryTableCredentials = serde_json::from_str(
            r#"{
                "aws_temp_credentials": {
                    "access_key_id": "AKIA123",
                    "secret_access_key": "SUPERSECRET",
                    "session_token": "SESSIONTOKEN"
                },
                "expiration_time": 1716397620000
            }"#,
        )
        .expect("valid credentials JSON");
        let debug = format!("{creds:?}");
        assert!(!debug.contains("AKIA123"), "debug output leaked key id");
        assert!(
            !debug.contains("SUPERSECRET"),
            "debug output leaked secret key"
        );
        assert!(
            !debug.contains("SESSIONTOKEN"),
            "debug output leaked session token"
        );
        assert!(debug.contains("1716397620000"), "expiration should appear");
    }
}
