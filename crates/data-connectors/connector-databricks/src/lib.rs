/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Databricks data and catalog connector for Spice.ai runtime.
//!
//! This crate provides Databricks connector implementations, allowing
//! Spice.ai to connect to Databricks (Delta Lake, Spark Connect, SQL Warehouse)
//! as data sources and Unity Catalog as a catalog source.
//!
//! This connector is extracted from the runtime crate to enable faster
//! incremental builds.

use async_trait::async_trait;
use data_components::Read;
#[cfg(feature = "spark")]
use data_components::databricks::DatabricksSparkConnect;
use data_components::databricks::sql_warehouse::DatabricksMetrics;
use data_components::databricks::{DatabricksDelta, DatabricksSqlWarehouse, delta, sql_warehouse};
use data_components::unity_catalog::{Endpoint, UnityCatalog as UnityCatalogClient};
use data_connector_api::ConnectorContext;
use data_connector_api::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult, NewDataConnectorResult,
};
use data_http_rate_control as http_rate_control;
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use opentelemetry::KeyValue;
use runtime::token_providers::databricks::{
    AUTH_MODE_DESCRIPTION, AUTH_MODES, AuthConfigError, AuthCredentials,
    DatabricksM2MTokenProvider, DatabricksU2MTokenProvider, Error as DatabricksAuthError,
    WorkloadIdentity,
};
use runtime_api_types::v1::ComponentType;
use runtime_component::ComponentInitialization;
use runtime_component::dataset::DatasetSpec;
use runtime_metrics::component::{MetricSpec, MetricType, MetricsProvider, ObserveMetricCallback};
use runtime_parameters::{ParameterSpec, Parameters};
use runtime_rate_control::RateController;
use secrecy::ExposeSecret;
use secrecy::SecretString;
use snafu::prelude::*;
use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use token_provider::registry::TokenProviderRegistry;
use token_provider::{StaticTokenProvider, TokenProvider};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use url::Url;

// ============================================================================
// Data Connector Error Types
// ============================================================================

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Missing required parameter: {parameter}. Specify a value. For details, visit: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    ))]
    MissingParameter { parameter: String },

    #[snafu(display(
        "Invalid `databricks_use_ssl` value: '{value}'. Use 'true' or 'false'. For details, visit: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    ))]
    InvalidUsessl { value: String },

    #[cfg(feature = "spark")]
    #[snafu(display(
        "Failed to connect to Databricks Spark. {source} Verify the connector configuration, and try again. For details, visit: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    ))]
    UnableToConstructDatabricksSpark {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to connect to Databricks SQL Warehouse. {source} Verify the connector configuration, and try again. For details, visit: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    ))]
    UnableToConstructDatabricksSqlWarehouse { source: sql_warehouse::Error },

    #[snafu(display(
        "Invalid `mode` value: '{value}'. Valid modes are 'sql_warehouse', 'delta_lake', and 'spark_connect'. For details, visit: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    ))]
    InvalidMode { value: String },

    #[snafu(display(
        "Invalid configuration: {message}. For details, visit: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    ))]
    InvalidConfiguration { message: String },

    #[snafu(display(
        "Failed to build Databricks connector. An unexpected internal error occurred. Report a bug on GitHub: https://github.com/spiceai/spiceai/issues"
    ))]
    UnableToBuild { missing_component: String },

    #[snafu(display(
        "Failed to obtain Databricks authentication token. {source} Verify the service principal credentials are correctly configured. For details, visit: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    ))]
    UnableToGetToken {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

// ============================================================================
// Data Connector Parameters
// ============================================================================

const DATABRICKS_DOCS: &str = "https://spiceai.org/docs/components/data-connectors/databricks";

pub const PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::component("endpoint")
        .required()
        .secret()
        .description("The endpoint of the Databricks instance.")
        .examples(&["dbc-abcd.cloud.databricks.com"])
        .help_link(DATABRICKS_DOCS),
    ParameterSpec::component("sql_warehouse_id")
        .secret()
        .description("The SQL Warehouse ID to use when 'mode' is set to 'sql_warehouse'.")
        .examples(&["862f1d7571f6f3c4"])
        .help_link(DATABRICKS_DOCS),
    ParameterSpec::component("credential_vending")
        .description("When set to 'enabled' (requires 'mode' to be 'delta_lake'), short-lived storage credentials for each table are fetched from the Unity Catalog credential vending API instead of using static storage credentials. Defaults to 'disabled'.")
        .help_link(DATABRICKS_DOCS),

    // Connection / resilience tuning (sql_warehouse mode)
    ParameterSpec::runtime("max_concurrent_requests")
        .description("Maximum number of concurrent HTTP requests to the Databricks endpoint. Also controls the SQL Warehouse API request semaphore in sql_warehouse mode.")
        .default("8"),
    ParameterSpec::runtime("http_max_retries")
        .description("Maximum number of HTTP-level retries for transient failures (429, 5xx).")
        .default("3"),
    ParameterSpec::runtime("backoff_method")
        .description("Backoff strategy for transient HTTP retries.")
        .one_of(&["fibonacci", "exponential"])
        .default("fibonacci"),
    ParameterSpec::runtime("statement_max_retries")
        .description("Maximum number of poll retries when waiting for async statement completion.")
        .default("14"),
    ParameterSpec::runtime("disable_on_permanent_error")
        .description("When true, non-retryable errors (401, 403, 404) permanently disable the connector to prevent a thundering herd of failed requests.")
        .default("true"),
    ParameterSpec::runtime("requests_per_second_limit")
        .description("Maximum number of HTTP requests per second to the Databricks endpoint. Overrides runtime.params.http_requests_per_second_limit when set."),
    ParameterSpec::runtime("requests_per_minute_limit")
        .description("Maximum number of HTTP requests per minute to the Databricks endpoint. Overrides runtime.params.http_requests_per_minute_limit when set."),
    ParameterSpec::runtime("rate_control_jitter_min")
        .description("Minimum random delay added before Databricks HTTP requests when rate control is active. Overrides runtime.params.http_rate_control_jitter_min when set. Accepts durations such as '5ms' or '0ms'. Defaults to 5ms when a request-rate limit is configured, otherwise 0ms."),
    ParameterSpec::runtime("rate_control_jitter_max")
        .description("Maximum random delay added before Databricks HTTP requests when rate control is active. Overrides runtime.params.http_rate_control_jitter_max when set. Accepts durations such as '10ms' or '0ms'. Defaults to 10ms when a request-rate limit is configured, otherwise 0ms."),
    ParameterSpec::runtime("rate_control_acquire_timeout")
        .description("Maximum time a Databricks HTTP request waits for rate-control capacity before it fails. Overrides runtime.params.http_rate_control_acquire_timeout when set. Accepts durations such as '30s' or '500ms'. Defaults to `client_timeout`. Use '0' for no limit."),

    ParameterSpec::component("token")
        .secret()
        .description("The personal access token used to authenticate against the DataBricks API.")
        .help_link(DATABRICKS_DOCS),
    ParameterSpec::runtime("mode")
        .description("The execution mode for running queries.")
        .one_of(&["spark_connect", "delta_lake", "sql_warehouse"])
        .default("spark_connect")
        .help_link(DATABRICKS_DOCS),
    ParameterSpec::runtime("client_timeout")
        .description("HTTP client request timeout. In 'delta_lake' mode, applies to the object store client. In 'sql_warehouse' mode, applies per-HTTP-call (statement submit, status poll, chunk fetch) — set to the longest expected single call, not total query duration. Accepts durations like '30s' or '5m'. Default: 30s."),
    ParameterSpec::runtime("connect_timeout")
        .description("Timeout for establishing TCP/TLS connections to the Databricks API. Applies in 'sql_warehouse' mode. Accepts durations like '10s'. Default: 10s."),
    ParameterSpec::component("cluster_id").description("The ID of the compute cluster in Databricks to use for the query. Only valid when mode is spark_connect."),
    ParameterSpec::component("use_ssl").description("Use a TLS connection to connect to the Databricks Spark Connect endpoint.").default("true"),

    // Databricks authentication
    ParameterSpec::component("auth_mode")
        .description(AUTH_MODE_DESCRIPTION)
        .one_of_ignore_ascii_case(AUTH_MODES)
        .default("auto")
        .help_link(DATABRICKS_DOCS),

    // Databricks M2M Service Principal credentials
    ParameterSpec::component("client_id").secret().description("The client ID of the Databricks service principal. Defaults to `DATABRICKS_CLIENT_ID` for workload identity federation or beside a client secret."),
    ParameterSpec::component("client_secret").secret().description("The client secret of the Databricks service principal."),
    ParameterSpec::component("oidc_token_filepath").secret().description("A file that holds the workload's identity token, read again for every exchange, such as a Kubernetes projected service account token. With `databricks_client_id`, it authenticates with workload identity federation. Defaults to `DATABRICKS_OIDC_TOKEN_FILEPATH`."),
    ParameterSpec::component("token_audience").secret().description("The audience of the identity token Spice requests from a GitHub Actions job or the workload's cloud identity, such as the Databricks account ID. With `databricks_client_id`, it authenticates with workload identity federation. Defaults to `DATABRICKS_TOKEN_AUDIENCE`."),

    // S3 storage options
    ParameterSpec::component("aws_region")
        .description("The AWS region to use for S3 storage.")
        .secret(),
    ParameterSpec::component("aws_access_key_id")
        .description("The AWS access key ID to use for S3 storage.")
        .secret(),
    ParameterSpec::component("aws_secret_access_key")
        .description("The AWS secret access key to use for S3 storage.")
        .secret(),
    ParameterSpec::component("aws_session_token")
        .description(
            "The AWS session token to use for S3 storage. Required with temporary (STS) credentials.",
        )
        .secret(),
    ParameterSpec::component("aws_endpoint")
        .description("The AWS endpoint to use for S3 storage.")
        .secret(),
    ParameterSpec::component("aws_allow_http")
        .description("The AWS endpoint allow http scheme")
        .secret(),

    // Azure storage options
    ParameterSpec::component("azure_storage_account_name")
        .description("The storage account to use for Azure storage.")
        .secret(),
    ParameterSpec::component("azure_storage_account_key")
        .description("The storage account key to use for Azure storage.")
        .secret(),
    ParameterSpec::component("azure_storage_client_id")
        .description("The service principal client id for accessing the storage account.")
        .secret(),
    ParameterSpec::component("azure_storage_client_secret")
        .description("The service principal client secret for accessing the storage account.")
        .secret(),
    ParameterSpec::component("azure_storage_sas_key")
        .description("The shared access signature key for accessing the storage account.")
        .secret(),
    ParameterSpec::component("azure_storage_endpoint")
        .description("The endpoint for the Azure Blob storage account.")
        .secret(),

    // GCS storage options
    ParameterSpec::component("google_service_account")
        .description("Filesystem path to the Google service account JSON key file.")
        .secret(),
];

// ============================================================================
// Databricks Data Connector
// ============================================================================

/// Databricks data connector.
pub struct Databricks {
    read_provider: Arc<dyn Read>,
    /// SQL warehouse metadata lookup used to reject foreign tables on Classic
    /// warehouses before schema discovery reports them as queryable.
    sql_warehouse_type_provider: Option<Arc<dyn SqlWarehouseTypeProvider>>,
    initialization: ComponentInitialization,
    /// The client ID whose user tokens load this connector (U2M auth).
    user_token_client_id: Option<String>,
    metrics: Option<Arc<DatabricksMetrics>>,
    /// Unity Catalog client for table type detection and permission checking.
    /// Present when the connector was created with enough information to call UC APIs.
    uc_client: Option<Arc<UnityCatalogClient>>,
    /// Typed handle to the Delta read provider, present only in `delta_lake`
    /// mode. Used by `register_object_stores` to resolve table storage
    /// locations (which are only known after a UC round-trip) so the
    /// underlying object store can be registered on the cluster executor's
    /// runtime env.
    delta_provider: Option<Arc<DatabricksDelta>>,
    /// Original connector params, retained so `register_object_stores` can
    /// build the storage URL fragment understood by `SpiceObjectStoreRegistry`.
    /// Present only in `delta_lake` mode.
    storage_params: Option<Parameters>,
}

#[async_trait]
trait SqlWarehouseTypeProvider: Send + Sync {
    async fn is_classic_warehouse(&self) -> Result<bool, sql_warehouse::Error>;
}

#[async_trait]
impl SqlWarehouseTypeProvider for DatabricksSqlWarehouse {
    async fn is_classic_warehouse(&self) -> Result<bool, sql_warehouse::Error> {
        DatabricksSqlWarehouse::is_classic_warehouse(self).await
    }
}

impl std::fmt::Debug for Databricks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Databricks").finish_non_exhaustive()
    }
}

impl Databricks {
    /// Creates a new Databricks connector instance.
    ///
    /// # Errors
    ///
    /// Returns an error if required parameters are missing or invalid,
    /// or if the connection to Databricks fails.
    pub async fn new(
        component: &str,
        params: Parameters,
        io_runtime: Handle,
        token_provider_registry: Arc<TokenProviderRegistry>,
        shared_semaphore: Option<Arc<Semaphore>>,
        rate_controller: Option<Arc<RateController>>,
    ) -> Result<Self> {
        let mode = params.get("mode").expose().ok().unwrap_or_default();
        let endpoint = params
            .get("endpoint")
            .expose()
            .ok_or_else(|p| MissingParameterSnafu { parameter: p.0 }.build())?;

        let credential_vending = match params.get("credential_vending").expose().ok() {
            Some("enabled") => true,
            None | Some("disabled") => false,
            Some(other) => {
                return InvalidConfigurationSnafu {
                    message: format!(
                        "invalid value '{other}' for 'databricks_credential_vending'; valid values: 'enabled', 'disabled'"
                    ),
                }
                .fail();
            }
        };
        if credential_vending && mode != "delta_lake" {
            return InvalidConfigurationSnafu {
                message:
                    "'databricks_credential_vending' is only supported when 'mode' is 'delta_lake'"
                        .to_string(),
            }
            .fail();
        }

        let auth_credentials = Self::build_auth_credentials(&params)?;
        let initialization = match auth_credentials {
            AuthCredentials::U2M(_) => ComponentInitialization::OnTrigger,
            _ => ComponentInitialization::default(),
        };
        let user_token_client_id = match &auth_credentials {
            AuthCredentials::U2M(client_id) => Some(client_id.to_string()),
            _ => None,
        };

        match mode {
            "sql_warehouse" => {
                let sql_warehouse_id = params
                    .get("sql_warehouse_id")
                    .expose()
                    .ok_or_else(|p| MissingParameterSnafu { parameter: p.0 }.build())?;

                let token_provider = Self::get_token_provider(
                    component,
                    endpoint,
                    auth_credentials,
                    token_provider_registry,
                )
                .await?;

                let uc_client = match UnityCatalogClient::new_with_rate_controller(
                    Endpoint(endpoint.to_string()),
                    Some(Arc::clone(&token_provider)),
                    shared_semaphore.clone(),
                    rate_controller.clone(),
                ) {
                    Ok(client) => Some(Arc::new(client)),
                    Err(error) => {
                        tracing::warn!(
                            endpoint,
                            %error,
                            "Failed to initialize Unity Catalog client; UC table-type and permission validation is disabled"
                        );
                        None
                    }
                };

                let sql_warehouse_config =
                    runtime::catalogconnector::databricks::build_sql_warehouse_config(&params);

                let permissions: Arc<dyn data_components::schema_discovery::DatasetPermissions> =
                    if let Some(ref uc) = uc_client {
                        Arc::new(
                            data_components::databricks::sql_warehouse::DatabricksPermissions::new(
                                Arc::clone(uc),
                                false, // advisory only — table type unknown at dataset level; foreign tables must not be blocked
                            ),
                        )
                    } else {
                        Arc::new(data_components::schema_discovery::NoPermissionsCheck)
                    };

                let read_provider = Arc::new(
                    DatabricksSqlWarehouse::with_config_semaphore_permissions_and_rate_controller(
                        endpoint,
                        sql_warehouse_id,
                        token_provider,
                        sql_warehouse_config,
                        shared_semaphore,
                        permissions,
                        rate_controller,
                    )
                    .context(UnableToConstructDatabricksSqlWarehouseSnafu)?,
                );
                let metrics = Some(Arc::clone(read_provider.metrics()));

                Ok(Self {
                    read_provider: Arc::clone(&read_provider) as Arc<dyn Read>,
                    sql_warehouse_type_provider: Some(read_provider),
                    initialization,
                    user_token_client_id,
                    metrics,
                    uc_client,
                    delta_provider: None,
                    storage_params: None,
                })
            }
            "delta_lake" => {
                let storage_params = params.clone();
                let storage_options = params.to_secret_map();
                let token_provider: Arc<dyn TokenProvider> = match auth_credentials {
                    AuthCredentials::Token(token) => {
                        Arc::new(StaticTokenProvider::new(token.clone())) as Arc<dyn TokenProvider>
                    }
                    AuthCredentials::ServicePrincipal(client_id, client_secret) => {
                        Self::get_m2m_token_provider(
                            endpoint,
                            client_id,
                            client_secret,
                            &token_provider_registry,
                        )
                        .await?
                    }
                    AuthCredentials::U2M(client_id) => {
                        Self::get_u2m_token_provider(endpoint, client_id, &token_provider_registry)
                            .await?
                    }
                    AuthCredentials::WorkloadIdentity(identity) => {
                        Self::get_workload_identity_token_provider(
                            component,
                            endpoint,
                            identity,
                            &token_provider_registry,
                        )
                        .await?
                    }
                };

                let uc_client = match UnityCatalogClient::new_with_rate_controller(
                    Endpoint(endpoint.to_string()),
                    Some(Arc::clone(&token_provider)),
                    None,
                    rate_controller.clone(),
                ) {
                    Ok(client) => Some(Arc::new(client)),
                    Err(error) => {
                        tracing::warn!(
                            endpoint,
                            %error,
                            "Failed to initialize Unity Catalog client; UC table-type and permission validation is disabled"
                        );
                        None
                    }
                };

                let mut read_provider = DatabricksDelta::new(
                    Endpoint(endpoint.to_string()),
                    storage_options,
                    token_provider,
                    io_runtime,
                );
                if credential_vending {
                    if let Some(uc) = &uc_client {
                        read_provider = read_provider.with_credential_vending(Arc::clone(uc));
                    } else {
                        tracing::warn!(
                            "Unity Catalog credential vending is enabled, but the Unity Catalog client could not be initialized; falling back to configured storage credentials"
                        );
                    }
                }
                let delta_provider = Arc::new(read_provider);

                Ok(Self {
                    read_provider: Arc::clone(&delta_provider) as Arc<dyn Read>,
                    sql_warehouse_type_provider: None,
                    initialization,
                    user_token_client_id,
                    metrics: None,
                    uc_client,
                    delta_provider: Some(delta_provider),
                    storage_params: Some(storage_params),
                })
            }
            #[cfg(feature = "spark")]
            "spark_connect" => {
                let cluster_id = params
                    .get("cluster_id")
                    .ok_or_else(|p| MissingParameterSnafu { parameter: p.0 }.build())?;

                let databricks_use_ssl = match params.get("use_ssl").expose().ok() {
                    Some(value) => match value {
                        "true" => true,
                        "false" => false,
                        _ => return InvalidUsesslSnafu { value }.fail(),
                    },
                    None => true, // Default value
                };

                Self::build_spark_connect_connector(
                    component,
                    endpoint,
                    auth_credentials,
                    token_provider_registry,
                    cluster_id,
                    databricks_use_ssl,
                    rate_controller,
                )
                .await
            }
            #[cfg(not(feature = "spark"))]
            "spark_connect" => Err(Error::InvalidMode {
                value: "spark_connect (feature disabled - requires spark-connect-rs with arrow 57)"
                    .to_string(),
            }),
            _ => Err(Error::InvalidMode {
                value: mode.to_string(),
            }),
        }
    }

    /// Gets a token provider based on the auth credentials.
    ///
    /// # Errors
    ///
    /// Returns an error if token provider creation fails.
    pub async fn get_token_provider(
        component: &str,
        endpoint: &str,
        auth_credentials: AuthCredentials<'_>,
        token_provider_registry: Arc<TokenProviderRegistry>,
    ) -> Result<Arc<dyn TokenProvider>> {
        Ok(match auth_credentials {
            AuthCredentials::Token(token) => Arc::new(StaticTokenProvider::new(token.clone())),
            AuthCredentials::ServicePrincipal(client_id, client_secret) => {
                Self::get_m2m_token_provider(
                    endpoint,
                    client_id,
                    client_secret,
                    &token_provider_registry,
                )
                .await?
            }
            AuthCredentials::U2M(client_id) => {
                Self::get_u2m_token_provider(endpoint, client_id, &token_provider_registry).await?
            }
            AuthCredentials::WorkloadIdentity(identity) => {
                Self::get_workload_identity_token_provider(
                    component,
                    endpoint,
                    identity,
                    &token_provider_registry,
                )
                .await?
            }
        })
    }

    /// Builds authentication credentials from the provided parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the authentication configuration is invalid.
    pub fn build_auth_credentials(params: &Parameters) -> Result<AuthCredentials<'_>> {
        // The catalog connector selects credentials from the same parameters, so the precedence
        // between `databricks_auth_mode`, a token and service principal credentials lives in one
        // place; only the error type differs.
        runtime::token_providers::databricks::build_auth_credentials(params).map_err(|source| {
            match source {
                AuthConfigError::MissingParameter { parameter } => {
                    MissingParameterSnafu { parameter }.build()
                }
                AuthConfigError::InvalidConfiguration { message } => {
                    InvalidConfigurationSnafu { message }.build()
                }
            }
        })
    }

    #[cfg(feature = "spark")]
    async fn build_spark_connect_connector(
        component: &str,
        endpoint: &str,
        auth_credentials: AuthCredentials<'_>,
        token_provider_registry: Arc<TokenProviderRegistry>,
        cluster_id: &SecretString,
        databricks_use_ssl: bool,
        rate_controller: Option<Arc<RateController>>,
    ) -> Result<Self> {
        let read_provider = match auth_credentials {
            AuthCredentials::Token(token) => Arc::new(
                DatabricksSparkConnect::new_with_rate_controller(
                    endpoint.to_string(),
                    cluster_id.expose_secret().to_string(),
                    token.expose_secret().to_string(),
                    databricks_use_ssl,
                    rate_controller.clone(),
                )
                .await
                .context(UnableToConstructDatabricksSparkSnafu)?,
            ),

            AuthCredentials::ServicePrincipal(client_id, client_secret) => {
                let token_provider = Self::get_m2m_token_provider(
                    endpoint,
                    client_id,
                    client_secret,
                    &token_provider_registry,
                )
                .await?;

                Arc::new(
                    DatabricksSparkConnect::from_token_provider_with_rate_controller(
                        endpoint.to_string(),
                        cluster_id.expose_secret().to_string(),
                        databricks_use_ssl,
                        token_provider,
                        rate_controller.clone(),
                    )
                    .await
                    .context(UnableToConstructDatabricksSparkSnafu)?,
                )
            }

            AuthCredentials::U2M(client_id) => {
                let token_provider =
                    Self::get_u2m_token_provider(endpoint, client_id, &token_provider_registry)
                        .await?;

                Arc::new(
                    DatabricksSparkConnect::from_token_provider_with_rate_controller(
                        endpoint.to_string(),
                        cluster_id.expose_secret().to_string(),
                        databricks_use_ssl,
                        token_provider,
                        rate_controller.clone(),
                    )
                    .await
                    .context(UnableToConstructDatabricksSparkSnafu)?,
                )
            }

            AuthCredentials::WorkloadIdentity(identity) => {
                let token_provider = Self::get_workload_identity_token_provider(
                    component,
                    endpoint,
                    identity,
                    &token_provider_registry,
                )
                .await?;

                Arc::new(
                    DatabricksSparkConnect::from_token_provider_with_rate_controller(
                        endpoint.to_string(),
                        cluster_id.expose_secret().to_string(),
                        databricks_use_ssl,
                        token_provider,
                        rate_controller.clone(),
                    )
                    .await
                    .context(UnableToConstructDatabricksSparkSnafu)?,
                )
            }
        };

        Ok(Self {
            read_provider,
            sql_warehouse_type_provider: None,

            // Databricks spark connect doesn't support U2M, so no deferred loading
            initialization: ComponentInitialization::default(),
            user_token_client_id: None,
            metrics: None,
            uc_client: None,
            delta_provider: None,
            storage_params: None,
        })
    }

    /// Gets an M2M (machine-to-machine) token provider.
    ///
    /// # Errors
    ///
    /// Returns an error if token provider registration fails.
    pub async fn get_m2m_token_provider(
        endpoint: &str,
        client_id: &str,
        client_secret: &SecretString,
        token_provider_registry: &Arc<TokenProviderRegistry>,
    ) -> Result<Arc<dyn TokenProvider>> {
        token_provider_registry
            .get_or_create_provider(format!("databricks_m2m_{client_id}"), || async {
                DatabricksM2MTokenProvider::try_new(
                    endpoint.to_string(),
                    client_id.to_string(),
                    client_secret.clone(),
                )
                .await
            })
            .await
            .map_err(|e| Error::UnableToGetToken {
                source: Box::new(e),
            })
    }

    /// Gets a U2M (user-to-machine) token provider.
    ///
    /// # Errors
    ///
    /// Returns an error if token provider registration fails.
    pub async fn get_u2m_token_provider(
        endpoint: &str,
        client_id: &str,
        token_provider_registry: &Arc<TokenProviderRegistry>,
    ) -> Result<Arc<dyn TokenProvider>> {
        token_provider_registry
            .get_or_create_provider::<DatabricksU2MTokenProvider, std::convert::Infallible, _, _>(
                format!("databricks_u2m_{client_id}"),
                || async {
                    Ok(DatabricksU2MTokenProvider::new(
                        endpoint.to_string(),
                        client_id.to_string(),
                    ))
                },
            )
            .await
            .map_err(|err| Error::UnableToGetToken {
                source: Box::new(err),
            })
    }

    /// Gets the refreshing token provider of a service principal that authenticates with workload
    /// identity federation.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no identity token to request or the first exchange fails.
    pub async fn get_workload_identity_token_provider(
        component: &str,
        endpoint: &str,
        identity: WorkloadIdentity<'_>,
        token_provider_registry: &Arc<TokenProviderRegistry>,
    ) -> Result<Arc<dyn TokenProvider>> {
        runtime::token_providers::databricks::get_workload_identity_token_provider(
            component,
            endpoint,
            identity,
            token_provider_registry,
        )
        .await
        .map_err(|error| match error {
            // Both read as what to set, and a dataset load is retried after either.
            DatabricksAuthError::InvalidWorkloadIdentity { message, .. }
            | DatabricksAuthError::NoIdentityToken { message } => {
                InvalidConfigurationSnafu { message }.build()
            }
            other => Error::UnableToGetToken {
                source: Box::new(other),
            },
        })
    }

    /// Validates that a Unity Catalog table is of a supported type and that
    /// the current principal has read access.
    ///
    /// Returns `Ok(())` if validation passes or if it cannot be performed
    /// (e.g., table not found in UC — the table may not be a UC table at all).
    ///
    /// Returns an error when the UC API definitively reports an unsupported
    /// table type or when effective-permissions explicitly denies read access.
    /// Explicit denials are permanent errors to protect against thundering herd
    /// requests to the SQL Warehouse when credentials lack access.
    /// Ambiguous results (API unreachable, table not found) are advisory —
    /// Databricks query-time validation is the fallback.
    async fn validate_uc_table(
        &self,
        uc_client: &UnityCatalogClient,
        table_reference: &TableReference,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<()> {
        let full_name = table_reference.to_string();
        let requires_permission_check = match uc_client.get_table(table_reference).await {
            Ok(Some(uc_table)) => {
                if !uc_table.is_queryable() {
                    return Err(DataConnectorError::InvalidConfigurationNoSource {
                        dataconnector: "databricks".to_string(),
                        connector_component: ConnectorComponent::from(dataset),
                        message: format!(
                            "Unsupported Unity Catalog table type '{}' for table '{}'. Only MANAGED, EXTERNAL, FOREIGN, VIEW, MATERIALIZED_VIEW, and STREAMING_TABLE tables can be queried.",
                            uc_table.table_type, full_name
                        ),
                    });
                }
                if self.delta_provider.is_some() && uc_table.is_catalog_managed() {
                    return Err(DataConnectorError::InvalidConfigurationNoSource {
                        dataconnector: "databricks".to_string(),
                        connector_component: ConnectorComponent::from(dataset),
                        message: catalog_managed_delta_lake_message(&full_name),
                    });
                }
                tracing::debug!(
                    table = %full_name,
                    table_type = %uc_table.table_type,
                    "Unity Catalog table type is supported"
                );

                if uc_table.table_type.eq_ignore_ascii_case("FOREIGN")
                    && let Some(provider) = &self.sql_warehouse_type_provider
                {
                    match provider.is_classic_warehouse().await {
                        Ok(true) => {
                            return Err(classify_table_provider_error(
                                dataset,
                                Box::new(sql_warehouse::Error::ForeignTableOnClassicWarehouse {
                                    dataset_name: full_name,
                                    message: "Unity Catalog reports a FOREIGN table and the configured SQL warehouse is Classic"
                                        .to_string(),
                                }),
                            ));
                        }
                        Ok(false) => {}
                        Err(error) => {
                            tracing::warn!(
                                table = %full_name,
                                %error,
                                "Failed to determine SQL warehouse type for a foreign table; proceeding with schema discovery"
                            );
                        }
                    }
                }

                if uc_table.requires_read_permission_validation() {
                    true
                } else {
                    tracing::debug!(
                        table = %full_name,
                        table_type = %uc_table.table_type,
                        "Skipping strict Unity Catalog permission precheck for foreign table; Databricks validates access at query time"
                    );
                    false
                }
            }
            Ok(None) => {
                tracing::debug!(
                    table = %full_name,
                    "Table not found in Unity Catalog; skipping UC validation"
                );
                false
            }
            Err(e) => {
                tracing::warn!(
                    table = %full_name,
                    error = %e,
                    "Failed to check Unity Catalog table metadata; proceeding without validation"
                );
                false
            }
        };

        if requires_permission_check {
            match uc_client.get_effective_permissions(&full_name).await {
                Ok(Some(perms)) if !perms.has_read_permission() => {
                    tracing::warn!(
                        table = %full_name,
                        "Unity Catalog reports no read-compatible privilege"
                    );
                    tracing::debug!(
                        table = %full_name,
                        principals = ?perms.principals(),
                        privileges = ?perms.all_privileges(),
                        "Permission denial details"
                    );
                    return Err(DataConnectorError::InsufficientPermissions {
                        dataconnector: "databricks".to_string(),
                        connector_component: ConnectorComponent::from(dataset),
                        source: Box::<dyn std::error::Error + Send + Sync>::from(format!(
                            "No read-compatible privilege for table '{full_name}'. Grant SELECT or ALL PRIVILEGES on the table."
                        )),
                    });
                }
                Ok(Some(perms)) => {
                    tracing::debug!(
                        table = %full_name,
                        principals = ?perms.principals(),
                        "Unity Catalog permission check passed"
                    );
                }
                Ok(None) => {
                    tracing::debug!(
                        table = %full_name,
                        "Table not found when checking permissions; proceeding"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        table = %full_name,
                        error = %e,
                        "Failed to check Unity Catalog permissions; proceeding without validation"
                    );
                }
            }
        }

        Ok(())
    }
}

fn databricks_rate_control_url(endpoint: &str) -> Result<Url> {
    let endpoint = endpoint.trim_end_matches('/');
    let endpoint_url = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("https://{endpoint}")
    };

    Url::parse(&endpoint_url).map_err(|source| Error::InvalidConfiguration {
        message: format!("Invalid Databricks endpoint '{endpoint}': {source}"),
    })
}

async fn reserve_databricks_rate_controller<S: std::hash::BuildHasher>(
    params: &Parameters,
    runtime_rate_control_params: Option<&HashMap<String, String, S>>,
    rate_control_registry: Arc<http_rate_control::HttpRateControlRegistry>,
    component: &ConnectorComponent,
    spicepod_name: &str,
) -> DataConnectorResult<Option<http_rate_control::SharedRateControllerReservation>> {
    let ConnectorComponent::Dataset(dataset) = component else {
        return Ok(None);
    };

    let endpoint = params.get("endpoint").expose().ok_or_else(|p| {
        DataConnectorError::InvalidConfigurationNoSource {
            dataconnector: CONNECTOR_NAME.to_string(),
            connector_component: ConnectorComponent::from(dataset),
            message: format!("A required parameter was missing: {}", p.0),
        }
    })?;
    let base_url = databricks_rate_control_url(endpoint).map_err(|source| {
        DataConnectorError::InvalidConfigurationNoSource {
            dataconnector: CONNECTOR_NAME.to_string(),
            connector_component: ConnectorComponent::from(dataset),
            message: source.to_string(),
        }
    })?;
    // The Databricks clients (Unity Catalog, SQL Warehouse, Spark Connect) do
    // not yet record per-request outcomes, so the configured limits apply
    // unchanged.
    let mut rate_control = http_rate_control::resolve_limits_for_component(
        params,
        runtime_rate_control_params,
        component,
        CONNECTOR_NAME,
    )?;
    rate_control.apply_default_acquire_timeout(
        runtime::catalogconnector::databricks::effective_client_timeout(params),
    );

    Arc::clone(&rate_control_registry)
        .reserve_shared_rate_controller_for_component(
            &base_url,
            &rate_control,
            spicepod_name,
            component,
            CONNECTOR_NAME,
        )
        .await
        .map(Some)
}

// ============================================================================
// Data Connector Factory
// ============================================================================
#[derive(Default, Clone)]
pub struct DatabricksFactory;

impl DatabricksFactory {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self) as Arc<dyn DataConnectorFactory>
    }
}

impl DataConnectorFactory for DatabricksFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
        {
            let aws_region = params
                .parameters
                .get("aws_region")
                .expose()
                .ok()
                .map(ToString::to_string);
            let param_map = params.parameters.to_secret_map();

            Box::pin(async move {
                let app = context.app();

                // Initialize AWS SDK credentials if not using explicit credentials
                if !aws_sdk_credential_bridge::has_explicit_credentials(
                    &param_map,
                    "aws_access_key_id",
                    "aws_secret_access_key",
                ) && let Err(err) =
                    aws_sdk_credential_bridge::get_or_init_sdk_config_with_region(
                        aws_region.as_deref(),
                    )
                    .await
                {
                    tracing::warn!(
                        "Unable to initialize AWS credentials for Databricks connector: {err}"
                    );
                }

                let shared_semaphore = if matches!(
                    params.parameters.get("mode").expose().ok(),
                    Some("sql_warehouse")
                ) {
                    match (
                        params.parameters.get("endpoint").expose().ok(),
                        params.parameters.get("sql_warehouse_id").expose().ok(),
                    ) {
                        (Some(endpoint), Some(warehouse_id)) => {
                            let config =
                                runtime::catalogconnector::databricks::build_sql_warehouse_config(
                                    &params.parameters,
                                );
                            Some(sql_warehouse::shared_request_semaphore(
                                endpoint,
                                warehouse_id,
                                config.max_concurrent_requests,
                            )?)
                        }
                        _ => None,
                    }
                } else {
                    None
                };

                let rate_control_reservation = reserve_databricks_rate_controller(
                    &params.parameters,
                    Some(&app.runtime.params),
                    context.http_rate_control_registry(),
                    &params.component,
                    app.name.as_str(),
                )
                .await?;
                let rate_controller = rate_control_reservation
                    .as_ref()
                    .and_then(|reservation| reservation.shared().controller.clone());

                let component = match &params.component {
                    ConnectorComponent::Catalog(catalog) => {
                        format!("catalog '{}' (databricks)", catalog.name)
                    }
                    ConnectorComponent::Dataset(dataset) => {
                        format!("dataset '{}' (databricks)", dataset.name)
                    }
                };
                let databricks_result = Databricks::new(
                    &component,
                    params.parameters,
                    params.io_runtime,
                    context.token_provider_registry(),
                    shared_semaphore,
                    rate_controller,
                )
                .await;

                match databricks_result {
                    Ok(databricks) => {
                        if let Some(reservation) = rate_control_reservation {
                            reservation.commit().await?;
                        }
                        Ok(Arc::new(databricks) as Arc<dyn DataConnector>)
                    }
                    Err(error) => {
                        if let Some(reservation) = rate_control_reservation {
                            reservation.rollback().await;
                        }
                        Err(error.into())
                    }
                }
            })
        }
    }

    fn prefix(&self) -> &'static str {
        "databricks"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }
}

#[async_trait]
impl DataConnector for Databricks {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        _context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        let table_reference = TableReference::from(dataset.path());

        // If we have a UC client and the table reference is fully qualified
        // (catalog.schema.table), validate the table type and permissions
        // upfront before attempting to create the table provider.
        if let Some(uc_client) = &self.uc_client
            && table_reference.catalog().is_some()
            && table_reference.schema().is_some()
        {
            self.validate_uc_table(uc_client, &table_reference, dataset)
                .await?;
        }

        self.read_provider
            .table_provider(table_reference)
            .await
            .map_err(|source| classify_table_provider_error(dataset, source))
    }

    fn initialization(&self) -> ComponentInitialization {
        self.initialization
    }

    fn user_token_client_id(&self) -> Option<&str> {
        self.user_token_client_id.as_deref()
    }

    fn metrics_provider(&self) -> Option<Arc<dyn MetricsProvider>> {
        self.metrics.as_ref().map(|m| {
            Arc::new(DatabricksMetricsProvider {
                metrics: Arc::clone(m),
            }) as Arc<dyn MetricsProvider>
        })
    }

    async fn register_object_stores(
        &self,
        dataset: &DatasetSpec,
        runtime_env: &Arc<RuntimeEnv>,
    ) -> DataConnectorResult<()> {
        // Only `delta_lake` mode produces object-store-backed scans on the
        // executor. `sql_warehouse` and `spark_connect` execute on Databricks
        // and surface as Flight/Arrow streams; nothing to register.
        let (Some(delta), Some(params)) = (&self.delta_provider, &self.storage_params) else {
            return Ok(());
        };

        // Executors build their own object stores from the static storage
        // params encoded below; vended Unity Catalog credentials live only in
        // the head node's table provider and do not propagate.
        if delta.credential_vending_enabled() {
            tracing::warn!(
                dataset = %dataset.name,
                "Unity Catalog credential vending is not supported for distributed query execution; executors will use the configured static storage credentials"
            );
        }

        // Resolve the underlying storage location via Unity Catalog. This is
        // the bare URL (e.g. `s3://databricks-workspace-stack-bfa88-bucket/...`)
        // that DataFusion will look up in `runtime_env().object_store(url)`
        // when executing the decoded `ParquetSource` on the executor.
        let table_reference = TableReference::from(dataset.path());
        let storage_location =
            delta
                .resolve_table_uri(table_reference)
                .await
                .map_err(|source| DataConnectorError::UnableToConnectInternal {
                    dataconnector: "databricks".to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    source,
                })?;

        let mut parsed = url::Url::parse(&storage_location).map_err(|source| {
            DataConnectorError::UnableToConnectInternal {
                dataconnector: "databricks".to_string(),
                connector_component: ConnectorComponent::from(dataset),
                source: Box::new(source),
            }
        })?;

        // Encode the connector's storage params as the URL fragment so
        // `SpiceObjectStoreRegistry::get_store` can build the right object
        // store. `storage_registry_params` returns just the AWS/Azure/GCS
        // entries with their prefixed names rewritten to the registry's
        // canonical names; Databricks-internal params (`endpoint`, `token`)
        // are excluded.
        let mut fragment_builder = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in params.storage_registry_params() {
            fragment_builder.append_pair(&key, value.expose_secret());
        }
        parsed.set_fragment(Some(fragment_builder.finish().as_str()));

        let listing_url = ListingTableUrl::parse(parsed).map_err(|source| {
            DataConnectorError::UnableToConnectInternal {
                dataconnector: "databricks".to_string(),
                connector_component: ConnectorComponent::from(dataset),
                source: Box::new(source),
            }
        })?;

        runtime_env.object_store(&listing_url).map_err(|source| {
            DataConnectorError::UnableToConnectInternal {
                dataconnector: "databricks".to_string(),
                connector_component: ConnectorComponent::from(dataset),
                source: Box::new(source),
            }
        })?;

        let mut redacted = <ListingTableUrl as AsRef<url::Url>>::as_ref(&listing_url).clone();
        redacted.set_fragment(None);
        tracing::debug!(
            "Configured object storage for Databricks Dataset {} ({redacted})",
            dataset.name,
        );
        Ok(())
    }
}

/// Classifies a table-provider error, promoting Databricks-specific
/// configuration failures (e.g. foreign tables on Classic SQL warehouses)
/// into permanent, non-retriable errors so the runtime surfaces them
/// immediately instead of retrying indefinitely.
/// Error for a catalog-managed Delta table requested in `delta_lake` mode.
fn catalog_managed_delta_lake_message(full_name: &str) -> String {
    format!(
        "Table '{full_name}' is a catalog-managed Delta table, and Databricks does not allow reading it directly from storage. Set `mode` to `sql_warehouse` or `spark_connect`. See: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
    )
}

fn classify_table_provider_error(
    dataset: &DatasetSpec,
    source: Box<dyn std::error::Error + Send + Sync>,
) -> DataConnectorError {
    if let Some(message) = databricks_invalid_configuration_message(&*source) {
        return DataConnectorError::InvalidConfigurationNoSource {
            dataconnector: "databricks".to_string(),
            connector_component: ConnectorComponent::from(dataset),
            message,
        };
    }

    if is_permission_denied_in_chain(&*source) {
        return DataConnectorError::InsufficientPermissions {
            dataconnector: "databricks".to_string(),
            connector_component: ConnectorComponent::from(dataset),
            source,
        };
    }

    DataConnectorError::UnableToGetReadProvider {
        dataconnector: "databricks".to_string(),
        connector_component: ConnectorComponent::from(dataset),
        source,
    }
}

/// Walks the error chain looking for permission-denied signals from the
/// `discover_schema` path (e.g. `PERMISSION_DENIED` on `DESCRIBE TABLE`).
fn is_permission_denied_in_chain(source: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(source);
    while let Some(err) = current {
        let msg = err.to_string();
        if msg.contains("Access denied") || msg.contains("PERMISSION_DENIED") {
            return true;
        }
        current = err.source();
    }
    false
}

fn databricks_invalid_configuration_message(
    source: &(dyn std::error::Error + 'static),
) -> Option<String> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(source);
    while let Some(err) = current {
        if let Some(error) = err.downcast_ref::<sql_warehouse::Error>() {
            match error {
                sql_warehouse::Error::ForeignTableOnClassicWarehouse { .. }
                | sql_warehouse::Error::UnsupportedDataSource { .. } => {
                    return Some(error.to_string());
                }
                _ => {}
            }
        }
        if let Some(error @ delta::Error::UnsupportedStorageLocation { .. }) =
            err.downcast_ref::<delta::Error>()
        {
            return Some(error.to_string());
        }
        current = err.source();
    }

    None
}

// ============================================================================
// Databricks Metrics Provider
// ============================================================================

#[derive(Debug, Clone)]
struct DatabricksMetricsProvider {
    metrics: Arc<DatabricksMetrics>,
}

const DATABRICKS_METRICS: &[MetricSpec] = &[
    // -- Request metrics --
    MetricSpec::new("requests_total", MetricType::ObservableCounterU64)
        .description("Total HTTP requests issued to the SQL Warehouse API"),
    MetricSpec::new("retries_total", MetricType::ObservableCounterU64)
        .description("Total HTTP retries performed for transient failures"),
    MetricSpec::new("permanent_errors_total", MetricType::ObservableCounterU64).description(
        "Total non-retryable errors (401, 403, 404) that permanently disabled the connector",
    ),
    MetricSpec::new("inflight_operations", MetricType::ObservableGaugeU64)
        .description(
            "Current number of in-flight SQL Warehouse operations holding a concurrency permit",
        )
        .auto_register(),
    // -- Statement metrics --
    MetricSpec::new(
        "statements_executed_total",
        MetricType::ObservableCounterU64,
    )
    .description("Total SQL statements submitted for execution"),
    MetricSpec::new("statement_polls_total", MetricType::ObservableCounterU64)
        .description("Total polls made when waiting for async statement completion"),
    MetricSpec::new("statements_failed_total", MetricType::ObservableCounterU64)
        .description("Total SQL statements that completed with FAILED status"),
    // -- Connection pool metrics --
    MetricSpec::new("pool_connections_total", MetricType::ObservableCounterU64)
        .description("Total virtual pool connect() calls"),
    MetricSpec::new("pool_active_connections", MetricType::ObservableGaugeU64)
        .description("Current number of active connection handles"),
    // -- Concurrency metrics --
    MetricSpec::new(
        "semaphore_available_permits",
        MetricType::ObservableGaugeU64,
    )
    .description("Current number of available concurrency permits in the request semaphore"),
    // -- Data transfer metrics --
    MetricSpec::new("chunks_fetched_total", MetricType::ObservableCounterU64)
        .description("Total Arrow result chunks fetched from external links"),
    // -- Connector state --
    MetricSpec::new("connector_disabled", MetricType::ObservableGaugeU64)
        .description("Whether the connector is permanently disabled (1 = disabled, 0 = active)"),
];

impl MetricsProvider for DatabricksMetricsProvider {
    fn component_type(&self) -> ComponentType {
        ComponentType::Dataset
    }

    fn component_name(&self) -> &'static str {
        "databricks"
    }

    fn available_metrics(&self) -> &'static [MetricSpec] {
        DATABRICKS_METRICS
    }

    fn callback_to_observe_metric(
        &self,
        metric: &MetricSpec,
        attributes: Vec<KeyValue>,
    ) -> Option<ObserveMetricCallback> {
        let metrics = Arc::clone(&self.metrics);
        match metric.name {
            "requests_total" => Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                instrument.observe(
                    metrics
                        .requests_total
                        .load(std::sync::atomic::Ordering::Relaxed),
                    &attributes,
                );
            }))),
            "retries_total" => Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                instrument.observe(
                    metrics
                        .retries_total
                        .load(std::sync::atomic::Ordering::Relaxed),
                    &attributes,
                );
            }))),
            "permanent_errors_total" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .permanent_errors_total
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "inflight_operations" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .inflight_operations
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "statements_executed_total" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .statements_executed_total
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "statement_polls_total" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .statement_polls_total
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "statements_failed_total" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .statements_failed_total
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "pool_connections_total" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .pool_connections_total
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "pool_active_connections" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .pool_active_connections
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "semaphore_available_permits" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    let permits = metrics
                        .semaphore
                        .as_ref()
                        .map_or(0, |s| s.available_permits() as u64);
                    instrument.observe(permits, &attributes);
                })))
            }
            "chunks_fetched_total" => {
                Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                    instrument.observe(
                        metrics
                            .chunks_fetched_total
                            .load(std::sync::atomic::Ordering::Relaxed),
                        &attributes,
                    );
                })))
            }
            "connector_disabled" => Some(ObserveMetricCallback::U64(Box::new(move |instrument| {
                let disabled = u64::from(
                    metrics
                        .permanently_disabled
                        .load(std::sync::atomic::Ordering::Relaxed),
                );
                instrument.observe(disabled, &attributes);
            }))),
            _ => None,
        }
    }
}

/// The name used to identify this connector in configuration.
pub const CONNECTOR_NAME: &str = "databricks";

/// Returns a new instance of the `Databricks` data connector factory.
#[must_use]
pub fn factory() -> Arc<dyn DataConnectorFactory> {
    DatabricksFactory::new_arc()
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::catalog_managed_delta_lake_message;

    #[test]
    fn catalog_managed_delta_lake_message_text() {
        assert_eq!(
            catalog_managed_delta_lake_message("c.s.t"),
            "Table 'c.s.t' is a catalog-managed Delta table, and Databricks does not allow reading it directly from storage. Set `mode` to `sql_warehouse` or `spark_connect`. See: https://spiceai.org/docs/components/data-connectors/databricks#parameters"
        );
    }

    use super::*;
    use app::App;
    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema},
        datasource::MemTable,
    };
    use runtime::Runtime;
    use runtime::component::dataset::Dataset;
    use runtime::component::dataset::builder::DatasetBuilder;
    use secrecy::ExposeSecret;
    use std::{
        collections::VecDeque,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::Mutex,
    };

    /// A user-to-machine connector initializes on a request and reports the client ID that
    /// request's user token is matched on.
    #[tokio::test]
    async fn a_u2m_connector_reports_its_client_id() {
        let parameters = Parameters::try_new(
            "connector databricks",
            [
                ("mode", "delta_lake"),
                ("databricks_endpoint", "http://127.0.0.1:1"),
                ("databricks_auth_mode", "u2m"),
                ("databricks_client_id", "u2m-client"),
            ]
            .into_iter()
            .map(|(key, value)| (key.to_string(), secrecy::SecretString::from(value)))
            .collect(),
            "databricks",
            Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("U2M parameters should be accepted for databricks");

        let databricks = Databricks::new(
            "u2m",
            parameters,
            tokio::runtime::Handle::current(),
            Arc::new(TokenProviderRegistry::new()),
            None,
            None,
        )
        .await
        .expect("a U2M connector builds");

        assert_eq!(databricks.user_token_client_id(), Some("u2m-client"));
        assert!(databricks.initialization().is_on_trigger());
    }

    /// Temporary (STS) credentials only authenticate when the session token travels with
    /// the key and secret, so `databricks_aws_session_token` has to survive into the storage
    /// options handed to the Delta Lake reader.
    #[tokio::test]
    async fn databricks_aws_session_token_reaches_delta_storage_options() {
        let parameters = Parameters::try_new(
            "connector databricks",
            vec![
                (
                    "databricks_endpoint".to_string(),
                    secrecy::SecretString::from("dbc-abcd.cloud.databricks.com"),
                ),
                (
                    "databricks_aws_access_key_id".to_string(),
                    secrecy::SecretString::from("ASIAEXAMPLE"),
                ),
                (
                    "databricks_aws_secret_access_key".to_string(),
                    secrecy::SecretString::from("secret"),
                ),
                (
                    "databricks_aws_session_token".to_string(),
                    secrecy::SecretString::from("FwoSessionToken"),
                ),
            ],
            "databricks",
            Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("temporary credential parameters should be accepted for databricks");

        let storage_options = parameters.to_secret_map();
        assert_eq!(
            storage_options
                .get("aws_session_token")
                .map(ExposeSecret::expose_secret),
            Some("FwoSessionToken"),
            "session token must reach the Delta Lake storage options"
        );
    }

    #[test]
    fn databricks_parameters_include_http_rate_control() {
        for parameter_name in [
            "max_concurrent_requests",
            "requests_per_second_limit",
            "requests_per_minute_limit",
            "rate_control_jitter_min",
            "rate_control_jitter_max",
            "rate_control_acquire_timeout",
        ] {
            assert!(
                PARAMETERS
                    .iter()
                    .any(|parameter| parameter.name == parameter_name),
                "missing Databricks data connector parameter {parameter_name}"
            );
        }
    }

    #[derive(Clone)]
    struct MockRead {
        call_count: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Read for MockRead {
        async fn table_provider(
            &self,
            _table_reference: TableReference,
        ) -> Result<Arc<dyn TableProvider + 'static>, Box<dyn std::error::Error + Send + Sync>>
        {
            self.call_count.fetch_add(1, Ordering::SeqCst);

            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let table = MemTable::try_new(Arc::clone(&schema), vec![Vec::new()])?;

            Ok(Arc::new(table))
        }
    }

    struct MockSqlWarehouseTypeProvider {
        is_classic: bool,
    }

    #[async_trait]
    impl SqlWarehouseTypeProvider for MockSqlWarehouseTypeProvider {
        async fn is_classic_warehouse(&self) -> Result<bool, sql_warehouse::Error> {
            Ok(self.is_classic)
        }
    }

    #[derive(Clone)]
    struct MockHttpResponse {
        status_line: &'static str,
        headers: Vec<(String, String)>,
        body: String,
    }

    impl MockHttpResponse {
        fn json(status_line: &'static str, body: impl Into<String>) -> Self {
            Self {
                status_line,
                headers: vec![("Content-Type".to_string(), "application/json".to_string())],
                body: body.into(),
            }
        }

        fn empty(status_line: &'static str) -> Self {
            Self {
                status_line,
                headers: Vec::new(),
                body: String::new(),
            }
        }
    }

    async fn start_mock_server(
        responses: Vec<MockHttpResponse>,
    ) -> (String, Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("should bind to a port");
        let addr = listener
            .local_addr()
            .expect("should have a listener address");
        let queued_responses = Arc::new(Mutex::new(VecDeque::from(responses)));
        let requests = Arc::new(AtomicUsize::new(0));
        let captured_requests = Arc::new(Mutex::new(Vec::new()));

        let requests_for_server = Arc::clone(&requests);
        let captured_requests_for_server = Arc::clone(&captured_requests);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };

                let queued_responses = Arc::clone(&queued_responses);
                let requests = Arc::clone(&requests_for_server);
                let captured_requests = Arc::clone(&captured_requests_for_server);
                tokio::spawn(async move {
                    let captured_request = read_http_request(&mut stream).await;
                    requests.fetch_add(1, Ordering::SeqCst);
                    captured_requests
                        .lock()
                        .await
                        .push(String::from_utf8_lossy(&captured_request).into_owned());

                    let response = queued_responses
                        .lock()
                        .await
                        .pop_front()
                        .unwrap_or_else(|| MockHttpResponse::json("200 OK", r#"{"ok":true}"#));

                    let mut http_response = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        response.status_line,
                        response.body.len()
                    );
                    for (header_name, header_value) in response.headers {
                        let _ = std::fmt::Write::write_fmt(
                            &mut http_response,
                            format_args!("{header_name}: {header_value}\r\n"),
                        );
                    }
                    http_response.push_str("\r\n");
                    http_response.push_str(&response.body);

                    let _ = stream.write_all(http_response.as_bytes()).await;
                });
            }
        });

        (format!("http://{addr}"), requests, captured_requests)
    }

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut captured_request = Vec::with_capacity(4096);
            let mut buf = [0u8; 1024];
            let mut expected_total_len = None;

            loop {
                let bytes_read = match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(bytes_read) => bytes_read,
                };

                captured_request.extend_from_slice(&buf[..bytes_read]);

                if expected_total_len.is_none() {
                    expected_total_len = expected_http_request_len(&captured_request);
                }

                if let Some(expected_total_len) = expected_total_len
                    && captured_request.len() >= expected_total_len
                {
                    break;
                }
            }

            captured_request
        })
        .await
        .unwrap_or_default()
    }

    fn expected_http_request_len(request: &[u8]) -> Option<usize> {
        let headers_end = request
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|position| position + 4)?;

        let content_length = String::from_utf8_lossy(&request[..headers_end])
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if name.trim().eq_ignore_ascii_case("Content-Length") {
                    value.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);

        Some(headers_end.saturating_add(content_length))
    }

    /// Databricks does not declare the adaptive tuning parameters
    /// (`rate_control_failure_threshold`, `rate_control_window`), so resolving
    /// its rate control must not look them up: an undeclared lookup panics,
    /// which would fail every Databricks dataset at load.
    #[tokio::test]
    async fn databricks_rate_control_resolves_without_adaptive_parameters() {
        let parameters = Parameters::try_new(
            "connector databricks",
            vec![(
                "databricks_endpoint".to_string(),
                secrecy::SecretString::from("dbc-abcd.cloud.databricks.com"),
            )],
            "databricks",
            Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("databricks parameters should be accepted");
        let dataset = make_dataset("databricks:catalog.schema.table", "no_adaptive").await;
        let component = ConnectorComponent::from(&dataset);

        reserve_databricks_rate_controller(
            &parameters,
            None::<&HashMap<String, String>>,
            Arc::new(http_rate_control::HttpRateControlRegistry::default()),
            &component,
            "spicepod",
        )
        .await
        .expect("a Databricks dataset with no rate-control parameters should resolve");
    }

    /// Databricks bounds its rate-control wait with its own `client_timeout`,
    /// the rule the HTTPS and GraphQL connectors follow. Datasets that share an
    /// origin then resolve the same bound whichever connector reaches it first.
    #[tokio::test]
    async fn databricks_rate_control_defaults_the_acquire_timeout_to_client_timeout() {
        let parameters = Parameters::try_new(
            "connector databricks",
            vec![
                (
                    "databricks_endpoint".to_string(),
                    secrecy::SecretString::from("dbc-abcd.cloud.databricks.com"),
                ),
                (
                    "databricks_requests_per_second_limit".to_string(),
                    secrecy::SecretString::from("10"),
                ),
                (
                    "client_timeout".to_string(),
                    secrecy::SecretString::from("45s"),
                ),
            ],
            "databricks",
            Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("databricks parameters should be accepted");
        let dataset = make_dataset("databricks:catalog.schema.table", "acquire_timeout").await;
        let component = ConnectorComponent::from(&dataset);

        let reservation = reserve_databricks_rate_controller(
            &parameters,
            None::<&HashMap<String, String>>,
            Arc::new(http_rate_control::HttpRateControlRegistry::default()),
            &component,
            "spicepod",
        )
        .await
        .expect("a Databricks dataset with a rate limit should resolve")
        .expect("a dataset reserves a rate controller");

        assert_eq!(
            reservation.shared().config.acquire_timeout,
            Some(std::time::Duration::from_secs(45)),
            "the acquire bound must come from client_timeout"
        );
    }

    /// Databricks does not record request outcomes yet, so its adaptive
    /// controller stays at full admission and the configured limits apply
    /// unchanged. The runtime-wide adaptive tuning defaults must not stop a
    /// Databricks dataset from loading.
    #[tokio::test]
    async fn databricks_rate_control_applies_the_configured_limits() {
        let parameters = Parameters::try_new(
            "connector databricks",
            vec![
                (
                    "databricks_endpoint".to_string(),
                    secrecy::SecretString::from("dbc-abcd.cloud.databricks.com"),
                ),
                (
                    "databricks_requests_per_second_limit".to_string(),
                    secrecy::SecretString::from("10"),
                ),
            ],
            "databricks",
            Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("databricks parameters should be accepted");
        let runtime_params = HashMap::from([
            (
                "http_rate_control_failure_threshold".to_string(),
                "25%".to_string(),
            ),
            ("http_rate_control_window".to_string(), "30s".to_string()),
        ]);
        let dataset = make_dataset("databricks:catalog.schema.table", "adaptive_default").await;
        let component = ConnectorComponent::from(&dataset);

        let reservation = reserve_databricks_rate_controller(
            &parameters,
            Some(&runtime_params),
            Arc::new(http_rate_control::HttpRateControlRegistry::default()),
            &component,
            "spicepod",
        )
        .await
        .expect("the runtime-wide adaptive defaults must not fail a Databricks dataset");
        let reservation = reservation.expect("a dataset reserves a rate controller");
        let controller = reservation
            .shared()
            .controller
            .as_ref()
            .expect("a rate-limited dataset has a controller");
        assert_eq!(
            controller.admission_coefficient(),
            Some(1.0),
            "with no reported outcomes the configured limits apply unchanged"
        );
        reservation.rollback().await;
    }

    async fn make_dataset(from: &str, name: &str) -> Dataset {
        let runtime = Arc::new(Runtime::builder().build().await);
        DatasetBuilder::try_new(from.to_string(), name)
            .expect("valid test dataset name")
            .with_app(Arc::new(App::default()))
            .with_runtime(runtime)
            .build()
            .expect("test dataset should build")
    }

    async fn run_read_provider_with_uc_responses(
        dataset_from: &str,
        responses: Vec<MockHttpResponse>,
    ) -> (DataConnectorResult<()>, usize, usize, Vec<String>) {
        run_read_provider_with_uc_responses_and_warehouse_type(dataset_from, responses, None).await
    }

    async fn run_read_provider_with_uc_responses_and_warehouse_type(
        dataset_from: &str,
        responses: Vec<MockHttpResponse>,
        sql_warehouse_type_provider: Option<Arc<dyn SqlWarehouseTypeProvider>>,
    ) -> (DataConnectorResult<()>, usize, usize, Vec<String>) {
        let (endpoint, requests, captured_requests) = start_mock_server(responses).await;

        let read_call_count = Arc::new(AtomicUsize::new(0));
        let connector = Databricks {
            read_provider: Arc::new(MockRead {
                call_count: Arc::clone(&read_call_count),
            }),
            sql_warehouse_type_provider,
            initialization: ComponentInitialization::default(),
            user_token_client_id: None,
            metrics: None,
            uc_client: Some(Arc::new(
                UnityCatalogClient::new(Endpoint(endpoint), None, None)
                    .expect("mock Unity Catalog client should be created"),
            )),
            delta_provider: None,
            storage_params: None,
        };
        let dataset = make_dataset(dataset_from, "tpch_sf400_part").await;

        let context =
            runtime::dataconnector::parameters::RuntimeConnectorContext::for_dataset(&dataset);
        let result = DataConnector::read_provider(&connector, &context, &dataset)
            .await
            .map(|_| ());
        let captured_requests = captured_requests.lock().await.clone();

        (
            result,
            read_call_count.load(Ordering::SeqCst),
            requests.load(Ordering::SeqCst),
            captured_requests,
        )
    }

    #[tokio::test]
    async fn test_classify_table_provider_error_matches_typed_foreign_table_error_in_chain() {
        let dataset =
            make_dataset("databricks:catalog.schema.foreign_table", "foreign_table").await;
        let source: Box<dyn std::error::Error + Send + Sync> =
            Box::new(sql_warehouse::Error::ForeignTableOnClassicWarehouse {
                dataset_name: "catalog.schema.foreign_table".to_string(),
                message: "[UNSUPPORTED_DATA_SOURCE] foreign tables require Pro or Serverless"
                    .to_string(),
            });

        let err = classify_table_provider_error(&dataset, source);

        match err {
            DataConnectorError::InvalidConfigurationNoSource { message, .. } => {
                assert!(
                    message.contains("Lakehouse Federation foreign table"),
                    "expected the typed Databricks error message: {message}"
                );
            }
            other => panic!("unexpected error classification: {other}"),
        }
    }

    #[tokio::test]
    async fn test_classify_table_provider_error_does_not_retry_an_unsupported_storage_location() {
        let dataset = make_dataset("databricks:cat.sch.local", "local").await;
        let refusal = delta::Error::UnsupportedStorageLocation {
            table_reference: TableReference::parse_str("cat.sch.local"),
            reason: "its storage location uses the 'file' scheme".to_string(),
        };
        let expected = refusal.to_string();

        let err = classify_table_provider_error(&dataset, Box::new(refusal));

        match err {
            DataConnectorError::InvalidConfigurationNoSource { message, .. } => {
                assert_eq!(message, expected);
            }
            other => panic!("unexpected error classification: {other}"),
        }
    }

    #[tokio::test]
    async fn test_classify_table_provider_error_does_not_match_plain_text_only() {
        let dataset =
            make_dataset("databricks:catalog.schema.foreign_table", "foreign_table").await;
        let source: Box<dyn std::error::Error + Send + Sync> = Box::new(std::io::Error::other(
            "Lakehouse Federation foreign table is unsupported on Classic SQL warehouses",
        ));

        let err = classify_table_provider_error(&dataset, source);

        assert!(
            matches!(err, DataConnectorError::UnableToGetReadProvider { .. }),
            "plain text matches should not be promoted without the typed Databricks error"
        );
    }

    fn assert_request_seen(captured_requests: &[String], path_fragment: &str) {
        assert!(
            captured_requests
                .iter()
                .any(|request| request.contains(path_fragment)),
            "expected request containing '{path_fragment}', got: {captured_requests:?}"
        );
    }

    fn assert_request_not_seen(captured_requests: &[String], path_fragment: &str) {
        assert!(
            captured_requests
                .iter()
                .all(|request| !request.contains(path_fragment)),
            "did not expect request containing '{path_fragment}', got: {captured_requests:?}"
        );
    }

    #[test]
    fn test_build_auth_credentials_token_only() {
        let token = "test_token";
        let params_vec = vec![("token".to_string(), SecretString::from(token))];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        let result = Databricks::build_auth_credentials(&parameters);

        assert!(
            result.is_ok(),
            "Databricks::build_auth_credentials should return an Ok result"
        );
        if let Ok(AuthCredentials::Token(t)) = result {
            assert_eq!(t.expose_secret(), token);
        } else {
            panic!("Expected Token variant");
        }
    }

    #[test]
    fn test_build_auth_credentials_service_principal() {
        let client_id = "test_client_id";
        let client_secret = "test_client_secret";
        let params_vec = vec![
            ("client_id".to_string(), SecretString::from(client_id)),
            (
                "client_secret".to_string(),
                SecretString::from(client_secret),
            ),
        ];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        let result = Databricks::build_auth_credentials(&parameters);

        assert!(
            result.is_ok(),
            "Databricks::build_auth_credentials should return an Ok result"
        );
        if let Ok(AuthCredentials::ServicePrincipal(id, secret)) = result {
            assert_eq!(id, client_id);
            assert_eq!(secret.expose_secret(), client_secret);
        } else {
            panic!("Expected ServicePrincipal variant");
        }
    }

    #[test]
    fn test_build_auth_credentials_missing_all() {
        let params_vec = vec![];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        let result = Databricks::build_auth_credentials(&parameters);

        assert!(
            result.is_err(),
            "Databricks::build_auth_credentials should return an error"
        );
        if let Err(error) = result {
            assert!(
                error
                    .to_string()
                    .contains(runtime::token_providers::databricks::NO_CREDENTIAL_MESSAGE),
                "{error}"
            );
        }
    }

    #[test]
    fn test_build_auth_credentials_missing_client_secret() {
        let client_id = "test_client_id";
        let params_vec = vec![("client_id".to_string(), SecretString::from(client_id))];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        // Outside a GitHub Actions job, whatever the job running the test: in one, a client ID
        // alone is workload identity federation.
        let result =
            runtime::token_providers::databricks::build_auth_credentials_in(&parameters, false);

        assert!(
            result.is_ok(),
            "Databricks::build_auth_credentials should return an Ok result"
        );
        if let Ok(AuthCredentials::U2M(id)) = result {
            assert_eq!(id, client_id);
        } else {
            panic!("Expected U2M variant");
        }
    }

    #[test]
    fn test_build_auth_credentials_u2m() {
        let client_secret = "test_client_secret";
        let params_vec = vec![(
            "client_secret".to_string(),
            SecretString::from(client_secret),
        )];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        let result = Databricks::build_auth_credentials(&parameters);

        assert!(
            result.is_err(),
            "Databricks::build_auth_credentials should return an error"
        );
        if let Err(error) = result {
            assert!(error.to_string().contains("databricks_client_id"));
        }
    }

    #[test]
    fn test_build_auth_credentials_all_provided() {
        let token = "test_token";
        let client_id = "test_client_id";
        let client_secret = "test_client_secret";
        let params_vec = vec![
            ("token".to_string(), SecretString::from(token)),
            ("client_id".to_string(), SecretString::from(client_id)),
            (
                "client_secret".to_string(),
                SecretString::from(client_secret),
            ),
        ];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        let result = Databricks::build_auth_credentials(&parameters);

        assert!(
            result.is_err(),
            "Databricks::build_auth_credentials should return an error"
        );
        if let Err(error) = result {
            let message = error.to_string();
            assert!(
                message.contains("Both `databricks_token` and service principal credentials"),
                "got: {message}"
            );
            assert!(
                message.contains("databricks_auth_mode"),
                "the error should offer `databricks_auth_mode` as the way out, got: {message}"
            );
        }
    }

    /// Regression test for #11508: `databricks_client_secret` is a `secret` parameter, so it is
    /// auto-loaded from the environment when the Spicepod omits it — which used to switch a U2M
    /// dataset to machine-to-machine and fail with a service principal 401. Pinning the mode keeps
    /// the connector on the flow the Spicepod asked for.
    #[test]
    fn test_build_auth_credentials_u2m_mode_ignores_ambient_client_secret() {
        let params_vec = vec![
            ("auth_mode".to_string(), SecretString::from("u2m")),
            (
                "client_id".to_string(),
                SecretString::from("test_client_id"),
            ),
            (
                "client_secret".to_string(),
                SecretString::from("ambient_secret"),
            ),
        ];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        match Databricks::build_auth_credentials(&parameters) {
            Ok(AuthCredentials::U2M(client_id)) => assert_eq!(client_id, "test_client_id"),
            other => panic!("Expected U2M variant, got {other:?}"),
        }
    }

    #[test]
    fn test_build_auth_credentials_reports_invalid_auth_mode() {
        let params_vec = vec![
            ("auth_mode".to_string(), SecretString::from("oauth")),
            (
                "client_id".to_string(),
                SecretString::from("test_client_id"),
            ),
        ];
        let parameters = Parameters::new(params_vec, "databricks", PARAMETERS);

        let error = Databricks::build_auth_credentials(&parameters)
            .expect_err("an unknown `databricks_auth_mode` should be rejected");
        assert!(
            error.to_string().contains("auto, token, m2m, u2m"),
            "got: {error}"
        );
    }

    #[tokio::test]
    async fn test_read_provider_proceeds_when_uc_permission_precheck_has_read_privilege() {
        let (result, read_call_count, request_count, captured_requests) =
            run_read_provider_with_uc_responses(
                "databricks:workspace.tpch_sf400.part",
                vec![
                    MockHttpResponse::json(
                        "200 OK",
                        r#"{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"MANAGED","data_source_format":"DELTA","columns":[],"storage_location":null}"#,
                    ),
                    MockHttpResponse::json(
                        "200 OK",
                        r#"{"privilege_assignments":[{"principal":"analytics-team","privileges":[{"privilege":"SELECT"}]}]}"#,
                    ),
                ],
            )
            .await;

        assert!(
            result.is_ok(),
            "positive UC permission prechecks should still allow initialization"
        );
        assert_eq!(
            read_call_count, 1,
            "expected the Databricks read to be attempted"
        );
        assert_eq!(
            request_count, 2,
            "expected table metadata and permission requests"
        );
        assert_request_seen(&captured_requests, "/api/2.1/unity-catalog/tables/");
        assert_request_seen(
            &captured_requests,
            "/api/2.1/unity-catalog/effective-permissions/table/",
        );
    }

    #[tokio::test]
    async fn test_read_provider_fails_with_permanent_error_when_uc_permission_explicitly_denied() {
        let (result, read_call_count, request_count, captured_requests) =
            run_read_provider_with_uc_responses(
                "databricks:workspace.tpch_sf400.part",
                vec![
                    MockHttpResponse::json(
                        "200 OK",
                        r#"{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"MANAGED","data_source_format":"DELTA","columns":[],"storage_location":null}"#,
                    ),
                    MockHttpResponse::json(
                        "200 OK",
                        r#"{"privilege_assignments":[{"principal":"analytics-team","privileges":[{"privilege":"MODIFY"}]}]}"#,
                    ),
                ],
            )
            .await;

        let err = result.expect_err(
            "explicit UC permission denial should produce an InsufficientPermissions error",
        );
        assert!(
            !err.is_retriable(),
            "permission denial should be a permanent error requiring a runtime restart"
        );
        assert!(
            err.to_string()
                .contains("Insufficient permissions to access"),
            "unexpected error: {err}"
        );
        assert_eq!(
            read_call_count, 0,
            "should not attempt Databricks read after explicit permission denial"
        );
        assert_eq!(
            request_count, 2,
            "expected table metadata and effective-permissions requests"
        );
        assert_request_seen(&captured_requests, "/api/2.1/unity-catalog/tables/");
        assert_request_seen(
            &captured_requests,
            "/api/2.1/unity-catalog/effective-permissions/table/",
        );
    }

    #[tokio::test]
    async fn test_read_provider_proceeds_when_effective_permissions_are_missing() {
        let (result, read_call_count, request_count, captured_requests) =
            run_read_provider_with_uc_responses(
                "databricks:workspace.tpch_sf400.part",
                vec![
                    MockHttpResponse::json(
                        "200 OK",
                        r#"{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"MANAGED","data_source_format":"DELTA","columns":[],"storage_location":null}"#,
                    ),
                    MockHttpResponse::empty("404 Not Found"),
                ],
            )
            .await;

        assert!(
            result.is_ok(),
            "missing effective-permissions responses should not block Databricks dataset initialization"
        );
        assert_eq!(
            read_call_count, 1,
            "expected the Databricks read to be attempted"
        );
        assert_eq!(
            request_count, 2,
            "expected table metadata and permission requests"
        );
        assert_request_seen(
            &captured_requests,
            "/api/2.1/unity-catalog/effective-permissions/table/",
        );
    }

    #[tokio::test]
    async fn test_read_provider_proceeds_when_effective_permissions_check_errors() {
        // Queue enough 500 responses to exhaust the UC client's internal
        // retries (3 retries + 1 initial attempt = 4 requests total).
        let (result, read_call_count, request_count, captured_requests) =
            run_read_provider_with_uc_responses(
                "databricks:workspace.tpch_sf400.part",
                vec![
                    MockHttpResponse::json(
                        "200 OK",
                        r#"{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"MANAGED","data_source_format":"DELTA","columns":[],"storage_location":null}"#,
                    ),
                    MockHttpResponse::empty("500 Internal Server Error"),
                    MockHttpResponse::empty("500 Internal Server Error"),
                    MockHttpResponse::empty("500 Internal Server Error"),
                    MockHttpResponse::empty("500 Internal Server Error"),
                ],
            )
            .await;

        assert!(
            result.is_ok(),
            "effective-permissions lookup errors should not block Databricks dataset initialization"
        );
        assert_eq!(
            read_call_count, 1,
            "expected the Databricks read to be attempted"
        );
        assert!(
            request_count >= 2,
            "expected at least the table metadata request and one permission attempt"
        );
        assert_request_seen(
            &captured_requests,
            "/api/2.1/unity-catalog/effective-permissions/table/",
        );
    }

    #[tokio::test]
    async fn test_read_provider_skips_effective_permissions_for_foreign_tables() {
        let (result, read_call_count, request_count, captured_requests) =
            run_read_provider_with_uc_responses_and_warehouse_type(
                "databricks:workspace.tpch_sf400.part",
                vec![MockHttpResponse::json(
                    "200 OK",
                    r#"{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"FOREIGN","data_source_format":"DELTA","columns":[],"storage_location":null}"#,
                )],
                Some(Arc::new(MockSqlWarehouseTypeProvider { is_classic: false })),
            )
            .await;

        assert!(
            result.is_ok(),
            "foreign tables should skip strict permission prechecks and proceed"
        );
        assert_eq!(
            read_call_count, 1,
            "expected the Databricks read to be attempted"
        );
        assert_eq!(
            request_count, 1,
            "foreign tables should skip the permission request"
        );
        assert_request_seen(&captured_requests, "/api/2.1/unity-catalog/tables/");
        assert_request_not_seen(
            &captured_requests,
            "/api/2.1/unity-catalog/effective-permissions/table/",
        );
    }

    #[tokio::test]
    async fn test_read_provider_rejects_foreign_table_on_classic_before_schema_discovery() {
        let (result, read_call_count, request_count, captured_requests) =
            run_read_provider_with_uc_responses_and_warehouse_type(
                "databricks:workspace.tpch_sf400.part",
                vec![MockHttpResponse::json(
                    "200 OK",
                    r#"{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"FOREIGN","data_source_format":"DELTA","columns":[],"storage_location":null}"#,
                )],
                Some(Arc::new(MockSqlWarehouseTypeProvider { is_classic: true })),
            )
            .await;

        let error = result.expect_err("Classic warehouses cannot query foreign tables");
        assert!(
            matches!(error, DataConnectorError::InvalidConfigurationNoSource { ref message, .. } if message.contains("Lakehouse Federation foreign table")),
            "unexpected error: {error}"
        );
        assert_eq!(
            read_call_count, 0,
            "schema discovery should not run for a foreign table on Classic"
        );
        assert_eq!(request_count, 1, "only the UC table lookup should run");
        assert_request_seen(&captured_requests, "/api/2.1/unity-catalog/tables/");
        assert_request_not_seen(
            &captured_requests,
            "/api/2.1/unity-catalog/effective-permissions/table/",
        );
    }

    /// Streaming tables and views are plain `SELECT` targets on a SQL
    /// warehouse, so the read must proceed to the permission check and the
    /// warehouse instead of being rejected up front.
    #[tokio::test]
    async fn test_read_provider_accepts_streaming_tables_and_views() {
        for table_type in ["STREAMING_TABLE", "VIEW"] {
            let (result, read_call_count, request_count, captured_requests) =
                run_read_provider_with_uc_responses(
                    "databricks:workspace.tpch_sf400.part",
                    vec![
                        MockHttpResponse::json(
                            "200 OK",
                            format!(
                                r#"{{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"{table_type}","data_source_format":"DELTA","columns":[],"storage_location":null}}"#
                            ),
                        ),
                        MockHttpResponse::json(
                            "200 OK",
                            r#"{"privilege_assignments":[{"principal":"analytics-team","privileges":[{"privilege":"SELECT"}]}]}"#,
                        ),
                    ],
                )
                .await;

            if let Err(err) = &result {
                panic!("{table_type} should be queryable through a SQL warehouse: {err}");
            }
            assert_eq!(
                read_call_count, 1,
                "{table_type}: expected the Databricks read to be attempted"
            );
            assert_eq!(
                request_count, 2,
                "{table_type}: expected table metadata and permission requests"
            );
            assert_request_seen(
                &captured_requests,
                "/api/2.1/unity-catalog/effective-permissions/table/",
            );
        }
    }

    #[tokio::test]
    async fn test_read_provider_fails_for_unsupported_uc_table_types() {
        let (result, read_call_count, request_count, captured_requests) =
            run_read_provider_with_uc_responses(
                "databricks:workspace.tpch_sf400.part",
                vec![MockHttpResponse::json(
                    "200 OK",
                    r#"{"name":"part","catalog_name":"workspace","schema_name":"tpch_sf400","table_type":"METRIC_VIEW","data_source_format":"VIEW","columns":[],"storage_location":null}"#,
                )],
            )
            .await;

        let err = result.expect_err("unsupported UC table types should still fail");

        assert!(
            err.to_string()
                .contains("Unsupported Unity Catalog table type 'METRIC_VIEW'"),
            "unexpected error: {err}"
        );
        assert_eq!(
            read_call_count, 0,
            "unsupported types should fail before reading"
        );
        assert_eq!(
            request_count, 1,
            "unsupported types should stop after table metadata"
        );
        assert_request_seen(&captured_requests, "/api/2.1/unity-catalog/tables/");
        assert_request_not_seen(
            &captured_requests,
            "/api/2.1/unity-catalog/effective-permissions/table/",
        );
    }
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any binary/tool that
// should see this connector must force-link the crate (`use connector_databricks as _;`) -- a plain
// Cargo dependency won't link the slice static. See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_databricks_connector,
    DATABRICKS_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    DatabricksFactory
);
