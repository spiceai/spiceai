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
    any::Any,
    collections::HashMap,
    sync::{Arc, LazyLock},
    time::Duration,
};

use crate::{
    Runtime,
    component::{ComponentInitialization, access::AccessMode, catalog::Catalog},
    dataconnector::{ConnectorComponent, parameters::ConnectorParams},
    parameters::{ParameterSpec, Parameters},
};
use async_trait::async_trait;
pub use data_components::RefreshingCatalogProvider;
use data_components::{CatalogChangeListener, RefreshableCatalogProvider};
use datafusion::catalog::CatalogProvider;
use deferred::DeferredCatalogProvider;
use snafu::prelude::*;
use tokio::sync::Mutex;

/// Discards cached plans and results when a catalog refresh replaces or removes a table,
/// so a repeated query plans against the table the catalog lists now.
pub(crate) fn clear_caches_on_catalog_change(runtime: &Runtime) -> CatalogChangeListener {
    let df = Arc::downgrade(&runtime.df);
    Arc::new(move || {
        let df = std::sync::Weak::clone(&df);
        Box::pin(async move {
            if let Some(df) = df.upgrade() {
                df.clear_cached_plans_and_results().await;
            }
        })
    })
}

/// Render `err` together with every error in its `source()` chain, on one line.
///
/// Database clients routinely keep the useful part of a failure off the outermost
/// error: `tokio_postgres::Error` displays as just `db error`, with the SQLSTATE and
/// the server's message reachable only through its source. Displaying the outer error
/// alone turns a missing database, a bad password and an unreachable host into the
/// same unactionable text, so walk the chain and keep what it says.
///
/// Causes already quoted by an outer message are skipped, since wrappers commonly
/// interpolate `{source}` themselves and would otherwise repeat it verbatim. That
/// check is a suffix match, not a substring one: `{source}` interpolation puts the
/// cause at the end, whereas a substring test would silently drop a short cause that
/// merely appears somewhere in the outer text — dropping "host" from "cannot resolve
/// host name", say, which is precisely the detail this is here to keep. Repeating a
/// cause is only noisy; losing one defeats the purpose, so the bias is toward keeping.
fn error_with_causes(err: &dyn std::error::Error) -> String {
    fn one_line(err: &dyn std::error::Error) -> String {
        err.to_string()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    }

    let mut message = one_line(err);
    let mut cause = err.source();
    while let Some(current) = cause {
        let text = one_line(current);
        // Ignore trailing punctuation so "… : bad password." still counts as already
        // quoting a "bad password" cause.
        let quoted = message.trim_end_matches(['.', '!', ' ']).ends_with(&text);
        if !text.is_empty() && !quoted {
            message.push_str(": ");
            message.push_str(&text);
        }
        cause = current.source();
    }
    redact::redact_message_credentials(&message)
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to setup the {connector_component} ({connector}). {}",
        error_with_causes(source.as_ref())
    ))]
    UnableToGetCatalogProvider {
        connector: String,
        connector_component: ConnectorComponent,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Cannot setup the {connector_component} ({connector}) with an invalid configuration. {}",
        redact::redact_message_credentials(message)
    ))]
    InvalidConfiguration {
        connector: String,
        connector_component: ConnectorComponent,
        message: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Cannot setup the {connector_component} ({connector}) with an invalid configuration. {}",
        redact::redact_message_credentials(message)
    ))]
    InvalidConfigurationNoSource {
        connector: String,
        connector_component: ConnectorComponent,
        message: String,
    },

    #[snafu(display(
        "Cannot setup the {connector_component} ({connector}) with an invalid configuration. `access: {access}` is not supported, because {reason}"
    ))]
    WritesNotSupported {
        connector: String,
        connector_component: ConnectorComponent,
        access: &'static str,
        reason: String,
    },

    #[snafu(display(
        "Failed to load the {connector_component} ({connector}). An unknown Catalog Connector Error occurred: {}",
        redact::redact_message_credentials(&source.to_string())
    ))]
    InternalWithSource {
        connector: String,
        connector_component: ConnectorComponent,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "Failed to initiate catalog, app reference cannot be obtained from the runtime."
    ))]
    FailedToGetAppFromRuntime {},

    #[snafu(transparent)]
    IcebergSnafu { source: iceberg::Error },

    #[snafu(display(
        "Failed to read partition metadata for table {schema_name}.{table_name}: {source}"
    ))]
    PartitionMetadataRead {
        schema_name: String,
        table_name: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl Error {
    /// Returns `true` for configuration errors that will not resolve with retries.
    pub fn is_configuration_error(&self) -> bool {
        matches!(
            self,
            Error::InvalidConfiguration { .. }
                | Error::InvalidConfigurationNoSource { .. }
                | Error::WritesNotSupported { .. }
        )
    }

    /// Replace this catalog's resolved secret values in the error text a user
    /// can read (status API, logs, task history).
    #[must_use]
    pub fn redact_secrets(self, params: &Parameters) -> Self {
        match self {
            Self::UnableToGetCatalogProvider {
                connector,
                connector_component,
                source,
            } => Self::UnableToGetCatalogProvider {
                connector,
                connector_component,
                source: params.redact_error_source(source),
            },
            Self::InvalidConfiguration {
                connector,
                connector_component,
                message,
                source,
            } => Self::InvalidConfiguration {
                connector,
                connector_component,
                message: params.redact_error_message(&message),
                source: params.redact_error_source(source),
            },
            Self::InvalidConfigurationNoSource {
                connector,
                connector_component,
                message,
            } => Self::InvalidConfigurationNoSource {
                connector,
                connector_component,
                message: params.redact_error_message(&message),
            },
            Self::InternalWithSource {
                connector,
                connector_component,
                source,
            } => Self::InternalWithSource {
                connector,
                connector_component,
                source: params.redact_error_source(source),
            },
            Self::PartitionMetadataRead {
                schema_name,
                table_name,
                source,
            } => Self::PartitionMetadataRead {
                schema_name,
                table_name,
                source: params.redact_error_source(source),
            },
            other => other,
        }
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A named scalar UDF expression, for asserting what a connector's federation
/// deny-list does and does not allow. The deny-list matches on the function's
/// name, so the body and the argument types are irrelevant -- only the name and
/// the argument count are. A backend that also answers per *call* is the
/// exception: reach for [`stub_udf_called_with`] there, since the arguments are
/// then part of the question.
#[cfg(all(test, any(feature = "adbc", feature = "snowflake")))]
pub(crate) fn stub_udf(name: &str, arity: usize) -> datafusion::logical_expr::Expr {
    use datafusion::prelude::ident;

    stub_udf_called_with(name, (0..arity).map(|i| ident(format!("c{i}"))).collect())
}

/// The same stub called with `args` instead of bare columns, for a backend whose
/// [`FunctionSupport`](datafusion_table_providers::util::supported_functions::FunctionSupport)
/// answers per *call* — where a literal argument is what decides whether the
/// dialect can render it.
#[cfg(all(test, any(feature = "adbc", feature = "snowflake")))]
pub(crate) fn stub_udf_called_with(
    name: &str,
    args: Vec<datafusion::logical_expr::Expr>,
) -> datafusion::logical_expr::Expr {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::{ColumnarValue, Expr, Volatility, create_udf};

    let udf = std::sync::Arc::new(create_udf(
        name,
        vec![DataType::Utf8; args.len()],
        DataType::Utf8,
        Volatility::Immutable,
        std::sync::Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
    ));
    Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
        udf, args,
    ))
}

#[cfg(feature = "adbc")]
pub mod adbc;
pub mod cayenne;
#[cfg(feature = "databricks")]
pub mod databricks;
pub mod deferred;
#[cfg(feature = "adbc")]
pub mod ducklake;
// Only the ADBC catalog connector reads the `query_federation` parameter today,
// because only its dataset connector offers one. The MySQL, PostgreSQL, DuckLake
// and Snowflake catalogs install their deny-list with no opt-out, matching
// theirs. Offering the PostgreSQL catalog the parameter is user-facing surface
// and needs a signed-off Enhancement first -- see #14228.
#[cfg(feature = "adbc")]
mod federation;
pub mod glue;
pub mod iceberg;
pub mod iceberg_namespace;
#[cfg(feature = "mssql")]
pub mod mssql;
#[cfg(feature = "mysql")]
pub mod mysql;
#[cfg(feature = "oracle")]
pub mod oracle;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "postgres")]
pub mod postgres_accelerated;
#[cfg(feature = "snowflake")]
pub mod snowflake;
pub mod spice_cloud;
#[cfg(test)]
#[cfg(feature = "delta_lake")]
mod storage_location_tests;
#[cfg(feature = "delta_lake")]
pub mod unity_catalog;
pub mod user_scoped;

pub(crate) static CATALOG_CONNECTOR_FACTORY_REGISTRY: LazyLock<
    Mutex<HashMap<String, CatalogConnectorFactory>>,
> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Create a new `CatalogConnector` by name.
///
/// # Returns
///
/// `None` if the connector for `name` is not registered, otherwise a `Result` containing the result of calling the constructor to create a `CatalogConnector`.
pub async fn create_new_connector(
    name: &str,
    params: ConnectorParams,
) -> Option<Arc<dyn CatalogConnector>> {
    let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;

    let connector_factory = guard.get(name);

    let factory = connector_factory?;

    Some(factory.connector(params))
}

/// Whether a catalog connector factory is registered under `name`.
///
/// [`create_new_connector`] cannot answer this on its own: it needs the
/// [`ConnectorParams`], and building those resolves the same factory and fails first.
/// The load path checks the name here so an unregistered provider is reported as one.
pub async fn is_registered(name: &str) -> bool {
    let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;
    guard.contains_key(name)
}

/// Names of every registered catalog connector, for "did you mean?" suggestions.
pub async fn registered_catalog_names() -> Vec<String> {
    let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;
    let mut names: Vec<String> = guard.keys().cloned().collect();
    names.sort();
    names
}

/// Closest-match suggestion for an unknown catalog connector name. Reuses the
/// same scoring/threshold helper as data connectors so behaviour is consistent.
pub async fn suggest_catalog_connector(name: &str) -> Option<String> {
    util::levenshtein::closest_match(name, &registered_catalog_names().await)
}

// [`CatalogConnectorFactory`] added here should not hold live resources (e.g. cached connection pools).
// If a factory is ever added that owns a live resource, must reimplement an `unregister_all`.
pub async fn register_all() {
    let mut registry = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;

    #[cfg(feature = "delta_lake")]
    registry.insert(
        "unity_catalog".to_string(),
        CatalogConnectorFactory::new(
            unity_catalog::UnityCatalog::new_connector,
            "unity_catalog",
            unity_catalog::PARAMETERS,
        ),
    );

    #[cfg(feature = "databricks")]
    registry.insert(
        "databricks".to_string(),
        CatalogConnectorFactory::new(
            databricks::Databricks::new_connector,
            "databricks",
            databricks::PARAMETERS,
        ),
    );

    registry.insert(
        "iceberg".to_string(),
        CatalogConnectorFactory::new(
            iceberg::IcebergCatalog::new_connector,
            "iceberg",
            &iceberg::PARAMETERS,
        ),
    );

    registry.insert(
        glue::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            glue::GlueCatalog::new_connector,
            glue::PREFIX,
            &super::dataconnector::glue::PARAMETERS,
        ),
    );

    registry.insert(
        "spice.ai".to_string(),
        CatalogConnectorFactory::new(
            spice_cloud::SpiceCloudPlatformCatalog::new_connector,
            "spiceai",
            spice_cloud::PARAMETERS,
        ),
    );

    #[cfg(feature = "adbc")]
    registry.insert(
        ducklake::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            ducklake::DuckLakeCatalog::new_connector,
            ducklake::PREFIX,
            ducklake::PARAMETERS,
        ),
    );

    #[cfg(feature = "snowflake")]
    registry.insert(
        snowflake::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            snowflake::SnowflakeCatalog::new_connector,
            snowflake::PREFIX,
            snowflake::PARAMETERS,
        ),
    );

    #[cfg(feature = "postgres")]
    registry.insert(
        postgres::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            postgres::PostgresCatalog::new_connector,
            postgres::PREFIX,
            postgres::PARAMETERS,
        ),
    );

    #[cfg(feature = "mysql")]
    registry.insert(
        mysql::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            mysql::MySQLCatalog::new_connector,
            mysql::PREFIX,
            mysql::PARAMETERS,
        ),
    );

    #[cfg(feature = "mssql")]
    registry.insert(
        mssql::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            mssql::MssqlCatalog::new_connector,
            mssql::PREFIX,
            mssql::PARAMETERS,
        ),
    );

    #[cfg(feature = "oracle")]
    registry.insert(
        oracle::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            oracle::OracleCatalog::new_connector,
            oracle::PREFIX,
            oracle::PARAMETERS,
        ),
    );

    #[cfg(feature = "spicebench")]
    registry.insert(
        cayenne::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            cayenne::CayenneCatalogConnector::new_connector,
            cayenne::PREFIX,
            cayenne::PARAMETERS,
        ),
    );

    #[cfg(feature = "adbc")]
    registry.insert(
        adbc::PREFIX.to_string(),
        CatalogConnectorFactory::new(
            adbc::AdbcCatalog::new_connector,
            adbc::PREFIX,
            adbc::PARAMETERS,
        ),
    );
}

// Test-only: production never clears this registry (see the comment atop
// `CATALOG_CONNECTOR_FACTORY_REGISTRY`). Callers run under `REGISTRY_TEST_LOCK`
// so they don't race each other's view of the shared static.
#[cfg(test)]
async fn unregister_all() {
    let mut registry = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;
    registry.clear();
}

pub(crate) struct CatalogConnectorFactory {
    connector_factory: fn(ConnectorParams) -> Arc<dyn CatalogConnector>,
    prefix: &'static str,
    parameters: &'static [ParameterSpec],
}

impl CatalogConnectorFactory {
    pub fn new(
        connector_factory: fn(ConnectorParams) -> Arc<dyn CatalogConnector>,
        prefix: &'static str,
        parameters: &'static [ParameterSpec],
    ) -> Self {
        Self {
            connector_factory,
            prefix,
            parameters,
        }
    }

    pub fn connector(&self, params: ConnectorParams) -> Arc<dyn CatalogConnector> {
        (self.connector_factory)(params)
    }

    pub fn prefix(&self) -> &'static str {
        self.prefix
    }

    pub fn parameters(&self) -> &'static [ParameterSpec] {
        self.parameters
    }
}

/// A `CatalogConnector` knows how to connect to a remote catalog and create a `DataFusion` `CatalogProvider`.
#[async_trait]
pub trait CatalogConnector: Send + Sync {
    fn as_any(&self) -> &dyn Any;

    /// `None` when the tables of `catalog` accept `INSERT`, `UPDATE` or `DELETE`.
    /// Otherwise the reason and the fix, completing "`access: …` is not
    /// supported, because …" in the error that a catalog whose `access` allows
    /// writes fails to load with. A connector with no writable table answers
    /// [`connector_only_reads`].
    fn writes_unsupported(&self, catalog: &Catalog) -> Option<String>;

    /// Parameters this catalog was built with, so errors that reach the status
    /// API, logs, or task history can replace resolved secret values with `***`.
    ///
    /// Wrappers must forward this; inheriting the default leaves secrets in the
    /// error text.
    fn parameters(&self) -> Option<&Parameters> {
        None
    }

    /// Returns a `DataFusion` `CatalogProvider` which can automatically populate tables from a remote catalog.
    /// The returned provider must implement `RefreshableCatalogProvider` which will be used to refresh the catalog.
    async fn refreshable_catalog_provider(
        self: Arc<Self>,
        _runtime: Arc<Runtime>,
        _catalog: &Catalog,
    ) -> Result<Arc<dyn RefreshableCatalogProvider>>;

    /// Returns whether the catalog connector should be initialized on startup or on trigger.
    fn initialization(&self) -> ComponentInitialization {
        ComponentInitialization::default()
    }

    /// The OAuth client ID whose user tokens, sent with a request, load a catalog that
    /// initializes on trigger.
    fn user_token_client_id(&self) -> Option<&str> {
        None
    }
}

fn redact_catalog_error(connector: &dyn CatalogConnector, err: Error) -> Error {
    match connector.parameters() {
        Some(params) => err.redact_secrets(params),
        None => err,
    }
}

/// The [`CatalogConnector::writes_unsupported`] answer of a connector with no
/// writable table.
pub(crate) fn connector_only_reads(catalog: &Catalog) -> String {
    only_reads(&catalog.provider)
}

fn only_reads(connector: &str) -> String {
    format!(
        "the `{connector}` catalog connector only reads. Set `access: read`. See: https://spiceai.org/docs/reference/spicepod/catalogs#access"
    )
}

fn access_name(access: AccessMode) -> &'static str {
    match access {
        AccessMode::Read => "read",
        AccessMode::ReadWrite => "read_write",
        AccessMode::ReadWriteCreate => "read_write_create",
    }
}

pub async fn get_catalog_provider(
    connector: Arc<dyn CatalogConnector>,
    runtime: Arc<Runtime>,
    catalog: &Catalog,
    refresh_interval: Option<Duration>,
) -> Result<Arc<dyn CatalogProvider>> {
    if catalog.access.allows_write()
        && let Some(reason) = connector.writes_unsupported(catalog)
    {
        return WritesNotSupportedSnafu {
            connector: catalog.provider.clone(),
            connector_component: ConnectorComponent::from(catalog),
            access: access_name(catalog.access),
            reason,
        }
        .fail();
    }

    if connector.initialization().is_on_trigger() {
        return Ok(Arc::new(DeferredCatalogProvider::new(
            runtime,
            connector,
            catalog.clone(),
        )));
    }

    let on_change = clear_caches_on_catalog_change(&runtime);
    let provider = match Arc::clone(&connector)
        .refreshable_catalog_provider(runtime, catalog)
        .await
    {
        Ok(provider) => provider,
        Err(err) => return Err(redact_catalog_error(connector.as_ref(), err)),
    };

    let provider = RefreshingCatalogProvider::new(catalog.name.clone(), provider)
        .with_change_listener(on_change)
        .start_refresh(refresh_interval);
    Ok(Arc::new(provider))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    static REGISTRY_TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> =
        LazyLock::new(|| tokio::sync::Mutex::new(()));

    #[test]
    fn a_refused_write_access_names_the_access_the_connector_and_the_fix() {
        let refused = |access, connector: &str| Error::WritesNotSupported {
            connector: connector.to_string(),
            connector_component: ConnectorComponent::Catalog(Arc::new(
                crate::component::catalog::CatalogSpec {
                    provider: connector.to_string(),
                    catalog_id: None,
                    from: connector.to_string(),
                    name: "sales".to_string(),
                    access,
                    orig_include: Vec::new(),
                    include: None,
                    orig_exclude: Vec::new(),
                    exclude: None,
                    params: HashMap::new(),
                    dataset_params: HashMap::new(),
                    acceleration: None,
                },
            )),
            access: access_name(access),
            reason: only_reads(connector),
        };
        let read_write = refused(AccessMode::ReadWrite, "pg");
        assert!(read_write.is_configuration_error());
        assert_eq!(
            read_write.to_string(),
            "Cannot setup the catalog sales (pg) with an invalid configuration. `access: read_write` is not supported, because the `pg` catalog connector only reads. Set `access: read`. See: https://spiceai.org/docs/reference/spicepod/catalogs#access"
        );
        assert_eq!(
            refused(AccessMode::ReadWriteCreate, "mysql").to_string(),
            "Cannot setup the catalog sales (mysql) with an invalid configuration. `access: read_write_create` is not supported, because the `mysql` catalog connector only reads. Set `access: read`. See: https://spiceai.org/docs/reference/spicepod/catalogs#access"
        );
    }

    #[derive(Debug)]
    struct ChainedError {
        message: String,
        source: Option<Box<ChainedError>>,
    }

    impl std::fmt::Display for ChainedError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.message)
        }
    }

    impl std::error::Error for ChainedError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_ref()
                .map(|s| s.as_ref() as &(dyn std::error::Error + 'static))
        }
    }

    fn chained(messages: &[&str]) -> ChainedError {
        let mut iter = messages.iter().rev();
        let last = iter.next().unwrap_or(&"");
        let mut err = ChainedError {
            message: (*last).to_string(),
            source: None,
        };
        for message in iter {
            err = ChainedError {
                message: (*message).to_string(),
                source: Some(Box::new(err)),
            };
        }
        err
    }

    #[test]
    fn error_with_causes_keeps_the_cause_the_outer_error_hides() {
        // The shape this exists for: tokio_postgres::Error displays as "db error"
        // and the connection pool's own message spans lines, so the outermost text
        // alone cannot distinguish a missing database from bad credentials.
        let err = chained(&[
            "PostgreSQL connection failed.\ndb error",
            "db error",
            "FATAL: database \"tpch_sf1\" does not exist",
        ]);
        assert_eq!(
            super::error_with_causes(&err),
            "PostgreSQL connection failed. db error: FATAL: database \"tpch_sf1\" does not exist"
        );
    }

    #[test]
    fn error_with_causes_is_single_line_and_skips_repeats() {
        // Every message collapses to one line — a multi-line error would break
        // one-line-per-event log parsing.
        let err = chained(&["outer\n  spanning lines", "inner"]);
        assert_eq!(
            super::error_with_causes(&err),
            "outer spanning lines: inner"
        );

        // Wrappers that already interpolate `{source}` must not repeat it.
        let err = chained(&["connect failed: bad password", "bad password"]);
        assert_eq!(
            super::error_with_causes(&err),
            "connect failed: bad password"
        );

        // …including when the wrapper punctuates after the interpolated source.
        let err = chained(&["connect failed: bad password.", "bad password"]);
        assert_eq!(
            super::error_with_causes(&err),
            "connect failed: bad password."
        );

        // A lone error with no chain is unchanged.
        let err = chained(&["standalone"]);
        assert_eq!(super::error_with_causes(&err), "standalone");
    }

    #[test]
    fn error_with_causes_keeps_a_cause_that_is_only_a_substring() {
        // A short cause that merely appears inside the outer text is NOT already
        // quoted, and dropping it would discard the root cause this exists to keep.
        let err = chained(&["cannot resolve host name for cluster", "host"]);
        assert_eq!(
            super::error_with_causes(&err),
            "cannot resolve host name for cluster: host"
        );

        // Same for a cause repeated mid-message rather than interpolated at the end.
        let err = chained(&["timeout while waiting: retrying", "timeout"]);
        assert_eq!(
            super::error_with_causes(&err),
            "timeout while waiting: retrying: timeout"
        );
    }

    #[tokio::test]
    async fn test_catalog_connector_registry_lifecycle() {
        let _test_guard = REGISTRY_TEST_LOCK.lock().await;

        // Start clean
        unregister_all().await;
        {
            let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;
            assert!(
                guard.is_empty(),
                "registry should be empty after unregister_all"
            );
        }

        // Register all connectors
        register_all().await;
        {
            let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;

            // Always-registered connectors (no feature gates)
            assert!(
                guard.contains_key("iceberg"),
                "iceberg should be registered"
            );
            assert!(
                guard.contains_key(glue::PREFIX),
                "glue should be registered"
            );
            assert!(
                guard.contains_key("spice.ai"),
                "spice.ai should be registered"
            );

            // Feature-gated connectors
            #[cfg(feature = "delta_lake")]
            assert!(
                guard.contains_key("unity_catalog"),
                "unity_catalog should be registered"
            );
            #[cfg(feature = "databricks")]
            assert!(
                guard.contains_key("databricks"),
                "databricks should be registered"
            );
            #[cfg(feature = "adbc")]
            assert!(
                guard.contains_key(ducklake::PREFIX),
                "ducklake should be registered"
            );
            #[cfg(feature = "snowflake")]
            assert!(
                guard.contains_key(snowflake::PREFIX),
                "snowflake should be registered"
            );
            #[cfg(feature = "postgres")]
            assert!(
                guard.contains_key(postgres::PREFIX),
                "postgres should be registered"
            );
            #[cfg(feature = "mysql")]
            assert!(
                guard.contains_key(mysql::PREFIX),
                "mysql should be registered"
            );
            #[cfg(feature = "mssql")]
            assert!(
                guard.contains_key(mssql::PREFIX),
                "mssql should be registered"
            );
            #[cfg(feature = "oracle")]
            assert!(
                guard.contains_key(oracle::PREFIX),
                "oracle should be registered"
            );
            #[cfg(feature = "spicebench")]
            assert!(
                guard.contains_key(cayenne::PREFIX),
                "cayenne should be registered"
            );
            // Guard against accidental re-registration: by default (without the
            // `spicebench` feature) the Cayenne catalog connector must NOT be registered.
            #[cfg(not(feature = "spicebench"))]
            assert!(
                !guard.contains_key(cayenne::PREFIX),
                "cayenne should not be registered without the spicebench feature"
            );
        }

        // Verify factory metadata for a known connector
        {
            let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;
            let iceberg_factory = guard.get("iceberg").expect("iceberg factory should exist");
            assert_eq!(iceberg_factory.prefix(), "iceberg");
            assert!(
                !iceberg_factory.parameters().is_empty(),
                "iceberg should have parameters"
            );
        }

        // Unregister and verify empty
        unregister_all().await;
        {
            let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;
            assert!(
                guard.is_empty(),
                "registry should be empty after final unregister_all"
            );
        }
    }

    #[tokio::test]
    async fn test_create_new_connector_unknown_returns_none() {
        let _test_guard = REGISTRY_TEST_LOCK.lock().await;

        unregister_all().await;
        register_all().await;

        // Trying to look up the factory for a nonexistent connector
        let guard = CATALOG_CONNECTOR_FACTORY_REGISTRY.lock().await;
        assert!(
            guard.get("nonexistent_connector").is_none(),
            "unknown connector name should not be found"
        );

        drop(guard);
        unregister_all().await;
    }
}
