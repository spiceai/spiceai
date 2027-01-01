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

use adbc_core::options::AdbcVersion;
use adbc_core::{Driver as _, LOAD_FLAG_DEFAULT};
use adbc_driver_manager::ManagedDriver;
use arrow::array::{Array, ArrayRef, LargeStringArray, StringArray};
use async_trait::async_trait;
use data_components::adbc_database::AdbcDatabase;
use data_components::adbc_helpers::{
    await_adbc_initialization, build_db_options, connection_secrets, driver_entrypoint,
    normalize_driver_option_key, scrub_connection_secrets,
};
use data_components::{FieldMetadata, metadata_enriched_table_provider};
use data_connector_api::ConnectorContext;
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use datafusion_table_providers::sql::db_connection_pool::adbcpool::{
    ADBCPool, AdbcConnectionPoolBuilder,
};
use datafusion_table_providers::sql::db_connection_pool::dbconnection::query_arrow;
use datafusion_table_providers::sql::db_connection_pool::{DbConnectionPool, JoinPushDown};
use futures::TryStreamExt;
use runtime_component::dataset::DatasetSpec;
use sha2::{Digest, Sha256};
use snafu::prelude::*;
use std::any::Any;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};

use data_connector_api::{
    ConnectorComponent, ConnectorParams, DataConnector, DataConnectorError, DataConnectorFactory,
    DataConnectorResult, NewDataConnectorResult,
};
use runtime_parameters::{ParameterSpec, Parameters};

mod table_factory;
use table_factory::{AdbcTableFactoryWithPolicy, dialect_for_driver};

/// The factory this connector holds: the managed-driver ADBC factory, with the
/// federation policy attached by its type. Named because it appears in the drop
/// plumbing as well as the connector itself.
type ManagedAdbcTableFactory = AdbcTableFactoryWithPolicy<AdbcDatabase>;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Missing required parameter: adbc_driver"))]
    MissingAdbcDriver,

    #[snafu(display("Missing required parameter: adbc_uri"))]
    MissingAdbcUri,

    #[snafu(display(
        "Invalid value for parameter '{name}': expected a positive integer, got '{value}'"
    ))]
    InvalidPoolParameter { name: String, value: String },

    #[snafu(display("Invalid value for parameter 'adbc_{name}': expected a non-empty string"))]
    InvalidEmptyParameter { name: String },

    #[snafu(display("Failed to load ADBC driver '{driver_location}': {source}"))]
    UnableToLoadDriver {
        driver_location: String,
        source: adbc_core::error::Error,
    },

    /// `message` is the driver's error with the connection's credentials
    /// scrubbed; the raw error is not kept because drivers echo the URI.
    #[snafu(display("Failed to create ADBC database (driver='{driver_location}'): {message}"))]
    UnableToCreateDatabase {
        driver_location: String,
        message: String,
    },

    /// `message` is the pool error with the connection's credentials scrubbed.
    #[snafu(display(
        "Failed to create ADBC connection pool (driver='{driver_location}'): {message}"
    ))]
    UnableToCreateConnectionPool {
        driver_location: String,
        message: String,
    },

    #[snafu(display(
        "Invalid 'query_federation' value '{value}'. Expected 'enabled' or 'disabled'."
    ))]
    InvalidQueryFederation { value: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub struct Adbc {
    /// Wrapped in `Option` so `Drop` can move the factory to a blocking thread
    /// for cleanup. ADBC drivers perform synchronous FFI calls during drop
    /// (e.g. closing network sessions) that must not run on the async runtime.
    factory: Option<ManagedAdbcTableFactory>,
    pool: Weak<ADBCPool<AdbcDatabase>>,
    driver_name: String,
}

impl std::fmt::Debug for Adbc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Adbc").finish_non_exhaustive()
    }
}

impl Drop for Adbc {
    fn drop(&mut self) {
        if let Some(factory) = self.factory.take() {
            data_components::adbc_helpers::offload_adbc_drop(factory);
        }
    }
}

type ConnectorCache = parking_lot::Mutex<HashMap<String, Arc<ConnectorCacheEntry>>>;

#[derive(Default)]
enum ConnectorCacheState {
    #[default]
    Vacant,
    Initializing,
    Ready(Weak<dyn DataConnector>),
}

struct ConnectorCacheEntry {
    state: parking_lot::Mutex<ConnectorCacheState>,
    notify: tokio::sync::Notify,
}

struct ConnectorInitializationGuard {
    entry: Arc<ConnectorCacheEntry>,
    active: bool,
}

impl ConnectorCacheState {
    fn should_retain(&self) -> bool {
        match self {
            Self::Vacant => false,
            Self::Initializing => true,
            Self::Ready(connector) => connector.upgrade().is_some(),
        }
    }
}

impl ConnectorCacheEntry {
    fn new() -> Self {
        Self {
            state: parking_lot::Mutex::new(ConnectorCacheState::Vacant),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn should_retain(&self) -> bool {
        self.state.lock().should_retain()
    }
}

impl ConnectorInitializationGuard {
    fn new(entry: Arc<ConnectorCacheEntry>) -> Self {
        Self {
            entry,
            active: true,
        }
    }

    fn complete(&mut self, result: &NewDataConnectorResult) {
        {
            let mut state = self.entry.state.lock();
            *state = match result {
                Ok(connector) => ConnectorCacheState::Ready(Arc::downgrade(connector)),
                Err(_) => ConnectorCacheState::Vacant,
            };
        }
        self.active = false;
        self.entry.notify.notify_waiters();
    }
}

impl Drop for ConnectorInitializationGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }

        {
            let mut state = self.entry.state.lock();
            if matches!(&*state, ConnectorCacheState::Initializing) {
                *state = ConnectorCacheState::Vacant;
            }
        }
        self.entry.notify.notify_waiters();
    }
}

pub struct AdbcFactory {
    /// Cache of per-config ADBC connector entries keyed by a deterministic
    /// representation of their configuration. Datasets with identical ADBC
    /// config share a single connector initialization and connection pool while
    /// they remain in use.
    ///
    /// Each entry tracks whether initialization is in-flight or a ready
    /// connector is currently alive. Ready entries store a `Weak` reference so
    /// unused connectors and their pools can be dropped after dataset removal,
    /// reload, or credential rotation. Stale and failed entries are pruned
    /// opportunistically on subsequent creates.
    cache: ConnectorCache,
}

impl std::fmt::Debug for AdbcFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdbcFactory").finish_non_exhaustive()
    }
}

impl AdbcFactory {
    #[must_use]
    pub fn new() -> Self {
        Self {
            cache: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    #[must_use]
    pub fn new_arc() -> Arc<dyn DataConnectorFactory> {
        Arc::new(Self::new()) as Arc<dyn DataConnectorFactory>
    }
}

impl Default for AdbcFactory {
    fn default() -> Self {
        Self::new()
    }
}

const PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::component("driver")
        .description("The ADBC driver name (e.g., 'duckdb', 'sqlite', 'postgres')")
        .required(),
    ParameterSpec::component("driver_path").description("Optional path to the ADBC driver library"),
    ParameterSpec::component("uri")
        .description("Database URI/connection string for the ADBC driver")
        .required(),
    ParameterSpec::component("username")
        .description("Username for database authentication")
        .secret(),
    ParameterSpec::component("password")
        .description("Password for database authentication")
        .secret(),
    ParameterSpec::component("driver_options").description(
        "Semicolon-delimited driver-specific database options (e.g., 'key1=value1;key2=value2')",
    ),
    ParameterSpec::component("catalog").description("The catalog for the connection"),
    ParameterSpec::component("schema").description("The schema for the connection"),
    ParameterSpec::runtime("connection_pool_size")
        .description("The maximum number of connections in the connection pool.")
        .default("5"),
    ParameterSpec::runtime("connection_pool_min_idle")
        .description("The minimum number of idle connections to keep open in the pool.")
        .default("1"),
    ParameterSpec::runtime("query_federation")
        .description("Enable or disable query federation for this connector. Valid values: 'enabled' (default), 'disabled'.")
        .default("enabled"),
];

impl AdbcFactory {
    /// Performs the actual ADBC driver initialization.
    async fn init_connector(params: ConnectorParams) -> NewDataConnectorResult {
        let driver_name = params
            .parameters
            .get("driver")
            .expose()
            .ok()
            .context(MissingAdbcDriverSnafu)
            .map_err(|e| DataConnectorError::UnableToConnectInternal {
                dataconnector: "adbc".to_string(),
                connector_component: params.component.clone(),
                source: Box::new(e),
            })?;

        let driver_name_owned = driver_name.to_string();
        let driver_path = params.parameters.get("driver_path").expose().ok();
        let driver_location = driver_path.unwrap_or(driver_name).to_string();

        let uri = params
            .parameters
            .get("uri")
            .expose()
            .ok()
            .context(MissingAdbcUriSnafu)
            .map_err(|e| DataConnectorError::UnableToConnectInternal {
                dataconnector: "adbc".to_string(),
                connector_component: params.component.clone(),
                source: Box::new(e),
            })?;

        let uri_str = uri.to_string();

        let username = params.parameters.get("username").expose().ok();
        let password = params.parameters.get("password").expose().ok();
        let driver_options = params.parameters.get("driver_options").expose().ok();
        let db_options =
            build_db_options(driver_name, &uri_str, username, password, driver_options);
        let secrets = connection_secrets(driver_name, &uri_str, password, driver_options);

        let pool_identity =
            resolve_pool_identity(&driver_name_owned, &uri_str, &params).map_err(|e| {
                DataConnectorError::InvalidConfigurationSourceOnly {
                    dataconnector: "adbc".to_string(),
                    connector_component: params.component.clone(),
                    source: Box::new(e),
                }
            })?;

        let conn_options = build_conn_options(
            pool_identity.connection_namespace.catalog.as_deref(),
            pool_identity.connection_namespace.schema.as_deref(),
        );
        let join_context = pool_identity.join_context;

        let federation_enabled = is_query_federation_enabled(&params.parameters).map_err(|e| {
            DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: "adbc".to_string(),
                connector_component: params.component.clone(),
                message: e.to_string(),
            }
        })?;

        let parse_pool_param = |name: &str| -> std::result::Result<Option<u32>, Error> {
            match params.parameters.get(name).expose().ok() {
                Some(v) => {
                    let parsed = v.parse::<u32>().map_err(|_| Error::InvalidPoolParameter {
                        name: name.to_string(),
                        value: v.to_string(),
                    })?;
                    if parsed == 0 {
                        return Err(Error::InvalidPoolParameter {
                            name: name.to_string(),
                            value: v.to_string(),
                        });
                    }
                    Ok(Some(parsed))
                }
                None => Ok(None),
            }
        };

        let pool_size = parse_pool_param("connection_pool_size").map_err(|e| {
            DataConnectorError::InvalidConfigurationSourceOnly {
                dataconnector: "adbc".to_string(),
                connector_component: params.component.clone(),
                source: Box::new(e),
            }
        })?;
        let pool_min_idle = parse_pool_param("connection_pool_min_idle").map_err(|e| {
            DataConnectorError::InvalidConfigurationSourceOnly {
                dataconnector: "adbc".to_string(),
                connector_component: params.component.clone(),
                source: Box::new(e),
            }
        })?;

        let component = params.component.clone();

        if uri_str == ":memory:" || uri_str.contains("mode=memory") {
            let err: Box<dyn std::error::Error + Send + Sync> =
                Box::new(DataConnectorError::InvalidConfigurationNoSource {
                    dataconnector: "adbc".to_string(),
                    connector_component: component,
                    message: "In-memory database URIs (e.g., ':memory:') are not supported because each pooled connection creates an isolated database, leading to data inconsistency".to_string(),
                });
            return Err(err);
        }

        // Driver loading, database creation, and pool creation are all
        // synchronous FFI/IO operations — offload to a blocking thread.
        //
        // Note: aborting a `spawn_blocking` task is best-effort and will not
        // reliably stop the underlying blocking FFI call. If the timeout below
        // fires, the driver initialization may continue running in the
        // background. The timeout bounds only the *await*, not the actual
        // blocking execution. Use driver-level/connect-level timeouts where
        // the driver supports them for stricter cancellation.
        let entrypoint = driver_entrypoint(driver_name);
        let source_driver_name = driver_name_owned.clone();
        let init_handle = tokio::task::spawn_blocking(move || -> Result<Arc<ADBCPool<_>>> {
            let mut driver = ManagedDriver::load_from_name(
                &driver_location,
                entrypoint,
                AdbcVersion::V110,
                LOAD_FLAG_DEFAULT,
                None,
            )
            .context(UnableToLoadDriverSnafu {
                driver_location: driver_location.clone(),
            })?;

            let db = driver.new_database_with_opts(db_options).map_err(|e| {
                UnableToCreateDatabaseSnafu {
                    driver_location: driver_location.clone(),
                    message: scrub_connection_secrets(&e.to_string(), &secrets),
                }
                .build()
            })?;

            let mut pool_builder =
                AdbcConnectionPoolBuilder::new(AdbcDatabase::new(db, &source_driver_name))
                    .with_max_size(pool_size)
                    .with_min_idle(pool_min_idle)
                    .with_join_push_down(JoinPushDown::AllowedFor(join_context));

            if let Some(conn_opts) = conn_options {
                pool_builder = pool_builder.with_conn_options(conn_opts);
            }

            let pool = pool_builder.build().map_err(|e| {
                UnableToCreateConnectionPoolSnafu {
                    driver_location,
                    message: scrub_connection_secrets(&e.to_string(), &secrets),
                }
                .build()
            })?;

            Ok(Arc::new(pool))
        });
        let pool = await_adbc_initialization(init_handle).await.map_err(|e| {
            let error_string = e.to_string();
            if is_auth_or_permission_error(&error_string) {
                let hint = auth_permission_hint(&driver_name_owned);
                DataConnectorError::UnableToConnectInternal {
                    dataconnector: format!("adbc ({driver_name_owned})"),
                    connector_component: component,
                    source: format!("{error_string}. {hint}").into(),
                }
            } else {
                DataConnectorError::UnableToConnectInternal {
                    dataconnector: "adbc".to_string(),
                    connector_component: component,
                    source: Box::new(e),
                }
            }
        })?;

        let adbc_factory = AdbcTableFactoryWithPolicy::new(
            Arc::clone(&pool),
            federation_enabled,
            &driver_name_owned,
        );

        Ok(Arc::new(Adbc {
            factory: Some(adbc_factory),
            pool: Arc::downgrade(&pool),
            driver_name: driver_name_owned,
        }) as Arc<dyn DataConnector>)
    }
}

async fn enrich_with_bigquery_metadata_from_weak_pool(
    driver_name: &str,
    pool: &Weak<ADBCPool<AdbcDatabase>>,
    table_reference: &TableReference,
    provider: Arc<dyn TableProvider>,
) -> Arc<dyn TableProvider> {
    let Some(pool) = pool.upgrade() else {
        tracing::warn!(
            table = %table_reference,
            "Failed to query BigQuery schema metadata via ADBC because the connection pool is shutting down; registering without source metadata"
        );
        return provider;
    };

    enrich_with_bigquery_metadata(driver_name, &pool, table_reference, provider).await
}

pub(crate) async fn enrich_with_bigquery_metadata(
    driver_name: &str,
    pool: &Arc<ADBCPool<AdbcDatabase>>,
    table_reference: &TableReference,
    provider: Arc<dyn TableProvider>,
) -> Arc<dyn TableProvider> {
    if !driver_name.eq_ignore_ascii_case("bigquery") {
        return provider;
    }

    match bigquery_schema_metadata(pool, table_reference).await {
        Ok((table_metadata, field_metadata)) => {
            if table_metadata.is_empty() && field_metadata.is_empty() {
                provider
            } else {
                metadata_enriched_table_provider(provider, table_metadata, field_metadata)
            }
        }
        Err(error) => {
            tracing::warn!(
                table = %table_reference,
                error = %error,
                "Failed to query BigQuery schema metadata via ADBC; registering without source metadata"
            );
            provider
        }
    }
}

async fn bigquery_schema_metadata(
    pool: &Arc<ADBCPool<AdbcDatabase>>,
    table_reference: &TableReference,
) -> std::result::Result<
    (HashMap<String, String>, FieldMetadata),
    Box<dyn std::error::Error + Send + Sync>,
> {
    let table_name = bigquery_string_literal(table_reference.table());
    let table_options = bigquery_information_schema_table(table_reference, "TABLE_OPTIONS");
    let column_field_paths =
        bigquery_information_schema_table(table_reference, "COLUMN_FIELD_PATHS");
    let columns = bigquery_information_schema_table(table_reference, "COLUMNS");

    let table_sql = format!(
        "SELECT option_value FROM {table_options} WHERE table_name = {table_name} AND option_name = 'description' AND option_value IS NOT NULL AND option_value != ''"
    );
    let comment_sql = format!(
        "SELECT field_path, description FROM {column_field_paths} WHERE table_name = {table_name} AND description IS NOT NULL AND description != ''"
    );
    let column_sql = format!(
        "SELECT column_name, data_type, CASE WHEN is_partitioning_column = 'YES' THEN 'true' ELSE NULL END, CAST(clustering_ordinal_position AS STRING) FROM {columns} WHERE table_name = {table_name}"
    );

    let mut table_metadata = HashMap::new();
    if let Some(comment) = first_string_result(pool, table_sql).await? {
        table_metadata.insert(
            data_components::DESCRIPTION_METADATA_KEY.to_string(),
            comment,
        );
    }

    let mut field_metadata = FieldMetadata::new();
    for row in string_column_results(pool, column_sql, 4).await? {
        let [column_name, source_type, partition, clustering] = row.as_slice() else {
            continue;
        };
        let Some(column_name) = column_name else {
            continue;
        };
        let metadata = field_metadata.entry(column_name.clone()).or_default();
        if let Some(source_type) = source_type {
            metadata.insert(
                data_components::SOURCE_TYPE_METADATA_KEY.to_string(),
                source_type.clone(),
            );
        }
        if partition.as_deref() == Some("true") {
            metadata.insert(
                data_components::PARTITION_METADATA_KEY.to_string(),
                "true".to_string(),
            );
        }
        if let Some(clustering) = clustering {
            metadata.insert(
                data_components::CLUSTERING_METADATA_KEY.to_string(),
                clustering.clone(),
            );
        }
    }

    for row in string_column_results(pool, comment_sql, 2).await? {
        let [field_path, comment] = row.as_slice() else {
            continue;
        };
        let (Some(field_path), Some(comment)) = (field_path, comment) else {
            continue;
        };
        if field_path.contains('.') {
            continue;
        }
        field_metadata
            .entry(field_path.clone())
            .or_default()
            .insert(
                data_components::DESCRIPTION_METADATA_KEY.to_string(),
                comment.clone(),
            );
    }

    Ok((table_metadata, field_metadata))
}

async fn first_string_result(
    pool: &Arc<ADBCPool<AdbcDatabase>>,
    sql: String,
) -> std::result::Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
    let conn = Arc::clone(pool).connect().await?;
    let batches: Vec<_> = query_arrow(conn, sql, None).await?.try_collect().await?;
    for batch in &batches {
        if batch.num_columns() == 0 {
            continue;
        }
        let values = batch.column(0);
        for row in 0..batch.num_rows() {
            if let Some(value) = string_value(values, row) {
                return Ok(Some(value.to_string()));
            }
        }
    }
    Ok(None)
}

async fn string_column_results(
    pool: &Arc<ADBCPool<AdbcDatabase>>,
    sql: String,
    column_count: usize,
) -> std::result::Result<Vec<Vec<Option<String>>>, Box<dyn std::error::Error + Send + Sync>> {
    let conn = Arc::clone(pool).connect().await?;
    let batches: Vec<_> = query_arrow(conn, sql, None).await?.try_collect().await?;
    let mut values = Vec::new();
    for batch in &batches {
        if batch.num_columns() < column_count {
            continue;
        }
        for row in 0..batch.num_rows() {
            values.push(
                (0..column_count)
                    .map(|column| string_value(batch.column(column), row).map(ToString::to_string))
                    .collect(),
            );
        }
    }
    Ok(values)
}

fn string_value(array: &ArrayRef, row: usize) -> Option<&str> {
    if array.is_null(row) {
        return None;
    }

    array
        .as_any()
        .downcast_ref::<StringArray>()
        .map(|array| array.value(row))
        .or_else(|| {
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .map(|array| array.value(row))
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn bigquery_information_schema_table(table_reference: &TableReference, view: &str) -> String {
    let mut parts = Vec::new();
    if let Some(catalog) = table_reference.catalog() {
        parts.push(catalog.to_string());
    }
    if let Some(schema) = table_reference.schema() {
        parts.push(schema.to_string());
    }
    parts.push("INFORMATION_SCHEMA".to_string());
    parts.push(view.to_string());

    format!(
        "`{}`",
        parts
            .into_iter()
            .map(|part| part.replace('`', "\\`"))
            .collect::<Vec<_>>()
            .join(".")
    )
}

fn bigquery_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

impl DataConnectorFactory for AdbcFactory {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn create<'a>(
        &'a self,
        params: ConnectorParams,
        _context: &'a dyn ConnectorContext,
    ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
        let cache_key = compute_adbc_cache_key(&params);

        let entry = {
            let mut cache = self.cache.lock();
            cache.retain(|_, entry| entry.should_retain());
            Arc::clone(
                cache
                    .entry(cache_key)
                    .or_insert_with(|| Arc::new(ConnectorCacheEntry::new())),
            )
        };

        Box::pin(async move {
            enum CacheAction {
                Return(Arc<dyn DataConnector>),
                Initialize,
                Wait,
            }

            loop {
                let notified = entry.notify.notified();
                let action = {
                    let mut state = entry.state.lock();
                    match &*state {
                        ConnectorCacheState::Ready(connector) => {
                            if let Some(connector) = connector.upgrade() {
                                CacheAction::Return(connector)
                            } else {
                                *state = ConnectorCacheState::Initializing;
                                CacheAction::Initialize
                            }
                        }
                        ConnectorCacheState::Vacant => {
                            *state = ConnectorCacheState::Initializing;
                            CacheAction::Initialize
                        }
                        ConnectorCacheState::Initializing => CacheAction::Wait,
                    }
                };

                match action {
                    CacheAction::Return(connector) => return Ok(connector),
                    CacheAction::Initialize => {
                        let mut init_guard = ConnectorInitializationGuard::new(Arc::clone(&entry));
                        let result = Self::init_connector(params.clone()).await;
                        init_guard.complete(&result);
                        return result;
                    }
                    CacheAction::Wait => notified.await,
                }
            }
        })
    }
    fn prefix(&self) -> &'static str {
        "adbc"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }
}

/// Computes a deterministic cache key from the ADBC connection parameters.
/// Datasets with identical ADBC configuration produce the same key and share
/// a single connector instance.  The key is a fixed-size BLAKE3 hex digest
/// over all identity-relevant parameters.
fn compute_adbc_cache_key(params: &ConnectorParams) -> String {
    // All ADBC configuration parameters that determine connection identity,
    // listed alphabetically for deterministic output.
    let keys = [
        "connection_pool_min_idle",
        "connection_pool_size",
        "driver",
        "driver_options",
        "driver_path",
        "password",
        "query_federation",
        "uri",
        "username",
    ];

    let mut hasher = blake3::Hasher::new();
    for k in &keys {
        let v = params.parameters.get(k).expose().ok().unwrap_or("");
        hasher.update(k.as_bytes());
        hasher.update(b"\0");
        hasher.update(v.as_bytes());
        hasher.update(b"\0");
    }

    let connection_namespace = connection_namespace_for_cache_key(params);
    for (key, value) in [
        ("catalog", connection_namespace.catalog.as_deref()),
        ("schema", connection_namespace.schema.as_deref()),
    ] {
        hasher.update(key.as_bytes());
        hasher.update(b"\0");
        match value {
            Some(value) => {
                hasher.update(b"1");
                hasher.update(b"\0");
                hasher.update(value.as_bytes());
            }
            None => {
                hasher.update(b"0");
            }
        }
        hasher.update(b"\0");
    }

    hasher.finalize().to_hex().to_string()
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ConnectionNamespace {
    catalog: Option<String>,
    schema: Option<String>,
}

fn optional_connection_name(params: &Parameters, name: &str) -> Result<Option<String>> {
    match params.get(name).expose().ok() {
        Some(value) if value.trim().is_empty() => InvalidEmptyParameterSnafu {
            name: name.to_string(),
        }
        .fail(),
        Some(value) => Ok(Some(value.to_string())),
        None => Ok(None),
    }
}

/// The two namespaces a connector derives from its configuration.
///
/// They are not the same thing, and conflating them is what splits a federated
/// plan: one says where a connection points by default, the other says which
/// remote engine a table belongs to.
#[derive(Debug)]
struct ResolvedNamespaces {
    /// Applied to every pooled connection as its default catalog and schema.
    connection: ConnectionNamespace,
    /// Identifies the remote engine for join pushdown.
    join: ConnectionNamespace,
    /// Whether the dataset path named the dataset, and so whether the emitted SQL
    /// will qualify the table with it.
    dataset_qualified_path: bool,
}

/// What a pool takes from its configuration: the namespace its connections
/// default to, and the identity deciding which tables may be joined in one
/// pushed-down statement.
///
/// The federation optimizer only merges sub-plans whose `compute_context()`
/// strings match, and `SqlTable::compute_context()` returns this pool's
/// `join_push_down()` value verbatim — so `join_context` is what decides whether
/// one inbound statement reaches the remote engine as one query.
///
/// `join_context` is a hash, so it is safe to print in `EXPLAIN` and logs.
#[derive(Debug)]
struct PoolIdentity {
    connection_namespace: ConnectionNamespace,
    join_context: String,
}

fn resolve_pool_identity(
    driver_name: &str,
    uri: &str,
    params: &ConnectorParams,
) -> Result<PoolIdentity> {
    let namespaces = resolve_namespaces(driver_name, &params.component, &params.parameters)?;
    let driver_options = driver_options_for_identity(
        driver_name,
        namespaces.dataset_qualified_path,
        params.parameters.get("driver_options").expose().ok(),
    );
    let join_context = build_join_context(&JoinIdentity {
        uri,
        username: params.parameters.get("username").expose().ok(),
        driver_options: driver_options.as_deref(),
        catalog: namespaces.join.catalog.as_deref(),
        schema: namespaces.join.schema.as_deref(),
    });

    Ok(PoolIdentity {
        connection_namespace: namespaces.connection,
        join_context,
    })
}

fn resolve_namespaces(
    driver_name: &str,
    component: &ConnectorComponent,
    params: &Parameters,
) -> Result<ResolvedNamespaces> {
    let explicit = ConnectionNamespace {
        catalog: optional_connection_name(params, "catalog")?,
        schema: optional_connection_name(params, "schema")?,
    };

    if driver_name != "bigquery" {
        return Ok(ResolvedNamespaces {
            connection: explicit.clone(),
            join: explicit,
            dataset_qualified_path: false,
        });
    }

    let inferred = infer_bigquery_namespace(component);
    let inferred_schema = inferred.schema.clone();
    let connection = ConnectionNamespace {
        catalog: explicit.catalog.clone().or(inferred.catalog),
        schema: explicit.schema.clone().or(inferred.schema),
    };

    // BigQuery resolves a dataset-qualified reference anywhere in the project, so
    // one job can span datasets and the dataset a connection defaults to is not
    // part of the execution boundary. Dividing on it would put each dataset in its
    // own federated sub-plan and so its own job. The project (catalog) and the
    // credential do bound execution, and stay in the identity.
    //
    // Only the *inferred* dataset is dropped. It exists only when the dataset path
    // is dataset-qualified, which is exactly when the emitted SQL qualifies the
    // table, so tables keep resolving correctly inside a merged statement. An
    // explicitly configured `schema` is kept: a bare table reference resolves
    // against it, so two connections defaulting to different schemas are not
    // interchangeable.
    let join = ConnectionNamespace {
        catalog: connection.catalog.clone(),
        schema: explicit.schema,
    };

    Ok(ResolvedNamespaces {
        connection,
        join,
        dataset_qualified_path: inferred_schema.is_some(),
    })
}

fn infer_bigquery_namespace(component: &ConnectorComponent) -> ConnectionNamespace {
    match component {
        ConnectorComponent::Dataset(dataset) => infer_bigquery_namespace_from_dataset(dataset),
        ConnectorComponent::Catalog(_) => ConnectionNamespace::default(),
    }
}

fn infer_bigquery_namespace_from_dataset(dataset: &DatasetSpec) -> ConnectionNamespace {
    let dialect = datafusion::sql::sqlparser::dialect::GenericDialect {};
    dataset.parse_path(true, Some(&dialect)).map_or_else(
        |_| infer_bigquery_namespace_from_path(dataset.path()),
        |table_reference| connection_namespace_from_table_reference(&table_reference),
    )
}

fn connection_namespace_from_table_reference(
    table_reference: &TableReference,
) -> ConnectionNamespace {
    match table_reference {
        TableReference::Full {
            catalog, schema, ..
        } => ConnectionNamespace {
            catalog: Some(catalog.to_string()),
            schema: Some(schema.to_string()),
        },
        TableReference::Partial { schema, .. } => ConnectionNamespace {
            catalog: None,
            schema: Some(schema.to_string()),
        },
        TableReference::Bare { .. } => ConnectionNamespace::default(),
    }
}

fn infer_bigquery_namespace_from_path(path: &str) -> ConnectionNamespace {
    if path
        .chars()
        .any(|ch| ch.is_whitespace() || ch == '`' || ch == '"')
    {
        return ConnectionNamespace::default();
    }

    let parts: Vec<&str> = path.split('.').map(str::trim).collect();
    match parts.as_slice() {
        [schema, table] if !schema.is_empty() && !table.is_empty() => ConnectionNamespace {
            catalog: None,
            schema: Some((*schema).to_string()),
        },
        [catalog, schema, table]
            if !catalog.is_empty() && !schema.is_empty() && !table.is_empty() =>
        {
            ConnectionNamespace {
                catalog: Some((*catalog).to_string()),
                schema: Some((*schema).to_string()),
            }
        }
        _ => ConnectionNamespace::default(),
    }
}

fn connection_namespace_for_cache_key(params: &ConnectorParams) -> ConnectionNamespace {
    let explicit = ConnectionNamespace {
        catalog: params
            .parameters
            .get("catalog")
            .expose()
            .ok()
            .map(String::from),
        schema: params
            .parameters
            .get("schema")
            .expose()
            .ok()
            .map(String::from),
    };

    if params.parameters.get("driver").expose().ok() != Some("bigquery") {
        return explicit;
    }

    let inferred = infer_bigquery_namespace(&params.component);
    ConnectionNamespace {
        catalog: explicit.catalog.or(inferred.catalog),
        schema: explicit.schema.or(inferred.schema),
    }
}

/// Builds connection-level options from connector parameters.
fn build_conn_options(
    catalog: Option<&str>,
    schema: Option<&str>,
) -> Option<HashMap<String, String>> {
    let mut opts = HashMap::new();

    if let Some(catalog) = catalog {
        opts.insert(
            adbc_core::options::OptionConnection::CurrentCatalog
                .as_ref()
                .to_string(),
            catalog.to_string(),
        );
    }

    if let Some(schema) = schema {
        opts.insert(
            adbc_core::options::OptionConnection::CurrentSchema
                .as_ref()
                .to_string(),
            schema.to_string(),
        );
    }

    if opts.is_empty() { None } else { Some(opts) }
}

/// Everything that decides which remote engine an ADBC table is executed by.
///
/// Two tables may be joined in one pushed-down statement exactly when every field
/// here matches: same endpoint, same credential, same namespace.
struct JoinIdentity<'a> {
    uri: &'a str,
    username: Option<&'a str>,
    /// Driver options with anything naming a namespace removed — see
    /// [`driver_options_for_identity`]. For `BigQuery` these carry the
    /// service-account credential, so the same project reached as two identities
    /// stays two engines.
    driver_options: Option<&'a str>,
    catalog: Option<&'a str>,
    schema: Option<&'a str>,
}

/// The `BigQuery` driver option naming the dataset a connection defaults to, in the
/// normalized spelling [`normalize_driver_option_key`] produces.
const BIGQUERY_DATASET_OPTION: &str = "adbc.bigquery.sql.dataset_id";

/// Strips the default dataset out of the driver options for identity purposes,
/// but only when the emitted SQL will name the dataset itself.
///
/// A `BigQuery` dataset can reach the connector two ways: as the first part of a
/// dataset-qualified dataset path, or as `adbc.bigquery.sql.dataset_id` in the
/// driver options. Where the path carries it, the unparsed reference carries it
/// too, so the dataset does not bound where the query can execute and must not
/// divide the identity — leaving it in splits a statement into a query per
/// dataset exactly as the inferred path would.
///
/// Where the path does **not** carry it, the reference is emitted bare and only
/// the connection's default dataset says which table it means. Two such
/// connections are not interchangeable: merging them runs every bare name against
/// whichever pool executes the statement, which silently reads the wrong table.
/// So the option stays in the identity there, and the statement stays split.
///
/// Everything else in the options stays either way, the credential included.
fn driver_options_for_identity(
    driver_name: &str,
    dataset_qualified_path: bool,
    driver_options: Option<&str>,
) -> Option<String> {
    let options = driver_options?;
    if driver_name != "bigquery" || !dataset_qualified_path {
        return Some(options.to_string());
    }

    Some(
        options
            .split(';')
            .filter(|option| {
                // Match the key the way the driver will receive it, not the way it
                // happens to be written: the prefix is optional and the separator
                // may be padded.
                option
                    .split_once('=')
                    .map(|(key, _)| normalize_driver_option_key(key.trim()))
                    .as_deref()
                    != Some(BIGQUERY_DATASET_OPTION)
            })
            .collect::<Vec<_>>()
            .join(";"),
    )
}

/// Builds a hashed join-pushdown context identifier for ADBC connections.
///
/// ADBC URIs and driver options are driver-vendor-specific and can mix sensitive
/// credentials with critical identity information (e.g.
/// `bigquery:///project?DatasetId=x`) in ways that cannot be reliably parsed. We
/// hash all identity-relevant parts together (similar to the ODBC connector
/// approach) so that:
///
/// - No secrets are ever exposed in `EXPLAIN` plans (`compute_context=...`)
/// - Two connections to the same database instance under the same identity
///   produce the same hash, enabling federated join pushdown
/// - A different driver, endpoint, credential, catalog or schema produces a
///   different hash, preventing incorrect cross-credential pushdown
fn build_join_context(identity: &JoinIdentity<'_>) -> String {
    let mut hasher = Sha256::new();
    // A NUL between fields keeps concatenations from colliding; no configuration
    // value can contain one.
    for field in [
        Some(identity.uri),
        identity.username,
        identity.driver_options,
        identity.catalog,
        identity.schema,
    ] {
        if let Some(value) = field {
            hasher.update(value.as_bytes());
        }
        hasher.update(b"\0");
    }
    hasher.finalize().iter().fold(String::new(), |mut hash, b| {
        let _ = write!(hash, "{b:02x}");
        hash
    })
}

/// Checks if an error message indicates an authentication or authorization failure.
///
/// `BigQuery`'s ADBC driver often returns `Status::Unknown` with auth details in the
/// message body rather than using `Status::Unauthenticated`/`Status::Unauthorized`,
/// so we also inspect the error text.
fn is_auth_or_permission_error(error_message: &str) -> bool {
    let lower = error_message.to_lowercase();
    lower.contains("invalid_grant")
        || lower.contains("reauth related error")
        || lower.contains("unauthenticated")
        || lower.contains("unauthorized")
        || lower.contains("access denied")
        || lower.contains("permission denied")
        || lower.contains("forbidden")
        || lower.contains("credentials")
        || lower.contains("invalid credentials")
}

/// Returns a driver-specific hint for auth/permission errors.
fn auth_permission_hint(driver_name: &str) -> &'static str {
    if driver_name == "bigquery" {
        "Verify your BigQuery credentials are valid, not expired, and have the required permissions. If you use gcloud user auth, re-run `gcloud auth application-default login`. If you use a service account, confirm its key or workload identity is configured correctly and has BigQuery access. See: https://cloud.google.com/bigquery/docs/authentication"
    } else {
        "Verify the configured credentials are valid and have the required permissions."
    }
}

/// Classify a provider error into a more specific [`DataConnectorError`] for
/// `BigQuery` auth/permission failures, falling back to `fallback_variant`.
fn classify_adbc_error(
    error: Box<dyn std::error::Error + Send + Sync>,
    driver_name: &str,
    dataset: &DatasetSpec,
    fallback_variant: fn(
        String,
        ConnectorComponent,
        Box<dyn std::error::Error + Send + Sync>,
    ) -> DataConnectorError,
) -> DataConnectorError {
    let error_string = error.to_string();
    if is_auth_or_permission_error(&error_string) {
        let hint = auth_permission_hint(driver_name);
        DataConnectorError::UnableToConnectInternal {
            dataconnector: format!("adbc ({driver_name})"),
            connector_component: ConnectorComponent::from(dataset),
            source: format!("{error_string}. {hint}").into(),
        }
    } else {
        fallback_variant("adbc".to_string(), ConnectorComponent::from(dataset), error)
    }
}

#[async_trait]
impl DataConnector for Adbc {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        _context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        let adbc_factory =
            self.factory
                .as_ref()
                .ok_or_else(|| DataConnectorError::UnableToConnectInternal {
                    dataconnector: "adbc".to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    source: "ADBC connector has been shut down".into(),
                })?;
        let table_reference: TableReference = dataset.path().into();
        let dialect = dialect_for_driver(&self.driver_name);
        let provider = adbc_factory
            .table_provider(table_reference.clone(), dialect)
            .await
            .map_err(|e| {
                classify_adbc_error(e, &self.driver_name, dataset, |dc, cc, src| {
                    DataConnectorError::UnableToGetReadProvider {
                        dataconnector: dc,
                        connector_component: cc,
                        source: src,
                    }
                })
            })?;

        Ok(enrich_with_bigquery_metadata_from_weak_pool(
            &self.driver_name,
            &self.pool,
            &table_reference,
            provider,
        )
        .await)
    }

    async fn read_write_provider(
        &self,
        _context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> Option<DataConnectorResult<Arc<dyn TableProvider>>> {
        let adbc_factory =
            self.factory
                .as_ref()
                .ok_or_else(|| DataConnectorError::UnableToConnectInternal {
                    dataconnector: "adbc".to_string(),
                    connector_component: ConnectorComponent::from(dataset),
                    source: "ADBC connector has been shut down".into(),
                });
        let adbc_factory = match adbc_factory {
            Ok(f) => f,
            Err(e) => return Some(Err(e)),
        };
        let table_reference: TableReference = dataset.path().into();
        let dialect = dialect_for_driver(&self.driver_name);

        let result = match adbc_factory
            .read_write_table_provider(table_reference.clone(), dialect)
            .await
        {
            Ok(provider) => Ok(enrich_with_bigquery_metadata_from_weak_pool(
                &self.driver_name,
                &self.pool,
                &table_reference,
                provider,
            )
            .await),
            Err(e) => Err(classify_adbc_error(
                e,
                &self.driver_name,
                dataset,
                |dc, cc, src| DataConnectorError::UnableToGetReadWriteProvider {
                    dataconnector: dc,
                    connector_component: cc,
                    source: src,
                },
            )),
        };

        Some(result)
    }
}

/// Returns whether query federation is enabled based on the `query_federation` parameter.
/// Defaults to `true` (enabled) when the parameter is absent.
fn is_query_federation_enabled(params: &Parameters) -> Result<bool> {
    match params.get("query_federation").expose().ok() {
        None | Some("enabled") => Ok(true),
        Some("disabled") => Ok(false),
        Some(other) => InvalidQueryFederationSnafu {
            value: other.to_string(),
        }
        .fail(),
    }
}

/// The name used to identify this connector in configuration.
pub const CONNECTOR_NAME: &str = "adbc";

/// Returns a new instance of the ADBC connector factory.
#[must_use]
pub fn factory() -> std::sync::Arc<dyn DataConnectorFactory> {
    AdbcFactory::new_arc()
}

#[cfg(test)]
mod tests {
    use super::*;
    use runtime::component::dataset::Dataset;
    use secrecy::SecretString;

    #[test]
    fn test_factory_as_any() {
        let factory = AdbcFactory::new();
        assert!(factory.as_any().is::<AdbcFactory>());
    }

    #[test]
    fn test_factory_prefix() {
        let factory = AdbcFactory::new();
        assert_eq!(factory.prefix(), "adbc");
    }

    #[test]
    fn test_factory_parameters() {
        let factory = AdbcFactory::new();
        let params = factory.parameters();

        let param_names: Vec<&str> = params.iter().map(|p| p.name).collect();
        assert!(param_names.contains(&"driver"));
        assert!(param_names.contains(&"driver_path"));
        assert!(param_names.contains(&"uri"));
        assert!(param_names.contains(&"username"));
        assert!(param_names.contains(&"password"));
        assert!(param_names.contains(&"driver_options"));
        assert!(param_names.contains(&"catalog"));
        assert!(param_names.contains(&"schema"));
        assert!(param_names.contains(&"connection_pool_size"));
        assert!(param_names.contains(&"connection_pool_min_idle"));
    }

    #[test]
    fn test_error_display() {
        let err = Error::MissingAdbcDriver;
        assert_eq!(err.to_string(), "Missing required parameter: adbc_driver");

        let _boxed: Box<dyn std::error::Error> = Box::new(err);
    }

    #[test]
    fn test_factory_new_arc() {
        let factory = AdbcFactory::new_arc();
        assert_eq!(factory.prefix(), "adbc");
    }

    #[test]
    fn test_debug_impl() {
        let factory = AdbcFactory::new();
        let debug_str = format!("{factory:?}");
        assert!(debug_str.contains("AdbcFactory"));
    }

    #[test]
    fn test_build_conn_options_none_when_empty() {
        let opts = build_conn_options(None, None);
        assert!(opts.is_none());
    }

    #[test]
    fn test_build_conn_options_both() {
        let opts =
            build_conn_options(Some("my_catalog"), Some("my_schema")).expect("should have options");
        assert_eq!(opts.len(), 2);
        assert_eq!(
            opts.get("adbc.connection.catalog"),
            Some(&"my_catalog".to_string())
        );
        assert_eq!(
            opts.get("adbc.connection.db_schema"),
            Some(&"my_schema".to_string())
        );
    }

    #[test]
    fn test_build_conn_options_catalog_only() {
        let opts = build_conn_options(Some("cat"), None).expect("should have options");
        assert_eq!(opts.len(), 1);
        assert_eq!(
            opts.get("adbc.connection.catalog"),
            Some(&"cat".to_string())
        );
    }

    #[test]
    fn test_is_auth_or_permission_error_bigquery_invalid_grant() {
        assert!(is_auth_or_permission_error(
            r#"Unknown: [BigQuery] Get "https://bigquery.googleapis.com:443/bigquery/v2/projects/my-project/datasets/my_dataset/tables/my_table?alt=json&prettyPrint=false": auth: "invalid_grant" "reauth related error (invalid_rapt)" "https://support.google.com/a/answer/9368756""#
        ));
    }

    #[test]
    fn test_is_auth_or_permission_error_permission_denied() {
        assert!(is_auth_or_permission_error(
            "Permission denied on resource project my-project"
        ));
    }

    #[test]
    fn test_is_auth_or_permission_error_access_denied() {
        assert!(is_auth_or_permission_error("Access Denied"));
    }

    #[test]
    fn test_is_auth_or_permission_error_unauthenticated() {
        assert!(is_auth_or_permission_error("Request is unauthenticated"));
    }

    #[test]
    fn test_is_auth_or_permission_error_forbidden() {
        assert!(is_auth_or_permission_error("403 Forbidden"));
    }

    #[test]
    fn test_is_auth_or_permission_error_not_auth() {
        assert!(!is_auth_or_permission_error("Table not found"));
        assert!(!is_auth_or_permission_error("Connection reset by peer"));
        assert!(!is_auth_or_permission_error("timeout"));
    }

    async fn test_dataset(from: &str, name: &str) -> Dataset {
        use app::AppBuilder;
        use runtime::component::dataset::builder::DatasetBuilder;

        let app = AppBuilder::new("test_app").build();
        let rt = runtime::Runtime::builder().build().await;
        DatasetBuilder::try_new(from.to_string(), name)
            .expect("valid builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::new(rt))
            .build()
            .expect("valid dataset")
    }

    #[tokio::test]
    async fn test_classify_adbc_error_bigquery_auth() {
        let dataset = test_dataset("bigquery:my_project.my_dataset.my_table", "my_table").await;
        let error: Box<dyn std::error::Error + Send + Sync> =
            "invalid_grant: reauth related error".into();
        let result = classify_adbc_error(error, "bigquery", &dataset, |dc, cc, src| {
            DataConnectorError::UnableToGetReadProvider {
                dataconnector: dc,
                connector_component: cc,
                source: src,
            }
        });
        let msg = result.to_string();
        assert!(
            msg.contains("BigQuery credentials"),
            "Expected BigQuery-specific hint, got: {msg}"
        );
        assert!(
            msg.contains("gcloud auth application-default login"),
            "Expected gcloud re-auth guidance, got: {msg}"
        );
        assert!(
            msg.contains("service account"),
            "Expected service-account guidance, got: {msg}"
        );
        assert!(
            msg.contains("invalid_grant"),
            "Expected original error, got: {msg}"
        );
    }

    #[tokio::test]
    async fn test_classify_adbc_error_generic_auth() {
        let dataset = test_dataset("adbc:snowflake://host/db", "my_table").await;
        let error: Box<dyn std::error::Error + Send + Sync> = "403 Forbidden".into();
        let result = classify_adbc_error(error, "snowflake", &dataset, |dc, cc, src| {
            DataConnectorError::UnableToGetReadProvider {
                dataconnector: dc,
                connector_component: cc,
                source: src,
            }
        });
        let msg = result.to_string();
        assert!(
            msg.contains("credentials are valid"),
            "Expected generic auth hint, got: {msg}"
        );
        assert!(
            !msg.contains("BigQuery"),
            "Should not mention BigQuery for non-BigQuery driver, got: {msg}"
        );
    }

    #[tokio::test]
    async fn test_classify_adbc_error_non_auth_uses_fallback() {
        let dataset = test_dataset("adbc:postgres://host/db", "my_table").await;
        let error: Box<dyn std::error::Error + Send + Sync> = "Connection refused".into();
        let result = classify_adbc_error(error, "postgres", &dataset, |dc, cc, src| {
            DataConnectorError::UnableToGetReadProvider {
                dataconnector: dc,
                connector_component: cc,
                source: src,
            }
        });
        let msg = result.to_string();
        assert!(
            msg.contains("Connection refused"),
            "Expected original error in fallback, got: {msg}"
        );
        assert!(
            !msg.contains("credentials"),
            "Should not mention credentials for non-auth error, got: {msg}"
        );
    }

    #[tokio::test]
    async fn test_cache_key_identical_configs_match() {
        let dataset_a = test_dataset("adbc:bigquery/my_project.dataset.table_a", "table_a").await;
        let dataset_b = test_dataset("adbc:bigquery/my_project.dataset.table_b", "table_b").await;

        let make_params = |dataset: &Dataset| {
            let parameters = Parameters::new(
                vec![
                    ("driver".to_string(), SecretString::from("bigquery")),
                    (
                        "uri".to_string(),
                        SecretString::from("grpc://bigquery.googleapis.com"),
                    ),
                    ("catalog".to_string(), SecretString::from("my_project")),
                ],
                "adbc",
                PARAMETERS,
            );

            ConnectorParams {
                parameters,
                unsupported_type_action: None,
                component: ConnectorComponent::from(dataset),
                io_runtime: tokio::runtime::Handle::current(),
            }
        };

        let params_a = make_params(&dataset_a);
        let params_b = make_params(&dataset_b);

        // Same config params → same cache key, despite different datasets
        assert_eq!(
            compute_adbc_cache_key(&params_a),
            compute_adbc_cache_key(&params_b)
        );
    }

    #[tokio::test]
    async fn test_cache_key_different_configs_differ() {
        let dataset = test_dataset("adbc:bigquery/my_project.dataset.table_a", "table_a").await;

        let make_params = |uri: &str| {
            let parameters = Parameters::new(
                vec![
                    ("driver".to_string(), SecretString::from("bigquery")),
                    ("uri".to_string(), SecretString::from(uri)),
                ],
                "adbc",
                PARAMETERS,
            );

            ConnectorParams {
                parameters,
                unsupported_type_action: None,
                component: ConnectorComponent::from(&dataset),
                io_runtime: tokio::runtime::Handle::current(),
            }
        };

        let params_a = make_params("grpc://bigquery.googleapis.com");
        let params_b = make_params("grpc://other-endpoint.example.com");

        // Different URIs → different cache keys
        assert_ne!(
            compute_adbc_cache_key(&params_a),
            compute_adbc_cache_key(&params_b)
        );
    }

    const TEST_CREDENTIAL_A: &str = "adbc.bigquery.sql.auth_type=adbc.bigquery.sql.auth_type.json_credential_string;\
adbc.bigquery.sql.auth_credentials={\"client_email\":\"a@example.iam.gserviceaccount.com\"}";
    const TEST_CREDENTIAL_B: &str = "adbc.bigquery.sql.auth_type=adbc.bigquery.sql.auth_type.json_credential_string;\
adbc.bigquery.sql.auth_credentials={\"client_email\":\"b@example.iam.gserviceaccount.com\"}";

    async fn bigquery_pool_identity(path: &str, uri: &str, credential: &str) -> PoolIdentity {
        let dataset = test_dataset(path, "t").await;
        let parameters = Parameters::new(
            vec![
                ("driver".to_string(), SecretString::from("bigquery")),
                ("uri".to_string(), SecretString::from(uri)),
                ("driver_options".to_string(), SecretString::from(credential)),
            ],
            "adbc",
            PARAMETERS,
        );

        let params = ConnectorParams {
            parameters,
            unsupported_type_action: None,
            component: ConnectorComponent::from(&dataset),
            io_runtime: tokio::runtime::Handle::current(),
        };

        resolve_pool_identity("bigquery", uri, &params).expect("pool identity should resolve")
    }

    /// The customer-shaped case. A statement joining two `BigQuery` datasets in one
    /// project under one credential is eligible to run as a single `BigQuery` job,
    /// which requires both tables to carry one federation compute context — the
    /// optimizer splits the plan into a sub-plan per context, and each sub-plan
    /// becomes its own job.
    #[tokio::test]
    async fn test_pool_identity_bigquery_datasets_share_join_context() {
        let core = bigquery_pool_identity(
            "adbc:core_ds.clients",
            "bigquery:///proj",
            TEST_CREDENTIAL_A,
        )
        .await;
        let ledger = bigquery_pool_identity(
            "adbc:ledger_ds.entries",
            "bigquery:///proj",
            TEST_CREDENTIAL_A,
        )
        .await;

        assert_eq!(
            core.join_context, ledger.join_context,
            "datasets in one project under one credential must share a join context"
        );

        // Each connection still defaults to its own dataset; only the join
        // identity is shared.
        assert_eq!(core.connection_namespace.schema.as_deref(), Some("core_ds"));
        assert_eq!(
            ledger.connection_namespace.schema.as_deref(),
            Some("ledger_ds")
        );
    }

    /// The dataset can also arrive as `adbc.bigquery.sql.dataset_id` in the driver
    /// options rather than in the dataset path. It is the same dataset either way,
    /// so it must not divide the identity either way.
    #[tokio::test]
    async fn test_pool_identity_bigquery_dataset_option_does_not_split() {
        let core = bigquery_pool_identity(
            "adbc:core_ds.clients",
            "bigquery:///proj",
            &format!(
                "adbc.bigquery.sql.project_id=proj;adbc.bigquery.sql.dataset_id=core_ds;{TEST_CREDENTIAL_A}"
            ),
        )
        .await;
        let ledger = bigquery_pool_identity(
            "adbc:ledger_ds.entries",
            "bigquery:///proj",
            &format!(
                "adbc.bigquery.sql.project_id=proj;adbc.bigquery.sql.dataset_id=ledger_ds;{TEST_CREDENTIAL_A}"
            ),
        )
        .await;

        assert_eq!(
            core.join_context, ledger.join_context,
            "the default dataset must not divide the join context, in the path or the driver options"
        );
    }

    /// A bare dataset path is emitted as a bare table reference, so only the
    /// connection's default dataset says which table it means. Two such
    /// connections must stay apart: merging them reads every bare name from
    /// whichever pool ran the statement.
    #[tokio::test]
    async fn test_pool_identity_bigquery_bare_paths_stay_split() {
        let a = bigquery_pool_identity(
            "adbc:t",
            "bigquery:///proj",
            &format!(
                "adbc.bigquery.sql.project_id=proj;adbc.bigquery.sql.dataset_id=ds_a;{TEST_CREDENTIAL_A}"
            ),
        )
        .await;
        let b = bigquery_pool_identity(
            "adbc:t",
            "bigquery:///proj",
            &format!(
                "adbc.bigquery.sql.project_id=proj;adbc.bigquery.sql.dataset_id=ds_b;{TEST_CREDENTIAL_A}"
            ),
        )
        .await;

        assert_ne!(
            a.join_context, b.join_context,
            "bare table references resolve against the connection's dataset, so two \
             connections defaulting to different datasets must not share a join context"
        );
    }

    #[test]
    fn test_driver_options_for_identity_matches_every_spelling_of_the_key() {
        for written in [
            "adbc.bigquery.sql.dataset_id=ds_a",
            "bigquery.sql.dataset_id=ds_a",
            " adbc.bigquery.sql.dataset_id = ds_a ",
        ] {
            let options = format!("{written};adbc.bigquery.sql.project_id=proj");
            assert_eq!(
                driver_options_for_identity("bigquery", true, Some(&options)).as_deref(),
                Some("adbc.bigquery.sql.project_id=proj"),
                "the dataset option was not recognised written as `{written}`"
            );
        }
    }

    #[test]
    fn test_driver_options_for_identity_keeps_dataset_for_bare_paths() {
        let options = Some("adbc.bigquery.sql.dataset_id=ds_a;adbc.bigquery.sql.project_id=proj");
        assert_eq!(
            driver_options_for_identity("bigquery", false, options).as_deref(),
            options,
            "a bare path needs the dataset kept, or two of them merge and read one table"
        );
        assert_eq!(
            driver_options_for_identity("bigquery", true, options).as_deref(),
            Some("adbc.bigquery.sql.project_id=proj"),
            "a dataset-qualified path emits the dataset itself, so it leaves the identity"
        );
    }

    #[test]
    fn test_driver_options_for_identity_leaves_other_drivers_alone() {
        let options = Some("Database=sales;Uid=reader");
        assert_eq!(
            driver_options_for_identity("postgresql", true, options).as_deref(),
            options,
            "only BigQuery's default dataset is stripped"
        );
    }

    #[tokio::test]
    async fn test_pool_identity_bigquery_projects_are_isolated() {
        let a = bigquery_pool_identity(
            "adbc:proj-a.shared_ds.t",
            "bigquery:///proj-a",
            TEST_CREDENTIAL_A,
        )
        .await;
        let b = bigquery_pool_identity(
            "adbc:proj-b.shared_ds.t",
            "bigquery:///proj-b",
            TEST_CREDENTIAL_A,
        )
        .await;

        assert_ne!(
            a.join_context, b.join_context,
            "different projects must not share a join context"
        );
    }

    #[tokio::test]
    async fn test_pool_identity_bigquery_credentials_are_isolated() {
        let a = bigquery_pool_identity(
            "adbc:core_ds.clients",
            "bigquery:///proj",
            TEST_CREDENTIAL_A,
        )
        .await;
        let b = bigquery_pool_identity(
            "adbc:core_ds.clients",
            "bigquery:///proj",
            TEST_CREDENTIAL_B,
        )
        .await;

        assert_ne!(
            a.join_context, b.join_context,
            "different service-account identities must not share a join context"
        );
    }

    #[tokio::test]
    async fn test_resolve_namespaces_bigquery_infers_from_hyphenated_project_path() {
        let dataset = test_dataset("adbc:my-project.my_dataset.my_table", "my_table").await;

        let parameters = Parameters::new(
            vec![
                ("driver".to_string(), SecretString::from("bigquery")),
                (
                    "uri".to_string(),
                    SecretString::from("bigquery:///my-project"),
                ),
            ],
            "adbc",
            PARAMETERS,
        );

        let namespace =
            resolve_namespaces("bigquery", &ConnectorComponent::from(&dataset), &parameters)
                .expect("bigquery namespace should resolve")
                .connection;

        assert_eq!(namespace.catalog.as_deref(), Some("my-project"));
        assert_eq!(namespace.schema.as_deref(), Some("my_dataset"));
    }

    #[tokio::test]
    async fn test_resolve_namespaces_bigquery_preserves_explicit_values() {
        let dataset = test_dataset("adbc:my-project.path_dataset.my_table", "my_table").await;

        let parameters = Parameters::new(
            vec![
                ("driver".to_string(), SecretString::from("bigquery")),
                (
                    "uri".to_string(),
                    SecretString::from("bigquery:///my-project"),
                ),
                (
                    "catalog".to_string(),
                    SecretString::from("configured-project"),
                ),
                (
                    "schema".to_string(),
                    SecretString::from("configured_dataset"),
                ),
            ],
            "adbc",
            PARAMETERS,
        );

        let namespace =
            resolve_namespaces("bigquery", &ConnectorComponent::from(&dataset), &parameters)
                .expect("explicit namespace should be preserved")
                .connection;

        assert_eq!(namespace.catalog.as_deref(), Some("configured-project"));
        assert_eq!(namespace.schema.as_deref(), Some("configured_dataset"));
    }

    #[tokio::test]
    async fn test_resolve_namespaces_rejects_empty_schema() {
        let dataset = test_dataset("adbc:my_dataset.my_table", "my_table").await;

        let parameters = Parameters::new(
            vec![
                ("driver".to_string(), SecretString::from("bigquery")),
                (
                    "uri".to_string(),
                    SecretString::from("bigquery:///my-project"),
                ),
                ("schema".to_string(), SecretString::from("")),
            ],
            "adbc",
            PARAMETERS,
        );

        let err = resolve_namespaces("bigquery", &ConnectorComponent::from(&dataset), &parameters)
            .expect_err("empty schema should be rejected");

        assert_eq!(
            err.to_string(),
            "Invalid value for parameter 'adbc_schema': expected a non-empty string"
        );
    }

    #[tokio::test]
    async fn test_cache_key_bigquery_inferred_schema_differs() {
        let dataset_a = test_dataset("adbc:my_project.dataset_a.table_a", "table_a").await;
        let dataset_b = test_dataset("adbc:my_project.dataset_b.table_b", "table_b").await;

        let make_params = |dataset: &Dataset| {
            let parameters = Parameters::new(
                vec![
                    ("driver".to_string(), SecretString::from("bigquery")),
                    (
                        "uri".to_string(),
                        SecretString::from("bigquery:///my_project"),
                    ),
                ],
                "adbc",
                PARAMETERS,
            );

            ConnectorParams {
                parameters,
                unsupported_type_action: None,
                component: ConnectorComponent::from(dataset),
                io_runtime: tokio::runtime::Handle::current(),
            }
        };

        let params_a = make_params(&dataset_a);
        let params_b = make_params(&dataset_b);

        assert_ne!(
            compute_adbc_cache_key(&params_a),
            compute_adbc_cache_key(&params_b)
        );
    }

    #[test]
    fn test_bigquery_information_schema_table_uses_comment_source_path() {
        let table_reference = TableReference::full("project-a", "analytics", "customers");

        assert_eq!(
            bigquery_information_schema_table(&table_reference, "COLUMN_FIELD_PATHS"),
            "`project-a.analytics.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`"
        );
    }

    #[test]
    fn test_bigquery_string_literal_escapes_comment_query_value() {
        assert_eq!(
            bigquery_string_literal("customer's\\table"),
            "'customer\\'s\\\\table'"
        );
    }

    #[derive(Debug)]
    struct TestConnector;

    #[async_trait]
    impl DataConnector for TestConnector {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn read_provider(
            &self,
            _context: &dyn ConnectorContext,
            _dataset: &DatasetSpec,
        ) -> DataConnectorResult<Arc<dyn TableProvider>> {
            unreachable!("test connector is not used to read data")
        }
    }

    #[test]
    fn test_connector_cache_state_prunes_expired_ready_entries() {
        let connector: Arc<dyn DataConnector> = Arc::new(TestConnector);
        let state = ConnectorCacheState::Ready(Arc::downgrade(&connector));

        assert!(state.should_retain());

        drop(connector);

        assert!(!state.should_retain());
    }

    #[test]
    fn test_connector_cache_entry_retains_inflight_initialization() {
        let entry = ConnectorCacheEntry::new();
        *entry.state.lock() = ConnectorCacheState::Initializing;

        assert!(entry.should_retain());
    }

    #[tokio::test]
    async fn test_connector_initialization_guard_resets_state_on_drop() {
        let entry = Arc::new(ConnectorCacheEntry::new());
        *entry.state.lock() = ConnectorCacheState::Initializing;

        let notified = entry.notify.notified();
        let guard = ConnectorInitializationGuard::new(Arc::clone(&entry));
        drop(guard);

        notified.await;

        assert!(matches!(&*entry.state.lock(), ConnectorCacheState::Vacant));
    }

    fn make_params(pairs: Vec<(&str, &str)>) -> Parameters {
        Parameters::new(
            pairs
                .into_iter()
                .map(|(k, v)| (k.to_string(), SecretString::from(v.to_string())))
                .collect(),
            "adbc",
            PARAMETERS,
        )
    }

    #[test]
    fn test_query_federation_enabled() {
        let params = make_params(vec![("query_federation", "enabled")]);
        assert!(is_query_federation_enabled(&params).expect("to parse"));
    }

    #[test]
    fn test_query_federation_disabled() {
        let params = make_params(vec![("query_federation", "disabled")]);
        assert!(!is_query_federation_enabled(&params).expect("to parse"));
    }

    #[test]
    fn test_query_federation_missing_defaults_enabled() {
        let params = make_params(vec![]);
        assert!(is_query_federation_enabled(&params).expect("to parse"));
    }

    #[test]
    fn test_query_federation_invalid_value() {
        let params = make_params(vec![("query_federation", "invalid")]);
        let err = is_query_federation_enabled(&params).expect_err("should error on invalid value");
        assert!(
            matches!(&err, Error::InvalidQueryFederation { value } if value == "invalid"),
            "expected InvalidQueryFederation naming the rejected value, got: {err:?}"
        );
        assert_eq!(
            err.to_string(),
            "Invalid 'query_federation' value 'invalid'. Expected 'enabled' or 'disabled'."
        );
    }

    fn bigquery_identity<'a>(
        uri: &'a str,
        driver_options: Option<&'a str>,
        catalog: Option<&'a str>,
        schema: Option<&'a str>,
    ) -> JoinIdentity<'a> {
        JoinIdentity {
            uri,
            username: None,
            driver_options,
            catalog,
            schema,
        }
    }

    #[test]
    fn test_build_join_context_no_secrets_in_output() {
        let ctx = build_join_context(&JoinIdentity {
            uri: "bigquery:///project?DatasetId=tpch_sf1&token=SECRET123",
            username: Some("admin"),
            driver_options: Some("adbc.bigquery.sql.auth_credentials=SECRET_KEY_MATERIAL"),
            catalog: Some("my_catalog"),
            schema: Some("my_schema"),
        });
        // Hash output must not contain any raw URI or credential fragments
        assert!(
            !ctx.contains("SECRET123"),
            "context must not contain secrets from URI"
        );
        assert!(
            !ctx.contains("bigquery:///"),
            "context must not contain raw URI"
        );
        assert!(
            !ctx.contains("admin"),
            "context must not contain raw username"
        );
        assert!(
            !ctx.contains("my_catalog"),
            "context must not contain raw catalog"
        );
        assert!(
            !ctx.contains("SECRET_KEY_MATERIAL"),
            "context must not contain raw credential material from driver options"
        );
        // Must be a fixed-length hex string (SHA-256 = 64 hex chars)
        assert_eq!(
            ctx.len(),
            64,
            "context should be a 64-char SHA-256 hex digest"
        );
        assert!(
            ctx.chars().all(|c| c.is_ascii_hexdigit()),
            "context should be hex only"
        );
    }

    fn postgres_identity<'a>(uri: &'a str, username: Option<&'a str>) -> JoinIdentity<'a> {
        JoinIdentity {
            uri,
            username,
            driver_options: None,
            catalog: None,
            schema: None,
        }
    }

    #[test]
    fn test_build_join_context_deterministic() {
        let ctx1 = build_join_context(&postgres_identity(
            "postgresql://host:5432/db",
            Some("user"),
        ));
        let ctx2 = build_join_context(&postgres_identity(
            "postgresql://host:5432/db",
            Some("user"),
        ));
        assert_eq!(ctx1, ctx2, "same inputs must produce the same hash");
    }

    #[test]
    fn test_build_join_context_differs_by_username() {
        let ctx_a = build_join_context(&postgres_identity("postgresql://host/db", Some("alice")));
        let ctx_b = build_join_context(&postgres_identity("postgresql://host/db", Some("bob")));
        assert_ne!(
            ctx_a, ctx_b,
            "different usernames must produce different hashes"
        );
    }

    #[test]
    fn test_build_join_context_differs_by_uri() {
        let ctx_a = build_join_context(&bigquery_identity(
            "bigquery:///project-a?DatasetId=ds1",
            None,
            None,
            None,
        ));
        let ctx_b = build_join_context(&bigquery_identity(
            "bigquery:///project-b?DatasetId=ds1",
            None,
            None,
            None,
        ));
        assert_ne!(ctx_a, ctx_b, "different URIs must produce different hashes");
    }

    /// Two `BigQuery` datasets in one project under one credential are one remote
    /// engine, so they must share a join context and federate as a single job.
    #[test]
    fn test_build_join_context_bigquery_same_project_spans_datasets() {
        let credential = Some("adbc.bigquery.sql.auth_credentials=service-account-a");
        let ctx_a = build_join_context(&bigquery_identity(
            "bigquery:///my-project",
            credential,
            Some("my-project"),
            None,
        ));
        let ctx_b = build_join_context(&bigquery_identity(
            "bigquery:///my-project",
            credential,
            Some("my-project"),
            None,
        ));
        assert_eq!(
            ctx_a, ctx_b,
            "datasets in one project under one credential must share a join context"
        );
    }

    #[test]
    fn test_build_join_context_bigquery_differs_by_project() {
        let credential = Some("adbc.bigquery.sql.auth_credentials=service-account-a");
        let ctx_a = build_join_context(&bigquery_identity(
            "bigquery:///project-a",
            credential,
            Some("project-a"),
            None,
        ));
        let ctx_b = build_join_context(&bigquery_identity(
            "bigquery:///project-b",
            credential,
            Some("project-b"),
            None,
        ));
        assert_ne!(
            ctx_a, ctx_b,
            "different projects must not share a join context"
        );
    }

    /// The credential lives in the driver options, not the URI, so identity must
    /// be taken from them; otherwise one project reached as two service accounts
    /// would look like one engine.
    #[test]
    fn test_build_join_context_bigquery_differs_by_credential() {
        let ctx_a = build_join_context(&bigquery_identity(
            "bigquery:///my-project",
            Some("adbc.bigquery.sql.auth_credentials=service-account-a"),
            Some("my-project"),
            None,
        ));
        let ctx_b = build_join_context(&bigquery_identity(
            "bigquery:///my-project",
            Some("adbc.bigquery.sql.auth_credentials=service-account-b"),
            Some("my-project"),
            None,
        ));
        assert_ne!(
            ctx_a, ctx_b,
            "different service-account identities must not share a join context"
        );
    }

    /// A bare table reference resolves against the connection's default schema, so
    /// two connections defaulting to different schemas are not interchangeable.
    #[test]
    fn test_build_join_context_differs_by_explicit_schema() {
        let credential = Some("adbc.bigquery.sql.auth_credentials=service-account-a");
        let ctx_a = build_join_context(&bigquery_identity(
            "bigquery:///my-project",
            credential,
            Some("my-project"),
            Some("configured_a"),
        ));
        let ctx_b = build_join_context(&bigquery_identity(
            "bigquery:///my-project",
            credential,
            Some("my-project"),
            Some("configured_b"),
        ));
        assert_ne!(
            ctx_a, ctx_b,
            "different explicitly configured schemas must not share a join context"
        );
    }
}

// Self-register into `data-connector-api`'s linkme `DATA_CONNECTOR_REGISTRATIONS` slice. Any binary/tool that
// should see this connector must force-link the crate (`use connector_adbc as _;`) -- a plain
// Cargo dependency won't link the slice static. See `register_data_connector!` docs.
data_connector_api::register_data_connector!(
    register_adbc_connector,
    ADBC_CONNECTOR_REGISTRATION,
    CONNECTOR_NAME,
    AdbcFactory
);

#[cfg(test)]
mod function_support_tests {
    //! Regression tests for the federation deny-list on the ADBC table
    //! factory: [`AdbcTableFactoryWithPolicy`] must install the Spice function
    //! deny-list and honor the `query_federation` setting. Without the
    //! deny-list, Spice-only UDFs like `json_get_str` are unparsed into the
    //! SQL sent to the remote database (e.g. `BigQuery`), which cannot
    //! evaluate them.

    mod bigquery_corpus;

    use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status};
    use adbc_core::options::{
        InfoCode, ObjectDepth, OptionConnection, OptionDatabase, OptionStatement, OptionValue,
    };
    use adbc_core::{Connection, Database, Optionable, PartitionedResult, Statement};
    use arrow::array::{
        Array, ArrayRef, Int32Array, ListArray, RecordBatch, RecordBatchReader, StringArray,
        StructArray, TimestampMicrosecondArray, UInt32Array, UnionArray,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit, UnionFields};
    use arrow::record_batch::RecordBatchIterator;
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::common::tree_node::TreeNode;
    use datafusion::common::{ScalarValue, TableReference};
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::{MemTable, TableProvider, provider_as_source};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions::expr_fn;
    use datafusion::logical_expr::{
        ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, TableProviderFilterPushDown,
        Volatility, create_udf, expr::ScalarFunction,
    };
    use datafusion::optimizer::AnalyzerRule;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::{SessionContext, cast, col, lit};
    use datafusion_federation::sql::federation_analyzer_rule;
    use datafusion_federation::{
        FederatedPlanNode, FederatedPlanner, FederatedTableProviderAdaptor,
        FederationAnalyzerForLogicalPlan,
    };
    use datafusion_table_providers::sql::db_connection_pool::DbConnectionPool;
    use datafusion_table_providers::sql::db_connection_pool::adbcpool::{
        ADBCPool, AdbcConnectionPoolBuilder,
    };

    use super::{AdbcTableFactoryWithPolicy, dialect_for_driver};
    use runtime_datafusion::analyzer_rule::AnalyzerRulesBuilder;
    use runtime_datafusion::extension::ExtensionPlanQueryPlanner;

    fn not_implemented(what: &str) -> AdbcError {
        AdbcError::with_message_and_status(
            format!("{what} is not implemented by the stub ADBC driver"),
            Status::NotImplemented,
        )
    }

    fn table_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("pattern", DataType::Utf8, true),
        ])
    }

    #[derive(Clone, Copy, PartialEq)]
    enum StubDriver {
        DescribesQueries,
        /// Has no `execute_schema`, and refuses to run this text.
        RunsAllBut(&'static str),
        /// The first session stays in `first_zone`, and every later one is in UTC.
        PostgreSql {
            first_zone: &'static str,
            autocommit: bool,
        },
    }

    impl StubDriver {
        const POSTGRES: Self = Self::PostgreSql {
            first_zone: "UTC",
            autocommit: true,
        };

        fn is_postgres(self) -> bool {
            matches!(self, Self::PostgreSql { .. })
        }
    }

    /// Minimal in-process ADBC driver: enough for the connection pool to hand
    /// out connections, resolve table schemas, and optionally return fixed
    /// batches while recording executed SQL. Everything else reports
    /// `NotImplemented`.
    struct StubDatabase {
        driver: StubDriver,
        schemas: Arc<HashMap<TableReference, Schema>>,
        statement_attempts: Arc<AtomicUsize>,
        connections_opened: Arc<AtomicUsize>,
        batches: Option<Arc<Vec<RecordBatch>>>,
        submitted_sql: Arc<Mutex<Vec<String>>>,
    }

    impl Default for StubDatabase {
        fn default() -> Self {
            Self {
                driver: StubDriver::DescribesQueries,
                schemas: Arc::new([(TableReference::bare("t"), table_schema())].into()),
                statement_attempts: Arc::default(),
                connections_opened: Arc::default(),
                batches: None,
                submitted_sql: Arc::default(),
            }
        }
    }

    impl StubDatabase {
        fn with_batches(batches: Vec<RecordBatch>) -> (Self, Arc<Mutex<Vec<String>>>) {
            let submitted_sql = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    driver: StubDriver::DescribesQueries,
                    schemas: Arc::new([(TableReference::bare("t"), table_schema())].into()),
                    statement_attempts: Arc::default(),
                    connections_opened: Arc::default(),
                    batches: Some(Arc::new(batches)),
                    submitted_sql: Arc::clone(&submitted_sql),
                },
                submitted_sql,
            )
        }
    }

    /// The answer to `get_objects`, as far as Spice reads it: every table under its schema,
    /// whichever schema was asked for, as from a driver that reads a schema's name as a pattern.
    fn objects_of<'a>(tables: impl Iterator<Item = &'a TableReference>) -> RecordBatch {
        let mut by_schema = BTreeMap::<&str, BTreeSet<&str>>::new();
        for table in tables {
            by_schema
                .entry(table.schema().expect("a stub table names its schema"))
                .or_default()
                .insert(table.table());
        }
        let list = |lengths: Vec<usize>, items: StructArray| -> ArrayRef {
            let item = Arc::new(Field::new_list_field(items.data_type().clone(), true));
            Arc::new(ListArray::new(
                item,
                OffsetBuffer::from_lengths(lengths),
                Arc::new(items),
                None,
            ))
        };
        let names: ArrayRef = Arc::new(StringArray::from_iter_values(
            by_schema.values().flatten().copied(),
        ));
        let tables = StructArray::try_from(vec![("table_name", names)]).expect("the tables");
        let names: ArrayRef = Arc::new(StringArray::from_iter_values(by_schema.keys().copied()));
        let schemas = StructArray::try_from(vec![
            ("db_schema_name", names),
            (
                "db_schema_tables",
                list(by_schema.values().map(BTreeSet::len).collect(), tables),
            ),
        ])
        .expect("the schemas");
        let catalog: ArrayRef = Arc::new(StringArray::from(vec!["stub"]));
        RecordBatch::try_from_iter([
            ("catalog_name", catalog),
            ("catalog_db_schemas", list(vec![by_schema.len()], schemas)),
        ])
        .expect("one catalog")
    }

    struct StubConnection {
        driver: StubDriver,
        zone: &'static str,
        schemas: Arc<HashMap<TableReference, Schema>>,
        statement_attempts: Arc<AtomicUsize>,
        batches: Option<Arc<Vec<RecordBatch>>>,
        submitted_sql: Arc<Mutex<Vec<String>>>,
    }
    // Clonable because cancelling a running query needs a second handle to the
    // same statement, which the ADBC table factory requires of every driver.
    #[derive(Clone)]
    struct StubStatement {
        driver: StubDriver,
        zone: &'static str,
        statement_attempts: Arc<AtomicUsize>,
        schema: Schema,
        batches: Option<Arc<Vec<RecordBatch>>>,
        submitted_sql: Arc<Mutex<Vec<String>>>,
        sql: String,
    }

    impl Optionable for StubDatabase {
        type Option = OptionDatabase;
        fn set_option(&mut self, _key: Self::Option, _value: OptionValue) -> AdbcResult<()> {
            Err(not_implemented("set_option"))
        }
        fn get_option_string(&self, _key: Self::Option) -> AdbcResult<String> {
            Err(not_implemented("get_option_string"))
        }
        fn get_option_bytes(&self, _key: Self::Option) -> AdbcResult<Vec<u8>> {
            Err(not_implemented("get_option_bytes"))
        }
        fn get_option_int(&self, _key: Self::Option) -> AdbcResult<i64> {
            Err(not_implemented("get_option_int"))
        }
        fn get_option_double(&self, _key: Self::Option) -> AdbcResult<f64> {
            Err(not_implemented("get_option_double"))
        }
    }

    impl Database for StubDatabase {
        type ConnectionType = StubConnection;

        fn new_connection(&self) -> AdbcResult<StubConnection> {
            let opened_before = self.connections_opened.fetch_add(1, Ordering::SeqCst);
            Ok(StubConnection {
                driver: self.driver,
                zone: match self.driver {
                    StubDriver::PostgreSql { first_zone, .. } if opened_before == 0 => first_zone,
                    _ => "UTC",
                },
                schemas: Arc::clone(&self.schemas),
                statement_attempts: Arc::clone(&self.statement_attempts),
                batches: self.batches.clone(),
                submitted_sql: Arc::clone(&self.submitted_sql),
            })
        }

        fn new_connection_with_opts(
            &self,
            _opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
        ) -> AdbcResult<StubConnection> {
            self.new_connection()
        }
    }

    impl Optionable for StubConnection {
        type Option = OptionConnection;
        fn set_option(&mut self, _key: Self::Option, _value: OptionValue) -> AdbcResult<()> {
            Err(not_implemented("set_option"))
        }
        fn get_option_string(&self, key: Self::Option) -> AdbcResult<String> {
            if let StubDriver::PostgreSql { autocommit, .. } = self.driver
                && key == OptionConnection::AutoCommit
            {
                return Ok(autocommit.to_string());
            }
            Err(not_implemented("get_option_string"))
        }
        fn get_option_bytes(&self, _key: Self::Option) -> AdbcResult<Vec<u8>> {
            Err(not_implemented("get_option_bytes"))
        }
        fn get_option_int(&self, _key: Self::Option) -> AdbcResult<i64> {
            Err(not_implemented("get_option_int"))
        }
        fn get_option_double(&self, _key: Self::Option) -> AdbcResult<f64> {
            Err(not_implemented("get_option_double"))
        }
    }

    impl Connection for StubConnection {
        type StatementType = StubStatement;

        fn new_statement(&mut self) -> AdbcResult<StubStatement> {
            Ok(StubStatement {
                driver: self.driver,
                zone: self.zone,
                statement_attempts: Arc::clone(&self.statement_attempts),
                schema: self
                    .schemas
                    .get(&TableReference::bare("t"))
                    .cloned()
                    .unwrap_or_else(table_schema),
                batches: self.batches.clone(),
                submitted_sql: Arc::clone(&self.submitted_sql),
                sql: String::new(),
            })
        }

        fn cancel(&mut self) -> AdbcResult<()> {
            Err(not_implemented("cancel"))
        }

        fn get_info(
            &self,
            _codes: Option<HashSet<InfoCode>>,
        ) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            if !self.driver.is_postgres() {
                return Err(not_implemented("get_info"));
            }
            let name: ArrayRef = Arc::new(StringArray::from(vec!["ADBC PostgreSQL Driver"]));
            let fields = UnionFields::try_new([0], [Field::new("string", DataType::Utf8, true)])?;
            let value = UnionArray::try_new(fields, vec![0].into(), None, vec![name])?;
            let code: ArrayRef =
                Arc::new(UInt32Array::from(vec![u32::from(&InfoCode::DriverName)]));
            fixed_reader(vec![("info_name", code), ("info_value", Arc::new(value))])
        }

        fn get_objects(
            &self,
            _depth: ObjectDepth,
            _catalog: Option<&str>,
            _db_schema: Option<&str>,
            _table_name: Option<&str>,
            _table_type: Option<Vec<&str>>,
            _column_name: Option<&str>,
        ) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            let objects = objects_of(self.schemas.keys());
            let schema = objects.schema();
            Ok(Box::new(RecordBatchIterator::new([Ok(objects)], schema)))
        }

        fn get_table_schema(
            &self,
            catalog: Option<&str>,
            db_schema: Option<&str>,
            table_name: &str,
        ) -> AdbcResult<Schema> {
            let table = match (catalog, db_schema) {
                (Some(catalog), Some(schema)) => TableReference::full(catalog, schema, table_name),
                (None, Some(schema)) => TableReference::partial(schema, table_name),
                (None, None) => TableReference::bare(table_name),
                (Some(_), None) => return Err(not_implemented("catalog without schema")),
            };
            self.schemas.get(&table).cloned().ok_or_else(|| {
                AdbcError::with_message_and_status(
                    format!("No saved schema for {table}"),
                    Status::NotFound,
                )
            })
        }

        fn get_table_types(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Err(not_implemented("get_table_types"))
        }

        fn get_statistic_names(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Err(not_implemented("get_statistic_names"))
        }

        fn get_statistics(
            &self,
            _catalog: Option<&str>,
            _db_schema: Option<&str>,
            _table_name: Option<&str>,
            _approximate: bool,
        ) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Err(not_implemented("get_statistics"))
        }

        fn commit(&mut self) -> AdbcResult<()> {
            if !self.driver.is_postgres() {
                return Err(not_implemented("commit"));
            }
            self.submitted_sql
                .lock()
                .expect("stub SQL recorder lock")
                .push("COMMIT".to_string());
            Ok(())
        }

        fn rollback(&mut self) -> AdbcResult<()> {
            Err(not_implemented("rollback"))
        }

        fn read_partition(
            &self,
            _partition: impl AsRef<[u8]>,
        ) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Err(not_implemented("read_partition"))
        }
    }

    impl Optionable for StubStatement {
        type Option = OptionStatement;
        fn set_option(&mut self, _key: Self::Option, _value: OptionValue) -> AdbcResult<()> {
            Err(not_implemented("set_option"))
        }
        fn get_option_string(&self, _key: Self::Option) -> AdbcResult<String> {
            Err(not_implemented("get_option_string"))
        }
        fn get_option_bytes(&self, _key: Self::Option) -> AdbcResult<Vec<u8>> {
            Err(not_implemented("get_option_bytes"))
        }
        fn get_option_int(&self, _key: Self::Option) -> AdbcResult<i64> {
            Err(not_implemented("get_option_int"))
        }
        fn get_option_double(&self, _key: Self::Option) -> AdbcResult<f64> {
            Err(not_implemented("get_option_double"))
        }
    }

    // The stub completes fixed-batch queries synchronously, so a handle to it
    // cancels nothing; the trait is implemented because the ADBC table factory
    // requires statements to say how a cancellation handle is obtained.
    impl datafusion_table_providers::sql::db_connection_pool::dbconnection::adbcconn::StatementCancelHandle
        for StubStatement
    {
        fn cancel(&mut self) -> AdbcResult<()> {
            Err(not_implemented("cancel"))
        }
    }

    impl datafusion_table_providers::sql::db_connection_pool::dbconnection::adbcconn::CancellableStatement
        for StubStatement
    {
        type CancelHandle = Self;

        fn cancel_handle(&self) -> Self::CancelHandle {
            self.clone()
        }
    }

    impl Statement for StubStatement {
        fn bind(&mut self, _batch: RecordBatch) -> AdbcResult<()> {
            Err(not_implemented("bind"))
        }

        fn bind_stream(&mut self, _reader: Box<dyn RecordBatchReader + Send>) -> AdbcResult<()> {
            Err(not_implemented("bind_stream"))
        }

        fn execute(&mut self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            let Some(fixed_batches) = &self.batches else {
                return Err(not_implemented("execute"));
            };
            self.submitted_sql
                .lock()
                .expect("stub SQL recorder lock")
                .push(self.sql.clone());
            if matches!(self.driver, StubDriver::RunsAllBut(refused) if refused == self.sql) {
                return Err(not_implemented("this form of a query"));
            }
            if self.sql.contains("current_setting('TimeZone')") {
                let text = |text: &str| Arc::new(StringArray::from(vec![text])) as ArrayRef;
                let version = text("PostgreSQL 17.0 on x86_64-pc-linux-gnu");
                return fixed_reader(vec![("version", version), ("zone", text(self.zone))]);
            }
            let indices = projected_column_indices(&self.sql, &self.schema);
            // As `MySQL` does.
            if self.sql.starts_with("WITH fetch_schema")
                && indices.iter().collect::<HashSet<_>>().len() < indices.len()
            {
                return Err(not_implemented("a CTE with two columns of one name"));
            }
            let schema = Arc::new(self.schema.project(&indices).map_err(|error| {
                AdbcError::with_message_and_status(error.to_string(), Status::Internal)
            })?);
            let batches = fixed_batches
                .iter()
                .map(|batch| {
                    batch.project(&indices).map_err(|error| {
                        AdbcError::with_message_and_status(error.to_string(), Status::Internal)
                    })
                })
                .collect::<AdbcResult<Vec<_>>>()?;
            Ok(Box::new(RecordBatchIterator::new(
                batches.into_iter().map(Ok),
                schema,
            )))
        }

        fn execute_update(&mut self) -> AdbcResult<Option<i64>> {
            if !self.driver.is_postgres() {
                return Err(not_implemented("execute_update"));
            }
            self.submitted_sql
                .lock()
                .expect("stub SQL recorder lock")
                .push(self.sql.clone());
            Ok(None)
        }

        fn execute_schema(&mut self) -> AdbcResult<Schema> {
            if matches!(self.driver, StubDriver::RunsAllBut(_)) {
                return Err(not_implemented("execute_schema"));
            }
            let indices = projected_column_indices(&self.sql, &self.schema);
            self.schema.project(&indices).map_err(|error| {
                AdbcError::with_message_and_status(error.to_string(), Status::Internal)
            })
        }

        fn execute_partitions(&mut self) -> AdbcResult<PartitionedResult> {
            Err(not_implemented("execute_partitions"))
        }

        fn get_parameter_schema(&self) -> AdbcResult<Schema> {
            Err(not_implemented("get_parameter_schema"))
        }

        fn prepare(&mut self) -> AdbcResult<()> {
            Err(not_implemented("prepare"))
        }

        fn set_sql_query(&mut self, query: impl AsRef<str>) -> AdbcResult<()> {
            self.statement_attempts.fetch_add(1, Ordering::SeqCst);
            self.sql = query.as_ref().to_string();
            if self.batches.is_none() {
                Err(not_implemented("offline fixture statement execution"))
            } else {
                Ok(())
            }
        }

        fn set_substrait_plan(&mut self, _plan: impl AsRef<[u8]>) -> AdbcResult<()> {
            Err(not_implemented("set_substrait_plan"))
        }

        fn cancel(&mut self) -> AdbcResult<()> {
            Err(not_implemented("cancel"))
        }
    }

    fn fixed_reader(
        columns: Vec<(&str, ArrayRef)>,
    ) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        let batch = RecordBatch::try_from_iter(columns)?;
        let schema = batch.schema();
        Ok(Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
    }

    /// Two columns of one name and `WITH RECURSIVE` have to stay at the top level: `MySQL`
    /// refuses the first inside a CTE and `BigQuery` the second.
    #[tokio::test]
    async fn the_schema_of_a_query_is_read_with_the_query_at_the_top_level() {
        const JOIN: &str = "SELECT a.id, b.id FROM t AS a JOIN t AS b ON a.id = b.id";
        const RECURSIVE: &str = "WITH RECURSIVE n AS (SELECT 1 AS id UNION ALL \
             SELECT id + 1 FROM n WHERE id < 3) SELECT n.id, t.val FROM n JOIN t ON n.id = t.id";
        const LIMITED: &str = "SELECT id FROM t ORDER BY id LIMIT 2";
        const LIMITED_CTE: &str = "WITH n AS (SELECT id FROM t) SELECT id FROM n LIMIT 2";
        let no_refusal = StubDriver::RunsAllBut("");
        let refusal = StubDriver::RunsAllBut("SELECT id FROM t\nLIMIT 0");
        let no_wrapper = StubDriver::RunsAllBut(
            "WITH fetch_schema AS (SELECT id FROM t ORDER BY id LIMIT 2) \
             SELECT * FROM fetch_schema LIMIT 0",
        );
        let wrapped =
            |sql: &str| format!("WITH fetch_schema AS ({sql}) SELECT * FROM fetch_schema LIMIT 0");
        let mut submitted = vec![];
        let mut expected = vec![];
        for (driver, sql, probes) in [
            (no_refusal, JOIN, vec![format!("{JOIN}\nLIMIT 0")]),
            (
                no_wrapper,
                LIMITED,
                vec![wrapped(LIMITED), format!("({LIMITED})\nLIMIT 0")],
            ),
            (no_refusal, RECURSIVE, vec![format!("{RECURSIVE}\nLIMIT 0")]),
            (no_refusal, LIMITED, vec![wrapped(LIMITED)]),
            (no_refusal, LIMITED_CTE, vec![LIMITED_CTE.to_string()]),
            (
                refusal,
                "SELECT id FROM t",
                vec![
                    "SELECT id FROM t\nLIMIT 0".to_string(),
                    wrapped("SELECT id FROM t"),
                ],
            ),
        ] {
            let (mut database, submitted_sql) = StubDatabase::with_batches(vec![ilike_fixture()]);
            database.driver = driver;
            let pool = ADBCPool::new(database, None).expect("build the stub ADBC pool");
            let connection = pool.connect().await.expect("a connection");
            let connection = connection.as_sync().expect("a sync connection");
            let rows = connection
                .query_arrow(sql, &[], None)
                .expect("the driver answers the statement");
            if sql == JOIN {
                let schema = rows.schema();
                let names: Vec<_> = schema.fields().iter().map(|field| field.name()).collect();
                assert_eq!(names, ["id", "id"]);
            }
            datafusion::physical_plan::common::collect(rows)
                .await
                .expect("read the rows");
            submitted.push(
                submitted_sql
                    .lock()
                    .expect("stub SQL recorder lock")
                    .clone(),
            );
            expected.push([probes, vec![sql.to_string()]].concat());
        }
        assert_eq!(submitted, expected);
    }

    /// A catalog asks for the tables of one schema at a time, and a driver may answer with the
    /// tables of others too.
    #[tokio::test]
    async fn a_schemas_tables_are_listed_without_those_of_other_schemas() {
        let table = |schema, table| (TableReference::partial(schema, table), Schema::empty());
        let pool = AdbcConnectionPoolBuilder::new(StubDatabase {
            schemas: Arc::new(HashMap::from([
                table("sales_1", "orders"),
                table("sales_1", "items"),
                table("salesX1", "secret"),
            ])),
            ..StubDatabase::default()
        })
        .build()
        .expect("build the stub ADBC pool");
        let connection = pool.connect().await.expect("a connection");
        let connection = connection
            .as_sync()
            .expect("an ADBC connection answers synchronously");
        for (schema, tables) in [
            ("sales_1", vec!["items", "orders"]),
            ("salesX1", vec!["secret"]),
        ] {
            let listed = connection.tables(schema).expect("the tables of the schema");
            assert_eq!(listed, tables, "{schema}");
        }
    }

    /// Every connection of a pool on the `PostgreSQL` driver runs in UTC, so that the
    /// server reads and truncates a time as Spice does.
    #[tokio::test]
    async fn every_adbc_session_on_postgres_runs_in_utc() {
        for connections in [1, 3] {
            let (mut database, submitted_sql) = StubDatabase::with_batches(vec![]);
            database.driver = StubDriver::POSTGRES;
            let _pool = AdbcConnectionPoolBuilder::new(database)
                .with_max_size(Some(connections))
                .build()
                .expect("build the stub ADBC pool");
            let mut submitted_sql = submitted_sql
                .lock()
                .expect("stub SQL recorder lock")
                .clone();
            // Several connections open at the same time, so only one shows the order.
            if connections > 1 {
                submitted_sql.sort_by_key(|sql| !sql.starts_with("SET"));
            }
            let each = |sql: &str| vec![sql.to_string(); connections as usize];
            let read = "SELECT pg_catalog.version(), pg_catalog.current_setting('TimeZone')";
            assert_eq!(
                submitted_sql,
                [each("SET timezone TO 'UTC'"), each(read)].concat()
            );
        }
    }

    /// A session that stays in another zone is not used, and with autocommit off the
    /// zone is committed, so that a later rollback cannot undo it.
    #[tokio::test]
    async fn an_adbc_session_that_would_not_stay_in_utc_is_replaced_or_committed() {
        let (mut database, submitted_sql) = StubDatabase::with_batches(vec![]);
        database.driver = StubDriver::PostgreSql {
            first_zone: "Asia/Seoul",
            autocommit: false,
        };
        let connections_opened = Arc::clone(&database.connections_opened);
        let _pool = AdbcConnectionPoolBuilder::new(database)
            .with_max_size(Some(1))
            .build()
            .expect("the second session is in UTC");
        assert_eq!(connections_opened.load(Ordering::SeqCst), 2);
        let set = "SET timezone TO 'UTC'";
        let read = "SELECT pg_catalog.version(), pg_catalog.current_setting('TimeZone')";
        assert_eq!(
            *submitted_sql.lock().expect("stub SQL recorder lock"),
            [set, read, set, read, "COMMIT"]
        );
    }

    /// `PostgreSQL` gets the instant of a time in a named zone. A filter that has no such
    /// form runs in Spice, here to keep the row at 00:30 in Seoul and not the one at 09:30.
    #[tokio::test]
    async fn an_adbc_scan_on_postgres_sends_a_zoned_time_as_its_instant_or_not_at_all() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let half_past = [15_i64, 24].map(|hour| (hour * 60 + 30) * 60 * 1_000_000);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(TimestampMicrosecondArray::from(half_past.to_vec()).with_timezone("UTC")),
            ],
        )
        .expect("build the rows");
        let in_seoul = cast(
            col("ts"),
            DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Seoul".into())),
        );
        let from_midnight = in_seoul.clone().gt_eq(lit("1970-01-02"));
        let midnight = Some(15 * 60 * 60 * 1_000_000);
        let from_instant = col("ts").gt_eq(lit(ScalarValue::TimestampMicrosecond(
            midnight,
            Some("Asia/Seoul".into()),
        )));
        let as_text = cast(in_seoul, DataType::Utf8).eq(lit("1970-01-02T00:30:00+09:00"));
        for (federated, filter, expected_sql, expected_rows) in [
            (
                true,
                from_instant,
                "SELECT t.id FROM t WHERE (t.ts >= CAST('1970-01-01T15:00:00+00:00' AS TIMESTAMP))",
                "| 1  |\n| 2  |",
            ),
            (true, as_text.clone(), "SELECT t.id, t.ts FROM t", "| 1  |"),
            (
                false,
                from_midnight,
                "SELECT id FROM t WHERE (ts >= CAST('1970-01-01T15:00:00+00:00' AS TIMESTAMP))",
                "| 1  |\n| 2  |",
            ),
            (false, as_text, "SELECT id, ts FROM t", "| 1  |"),
        ] {
            let (mut database, submitted_sql) = StubDatabase::with_batches(vec![batch.clone()]);
            database.driver = StubDriver::POSTGRES;
            database.schemas = Arc::new([(TableReference::bare("t"), (*schema).clone())].into());
            let pool = Arc::new(ADBCPool::new(database, None).expect("build the stub ADBC pool"));
            let provider = AdbcTableFactoryWithPolicy::new(pool, federated, "postgresql")
                .table_provider(TableReference::bare("t"), dialect_for_driver("postgresql"))
                .await
                .expect("build the ADBC table provider");
            let batches = federation_context()
                .read_table(provider)
                .and_then(|table| table.filter(filter.clone())?.select(vec![col("id")]))
                .expect("plan the query")
                .collect()
                .await
                .expect("run the query");
            let rows = pretty_format_batches(&batches).expect("format the rows");
            let submitted_sql = submitted_sql.lock().expect("stub SQL recorder lock");
            assert_eq!(
                (
                    submitted_sql.last().map(String::as_str),
                    rows.to_string().as_str()
                ),
                (
                    Some(expected_sql),
                    format!("+----+\n| id |\n+----+\n{expected_rows}\n+----+").as_str()
                ),
                "{filter}, federated: {federated}"
            );
        }
    }

    fn projected_column_indices(sql: &str, schema: &Schema) -> Vec<usize> {
        let upper = sql.to_ascii_uppercase();
        let select_start = upper.find("SELECT ").map_or(0, |index| index + 7);
        let select_end = upper[select_start..]
            .find(" FROM ")
            .map_or(sql.len(), |index| select_start + index);
        let projection = &sql[select_start..select_end];
        if projection.trim() == "*" {
            return (0..schema.fields().len()).collect();
        }
        // A list of plain columns can name one twice, as in `a.id, b.id`.
        let plain_columns: Option<Vec<usize>> = projection
            .split(',')
            .map(|item| {
                let name = item.trim().rsplit('.').next()?.trim_matches(['"', '`']);
                schema.index_of(name).ok()
            })
            .collect();
        if let Some(indices) = plain_columns {
            return indices;
        }

        let selected = schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(index, field)| {
                let name = field.name();
                let quoted = [format!("`{name}`"), format!("\"{name}\"")];
                (quoted
                    .iter()
                    .any(|candidate| projection.contains(candidate))
                    || projection
                        .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                        .any(|token| token.eq_ignore_ascii_case(name)))
                .then_some(index)
            })
            .collect::<Vec<_>>();
        if selected.is_empty() {
            (0..schema.fields().len()).collect()
        } else {
            selected
        }
    }

    fn ilike_fixture() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(table_schema()),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("alpha"),
                    Some("Upper"),
                    Some("über"),
                    None,
                    Some("under_score"),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("a%"),
                    Some("u%"),
                    Some("Ü%"),
                    Some("u%"),
                    None,
                ])),
            ],
        )
        .expect("build the fixed ILIKE fixture")
    }

    /// A projection over a scan of the stub table, so a plan can carry an
    /// arbitrary expression through the federation `can_execute_plan` check.
    fn scan_project(provider: &Arc<dyn TableProvider>, expr: Expr) -> LogicalPlan {
        let source = provider_as_source(Arc::clone(provider));
        LogicalPlanBuilder::scan("t", source, None)
            .expect("scan the stub table")
            .project(vec![expr])
            .expect("project the expression")
            .build()
            .expect("build the plan")
    }

    fn udf_expr(name: &str) -> Expr {
        let udf = Arc::new(create_udf(
            name,
            vec![DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
        ));
        Expr::ScalarFunction(ScalarFunction::new_udf(udf, vec![col("val")]))
    }

    /// A provider over the stub driver, built the way the connector builds one
    /// for `driver_name` — same policy, same dialect.
    async fn stub_table_provider(
        federation_enabled: bool,
        driver_name: &str,
    ) -> Arc<dyn TableProvider> {
        let pool = Arc::new(
            ADBCPool::new(StubDatabase::default(), None).expect("build the stub ADBC pool"),
        );
        AdbcTableFactoryWithPolicy::new(pool, federation_enabled, driver_name)
            .table_provider(TableReference::bare("t"), dialect_for_driver(driver_name))
            .await
            .expect("build the ADBC table provider")
    }

    #[derive(Clone, Copy, Debug)]
    enum RegistrationPath {
        Dataset,
        Catalog,
    }

    async fn fixed_bigquery_provider(
        registration: RegistrationPath,
        federation_enabled: bool,
    ) -> (Arc<dyn TableProvider>, Arc<Mutex<Vec<String>>>, RecordBatch) {
        let batch = ilike_fixture();
        let (database, submitted_sql) = StubDatabase::with_batches(vec![batch.clone()]);
        let pool = Arc::new(ADBCPool::new(database, None).expect("build the stub ADBC pool"));
        let provider = match registration {
            RegistrationPath::Dataset => {
                AdbcTableFactoryWithPolicy::new(pool, federation_enabled, "bigquery")
                    .table_provider(TableReference::bare("t"), dialect_for_driver("bigquery"))
                    .await
                    .expect("build the dataset-registered BigQuery provider")
            }
            RegistrationPath::Catalog => runtime::catalogconnector::adbc::build_table_factory(
                pool,
                federation_enabled,
                "bigquery",
            )
            .table_provider(TableReference::bare("t"), dialect_for_driver("bigquery"))
            .await
            .expect("build the catalog-registered BigQuery provider"),
        };
        (provider, submitted_sql, batch)
    }

    fn federation_context() -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_query_planner(Arc::new(
                ExtensionPlanQueryPlanner::from_extension_planners(vec![Arc::new(
                    FederatedPlanner::new(),
                )]),
            ))
            .with_analyzer_rules(AnalyzerRulesBuilder::default().build())
            .build();
        SessionContext::new_with_state(state)
    }

    async fn local_result(batch: RecordBatch, sql: &str) -> String {
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(
                MemTable::try_new(batch.schema(), vec![vec![batch]])
                    .expect("build the local comparison table"),
            ),
        )
        .expect("register the local comparison table");
        let batches = ctx
            .sql(sql)
            .await
            .expect("plan the local comparison query")
            .collect()
            .await
            .expect("execute the local comparison query");
        pretty_format_batches(&batches)
            .expect("format the local comparison result")
            .to_string()
    }

    async fn plan_and_execute(provider: Arc<dyn TableProvider>, sql: &str) -> (String, String) {
        let ctx = federation_context();
        ctx.register_table("t", provider)
            .expect("register the stub BigQuery table");
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan the connector query")
            .create_physical_plan()
            .await
            .expect("create the final physical plan");
        let plan_text = displayable(plan.as_ref()).indent(true).to_string();
        let batches = collect(plan, ctx.task_ctx())
            .await
            .expect("execute the connector query");
        let result = pretty_format_batches(&batches)
            .expect("format the connector result")
            .to_string();
        (plan_text, result)
    }

    #[tokio::test]
    async fn table_factory_denies_spice_functions_from_federation() {
        let provider = stub_table_provider(true, "sqlite").await;
        let adaptor = (provider.as_ref() as &dyn std::any::Any)
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .expect("a federation-enabled factory must produce a federated provider");
        let federation = adaptor.source.federation_provider();

        let denied = scan_project(&provider, udf_expr("json_get_str"));
        assert!(
            matches!(
                federation.analyzer(&denied),
                Some(FederationAnalyzerForLogicalPlan::Unable)
            ),
            "a plan using a Spice-only UDF must not federate to the remote ADBC database"
        );

        let allowed = scan_project(&provider, col("id"));
        assert!(
            matches!(
                federation.analyzer(&allowed),
                Some(FederationAnalyzerForLogicalPlan::With(_))
            ),
            "a plan without Spice-only UDFs must still federate"
        );
    }

    /// A `json_get_*` call over the stub table's `val` column.
    fn json_call(name: &str, path: Vec<Expr>) -> Expr {
        let mut args = vec![col("val")];
        args.extend(path);
        let udf = Arc::new(create_udf(
            name,
            vec![DataType::Utf8; args.len()],
            DataType::Int64,
            Volatility::Immutable,
            Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
        ));
        Expr::ScalarFunction(ScalarFunction::new_udf(udf, args))
    }

    /// Whether a plan carrying `expr` federates to a provider built for
    /// `driver_name`.
    async fn federates(driver_name: &str, expr: Expr) -> bool {
        let provider = stub_table_provider(true, driver_name).await;
        let adaptor = (provider.as_ref() as &dyn std::any::Any)
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .expect("a federation-enabled factory must produce a federated provider");
        matches!(
            adaptor
                .source
                .federation_provider()
                .analyzer(&scan_project(&provider, expr)),
            Some(FederationAnalyzerForLogicalPlan::With(_))
        )
    }

    /// Whether a plan carrying `expr` federates to a provider the catalog
    /// connector builds for `driver_name` — its own factory path, so the
    /// policy it installs is the one under test.
    async fn federates_via_catalog(driver_name: &str, expr: Expr) -> bool {
        let provider = stub_catalog_table_provider(true, driver_name).await;
        let adaptor = (provider.as_ref() as &dyn std::any::Any)
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .expect("a federation-enabled factory must produce a federated provider");
        matches!(
            adaptor
                .source
                .federation_provider()
                .analyzer(&scan_project(&provider, expr)),
            Some(FederationAnalyzerForLogicalPlan::With(_))
        )
    }

    /// Regression test for #14482 on the ADBC routes: a `duckdb`, `postgresql`
    /// or `mysql` driver reaches an engine that rounds a fractional-to-integer
    /// cast `DataFusion` truncates, so the cast must stay local through the
    /// dataset factory and the catalog factory alike. `sqlite` keeps it local
    /// too, under the `SQLite` gate: it saturates a float past `i64` where
    /// `DataFusion` refuses it.
    #[tokio::test]
    async fn a_fractional_to_integer_cast_stays_local_on_every_adbc_driver_that_rounds() {
        use datafusion::prelude::cast;
        let rounding = || cast(lit(1.5_f64), DataType::Int64);
        for driver in [
            "duckdb",
            "postgresql",
            "postgres",
            "mysql",
            "bigquery",
            "snowflake",
        ] {
            assert!(
                !federates(driver, rounding()).await,
                "the {driver} driver rounds {}, so the dataset route must keep it local",
                rounding()
            );
            assert!(
                !federates_via_catalog(driver, rounding()).await,
                "the {driver} driver rounds {}, so the catalog route must keep it local",
                rounding()
            );
        }
        assert!(
            !federates("sqlite", rounding()).await
                && !federates_via_catalog("sqlite", rounding()).await,
            "the SQLite gate keeps {} local on both ADBC routes",
            rounding()
        );
    }

    /// Regression test for #14753 and #14754: the generic dialect renders a
    /// timestamp or date literal as `CAST('…' AS TIMESTAMP)`, which `SQLite`
    /// evaluates to the year as an integer — so a filter against it selected
    /// every row — and an interval as `INTERVAL '1 HOURS'`, which `SQLite`
    /// cannot parse. Each must stay local through the dataset factory and the
    /// catalog factory alike, while a plain comparison keeps federating.
    #[tokio::test]
    async fn a_temporal_value_stays_local_on_the_sqlite_driver() {
        use datafusion::prelude::cast;
        use datafusion::scalar::ScalarValue;
        let timestamp = cast(
            lit("2026-01-30 23:00:00"),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
        );
        let shapes = [
            ("a timestamp literal", col("val").gt_eq(timestamp.clone())),
            (
                "a date literal",
                col("val").gt_eq(cast(lit("2026-01-31"), DataType::Date32)),
            ),
            (
                "timestamp minus interval",
                col("val")
                    .gt_eq(timestamp - lit(ScalarValue::new_interval_mdn(0, 0, 3_600_000_000_000))),
            ),
        ];
        for (what, expr) in shapes {
            assert!(
                !federates("sqlite", expr.clone()).await,
                "{what} must stay local on the dataset route: {expr}"
            );
            assert!(
                !federates_via_catalog("sqlite", expr.clone()).await,
                "{what} must stay local on the catalog route: {expr}"
            );
        }
        let plain = col("val").gt_eq(lit("2026-01-31"));
        assert!(
            federates("sqlite", plain.clone()).await
                && federates_via_catalog("sqlite", plain.clone()).await,
            "{plain} must keep federating"
        );
    }

    #[tokio::test]
    async fn bigquery_federates_the_json_calls_its_dialect_can_translate() {
        assert!(
            federates("bigquery", json_call("json_get_int", vec![lit("a")])).await,
            "the BigQuery dialect rewrites this into JSON_VALUE, so it must push down"
        );
        assert!(
            federates("bigquery", json_call("json_get_str", vec![lit("a")])).await,
            "the BigQuery dialect guards JSON_VALUE with JSON_QUERY for the string \
             form, so it must push down too"
        );
        assert!(
            federates("bigquery", json_call("json_get_bool", vec![lit("a")])).await,
            "the BigQuery dialect compares JSON_VALUE's rendering for the bool form"
        );
        assert!(
            federates("bigquery", json_call("json_get_float", vec![lit("a")])).await,
            "BigQuery's SAFE_CAST saturates exactly as Rust's f64::FromStr does, so the \
             float form is translatable too"
        );
        assert!(
            federates("bigquery", json_call("json_length", vec![lit("a")])).await,
            "an array's and an object's counts each have a BigQuery equivalent"
        );
        assert!(
            federates("bigquery", json_call("json_object_keys", vec![lit("a")])).await,
            "JSON_KEYS at depth 1 is the object's own keys, which is what this returns"
        );
        assert!(
            federates(
                "bigquery",
                json_call("json_get_int", vec![lit("a"), lit(0_i64)])
            )
            .await,
            "a literal path of any length is translatable"
        );
    }

    #[tokio::test]
    async fn bigquery_refuses_the_json_call_shapes_its_dialect_cannot_translate() {
        // BigQuery's JSON path argument must be a constant, so a per-row path
        // has no translation. Federating it would unparse `json_get_int`
        // verbatim into BigQuery SQL — issue #10703 all over again — so the
        // plan must stay local instead.
        assert!(
            !federates("bigquery", json_call("json_get_int", vec![col("val")])).await,
            "a per-row path has no BigQuery translation, so the plan must not federate"
        );
        assert!(
            !federates(
                "bigquery",
                json_call("json_get_int", vec![lit("a"), col("val")])
            )
            .await,
            "one non-literal element is enough to make the whole path untranslatable"
        );
        assert!(
            !federates("bigquery", json_call("json_get_int", vec![lit(r#"a"b"#)])).await,
            "a key the SQL-literal and JSON-path layers quote differently is left local \
             rather than escaped across both and silently turned into another path"
        );
        // The check is per call, not per function: every translated name owes
        // the same refusals, or the newest handler is the one that federates a
        // shape it cannot render.
        assert!(
            !federates("bigquery", json_call("json_get_str", vec![col("val")])).await,
            "a per-row path has no BigQuery translation for the string form either"
        );
        assert!(
            !federates("bigquery", json_call("json_get_str", vec![lit(r#"a"b"#)])).await,
            "an unquotable key is left local for the string form too"
        );
    }

    #[tokio::test]
    async fn bigquery_refuses_case_insensitive_like_but_keeps_like() {
        assert!(
            !federates("bigquery", col("val").ilike(lit("u%"))).await,
            "BigQuery has no ILIKE operator, so a projected expression must stay local"
        );
        assert!(
            !federates("bigquery", col("val").not_ilike(lit("u%"))).await,
            "the negated ILIKE form must stay local too"
        );
        assert!(
            !federates(
                "bigquery",
                col("id").gt(lit(0)).or(col("val").ilike(lit("u%")))
            )
            .await,
            "nesting ILIKE must not bypass the expression policy"
        );
        assert!(
            federates("bigquery", col("val").like(lit("u%"))).await,
            "ordinary LIKE is valid GoogleSQL and must keep federating"
        );
        assert!(
            federates("postgresql", col("val").ilike(lit("u%"))).await,
            "the BigQuery policy must not globally disable ILIKE"
        );
    }

    #[tokio::test]
    async fn bigquery_ilike_stays_local_before_limit_on_every_registration_path() {
        let query = "SELECT id FROM t WHERE CAST(val AS VARCHAR) ILIKE 'u%' LIMIT 1";
        for registration in [RegistrationPath::Dataset, RegistrationPath::Catalog] {
            for federation_enabled in [false, true] {
                let (provider, submitted_sql, batch) =
                    fixed_bigquery_provider(registration, federation_enabled).await;
                let case_insensitive_filter = col("val").ilike(lit("u%"));
                let case_sensitive_filter = col("val").like(lit("u%"));
                assert!(matches!(
                    provider
                        .supports_filters_pushdown(&[&case_insensitive_filter])
                        .expect("probe ILIKE scan admission")
                        .as_slice(),
                    [TableProviderFilterPushDown::Unsupported]
                ));
                assert!(matches!(
                    provider
                        .supports_filters_pushdown(&[&case_sensitive_filter])
                        .expect("probe LIKE scan admission")
                        .as_slice(),
                    [TableProviderFilterPushDown::Exact]
                ));

                let expected = local_result(batch, query).await;
                let (plan, actual) = plan_and_execute(provider, query).await;
                assert_eq!(
                    actual, expected,
                    "{registration:?}, federation={federation_enabled}: local fallback must preserve DataFusion results\n{plan}"
                );

                let limit = plan
                    .find("GlobalLimitExec")
                    // DataFusion can fuse a global LIMIT into the root
                    // coalescer and annotate the residual filter with the same
                    // fetch target. The first `fetch=1` is still the local
                    // limiting node above that filter.
                    .or_else(|| plan.find("fetch=1"))
                    .unwrap_or_else(|| {
                        panic!(
                            "plan must keep LIMIT local for {registration:?}, federation={federation_enabled}\n{plan}"
                        )
                    });
                let filter = plan.find("FilterExec").unwrap_or_else(|| {
                    panic!("plan must keep ILIKE local for {registration:?}, federation={federation_enabled}\n{plan}")
                });
                let remote = plan
                    .find("AdbcSqlExec")
                    .or_else(|| plan.find("FederatedSqlExec"))
                    .or_else(|| plan.find("VirtualExecutionPlan"))
                    .unwrap_or_else(|| {
                        panic!("plan must contain one remote scan for {registration:?}, federation={federation_enabled}\n{plan}")
                    });
                assert!(
                    limit < filter && filter < remote,
                    "{registration:?}, federation={federation_enabled}: local filter must execute before local limit\n{plan}"
                );

                let submitted = submitted_sql.lock().expect("stub SQL recorder lock");
                assert_eq!(
                    submitted.len(),
                    1,
                    "one remote statement should execute: {submitted:?}"
                );
                let remote_sql = submitted[0].to_ascii_uppercase();
                assert!(
                    !remote_sql.contains("ILIKE") && !remote_sql.contains("LIMIT"),
                    "{registration:?}, federation={federation_enabled}: invalid ILIKE and premature LIMIT must stay out of remote SQL: {}",
                    submitted[0]
                );
                assert!(
                    remote_sql.contains("ID") && remote_sql.contains("VAL"),
                    "the residual filter must fetch val even though only id is output: {}",
                    submitted[0]
                );
                assert!(
                    !remote_sql.contains("PATTERN"),
                    "an unused fixture column should remain pruned: {}",
                    submitted[0]
                );
            }
        }
    }

    async fn assert_bigquery_local_result(sql: &str) -> (String, Vec<String>) {
        let (provider, submitted_sql, batch) =
            fixed_bigquery_provider(RegistrationPath::Dataset, true).await;
        let expected = local_result(batch, sql).await;
        let (plan, actual) = plan_and_execute(provider, sql).await;
        assert_eq!(actual, expected, "connector/local result mismatch\n{plan}");
        let submitted_sql = submitted_sql
            .lock()
            .expect("stub SQL recorder lock")
            .clone();
        for remote_sql in &submitted_sql {
            assert!(
                !remote_sql.to_ascii_uppercase().contains("ILIKE"),
                "ILIKE must not reach the remote SQL: {remote_sql}"
            );
        }
        (plan, submitted_sql)
    }

    #[tokio::test]
    async fn bigquery_ilike_residuals_preserve_boolean_and_projection_boundaries() {
        let (and_plan, and_sql) = assert_bigquery_local_result(
            "SELECT id FROM t WHERE val ILIKE 'u%' AND id > 0 ORDER BY id",
        )
        .await;
        assert!(
            and_plan.contains("FilterExec"),
            "the safe conjunct should push while ILIKE remains local\n{and_plan}"
        );
        assert!(
            and_sql.iter().any(|sql| {
                let sql = sql.to_ascii_uppercase();
                sql.contains("WHERE") && sql.contains("> 0")
            }),
            "the safe conjunct should be present in remote SQL: {and_sql:?}"
        );

        let (or_plan, or_sql) = assert_bigquery_local_result(
            "SELECT id FROM t WHERE val ILIKE 'u%' OR id = 1 ORDER BY id",
        )
        .await;
        assert!(
            or_plan.contains("FilterExec"),
            "the disjunction must remain a local filter\n{or_plan}"
        );
        assert!(
            or_sql.iter().all(|sql| !sql.contains(" = 1")),
            "neither side of the disjunction may be pushed independently: {or_sql:?}"
        );

        let (projection_plan, projection_sql) = assert_bigquery_local_result(
            "SELECT id, val ILIKE pattern AS matched FROM t ORDER BY id",
        )
        .await;
        assert!(
            projection_plan.contains("ProjectionExec")
                && projection_plan.to_ascii_uppercase().contains("ILIKE"),
            "a projected ILIKE must remain in a local projection\n{projection_plan}"
        );
        assert!(
            projection_sql.iter().all(|sql| {
                let sql = sql.to_ascii_uppercase();
                sql.contains("VAL") && sql.contains("PATTERN")
            }),
            "the residual projection must fetch both operands: {projection_sql:?}"
        );

        for query in [
            "SELECT id FROM t WHERE val NOT ILIKE 'u%' ORDER BY id",
            "SELECT id FROM t WHERE val ILIKE '%' ORDER BY id",
            "SELECT id FROM t WHERE val ILIKE '_____' ORDER BY id",
            r"SELECT id FROM t WHERE val ILIKE '%\_%' ESCAPE '\' ORDER BY id",
        ] {
            let _ = assert_bigquery_local_result(query).await;
        }
    }

    #[tokio::test]
    async fn bigquery_supported_like_and_comparison_still_push_down() {
        let (provider, _submitted_sql, _) =
            fixed_bigquery_provider(RegistrationPath::Dataset, true).await;
        let ctx = federation_context();
        ctx.register_table("t", provider)
            .expect("register the stub BigQuery table");
        let plan = ctx
            .sql("SELECT id FROM t WHERE val LIKE 'u%' AND id > 0")
            .await
            .expect("plan supported BigQuery predicates")
            .create_physical_plan()
            .await
            .expect("create the final physical plan");
        let plan = displayable(plan.as_ref()).indent(true).to_string();
        assert!(
            !plan.contains("FilterExec")
                && plan.to_ascii_uppercase().contains("LIKE 'U%'")
                && plan.contains("> 0"),
            "supported predicates should remain in the remote node\n{plan}"
        );
    }

    /// `scan_project`'s aggregate twin: an aggregate belongs in an `Aggregate`
    /// node, not a projection.
    fn scan_aggregate(provider: &Arc<dyn TableProvider>, expr: Expr) -> LogicalPlan {
        let source = provider_as_source(Arc::clone(provider));
        LogicalPlanBuilder::scan("t", source, None)
            .expect("scan the stub table")
            .aggregate(Vec::<Expr>::new(), vec![expr])
            .expect("aggregate the expression")
            .build()
            .expect("build the plan")
    }

    async fn federates_aggregate(driver_name: &str, expr: Expr) -> bool {
        let provider = stub_table_provider(true, driver_name).await;
        let adaptor = (provider.as_ref() as &dyn std::any::Any)
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .expect("a federation-enabled factory must produce a federated provider");
        matches!(
            adaptor
                .source
                .federation_provider()
                .analyzer(&scan_aggregate(&provider, expr)),
            Some(FederationAnalyzerForLogicalPlan::With(_))
        )
    }

    async fn federates_aggregate_via_catalog(driver_name: &str, expr: Expr) -> bool {
        let provider = stub_catalog_table_provider(true, driver_name).await;
        let adaptor = (provider.as_ref() as &dyn std::any::Any)
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .expect("a federation-enabled factory must produce a federated provider");
        matches!(
            adaptor
                .source
                .federation_provider()
                .analyzer(&scan_aggregate(&provider, expr)),
            Some(FederationAnalyzerForLogicalPlan::With(_))
        )
    }

    /// Regression test for #14492: the catalog route keeps decimal `avg` local
    /// while allowing integer `avg` to federate to `DuckDB`.
    #[tokio::test]
    async fn a_decimal_avg_stays_local_on_the_duckdb_catalog_route() {
        use datafusion::functions_aggregate::expr_fn::avg;
        use datafusion::prelude::cast;

        assert!(
            !federates_aggregate_via_catalog(
                "duckdb",
                avg(cast(col("id"), DataType::Decimal128(10, 2))),
            )
            .await
        );
        assert!(federates_aggregate_via_catalog("duckdb", avg(col("id"))).await);
    }

    /// Regression test for #14492: `DuckDB` returns `DOUBLE` for decimal `avg`,
    /// so the dataset route must evaluate it locally.
    #[tokio::test]
    async fn a_decimal_avg_stays_local_on_the_duckdb_dataset_route() {
        use datafusion::functions_aggregate::expr_fn::avg;
        use datafusion::prelude::cast;

        assert!(
            !federates_aggregate("duckdb", avg(cast(col("id"), DataType::Decimal128(10, 2)))).await
        );
        assert!(federates_aggregate("duckdb", avg(col("id"))).await);
    }

    /// `BigQuery` refuses exactly the filtered-aggregate shapes its dialect cannot
    /// rewrite, and keeps the rest.
    ///
    /// This tests the **boundary** rather than a fixed list, because the two
    /// sides live in different repositories and the set has moved more than
    /// once. The dialect (spiceai/datafusion#218) rewrites a `FILTER` into
    /// `COUNTIF` or `CASE WHEN p THEN arg END`, which is exact only for an
    /// aggregate that skips nulls and ignores input order — `count`, `sum`,
    /// `min`, `max`, `avg`, `bit_and`, `bit_or` and `bit_xor` — and declines
    /// anything else. A declined rendering is a *failed
    /// query* unless federation refuses the same shape, since a federated
    /// statement has no local-execution fallback. So:
    ///
    /// * just inside the allowlist still federates — refusing it would cost the
    ///   pushdown for nothing;
    /// * just outside it does not — federating it would reach `BigQuery` as SQL it
    ///   cannot parse.
    ///
    /// This is the repo-side guard for `with_aggregate_call_support`, the hook
    /// the `datafusion-table-providers` fork carries. Lose the hook and the
    /// deny-list stops consulting the shape, the outside-the-list cases start
    /// federating, and the statement fails at the remote.
    #[tokio::test]
    async fn bigquery_refuses_only_the_filtered_aggregate_shapes_it_cannot_rewrite() {
        use datafusion::logical_expr::ExprFunctionExt as _;
        let keeps_rows = col("val").is_not_null();

        // Just inside the allowlist: every one of these still federates.
        for (label, aggregate) in [
            (
                "count(1)",
                datafusion::functions_aggregate::expr_fn::count(lit(1_i64)),
            ),
            (
                "count(NULL)",
                datafusion::functions_aggregate::expr_fn::count(lit(
                    datafusion::scalar::ScalarValue::Null,
                )),
            ),
            (
                "sum",
                datafusion::functions_aggregate::expr_fn::sum(col("id")),
            ),
            (
                "min",
                datafusion::functions_aggregate::expr_fn::min(col("id")),
            ),
            (
                "max",
                datafusion::functions_aggregate::expr_fn::max(col("id")),
            ),
            (
                "avg",
                datafusion::functions_aggregate::expr_fn::avg(col("id")),
            ),
            (
                "bit_and",
                datafusion::functions_aggregate::expr_fn::bit_and(col("id")),
            ),
            (
                "bit_or",
                datafusion::functions_aggregate::expr_fn::bit_or(col("id")),
            ),
            (
                "bit_xor",
                datafusion::functions_aggregate::expr_fn::bit_xor(col("id")),
            ),
        ] {
            let filtered = aggregate
                .filter(keeps_rows.clone())
                .build()
                .expect("filtered aggregate");
            assert!(
                federates_aggregate("bigquery", filtered).await,
                "{label} FILTER is rewritten exactly, so refusing it would only \
                 cost the pushdown"
            );
        }

        // An ordering does not change that: every aggregate on the list ignores
        // input order, so the dialect still rewrites an ordered one.
        let ordered_sum = datafusion::functions_aggregate::expr_fn::sum(col("id"))
            .filter(keeps_rows.clone())
            .order_by(vec![col("id").sort(true, false)])
            .build()
            .expect("ordered filtered sum");
        assert!(
            federates_aggregate("bigquery", ordered_sum).await,
            "a sum ignores its ordering, so an ordered filtered sum still federates"
        );

        // A *descending* ordering is refused only for the percentile rewrites,
        // which are rendered by ordering the group. Everything on the FILTER
        // allowlist ignores input order, so it keeps its pushdown either way.
        // Measured against a real project before spiceai/datafusion#219 scoped
        // the dialect's check, both of these federated as written and failed:
        //   sum(id ORDER BY id DESC) FILTER (WHERE id > 1)
        //     -> Syntax error: Expected ")" but got "("
        //   median(id ORDER BY id DESC)
        //     -> Function not found: median
        let descending_filtered_sum = datafusion::functions_aggregate::expr_fn::sum(col("id"))
            .filter(keeps_rows.clone())
            .order_by(vec![col("id").sort(false, false)])
            .build()
            .expect("descending filtered sum");
        assert!(
            federates_aggregate("bigquery", descending_filtered_sum).await,
            "a sum ignores its ordering in either direction, so the dialect \
             still moves the predicate inside and the pushdown is kept"
        );

        let descending_median = datafusion::functions_aggregate::expr_fn::median(col("id"))
            .order_by(vec![col("id").sort(false, false)])
            .build()
            .expect("descending median");
        assert!(
            !federates_aggregate("bigquery", descending_median).await,
            "median has no BigQuery name of its own; a descending ordering \
             declines the rewrite that supplies one"
        );

        // Ascending is the control: the allowlist ignores input order, so this
        // one must keep federating.
        let ascending_median = datafusion::functions_aggregate::expr_fn::median(col("id"))
            .order_by(vec![col("id").sort(true, false)])
            .build()
            .expect("ascending median");
        assert!(
            federates_aggregate("bigquery", ascending_median).await,
            "an ascending median still reaches the rewrite that renders it"
        );

        // Just outside the allowlist: the dialect declines, so federation must
        // refuse, or the statement reaches BigQuery as SQL it cannot parse.
        let array_agg = datafusion::functions_aggregate::expr_fn::array_agg(col("id"))
            .filter(keeps_rows.clone())
            .build()
            .expect("filtered array_agg");
        assert!(
            !federates_aggregate("bigquery", array_agg).await,
            "array_agg is off the allowlist — the CASE gives it a null element \
             per rejected row, which BigQuery refuses to build"
        );

        // No filter at all is not this hook's business, whatever the aggregate.
        let bare = datafusion::functions_aggregate::expr_fn::array_agg(col("id"));
        assert!(
            federates_aggregate("bigquery", bare).await,
            "an unfiltered aggregate is unaffected"
        );
    }

    /// A `FILTER` on a *window* call has no rewriting at all, so it has to be
    /// refused too — otherwise the aggregate check above is trivially bypassed
    /// by spelling the same thing `COUNT(x) FILTER (…) OVER (…)`.
    ///
    /// Measured against a real `BigQuery` project:
    /// `SELECT COUNT(id) FILTER (WHERE id > 1) OVER () FROM advances` federated
    /// as written and came back `Syntax error: Expected ")" but got "("`. This
    /// is the repo-side guard for `with_window_call_support`.
    #[tokio::test]
    async fn bigquery_refuses_a_filtered_window_call() {
        let windowed = |filter: Option<Expr>| {
            Expr::from(datafusion::logical_expr::expr::WindowFunction {
                fun: datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(
                    datafusion::functions_aggregate::count::count_udaf(),
                ),
                params: datafusion::logical_expr::expr::WindowFunctionParams {
                    args: vec![col("id")],
                    partition_by: vec![col("val")],
                    order_by: vec![],
                    window_frame: datafusion::logical_expr::WindowFrame::new(None),
                    null_treatment: None,
                    filter: filter.map(Box::new),
                    distinct: false,
                },
            })
        };

        assert!(
            !federates_aggregate("bigquery", windowed(Some(col("val").is_not_null()))).await,
            "a filtered window call renders FILTER verbatim, which BigQuery \
             refuses, so it must stay local"
        );
        assert!(
            federates_aggregate("bigquery", windowed(None)).await,
            "an unfiltered window call is unaffected"
        );
    }

    /// A percentile in *window* position reaches `BigQuery` under its
    /// `DataFusion` name, because the rewrite that turns it into
    /// `PERCENTILE_CONT` lives in the dialect's aggregate handling and a window
    /// call never reaches it.
    ///
    /// Measured against a real `BigQuery` project, on the build before this
    /// check existed:
    ///
    /// ```text
    /// SELECT MEDIAN(requested_amount) OVER (PARTITION BY type) FROM payments_stream
    ///   -> Function not found: median
    /// SELECT APPROX_PERCENTILE_CONT(requested_amount, 0.5) OVER (PARTITION BY type) …
    ///   -> Function not found: approx_percentile_cont
    /// SELECT type, MEDIAN(requested_amount) FROM payments_stream GROUP BY type
    ///   -> works; the aggregate form is rewritten
    /// ```
    ///
    /// The aggregate form working is what makes this easy to miss, and why the
    /// window slot needs its own refusal rather than inheriting the aggregate's.
    #[tokio::test]
    async fn bigquery_refuses_a_percentile_in_window_position() {
        let windowed = |udaf: Arc<datafusion::logical_expr::AggregateUDF>, args: Vec<Expr>| {
            Expr::from(datafusion::logical_expr::expr::WindowFunction {
                fun: datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(udaf),
                params: datafusion::logical_expr::expr::WindowFunctionParams {
                    args,
                    partition_by: vec![col("val")],
                    order_by: vec![],
                    window_frame: datafusion::logical_expr::WindowFrame::new(None),
                    null_treatment: None,
                    filter: None,
                    distinct: false,
                },
            })
        };

        assert!(
            !federates_aggregate(
                "bigquery",
                windowed(
                    datafusion::functions_aggregate::median::median_udaf(),
                    vec![col("id")]
                )
            )
            .await,
            "a windowed median renders as `median`, which BigQuery has no function for, \
             so it must stay local"
        );
        assert!(
            !federates_aggregate(
                "bigquery",
                windowed(
                    datafusion::functions_aggregate::approx_percentile_cont::approx_percentile_cont_udaf(),
                    vec![col("id"), datafusion::prelude::lit(0.5)]
                )
            )
            .await,
            "the approx_percentile_cont spelling reaches BigQuery under its own name too"
        );
        // The control: a window function BigQuery does have keeps its pushdown,
        // so this refuses the percentiles rather than windows in general.
        assert!(
            federates_aggregate(
                "bigquery",
                windowed(
                    datafusion::functions_aggregate::count::count_udaf(),
                    vec![col("id")]
                )
            )
            .await,
            "an ordinary windowed aggregate is unaffected"
        );
    }

    #[tokio::test]
    async fn bigquery_keeps_json_calls_local_without_a_proven_translation() {
        for name in [
            // Returns a union of every JSON scalar type, which has no SQL type
            // to unparse into.
            "json_get",
            // Returns the matched node's own bytes; JSON_QUERY re-renders it.
            "json_as_text",
            // The stub's bare Utf8 field does not identify native JSON versus
            // JSON-formatted STRING, which the presence check must distinguish.
            "json_contains",
        ] {
            assert!(
                !federates("bigquery", json_call(name, vec![lit("a")])).await,
                "{name} has no proven translation for this input and must stay local"
            );
        }
    }

    #[tokio::test]
    async fn a_driver_without_a_spice_dialect_denies_every_json_function() {
        // The carve-out is BigQuery's, not ADBC's: another driver gets the
        // plain deny-list and evaluates these locally.
        for name in [
            "json_get_int",
            "json_get_float",
            "json_get_str",
            "json_get_bool",
        ] {
            assert!(
                !federates("sqlite", json_call(name, vec![lit("a")])).await,
                "{name} must not push down to a driver whose dialect cannot rewrite it"
            );
        }
    }

    /// `SELECT id FROM t WHERE <predicate>` over the stub table, run through
    /// the federation analyzer. The projection keeps the root off the leaf,
    /// where the analyzer deliberately leaves a bare scan for the provider to
    /// handle itself.
    async fn federated_plan_for_driver(driver_name: &str, predicate: Expr) -> LogicalPlan {
        let provider = stub_table_provider(true, driver_name).await;
        let plan = LogicalPlanBuilder::scan("t", provider_as_source(provider), None)
            .expect("scan the stub table")
            .filter(predicate)
            .expect("filter on the JSON value")
            .project(vec![col("id")])
            .expect("project")
            .build()
            .expect("build the plan");

        federation_analyzer_rule()
            .analyze(plan, &ConfigOptions::default())
            .expect("federate what can be federated")
    }

    async fn federated_plan(predicate: Expr) -> LogicalPlan {
        federated_plan_for_driver("bigquery", predicate).await
    }

    #[tokio::test]
    async fn bigquery_federates_a_recursive_cte_and_its_remote_join() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("t", stub_table_provider(true, "bigquery").await)
            .expect("register the BigQuery table");
        let query = "WITH RECURSIVE steps AS (\
                     SELECT 1 AS n UNION ALL SELECT n + 1 FROM steps WHERE n < 3) \
                     SELECT steps.n, t.val FROM steps JOIN t ON steps.n = t.id";
        for query in [
            query.to_owned(),
            query.replace("n < 3", "n < (SELECT MAX(id) FROM t)"),
        ] {
            let plan = ctx
                .sql(&query)
                .await
                .expect("plan the recursive join")
                .into_optimized_plan()
                .expect("optimize the recursive join");
            let analyzed = federation_analyzer_rule()
                .analyze(plan, &ConfigOptions::default())
                .expect("federate the recursive join");
            let LogicalPlan::Extension(extension) = &analyzed else {
                panic!("expected the entire recursive join to federate: {analyzed:?}");
            };
            let federated = extension
                .node
                .as_any()
                .downcast_ref::<FederatedPlanNode>()
                .expect("a federated root");
            let dialect = dialect_for_driver("bigquery").expect("BigQuery dialect");
            let sql = datafusion::sql::unparser::Unparser::new(dialect.as_ref())
                .plan_to_sql(federated.plan())
                .expect("render the whole recursive join")
                .to_string();
            assert!(sql.starts_with("WITH RECURSIVE"), "{sql}");
            assert_eq!(sql.matches("WITH RECURSIVE").count(), 1, "{sql}");
        }
    }

    #[tokio::test]
    async fn a_translatable_predicate_federates_as_one_node_with_the_predicate_inside_it() {
        let analyzed =
            federated_plan(json_call("json_get_int", vec![lit("a")]).eq(lit(1_i64))).await;

        assert!(
            is_federated_node(&analyzed),
            "the predicate translates, so the whole plan is one remote statement: {analyzed}"
        );
        assert_eq!(
            federated_node_count(&analyzed),
            1,
            "one remote statement, not one per side: {analyzed}"
        );
    }

    #[tokio::test]
    async fn an_untranslatable_predicate_is_left_above_the_federated_scan() {
        let analyzed =
            federated_plan(json_call("json_get_int", vec![col("val")]).eq(lit(1_i64))).await;

        assert!(
            !is_federated_node(&analyzed),
            "a per-row path has no translation, so the plan cannot federate whole: {analyzed}"
        );
        assert!(
            analyzed
                .apply(|node| {
                    Ok(if matches!(node, LogicalPlan::Filter(_)) {
                        datafusion::common::tree_node::TreeNodeRecursion::Stop
                    } else {
                        datafusion::common::tree_node::TreeNodeRecursion::Continue
                    })
                })
                .map(|recursion| {
                    recursion == datafusion::common::tree_node::TreeNodeRecursion::Stop
                })
                .expect("walk the plan"),
            "the predicate must be left for the local engine to evaluate: {analyzed}"
        );
    }

    #[tokio::test]
    async fn bigquery_denies_regexp_match_in_every_shape() {
        // BigQuery has no `regexp_match`; federating any shape of it fails
        // remotely with `Function not found: regexp_match`, and its
        // list-of-matches result has no faithful BigQuery rendering. The
        // NULL-check idiom federates only through its `regexp_like` rewrite
        // (`RegexpMatchNullCheckRewrite` runs before federation), so the raw
        // call must always stay local.
        let matches = expr_fn::regexp_match(col("val"), lit("^R[0-9]{2}"), None);
        assert!(
            !federates("bigquery", matches.clone()).await,
            "a projected regexp_match must stay local"
        );
        assert!(
            !federates("bigquery", Expr::IsNotNull(Box::new(matches))).await,
            "an unrewritten NULL-check still carries regexp_match and must stay local"
        );
    }

    #[tokio::test]
    async fn bigquery_federates_the_regexp_like_shapes_its_dialect_can_translate() {
        assert!(
            federates(
                "bigquery",
                expr_fn::regexp_like(col("val"), lit("^R[0-9]{2}"), None)
            )
            .await,
            "the BigQuery dialect rewrites this into REGEXP_CONTAINS, so it must push down"
        );
        assert!(
            federates(
                "bigquery",
                expr_fn::regexp_like(col("val"), lit("^r[0-9]{2}"), Some(lit("i")))
            )
            .await,
            "literal ims flags fold into the pattern as an inline group"
        );
    }

    #[tokio::test]
    async fn bigquery_refuses_the_regexp_like_shapes_its_dialect_cannot_translate() {
        for (why, expr) in [
            (
                "a non-literal pattern cannot be scanned for engine agreement",
                expr_fn::regexp_like(col("val"), col("val"), None),
            ),
            (
                r"\d is Unicode-aware locally and ASCII in BigQuery's RE2",
                expr_fn::regexp_like(col("val"), lit(r"^\d+$"), None),
            ),
            (
                "the U flag is unmeasured against BigQuery",
                expr_fn::regexp_like(col("val"), lit("^r"), Some(lit("U"))),
            ),
            (
                "non-literal flags cannot be folded into the pattern",
                expr_fn::regexp_like(col("val"), lit("^r"), Some(col("val"))),
            ),
        ] {
            assert!(
                !federates("bigquery", expr).await,
                "{why}, so the call must stay local"
            );
        }
    }

    #[tokio::test]
    async fn a_non_bigquery_provider_does_not_run_the_regexp_rewrite() {
        let analyzed = federated_plan_for_driver(
            "sqlite",
            Expr::IsNotNull(Box::new(expr_fn::regexp_match(
                col("val"),
                lit("^R[0-9]{2}"),
                None,
            ))),
        )
        .await;
        assert!(
            is_federated_node(&analyzed),
            "the non-BigQuery provider should still federate its original expression: {analyzed}"
        );
        let LogicalPlan::Extension(extension) = &analyzed else {
            panic!("expected a federated extension: {analyzed}");
        };
        let federated = extension
            .node
            .as_any()
            .downcast_ref::<FederatedPlanNode>()
            .expect("the extension is a federated plan node");
        let inner = federated.plan().display_indent().to_string();
        assert!(
            inner.contains("regexp_match") && !inner.contains("regexp_like"),
            "the BigQuery-only pre-federation rewrite must not touch another provider: {inner}"
        );
    }

    #[tokio::test]
    async fn the_null_check_rewrite_lets_the_regexp_predicate_federate_whole() {
        // The BigQuery provider supplies the shared optimizer rule to the
        // federation analyzer. It rewrites the provider-owned candidate before
        // the capability check, without a global analyzer rule.
        let analyzed = federated_plan(Expr::IsNotNull(Box::new(expr_fn::regexp_match(
            col("val"),
            lit("^R[0-9]{2}"),
            None,
        ))))
        .await;

        assert!(
            is_federated_node(&analyzed),
            "the rewritten predicate translates, so the whole plan is one remote statement: {analyzed}"
        );
        assert_eq!(
            federated_node_count(&analyzed),
            1,
            "one remote statement, not one per side: {analyzed}"
        );
    }

    fn is_federated_node(plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Extension(extension) if extension.node.name() == "Federated")
    }

    fn federated_node_count(plan: &LogicalPlan) -> usize {
        let mut count = 0;
        plan.apply(|node| {
            if is_federated_node(node) {
                count += 1;
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .expect("walk the plan");
        count
    }

    #[tokio::test]
    async fn table_factory_disables_federation_when_configured() {
        let provider = stub_table_provider(false, "sqlite").await;
        assert!(
            (provider.as_ref() as &dyn std::any::Any)
                .downcast_ref::<FederatedTableProviderAdaptor>()
                .is_none(),
            "`query_federation: disabled` must produce a provider that never federates"
        );
    }

    /// The same two guarantees for the ADBC **catalog** connector, which builds
    /// its own factory in `runtime` and for a long time built it bare — so a
    /// source registered as a `catalogs:` entry rather than per-dataset pushed
    /// every Spice-only UDF into the remote SQL, and had no `query_federation`
    /// to turn that off. See issue #13664.
    ///
    /// The tests live here rather than in `runtime` because this is where the
    /// in-process stub ADBC driver above already lives; the code under test is
    /// `runtime::catalogconnector::adbc::build_table_factory`.
    async fn stub_catalog_table_provider(
        federation_enabled: bool,
        driver_name: &str,
    ) -> Arc<dyn TableProvider> {
        let pool = Arc::new(
            ADBCPool::new(StubDatabase::default(), None).expect("build the stub ADBC pool"),
        );
        runtime::catalogconnector::adbc::build_table_factory(pool, federation_enabled, driver_name)
            .table_provider(
                TableReference::bare("t"),
                runtime::catalogconnector::adbc::catalog_dialect_for_driver(driver_name),
            )
            .await
            .expect("build the ADBC catalog table provider")
    }

    #[tokio::test]
    async fn catalog_table_factory_denies_spice_functions_from_federation() {
        let provider = stub_catalog_table_provider(true, "sqlite").await;
        let adaptor = (provider.as_ref() as &dyn std::any::Any)
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .expect("a federation-enabled factory must produce a federated provider");
        let federation = adaptor.source.federation_provider();

        let denied = scan_project(&provider, udf_expr("json_get_str"));
        assert!(
            matches!(
                federation.analyzer(&denied),
                Some(FederationAnalyzerForLogicalPlan::Unable)
            ),
            "a plan using a Spice-only UDF must not federate to a catalog-registered ADBC database"
        );

        let allowed = scan_project(&provider, col("id"));
        assert!(
            matches!(
                federation.analyzer(&allowed),
                Some(FederationAnalyzerForLogicalPlan::With(_))
            ),
            "a plan without Spice-only UDFs must still federate"
        );
    }

    async fn catalog_federates(driver_name: &str, expr: Expr) -> bool {
        let provider = stub_catalog_table_provider(true, driver_name).await;
        let adaptor = (provider.as_ref() as &dyn std::any::Any)
            .downcast_ref::<FederatedTableProviderAdaptor>()
            .expect("a federation-enabled factory must produce a federated provider");
        matches!(
            adaptor
                .source
                .federation_provider()
                .analyzer(&scan_project(&provider, expr)),
            Some(FederationAnalyzerForLogicalPlan::With(_))
        )
    }

    #[tokio::test]
    async fn bigquery_catalog_refuses_case_insensitive_like_but_keeps_like() {
        assert!(
            !catalog_federates("bigquery", col("val").ilike(lit("u%"))).await,
            "the catalog route must install the same BigQuery ILIKE veto"
        );
        assert!(
            !catalog_federates("bigquery", col("val").not_ilike(lit("u%"))).await,
            "the catalog route must also refuse NOT ILIKE"
        );
        assert!(
            catalog_federates("bigquery", col("val").like(lit("u%"))).await,
            "the catalog route must preserve ordinary LIKE pushdown"
        );
        assert!(
            catalog_federates("BigQuery", col("val").ilike(lit("u%"))).await,
            "driver policy selection is deliberately the same exact lowercase match as dialect selection"
        );
    }

    #[tokio::test]
    async fn catalog_table_factory_disables_federation_when_configured() {
        let provider = stub_catalog_table_provider(false, "sqlite").await;
        assert!(
            (provider.as_ref() as &dyn std::any::Any)
                .downcast_ref::<FederatedTableProviderAdaptor>()
                .is_none(),
            "`query_federation: disabled` on a catalog must produce a provider that never federates"
        );
    }
}
