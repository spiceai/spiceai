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

//! `DuckLake` catalog provider implementation.
//!
//! Connects to a `DuckLake` catalog using a dedicated `DuckDB` instance with the `ducklake` extension
//! and provides schema/table discovery by querying the attached `DuckLake` database.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use super::{DuckLakePool, execute_sql, query_connection_strings, query_strings};
use crate::adbc_database::AdbcDatabase;
use crate::catalog_filter::TableSelector;
use crate::skipped_table::SkippedTable;
use adbc_core::options::OptionConnection;
use adbc_core::{Connection as _, Optionable as _};
use arrow::datatypes::{DataType, Schema, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::TableReference;
use datafusion::error::Result as DFResult;
use datafusion::sql::unparser::dialect::Dialect;
use datafusion_table_providers::adbc::AdbcTableFactory;
use datafusion_table_providers::util::supported_functions::FunctionSupport;
use snafu::prelude::*;
use tokio::sync::{Mutex, OwnedMutexGuard};

use super::writer::DuckDbFederatedTableWriter;
use crate::RefreshableCatalogProvider;

// CatalogProvider's DDL hooks are synchronous. Yield the runtime worker while
// the actual database call runs on Tokio's blocking pool.
fn execute_ddl(pool: Arc<DuckLakePool>, sql: String) -> DFResult<()> {
    let execute = move || -> DFResult<()> {
        let connection = pool
            .adbc_pool()
            .map_err(|source| datafusion::error::DataFusionError::External(Box::new(source)))?
            .connect_sync()
            .map_err(datafusion::error::DataFusionError::External)?;
        connection
            .as_sync()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Execution(
                    "DuckDB does not support synchronous DDL".into(),
                )
            })?
            .execute(&sql, &[])
            .map_err(datafusion::error::DataFusionError::External)?;
        Ok(())
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(tokio::task::spawn_blocking(execute)))
                .map_err(|source| datafusion::error::DataFusionError::External(Box::new(source)))?
        }
        // A synchronous hook cannot yield on a current-thread runtime. The
        // database work still runs on the blocking pool, independently of it.
        Ok(_) => futures::executor::block_on(tokio::task::spawn_blocking(execute))
            .map_err(|source| datafusion::error::DataFusionError::External(Box::new(source)))?,
        Err(_) => execute(),
    }
}

/// A table factory paired with its catalog's SQL dialect.
pub struct DuckLakeTableFactory {
    factory: Option<AdbcTableFactory<AdbcDatabase>>,
    dialect: Arc<dyn Dialect + Send + Sync>,
}

impl Drop for DuckLakeTableFactory {
    fn drop(&mut self) {
        if let Some(factory) = self.factory.take() {
            crate::adbc_helpers::offload_adbc_drop(factory);
        }
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Failed to execute DuckDB query: {source}"))]
    QueryFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("{source}"))]
    TableNotOpened {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Failed to get DuckDB connection: {source}"))]
    ConnectionFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display(
        "DDL operations are not allowed on this catalog (access mode does not include create)"
    ))]
    DdlNotAllowed,

    #[snafu(display("Table '{table_name}' already exists in schema '{schema_name}'"))]
    TableAlreadyExists {
        table_name: String,
        schema_name: String,
    },

    #[snafu(display("Cannot drop non-empty schema '{schema_name}' without cascade"))]
    SchemaNotEmpty { schema_name: String },

    #[snafu(display(
        "the name `{name}` holds a double quote, which is not supported. Choose a name without one"
    ))]
    UnsupportedName { name: String },

    #[snafu(display("DuckDB keeps the name `{name}` for its own tables. Choose another name"))]
    ReservedSchemaName { name: String },

    #[snafu(display("schema '{schema_name}' already exists"))]
    SchemaAlreadyExists { schema_name: String },

    #[snafu(display("schema '{schema_name}' does not exist"))]
    SchemaNotFound { schema_name: String },

    #[snafu(display("table '{schema_name}.{table_name}' does not exist"))]
    TableNotFound {
        table_name: String,
        schema_name: String,
    },

    #[snafu(display(
        "the catalog's `include` and `exclude` patterns leave out '{schema_name}.{table_name}'. Choose a name they select, or change them"
    ))]
    TableNotSelected {
        table_name: String,
        schema_name: String,
    },

    #[snafu(display(
        "schema '{schema_name}' is not empty: it holds {count} table(s) or view(s). Drop them first"
    ))]
    SchemaHasTables { schema_name: String, count: usize },

    #[snafu(display(
        "column '{column}' has type {data_type}, which Spice cannot create in a DuckLake table. Declare another type, or create the table with DuckDB"
    ))]
    UnsupportedColumnType { column: String, data_type: DataType },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A catalog provider for `DuckLake` that discovers schemas and tables
/// using a dedicated `DuckDB` instance with the `ducklake` extension.
pub struct DuckLakeCatalogProvider {
    /// The catalog's name in the Spicepod
    name: String,
    /// `DuckDB` connection pool with `ducklake` extension loaded and catalog attached
    pool: Arc<DuckLakePool>,
    /// `DuckDB` table factory for creating table providers (uses the same pool)
    duckdb_factory: Arc<DuckLakeTableFactory>,
    /// The catalog name as attached in `DuckDB`
    catalog_name: String,
    /// Cached schemas (`schema_name` -> `SchemaProvider`)
    schemas: RwLock<HashMap<String, Arc<DuckLakeSchemaProvider>>>,
    /// Whether write operations are allowed
    writable: bool,
    /// Whether DDL operations are allowed
    ddl_enabled: bool,
    /// Optional glob filter for table inclusion (`schema.table` format)
    selector: TableSelector,
    /// Shared write lock to serialize concurrent writes across all schemas.
    /// All schemas share one `DuckDB` instance which enforces single-writer semantics;
    /// serializing here avoids wasting blocking threads that would just wait on `DuckDB`'s
    /// internal write lock.
    write_lock: Arc<Mutex<()>>,
    /// Held while the lists of schemas and tables change, so that a refresh that listed the
    /// lake before a table was created does not replace the list that has it. Taken before
    /// `write_lock`.
    listing_lock: Arc<Mutex<()>>,
}

/// Held while a `CREATE` or `DROP` statement runs. See [`DuckLakeCatalogProvider::lock_for_ddl`].
pub struct DdlLock {
    _listing: OwnedMutexGuard<()>,
    _write: OwnedMutexGuard<()>,
}

impl std::fmt::Debug for DuckLakeCatalogProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckLakeCatalogProvider")
            .field("catalog_name", &self.catalog_name)
            .finish_non_exhaustive()
    }
}

/// The dialect a `DuckLake` catalog unparses with, and the functions federation
/// may push down to it.
///
/// One value because they are one decision. What a deny-list may safely allow
/// depends on what the dialect beside it can translate: a name the deny-list lets
/// through is emitted by that dialect, verbatim if it has no handler for it. So a
/// caller supplying one without the other has not made half the decision -- it has
/// made a different one, and the result shows up as remote SQL rather than as a
/// type error. Taking them together is what stops that.
pub struct DuckLakeFederation {
    /// The unparser dialect. Every name `function_support` allows through is
    /// emitted by this dialect, so it has to be one that can spell them.
    pub dialect: Arc<dyn Dialect + Send + Sync>,
    /// Which functions may be pushed into the SQL sent to `DuckDB`.
    pub function_support: FunctionSupport,
}

impl DuckLakeCatalogProvider {
    /// Creates a new `DuckLakeCatalogProvider` with the given `DuckDB` pool.
    ///
    /// The pool should already have the `ducklake` extension loaded and the catalog attached.
    ///
    /// # Arguments
    /// * `name` - The catalog's name in the Spicepod
    /// * `pool` - `DuckDB` connection pool with `ducklake` extension loaded
    /// * `writable` - Whether write operations (INSERT, UPDATE, DELETE) are allowed
    /// * `ddl_enabled` - Whether DDL operations (CREATE TABLE, DROP TABLE) are allowed
    /// * `selector` - Which discovered tables the catalog registers
    /// * `federation` - How this catalog unparses and what it may push down.
    ///   Required rather than defaulted: the factory's own defaults federate
    ///   everything with no deny-list, so every Spice-only UDF (`json_get_str`
    ///   and the rest of the JSON set, the embedding/distance UDFs, every
    ///   user-registered function) is unparsed verbatim into the statement sent
    ///   to `DuckDB`, where it does not exist. See issues #10703 and #13664.
    ///
    /// # Errors
    /// Returns an error if the connection pool is closed.
    pub fn new(
        name: String,
        pool: Arc<DuckLakePool>,
        writable: bool,
        ddl_enabled: bool,
        selector: TableSelector,
        federation: DuckLakeFederation,
    ) -> Result<Self> {
        let catalog_name = pool.catalog_name().to_string();
        let write_lock = pool.write_lock();
        // Create a table factory that uses the same pool (with ducklake already attached)
        #[expect(
            clippy::disallowed_methods,
            reason = "installs the catalog's `DuckLakeFederation` deny-list below"
        )]
        let duckdb_factory = Arc::new(DuckLakeTableFactory {
            factory: Some(
                AdbcTableFactory::new(pool.adbc_pool().map_err(|source| {
                    Error::ConnectionFailed {
                        source: Box::new(source),
                    }
                })?)
                .with_function_support(federation.function_support),
            ),
            dialect: federation.dialect,
        });
        Ok(Self {
            name,
            pool,
            duckdb_factory,
            catalog_name,
            schemas: RwLock::new(HashMap::new()),
            writable,
            ddl_enabled,
            selector,
            write_lock,
            listing_lock: Arc::new(Mutex::new(())),
        })
    }

    /// Returns whether write operations are allowed.
    #[must_use]
    pub fn is_writable(&self) -> bool {
        self.writable
    }

    /// Returns whether DDL operations are allowed.
    #[must_use]
    pub fn is_ddl_enabled(&self) -> bool {
        self.ddl_enabled
    }

    /// Refreshes the catalog by querying the attached `DuckLake` database for schemas and tables.
    async fn refresh_schemas(&self) -> Result<()> {
        let _listing = self.listing_lock.lock().await;
        let pool = Arc::clone(&self.pool);
        let catalog_name = self.catalog_name.clone();

        // Query schemas from the attached `DuckLake` catalog using `information_schema`
        let schema_names = tokio::task::spawn_blocking(move || -> Result<Vec<String>> {
            let sql = format!("SELECT DISTINCT schema_name FROM information_schema.schemata WHERE catalog_name = '{}' AND schema_name NOT IN ('information_schema', 'pg_catalog') ORDER BY schema_name", catalog_name.replace('\'', "''"));
            query_strings(&pool, &sql).map_err(|source| Error::QueryFailed { source })
        })
        .await
        .map_err(|e| Error::ConnectionFailed {
            source: Box::new(e),
        })??;

        let mut schemas = HashMap::new();
        for schema_name in schema_names {
            let schema_provider = self.schema_provider(schema_name.clone());
            schema_provider.refresh().await?;
            schemas.insert(schema_name, Arc::new(schema_provider));
        }

        {
            let mut guard = match self.schemas.write() {
                Ok(guard) => guard,
                Err(e) => e.into_inner(),
            };
            *guard = schemas;
        }

        Ok(())
    }

    fn schema_provider(&self, schema_name: String) -> DuckLakeSchemaProvider {
        DuckLakeSchemaProvider::new(
            self.name.clone(),
            Arc::clone(&self.pool),
            Arc::clone(&self.duckdb_factory),
            self.catalog_name.clone(),
            schema_name,
            self.writable,
            self.ddl_enabled,
            self.selector.clone(),
            Arc::clone(&self.write_lock),
        )
    }

    fn listed_schema(&self, schema_name: &str) -> Result<Arc<DuckLakeSchemaProvider>> {
        let guard = match self.schemas.read() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        guard
            .get(schema_name)
            .cloned()
            .context(SchemaNotFoundSnafu { schema_name })
    }

    /// Waits for the writes and refreshes that a `CREATE` or `DROP` statement must not run
    /// beside. A query cancelled while it waits here changes nothing.
    pub async fn lock_for_ddl(&self) -> DdlLock {
        DdlLock {
            _listing: Arc::clone(&self.listing_lock).lock_owned().await,
            _write: Arc::clone(&self.write_lock).lock_owned().await,
        }
    }

    /// Creates a table in the lake with `columns` and lists it. Returns whether it was
    /// created: `false` when it exists and `if_not_exists` is set.
    ///
    /// # Errors
    /// Returns an error if the catalog does not allow DDL, does not list the schema or would
    /// not list the table, if a column's type cannot be stored, or if `DuckDB` refuses the
    /// statement.
    pub async fn create_table(
        &self,
        schema_name: &str,
        table_name: &str,
        columns: &Schema,
        if_not_exists: bool,
        _lock: &DdlLock,
    ) -> Result<bool> {
        ensure!(self.ddl_enabled, DdlNotAllowedSnafu);
        ensure!(
            self.selector.selects_table(schema_name, table_name),
            TableNotSelectedSnafu {
                table_name,
                schema_name
            }
        );
        ensure_supported_name(table_name)?;
        let columns = columns
            .fields()
            .iter()
            .map(|field| {
                ensure_supported_name(field.name())?;
                let sql_type =
                    column_type_sql(field.data_type()).context(UnsupportedColumnTypeSnafu {
                        column: field.name(),
                        data_type: field.data_type().clone(),
                    })?;
                let not_null = if field.is_nullable() { "" } else { " NOT NULL" };
                Ok(format!("{} {sql_type}{not_null}", quoted(field.name())))
            })
            .collect::<Result<Vec<_>>>()?
            .join(", ");

        let schema = self.listed_schema(schema_name)?;
        let mut created = !self
            .table_exists(schema_name, table_name, Case::Ignored)
            .await?;
        ensure!(
            created || if_not_exists,
            TableAlreadyExistsSnafu {
                table_name,
                schema_name
            }
        );
        if created {
            let ran = self
                .execute_if_listed(
                    self.schemas_sql(),
                    schema_name,
                    format!(
                        "CREATE TABLE {} ({columns})",
                        self.quoted_table(schema_name, table_name)
                    ),
                )
                .await;
            match ran {
                Ok(ran) => ensure!(ran, SchemaNotFoundSnafu { schema_name }),
                Err(error) => {
                    // Another writer can create the table after the check above.
                    created = false;
                    if !if_not_exists
                        || !self
                            .table_exists(schema_name, table_name, Case::Ignored)
                            .await?
                    {
                        return Err(error);
                    }
                }
            }
        }
        // A table another writer created may not be listed yet, or with other columns.
        if created
            || self
                .table_exists(schema_name, table_name, Case::Exact)
                .await?
        {
            let provider = schema.load_table(table_name).await?;
            schema.list_table(table_name.to_string(), provider);
        }
        Ok(created)
    }

    /// Drops a table from the lake and from the catalog's list. Returns whether it was
    /// dropped: `false` when it does not exist and `if_exists` is set.
    ///
    /// # Errors
    /// Returns an error if the catalog does not allow DDL, or if `DuckDB` refuses the
    /// statement.
    pub async fn drop_table(
        &self,
        schema_name: &str,
        table_name: &str,
        if_exists: bool,
        _lock: &DdlLock,
    ) -> Result<bool> {
        ensure!(self.ddl_enabled, DdlNotAllowedSnafu);
        // A table the patterns leave out is not in the catalog, so it is not dropped.
        let mut exists = false;
        if self.selector.selects_table(schema_name, table_name) {
            let dropped = self
                .execute_if_listed(
                    self.tables_sql(schema_name),
                    table_name,
                    format!("DROP TABLE {}", self.quoted_table(schema_name, table_name)),
                )
                .await;
            match dropped {
                Ok(dropped) => exists = dropped,
                // Another writer can drop the table first.
                Err(error) => {
                    if !if_exists
                        || self
                            .table_exists(schema_name, table_name, Case::Exact)
                            .await?
                    {
                        return Err(error);
                    }
                }
            }
            if let Ok(schema) = self.listed_schema(schema_name) {
                schema.unlist_table(table_name);
            }
        }
        ensure!(
            exists || if_exists,
            TableNotFoundSnafu {
                table_name,
                schema_name
            }
        );
        Ok(exists)
    }

    /// Creates a schema in the lake and lists it. Returns whether it was created: `false`
    /// when it exists and `if_not_exists` is set.
    ///
    /// # Errors
    /// Returns an error if the catalog does not allow DDL, or if `DuckDB` refuses the
    /// statement.
    pub async fn create_schema(
        &self,
        schema_name: &str,
        if_not_exists: bool,
        _lock: &DdlLock,
    ) -> Result<bool> {
        ensure!(self.ddl_enabled, DdlNotAllowedSnafu);
        ensure_supported_name(schema_name)?;
        // A refresh leaves these schemas out, so what is created in one could not be read.
        ensure!(
            !["information_schema", "pg_catalog"]
                .iter()
                .any(|reserved| reserved.eq_ignore_ascii_case(schema_name)),
            ReservedSchemaNameSnafu { name: schema_name }
        );
        let mut created = !self.schema_exists(schema_name, Case::Ignored).await?;
        ensure!(
            created || if_not_exists,
            SchemaAlreadyExistsSnafu { schema_name }
        );
        if created
            && let Err(error) = self
                .execute(format!("CREATE SCHEMA {}", self.quoted_schema(schema_name)))
                .await
        {
            created = false;
            if !if_not_exists || !self.schema_exists(schema_name, Case::Ignored).await? {
                return Err(error);
            }
        }
        if created
            || (self.listed_schema(schema_name).is_err()
                && self.schema_exists(schema_name, Case::Exact).await?)
        {
            let schema = self.schema_provider(schema_name.to_string());
            schema.refresh().await?;
            let mut guard = match self.schemas.write() {
                Ok(guard) => guard,
                Err(e) => e.into_inner(),
            };
            guard.insert(schema_name.to_string(), Arc::new(schema));
        }
        Ok(created)
    }

    /// Drops an empty schema from the lake and from the catalog's list. Returns whether it
    /// was dropped: `false` when it does not exist and `if_exists` is set.
    ///
    /// # Errors
    /// Returns an error if the catalog does not allow DDL, if the schema holds a table or
    /// view, also one the catalog's patterns leave out, or if `DuckDB` refuses the statement.
    pub async fn drop_schema(
        &self,
        schema_name: &str,
        if_exists: bool,
        _lock: &DdlLock,
    ) -> Result<bool> {
        ensure!(self.ddl_enabled, DdlNotAllowedSnafu);
        let mut exists = self.schema_exists(schema_name, Case::Exact).await?;
        if exists {
            let tables = self.query(self.tables_sql(schema_name)).await?;
            ensure!(
                tables.is_empty(),
                SchemaHasTablesSnafu {
                    schema_name,
                    count: tables.len()
                }
            );
            let dropped = self
                .execute_if_listed(
                    self.schemas_sql(),
                    schema_name,
                    format!("DROP SCHEMA {}", self.quoted_schema(schema_name)),
                )
                .await;
            match dropped {
                Ok(dropped) => exists = dropped,
                Err(error) => {
                    exists = self.schema_exists(schema_name, Case::Exact).await?;
                    if exists || !if_exists {
                        return Err(error);
                    }
                }
            }
        }
        {
            let mut guard = match self.schemas.write() {
                Ok(guard) => guard,
                Err(e) => e.into_inner(),
            };
            guard.remove(schema_name);
        }
        ensure!(exists || if_exists, SchemaNotFoundSnafu { schema_name });
        Ok(exists)
    }

    async fn table_exists(&self, schema_name: &str, table_name: &str, case: Case) -> Result<bool> {
        let tables = self.query(self.tables_sql(schema_name)).await?;
        Ok(tables.iter().any(|table| case.matches(table, table_name)))
    }

    async fn schema_exists(&self, schema_name: &str, case: Case) -> Result<bool> {
        let schemas = self.query(self.schemas_sql()).await?;
        Ok(schemas
            .iter()
            .any(|schema| case.matches(schema, schema_name)))
    }

    fn tables_sql(&self, schema_name: &str) -> String {
        format!(
            "SELECT table_name FROM information_schema.tables WHERE table_catalog = {} AND table_schema = {}",
            literal(&self.catalog_name),
            literal(schema_name)
        )
    }

    fn schemas_sql(&self) -> String {
        format!(
            "SELECT schema_name FROM information_schema.schemata WHERE catalog_name = {}",
            literal(&self.catalog_name)
        )
    }

    fn quoted_schema(&self, schema_name: &str) -> String {
        format!("{}.{}", quoted(&self.catalog_name), quoted(schema_name))
    }

    fn quoted_table(&self, schema_name: &str, table_name: &str) -> String {
        format!("{}.{}", self.quoted_schema(schema_name), quoted(table_name))
    }

    async fn query(&self, sql: String) -> Result<Vec<String>> {
        let pool = Arc::clone(&self.pool);
        tokio::task::spawn_blocking(move || query_strings(&pool, &sql))
            .await
            .map_err(|e| Error::ConnectionFailed {
                source: Box::new(e),
            })?
            .context(QueryFailedSnafu)
    }

    /// Runs `sql` if `names_sql` returns exactly `name`, and returns whether it did.
    /// `DuckDB` ignores the case of a name, so without one transaction around both, it would
    /// change what another writer created in between under a name in another case.
    async fn execute_if_listed(&self, names_sql: String, name: &str, sql: String) -> Result<bool> {
        let pool = Arc::clone(&self.pool);
        let name = name.to_string();
        tokio::task::spawn_blocking(move || {
            let mut connection = pool.connect()?;
            let connection = &mut connection;
            connection.set_option(OptionConnection::AutoCommit, "false".into())?;
            let exists = query_connection_strings(connection, &names_sql)?.contains(&name);
            if exists {
                execute_sql(connection, &sql)?;
                connection.commit()?;
            }
            Ok(exists)
        })
        .await
        .map_err(|e| Error::ConnectionFailed {
            source: Box::new(e),
        })?
        .context(QueryFailedSnafu)
    }

    async fn execute(&self, sql: String) -> Result<()> {
        let pool = Arc::clone(&self.pool);
        tokio::task::spawn_blocking(move || {
            execute_sql(&mut pool.connect()?, &sql)?;
            Ok(())
        })
        .await
        .map_err(|e| Error::ConnectionFailed {
            source: Box::new(e),
        })?
        .context(QueryFailedSnafu)
    }
}

/// How a name is looked up. `DuckDB` refuses to create a name that differs from another only
/// in the case of ASCII letters, while Spice finds a table or schema by its exact name.
#[derive(Clone, Copy)]
enum Case {
    Exact,
    Ignored,
}

impl Case {
    fn matches(self, a: &str, b: &str) -> bool {
        match self {
            Self::Exact => a == b,
            Self::Ignored => a.eq_ignore_ascii_case(b),
        }
    }
}

fn ensure_supported_name(name: &str) -> Result<()> {
    ensure!(!name.contains('"'), UnsupportedNameSnafu { name });
    Ok(())
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The `DuckDB` type that holds every value of a column that `CREATE TABLE` declares, or
/// `None`. Nanoseconds have none: `DuckLake` stores them only without a time zone, and a filter
/// on such a column reaches `DuckDB` in microseconds.
fn column_type_sql(data_type: &DataType) -> Option<String> {
    let name = match data_type {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 => "TINYINT",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INTEGER",
        DataType::Int64 => "BIGINT",
        DataType::UInt8 => "UTINYINT",
        DataType::UInt16 => "USMALLINT",
        DataType::UInt32 => "UINTEGER",
        DataType::UInt64 => "UBIGINT",
        DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "BLOB",
        DataType::Date32 => "DATE",
        DataType::Time64(TimeUnit::Microsecond) => "TIME",
        DataType::Timestamp(TimeUnit::Second, None) => "TIMESTAMP_S",
        DataType::Timestamp(TimeUnit::Millisecond, None) => "TIMESTAMP_MS",
        DataType::Timestamp(TimeUnit::Microsecond, None) => "TIMESTAMP",
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
            Some(_),
        ) => "TIMESTAMPTZ",
        DataType::Decimal128(precision, scale) if *scale >= 0 => {
            return Some(format!("DECIMAL({precision}, {scale})"));
        }
        DataType::List(item) | DataType::LargeList(item) => {
            return column_type_sql(item.data_type()).map(|item| format!("{item}[]"));
        }
        _ => return None,
    };
    Some(name.to_string())
}

impl CatalogProvider for DuckLakeCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        let guard = match self.schemas.read() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        guard.keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let guard = match self.schemas.read() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        guard
            .get(name)
            .map(|s| Arc::clone(s) as Arc<dyn SchemaProvider>)
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> DFResult<Option<Arc<dyn SchemaProvider>>> {
        if !self.ddl_enabled {
            return Err(datafusion::error::DataFusionError::Execution(
                Error::DdlNotAllowed {}.to_string(),
            ));
        }

        // Execute CREATE SCHEMA in DuckDB
        let pool = Arc::clone(&self.pool);
        let catalog_name = self.catalog_name.clone();
        let schema_name = name.to_string();

        let escaped_catalog_name = catalog_name.replace('"', "\"\"");
        let escaped_schema_name = schema_name.replace('"', "\"\"");
        let sql = format!(
            r#"CREATE SCHEMA IF NOT EXISTS "{escaped_catalog_name}"."{escaped_schema_name}""#
        );
        execute_ddl(pool, sql)?;

        // Downcast to our schema type if possible, otherwise create a new one
        let schema_provider =
            if let Some(ducklake_schema) = schema.downcast_ref::<DuckLakeSchemaProvider>() {
                Arc::new(DuckLakeSchemaProvider::new(
                    ducklake_schema.name.clone(),
                    Arc::clone(&ducklake_schema.pool),
                    Arc::clone(&ducklake_schema.duckdb_factory),
                    ducklake_schema.catalog_name.clone(),
                    schema_name,
                    ducklake_schema.writable,
                    ducklake_schema.ddl_enabled,
                    ducklake_schema.selector.clone(),
                    Arc::clone(&ducklake_schema.write_lock),
                ))
            } else {
                Arc::new(DuckLakeSchemaProvider::new(
                    self.name.clone(),
                    Arc::clone(&self.pool),
                    Arc::clone(&self.duckdb_factory),
                    self.catalog_name.clone(),
                    schema_name,
                    self.writable,
                    self.ddl_enabled,
                    self.selector.clone(),
                    Arc::clone(&self.write_lock),
                ))
            };

        let mut guard = match self.schemas.write() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };

        let previous = guard
            .insert(name.to_string(), schema_provider)
            .map(|s| s as Arc<dyn SchemaProvider>);
        Ok(previous)
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> DFResult<Option<Arc<dyn SchemaProvider>>> {
        if !self.ddl_enabled {
            return Err(datafusion::error::DataFusionError::Execution(
                Error::DdlNotAllowed {}.to_string(),
            ));
        }

        // Check if schema exists
        let existing = {
            let guard = match self.schemas.read() {
                Ok(guard) => guard,
                Err(e) => e.into_inner(),
            };
            guard.get(name).cloned()
        };

        let Some(schema) = existing else {
            return Ok(None);
        };

        // Check if schema is empty (if not cascading)
        if !cascade && !schema.table_names().is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                Error::SchemaNotEmpty {
                    schema_name: name.to_string(),
                }
                .to_string(),
            ));
        }

        // Execute DROP SCHEMA in DuckDB
        let pool = Arc::clone(&self.pool);
        let catalog_name = self.catalog_name.clone();
        let schema_name = name.to_string();

        let escaped_catalog_name = catalog_name.replace('"', "\"\"");
        let escaped_schema_name = schema_name.replace('"', "\"\"");
        let mut sql =
            format!(r#"DROP SCHEMA IF EXISTS "{escaped_catalog_name}"."{escaped_schema_name}""#);
        if cascade {
            sql.push_str(" CASCADE");
        }
        execute_ddl(pool, sql)?;

        // Remove from cache
        let mut guard = match self.schemas.write() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        Ok(guard.remove(name).map(|s| s as Arc<dyn SchemaProvider>))
    }
}

#[async_trait]
impl RefreshableCatalogProvider for DuckLakeCatalogProvider {
    async fn refresh(&self) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.refresh_schemas().await?;
        Ok(())
    }
}

/// A schema provider for `DuckLake` that discovers tables within a schema.
pub struct DuckLakeSchemaProvider {
    /// The catalog's name in the Spicepod
    name: String,
    /// `DuckDB` connection pool for querying catalog metadata
    pool: Arc<DuckLakePool>,
    /// `DuckDB` table factory for creating table providers
    duckdb_factory: Arc<DuckLakeTableFactory>,
    /// The catalog name as attached in `DuckDB`
    catalog_name: String,
    /// Schema name
    schema_name: String,
    /// Cached tables (`table_name` -> `TableProvider`)
    tables: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
    /// Whether write operations are allowed
    writable: bool,
    /// Whether DDL operations are allowed
    ddl_enabled: bool,
    /// Optional glob filter for table inclusion (`schema.table` format)
    selector: TableSelector,
    /// Shared write lock to serialize concurrent writes across all schemas.
    /// All schemas share one `DuckDB` instance which enforces single-writer semantics;
    /// serializing here avoids wasting blocking threads that would just wait on `DuckDB`'s
    /// internal write lock.
    write_lock: Arc<Mutex<()>>,
}

impl std::fmt::Debug for DuckLakeSchemaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckLakeSchemaProvider")
            .field("catalog_name", &self.catalog_name)
            .field("schema_name", &self.schema_name)
            .field("writable", &self.writable)
            .field("ddl_enabled", &self.ddl_enabled)
            .finish_non_exhaustive()
    }
}

impl DuckLakeSchemaProvider {
    /// Creates a new `DuckLakeSchemaProvider` for the given schema.
    ///
    /// # Arguments
    /// * `name` - The catalog's name in the Spicepod
    /// * `pool` - `DuckDB` connection pool
    /// * `duckdb_factory` - `DuckDB` table factory for creating table providers
    /// * `catalog_name` - The catalog name as attached in `DuckDB`
    /// * `schema_name` - The schema name
    /// * `writable` - Whether write operations (INSERT, UPDATE, DELETE) are allowed
    /// * `ddl_enabled` - Whether DDL operations (CREATE TABLE, DROP TABLE) are allowed
    /// * `selector` - Which discovered tables the catalog registers
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "schema provider requires all these configuration parameters"
    )]
    pub fn new(
        name: String,
        pool: Arc<DuckLakePool>,
        duckdb_factory: Arc<DuckLakeTableFactory>,
        catalog_name: String,
        schema_name: String,
        writable: bool,
        ddl_enabled: bool,
        selector: TableSelector,
        write_lock: Arc<Mutex<()>>,
    ) -> Self {
        Self {
            name,
            pool,
            duckdb_factory,
            catalog_name,
            schema_name,
            tables: RwLock::new(HashMap::new()),
            writable,
            ddl_enabled,
            selector,
            write_lock,
        }
    }

    /// Refreshes the schema by querying for tables.
    async fn refresh(&self) -> Result<()> {
        let pool = Arc::clone(&self.pool);
        let catalog_name = self.catalog_name.clone();
        let schema_name = self.schema_name.clone();

        // Query tables from the attached `DuckLake` catalog using `information_schema`
        let table_names = tokio::task::spawn_blocking(move || -> Result<Vec<String>> {
            let sql = format!("SELECT DISTINCT table_name FROM information_schema.tables WHERE table_catalog = '{}' AND table_schema = '{}' ORDER BY table_name", catalog_name.replace('\'', "''"), schema_name.replace('\'', "''"));
            query_strings(&pool, &sql).map_err(|source| Error::QueryFailed { source })
        })
        .await
        .map_err(|e| Error::ConnectionFailed {
            source: Box::new(e),
        })??;

        let mut tables = HashMap::new();
        for table_name in table_names {
            if !self.selector.selects_table(&self.schema_name, &table_name) {
                tracing::debug!(
                    "Table {}.{table_name} is not selected by the catalog's include/exclude patterns, skipping",
                    self.schema_name
                );
                continue;
            }

            match self.load_table(&table_name).await {
                Ok(provider) => {
                    tables.insert(table_name, provider);
                }
                Err(e) => {
                    tracing::warn!(
                        "{}",
                        SkippedTable {
                            source: "DuckLake",
                            catalog: &self.name,
                            schema: &self.schema_name,
                            table: &table_name,
                            docs_page: "ducklake",
                        }
                        .warning(&e.to_string())
                    );
                }
            }
        }

        {
            let mut guard = match self.tables.write() {
                Ok(guard) => guard,
                Err(e) => e.into_inner(),
            };
            *guard = tables;
        }

        Ok(())
    }

    /// Opens a table of the lake.
    async fn load_table(&self, table_name: &str) -> Result<Arc<dyn TableProvider>> {
        let table_ref = TableReference::full(
            self.catalog_name.clone(),
            self.schema_name.clone(),
            table_name,
        );
        let provider = self
            .duckdb_factory
            .factory
            .as_ref()
            .ok_or_else(|| Error::ConnectionFailed {
                source: Box::new(super::Error::Closed),
            })?
            .table_provider(
                table_ref.clone(),
                Some(Arc::clone(&self.duckdb_factory.dialect)),
            )
            .await
            .context(TableNotOpenedSnafu)?;
        if !self.writable {
            return Ok(provider);
        }
        // The writer handles multi-part table references (catalog.schema.table) in the SQL
        // it generates.
        Ok(DuckDbFederatedTableWriter::create(
            provider,
            Arc::clone(&self.pool),
            &table_ref,
            Some(format!(
                "SELECT table_name FROM information_schema.tables WHERE table_catalog = {} AND table_schema = {} AND table_name = {}",
                literal(&self.catalog_name),
                literal(&self.schema_name),
                literal(table_name)
            )),
            Arc::clone(&self.write_lock),
        ))
    }

    fn list_table(&self, table_name: String, provider: Arc<dyn TableProvider>) {
        let mut guard = match self.tables.write() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        guard.insert(table_name, provider);
    }

    fn unlist_table(&self, table_name: &str) {
        let mut guard = match self.tables.write() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        guard.remove(table_name);
    }
}

#[async_trait]
impl SchemaProvider for DuckLakeSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        let guard = match self.tables.read() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        guard.keys().cloned().collect()
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let guard = match self.tables.read() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        Ok(guard.get(name).cloned())
    }

    fn table_exist(&self, name: &str) -> bool {
        let guard = match self.tables.read() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        guard.contains_key(name)
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> DFResult<Option<Arc<dyn TableProvider>>> {
        if !self.ddl_enabled {
            return Err(datafusion::error::DataFusionError::Execution(
                Error::DdlNotAllowed {}.to_string(),
            ));
        }

        // Check if table already exists
        if self.table_exist(&name) {
            return Err(datafusion::error::DataFusionError::Execution(
                Error::TableAlreadyExists {
                    table_name: name,
                    schema_name: self.schema_name.clone(),
                }
                .to_string(),
            ));
        }

        // Note: For DuckLake, actual table creation happens through SQL DDL
        // (CREATE TABLE statement). This method primarily registers the table
        // in the local cache. The caller should have already executed the DDL
        // to create the table in DuckLake.

        let mut guard = match self.tables.write() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };

        // Insert and return previous (should be None since we checked above)
        Ok(guard.insert(name, table))
    }

    fn deregister_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        if !self.ddl_enabled {
            return Err(datafusion::error::DataFusionError::Execution(
                Error::DdlNotAllowed {}.to_string(),
            ));
        }

        // Execute DROP TABLE in DuckDB
        let pool = Arc::clone(&self.pool);
        let catalog_name = self.catalog_name.clone();
        let schema_name = self.schema_name.clone();
        let table_name = name.to_string();

        let escaped_catalog_name = catalog_name.replace('"', "\"\"");
        let escaped_schema_name = schema_name.replace('"', "\"\"");
        let escaped_table_name = table_name.replace('"', "\"\"");
        let sql = format!(
            r#"DROP TABLE IF EXISTS "{escaped_catalog_name}"."{escaped_schema_name}"."{escaped_table_name}""#
        );
        execute_ddl(pool, sql)?;

        // Remove from cache
        let mut guard = match self.tables.write() {
            Ok(guard) => guard,
            Err(e) => e.into_inner(),
        };
        Ok(guard.remove(name))
    }
}
