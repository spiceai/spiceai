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

//! `MySQL` catalog provider implementation.
//!
//! Discovers schemas and tables in a `MySQL` server using
//! `information_schema` queries and provides them as `DataFusion` catalog/schema providers.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::TableReference;
use datafusion::datasource::TableProvider;
use datafusion::error::Result as DFResult;
use mysql_async::prelude::Queryable;
use snafu::prelude::*;
use util::single_line;

use crate::{
    DESCRIPTION_METADATA_KEY, FieldMetadata, Read, RefreshableCatalogProvider,
    SOURCE_TYPE_METADATA_KEY, catalog_filter::TableSelector, metadata_enriched_table_provider,
};

const MYSQL_CONNECTOR_DOCS: &str = "https://spiceai.org/docs/components/data-connectors/mysql";

/// Worded to follow the message that names the catalog, or its `Cause:`.
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "Failed to connect to MySQL: {source}. Check the `mysql_host`, `mysql_tcp_port`, `mysql_user`, `mysql_pass` and `mysql_sslmode` parameters, or `mysql_connection_string`, and that the server is reachable from Spice. Docs: {MYSQL_CONNECTOR_DOCS}"
    ))]
    ConnectionFailed { source: mysql_async::Error },

    #[snafu(display(
        "Failed to read the databases, tables and columns MySQL lists in `information_schema`: {source}. Check that the server is still reachable from Spice. Docs: {MYSQL_CONNECTOR_DOCS}"
    ))]
    QueryFailed { source: mysql_async::Error },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// System schemas to exclude from discovery.
const SYSTEM_SCHEMAS: &[&str] = &["information_schema", "mysql", "performance_schema", "sys"];

#[derive(Debug, Clone, Default)]
struct TableComments {
    table_comment: Option<String>,
    column_comments: HashMap<String, String>,
    column_source_types: HashMap<String, String>,
}

pub type MySqlTableMetadataRow = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

type MySqlSchemaMetadataRow = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

type CommentMap = HashMap<String, TableComments>;

/// A catalog provider for `MySQL` that discovers schemas and tables
/// by querying `information_schema`.
pub struct MySQLCatalogProvider {
    catalog_name: String,
    pool: mysql_async::Pool,
    table_creator: Arc<dyn Read>,
    schemas: RwLock<HashMap<String, Arc<MySQLSchemaProvider>>>,
    selector: TableSelector,
}

impl std::fmt::Debug for MySQLCatalogProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySQLCatalogProvider")
            .finish_non_exhaustive()
    }
}

impl MySQLCatalogProvider {
    #[must_use]
    pub fn new(
        catalog_name: String,
        pool: mysql_async::Pool,
        table_creator: Arc<dyn Read>,
        selector: TableSelector,
    ) -> Self {
        Self {
            catalog_name,
            pool,
            table_creator,
            schemas: RwLock::new(HashMap::new()),
            selector,
        }
    }

    async fn refresh_schemas(&self) -> Result<()> {
        let schema_names = self.list_schemas().await?;

        let mut schemas = HashMap::new();
        for schema_name in schema_names {
            let schema_provider = MySQLSchemaProvider::new(
                self.catalog_name.clone(),
                self.pool.clone(),
                schema_name.clone(),
                Arc::clone(&self.table_creator),
                self.selector.clone(),
            );
            schema_provider.refresh_tables().await?;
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

    async fn list_schemas(&self) -> Result<Vec<String>> {
        let mut conn = self.pool.get_conn().await.context(ConnectionFailedSnafu)?;

        let rows: Vec<String> = conn
            .query("SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME")
            .await
            .context(QueryFailedSnafu)?;

        let names: Vec<String> = rows
            .into_iter()
            .filter(|name| !SYSTEM_SCHEMAS.contains(&name.as_str()))
            .collect();

        Ok(names)
    }
}

impl CatalogProvider for MySQLCatalogProvider {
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
}

#[async_trait]
impl RefreshableCatalogProvider for MySQLCatalogProvider {
    async fn refresh(&self) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.refresh_schemas().await?;
        Ok(())
    }
}

/// A schema provider for `MySQL` that discovers tables within a schema.
pub struct MySQLSchemaProvider {
    catalog_name: String,
    pool: mysql_async::Pool,
    schema_name: String,
    table_creator: Arc<dyn Read>,
    tables: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
    selector: TableSelector,
}

impl std::fmt::Debug for MySQLSchemaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySQLSchemaProvider")
            .field("schema_name", &self.schema_name)
            .finish_non_exhaustive()
    }
}

impl MySQLSchemaProvider {
    #[must_use]
    pub fn new(
        catalog_name: String,
        pool: mysql_async::Pool,
        schema_name: String,
        table_creator: Arc<dyn Read>,
        selector: TableSelector,
    ) -> Self {
        Self {
            catalog_name,
            pool,
            schema_name,
            table_creator,
            tables: RwLock::new(HashMap::new()),
            selector,
        }
    }

    async fn refresh_tables(&self) -> Result<()> {
        let table_names = self.list_tables().await?;
        let comments = match self.list_comments().await {
            Ok(comments) => comments,
            Err(error) => {
                tracing::warn!(
                    "{}",
                    descriptions_warning(&self.catalog_name, &self.schema_name, &error.to_string())
                );
                HashMap::new()
            }
        };

        let mut tables = HashMap::new();
        for table_name in table_names {
            if !self.selector.selects_table(&self.schema_name, &table_name) {
                tracing::debug!(
                    "Table {}.{table_name} is not selected by the catalog's include/exclude patterns, skipping",
                    self.schema_name
                );
                continue;
            }

            // Use backtick-quoted identifiers for MySQL.
            let escaped_schema = self.schema_name.replace('`', "``");
            let escaped_table = table_name.replace('`', "``");
            let quoted_path = format!("`{escaped_schema}`.`{escaped_table}`");
            let table_ref: TableReference = quoted_path.into();

            match self.table_creator.table_provider(table_ref).await {
                Ok(provider) => {
                    tables.insert(
                        table_name.clone(),
                        provider_with_comments(provider, comments.get(&table_name)),
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        "{}",
                        table_skipped_warning(
                            &self.catalog_name,
                            &self.schema_name,
                            &table_name,
                            &e.to_string()
                        )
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

    async fn list_tables(&self) -> Result<Vec<String>> {
        let mut conn = self.pool.get_conn().await.context(ConnectionFailedSnafu)?;

        let rows: Vec<String> = conn
            .exec(
                "SELECT TABLE_NAME FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = ? \
                 AND TABLE_TYPE IN ('BASE TABLE', 'VIEW') \
                 ORDER BY TABLE_NAME",
                (&self.schema_name,),
            )
            .await
            .context(QueryFailedSnafu)?;

        Ok(rows)
    }

    async fn list_comments(&self) -> Result<CommentMap> {
        let mut conn = self.pool.get_conn().await.context(ConnectionFailedSnafu)?;

        let rows: Vec<MySqlSchemaMetadataRow> = conn
            .exec(
                "SELECT \
                     t.TABLE_NAME, \
                     NULLIF(t.TABLE_COMMENT, '') AS TABLE_COMMENT, \
                     c.COLUMN_NAME, \
                     NULLIF(c.COLUMN_COMMENT, '') AS COLUMN_COMMENT, \
                     c.COLUMN_TYPE \
                 FROM information_schema.TABLES t \
                 LEFT JOIN information_schema.COLUMNS c \
                     ON c.TABLE_SCHEMA = t.TABLE_SCHEMA \
                     AND c.TABLE_NAME = t.TABLE_NAME \
                 WHERE t.TABLE_SCHEMA = ? \
                 AND t.TABLE_TYPE IN ('BASE TABLE', 'VIEW') \
                 ORDER BY t.TABLE_NAME, c.ORDINAL_POSITION",
                (&self.schema_name,),
            )
            .await
            .context(QueryFailedSnafu)?;

        let mut comments_by_table = HashMap::new();
        for (table_name, table_comment, column_name, column_comment, column_source_type) in rows {
            let comments: &mut TableComments = comments_by_table.entry(table_name).or_default();
            if comments.table_comment.is_none()
                && let Some(comment) = table_comment
            {
                comments.table_comment = Some(comment);
            }
            if let Some(column_name) = column_name {
                if let Some(comment) = column_comment {
                    comments
                        .column_comments
                        .insert(column_name.clone(), comment);
                }
                if let Some(source_type) =
                    column_source_type.filter(|source_type| !source_type.is_empty())
                {
                    comments
                        .column_source_types
                        .insert(column_name, source_type);
                }
            }
        }

        Ok(comments_by_table)
    }
}

/// The one-line report for a table or view that was selected but could not be loaded.
fn table_skipped_warning(catalog: &str, database: &str, table: &str, cause: &str) -> String {
    let cause = single_line(cause);
    format!(
        "MySQL catalog '{catalog}' failed to load table '{database}.{table}', so it is absent from the catalog and queries against '{catalog}.{database}.{table}' will not resolve. It is retried on the next refresh. Cause: {cause}. Check that the MySQL user can read the table, that a view still refers to tables that exist, and that its column types are supported. To leave it out, add it to the catalog's `exclude` patterns. Docs: {MYSQL_CONNECTOR_DOCS}"
    )
}

/// The one-line report for a database whose tables loaded without their comments and column types.
fn descriptions_warning(catalog: &str, database: &str, cause: &str) -> String {
    let cause = single_line(cause);
    format!(
        "MySQL catalog '{catalog}' failed to read the comments and column types of the tables in database '{database}', so the tables can be queried but the descriptions defined in MySQL are missing from them. They are read again on the next refresh. Cause: {cause}"
    )
}

fn provider_with_comments(
    provider: Arc<dyn TableProvider>,
    comments: Option<&TableComments>,
) -> Arc<dyn TableProvider> {
    let Some(comments) = comments else {
        return provider;
    };

    let (table_metadata, field_metadata) = table_comments_metadata(comments);

    if table_metadata.is_empty() && field_metadata.is_empty() {
        provider
    } else {
        metadata_enriched_table_provider(provider, table_metadata, field_metadata)
    }
}

fn table_comments_metadata(comments: &TableComments) -> (HashMap<String, String>, FieldMetadata) {
    let mut table_metadata = HashMap::new();
    if let Some(comment) = &comments.table_comment {
        table_metadata.insert(DESCRIPTION_METADATA_KEY.to_string(), comment.clone());
    }

    let mut field_metadata = FieldMetadata::new();
    for (column, source_type) in &comments.column_source_types {
        field_metadata
            .entry(column.clone())
            .or_default()
            .insert(SOURCE_TYPE_METADATA_KEY.to_string(), source_type.clone());
    }
    for (column, comment) in &comments.column_comments {
        field_metadata
            .entry(column.clone())
            .or_default()
            .insert(DESCRIPTION_METADATA_KEY.to_string(), comment.clone());
    }

    (table_metadata, field_metadata)
}

#[must_use]
pub fn mysql_metadata_from_rows(
    rows: impl IntoIterator<Item = MySqlTableMetadataRow>,
) -> (HashMap<String, String>, FieldMetadata) {
    let mut comments = TableComments::default();
    for (table_comment, column_name, column_comment, column_source_type) in rows {
        if comments.table_comment.is_none()
            && let Some(comment) = table_comment.filter(|comment| !comment.is_empty())
        {
            comments.table_comment = Some(comment);
        }
        if let Some(column_name) = column_name {
            if let Some(comment) = column_comment.filter(|comment| !comment.is_empty()) {
                comments
                    .column_comments
                    .insert(column_name.clone(), comment);
            }
            if let Some(source_type) =
                column_source_type.filter(|source_type| !source_type.is_empty())
            {
                comments
                    .column_source_types
                    .insert(column_name, source_type);
            }
        }
    }

    table_comments_metadata(&comments)
}

#[async_trait]
impl SchemaProvider for MySQLSchemaProvider {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_skipped_warning_names_the_table_the_effect_and_the_fix() {
        assert_eq!(
            table_skipped_warning(
                "my",
                "sales",
                "Order Lines",
                "ERROR 1356 (HY000):\nView 'sales.v' references invalid table(s)"
            ),
            "MySQL catalog 'my' failed to load table 'sales.Order Lines', so it is absent from the catalog and queries against 'my.sales.Order Lines' will not resolve. It is retried on the next refresh. Cause: ERROR 1356 (HY000): View 'sales.v' references invalid table(s). Check that the MySQL user can read the table, that a view still refers to tables that exist, and that its column types are supported. To leave it out, add it to the catalog's `exclude` patterns. Docs: https://spiceai.org/docs/components/data-connectors/mysql"
        );
    }

    #[test]
    fn descriptions_warning_says_the_tables_still_answer() {
        assert_eq!(
            descriptions_warning("my", "sales", "connection\nclosed"),
            "MySQL catalog 'my' failed to read the comments and column types of the tables in database 'sales', so the tables can be queried but the descriptions defined in MySQL are missing from them. They are read again on the next refresh. Cause: connection closed"
        );
    }

    #[tokio::test]
    async fn an_unreachable_server_is_reported_with_the_parameters_to_check() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds a free port");
        let port = listener.local_addr().expect("has an address").port();
        drop(listener);
        let pool = mysql_async::Pool::new(
            mysql_async::Opts::from_url(&format!("mysql://u:secret@127.0.0.1:{port}/app"))
                .expect("valid URL"),
        );
        let error = pool
            .get_conn()
            .await
            .context(ConnectionFailedSnafu)
            .expect_err("nothing listens on the port")
            .to_string();
        assert!(error.starts_with("Failed to connect to MySQL: "), "{error}");
        assert!(
            error.ends_with(". Check the `mysql_host`, `mysql_tcp_port`, `mysql_user`, `mysql_pass` and `mysql_sslmode` parameters, or `mysql_connection_string`, and that the server is reachable from Spice. Docs: https://spiceai.org/docs/components/data-connectors/mysql"),
            "{error}"
        );
        assert!(!error.contains("secret"), "{error}");
    }
}
