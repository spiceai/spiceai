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

//! Reflective runtime metadata tables under `spice.runtime`.
//!
//! `udfs` and `udtfs` enumerate the scalar and table functions the current
//! `DataFusion` context has registered, and `build` reports the build
//! identifiers of the binary and linked databases.

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    common::Result as DataFusionResult,
    datasource::TableType,
    logical_expr::Expr,
    physical_plan::ExecutionPlan,
    prelude::SessionContext,
};
use datafusion_datasource::{memory::MemorySourceConfig, source::DataSourceExec};
use runtime_datafusion::SPICE_RUNTIME_SCHEMA;

/// Table names in the `spice.runtime` schema.
pub const UDFS_TABLE: &str = "udfs";
pub const UDTFS_TABLE: &str = "udtfs";
pub const BUILD_TABLE: &str = "build";

/// Registers the reflective runtime metadata tables on the session context's
/// `spice.runtime` schema.
pub fn register_metadata_tables(ctx: &SessionContext) {
    ctx.register_table(
        datafusion::common::TableReference::partial(SPICE_RUNTIME_SCHEMA, UDFS_TABLE),
        Arc::new(UdfsTable::new()),
    )
    .expect("failed to register spice.runtime.udfs table");

    ctx.register_table(
        datafusion::common::TableReference::partial(SPICE_RUNTIME_SCHEMA, UDTFS_TABLE),
        Arc::new(UdtfsTable::new()),
    )
    .expect("failed to register spice.runtime.udtfs table");

    ctx.register_table(
        datafusion::common::TableReference::partial(SPICE_RUNTIME_SCHEMA, BUILD_TABLE),
        Arc::new(BuildInfoTable::new()),
    )
    .expect("failed to register spice.runtime.build table");
}

/// Enumerates the scalar functions currently registered in the session.
#[derive(Debug)]
pub struct UdfsTable {
    schema: SchemaRef,
}

impl UdfsTable {
    pub fn new() -> Self {
        Self {
            schema: Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("input_types", DataType::Utf8, false),
            ])),
        }
    }
}

impl Default for UdfsTable {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TableProvider for UdfsTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let session_state = state.state();
        let mut udfs = session_state
            .scalar_functions()
            .iter()
            .map(|(name, udf)| (name.clone(), udf.signature().input_types.clone()))
            .collect::<Vec<_>>();
        udfs.sort_by(|a, b| a.0.to_ascii_lowercase().cmp(&b.0.to_ascii_lowercase()));

        let mut names = Vec::with_capacity(udfs.len());
        let mut input_types = Vec::with_capacity(udfs.len());
        for (name, types) in udfs {
            names.push(name);
            let rendered = types
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            input_types.push(rendered);
        }

        let name_array = Arc::new(StringArray::from(names)) as ArrayRef;
        let input_types_array = Arc::new(StringArray::from(input_types)) as ArrayRef;

        let batch = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![name_array, input_types_array],
        )?;

        let memory_source =
            MemorySourceConfig::try_new(&[vec![batch]], Arc::clone(&self.schema), None)?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(memory_source))))
    }
}

/// Enumerates the table functions currently registered in the session.
#[derive(Debug)]
pub struct UdtfsTable {
    schema: SchemaRef,
}

impl UdtfsTable {
    pub fn new() -> Self {
        Self {
            schema: Arc::new(Schema::new(vec![Field::new(
                "name",
                DataType::Utf8,
                false,
            )])),
        }
    }
}

impl Default for UdtfsTable {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TableProvider for UdtfsTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let session_state = state.state();
        let mut names = session_state
            .table_functions()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        names.sort_by_key(|name| name.to_ascii_lowercase());

        let name_array = Arc::new(StringArray::from(names)) as ArrayRef;
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), vec![name_array])?;

        let memory_source =
            MemorySourceConfig::try_new(&[vec![batch]], Arc::clone(&self.schema), None)?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(memory_source))))
    }
}

/// Reports the build identifiers of the running `spiced` and the core
/// libraries it links.
#[derive(Debug)]
pub struct BuildInfoTable {
    schema: SchemaRef,
}

impl BuildInfoTable {
    pub fn new() -> Self {
        Self {
            schema: Arc::new(Schema::new(vec![
                Field::new("vcs_sha", DataType::Utf8, false),
                Field::new("duckdb_version", DataType::Utf8, false),
                Field::new("sqlite_version", DataType::Utf8, false),
            ])),
        }
    }

    fn values() -> (String, String, String) {
        let vcs_sha = option_env!("GIT_COMMIT_SHA")
            .unwrap_or("unknown")
            .to_string();
        let duckdb_version = duckdb::version().to_string();
        let sqlite_version = rusqlite::version().to_string();
        (vcs_sha, duckdb_version, sqlite_version)
    }
}

impl Default for BuildInfoTable {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TableProvider for BuildInfoTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let (vcs_sha, duckdb_version, sqlite_version) = Self::values();

        let vcs_sha_array = Arc::new(StringArray::from(vec![Some(vcs_sha)])) as ArrayRef;
        let duckdb_version_array =
            Arc::new(StringArray::from(vec![Some(duckdb_version)])) as ArrayRef;
        let sqlite_version_array =
            Arc::new(StringArray::from(vec![Some(sqlite_version)])) as ArrayRef;

        let batch = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![vcs_sha_array, duckdb_version_array, sqlite_version_array],
        )?;

        let memory_source =
            MemorySourceConfig::try_new(&[vec![batch]], Arc::clone(&self.schema), None)?;
        Ok(Arc::new(DataSourceExec::new(Arc::new(memory_source))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn udfs_table_schema_has_expected_columns() {
        let table = UdfsTable::new();
        let names = table
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["name", "input_types"]);
    }

    #[test]
    fn udtfs_table_schema_has_expected_columns() {
        let table = UdtfsTable::new();
        let names = table
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["name"]);
    }

    #[test]
    fn build_info_table_schema_has_expected_columns() {
        let table = BuildInfoTable::new();
        let names = table
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["vcs_sha", "duckdb_version", "sqlite_version"]);
    }

    #[test]
    fn build_info_values_are_non_empty() {
        let (vcs_sha, duckdb_version, sqlite_version) = BuildInfoTable::values();
        assert!(!vcs_sha.is_empty());
        assert!(!duckdb_version.is_empty());
        assert!(!sqlite_version.is_empty());
    }

    #[tokio::test]
    async fn runtime_metadata_tables_are_queryable() {
        use datafusion::catalog::MemoryCatalogProvider;
        use datafusion::execution::SessionStateBuilder;

        let config = datafusion::prelude::SessionConfig::new()
            .with_information_schema(true)
            .with_create_default_catalog_and_schema(false);
        let mut config = config;
        config.options_mut().catalog.default_catalog = "spice".to_string();
        config.options_mut().catalog.default_schema = "public".to_string();
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .build();
        let ctx = SessionContext::new_with_state(state);
        let catalog = MemoryCatalogProvider::new();
        catalog
            .register_schema("runtime", Arc::new(datafusion::catalog::MemorySchemaProvider::new()))
            .expect("register runtime schema");
        ctx.register_catalog("spice", Arc::new(catalog))
            .expect("register spice catalog");

        register_metadata_tables(&ctx);

        for table in [UDFS_TABLE, UDTFS_TABLE, BUILD_TABLE] {
            let sql = format!("SELECT * FROM spice.runtime.{table} LIMIT 1");
            let df = ctx.sql(&sql).await.expect("query should plan");
            df.collect().await.expect("query should run");
        }
    }
}
