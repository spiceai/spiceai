/*
Copyright 2026, Spice AI, Inc.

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

//! [`IcebergDdlHandler`] — [`CatalogDdlHandler`] implementation for Iceberg catalogs.

use std::sync::{Arc, Weak};

use data_components::iceberg::provider::IcebergCatalogProvider;
use datafusion::catalog::CatalogProviderList;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_ddl::{CatalogDdlHandler, CreateSchemaParams, CreateTableParams, DropTableParams};

use super::SharedDataFusionRef;
use super::composed_catalog_to_iceberg;
use super::physical_plans::{
    IcebergCreateSchemaExec, IcebergCreateTableExec, IcebergDropTableExec,
};

/// Iceberg DDL handler.
///
/// Detects Iceberg catalogs (direct or via `ComposedCatalogProvider`).
/// Holds a lazily-initialised [`SharedDataFusionRef`] for registering accelerated
/// tables after creation — populated by [`DataFusion::set_self_ref`] after the
/// `DataFusion` struct is wrapped in an `Arc`.
#[derive(Debug, Clone)]
pub struct IcebergDdlHandler {
    datafusion_ref: SharedDataFusionRef,
}

impl IcebergDdlHandler {
    #[must_use]
    pub fn new(datafusion_ref: SharedDataFusionRef) -> Self {
        Self { datafusion_ref }
    }

    fn datafusion_weak(&self) -> Weak<crate::datafusion::DataFusion> {
        self.datafusion_ref.get().cloned().unwrap_or_default()
    }

    fn get_iceberg_catalog(
        catalog_name: &str,
        catalog_list: &Arc<dyn CatalogProviderList>,
    ) -> Option<Arc<dyn iceberg::Catalog>> {
        let df_catalog = catalog_list.catalog(catalog_name)?;
        if let Some(p) = df_catalog.downcast_ref::<IcebergCatalogProvider>() {
            return Some(Arc::clone(p.catalog()));
        }
        composed_catalog_to_iceberg(df_catalog.as_ref())
    }
}

impl CatalogDdlHandler for IcebergDdlHandler {
    fn name(&self) -> &'static str {
        "iceberg"
    }

    fn is_target_catalog(
        &self,
        catalog_name: &str,
        catalog_list: &Arc<dyn CatalogProviderList>,
    ) -> bool {
        Self::get_iceberg_catalog(catalog_name, catalog_list).is_some()
    }

    fn create_table_exec(
        &self,
        params: CreateTableParams,
        catalog_list: Arc<dyn CatalogProviderList>,
        _session_state: &SessionState,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !params.extension.cluster_by.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "Failed to create table '{}.{}.{}' (iceberg): `CLUSTER BY` is supported only for Cayenne catalogs. Remove `CLUSTER BY`, or create the table in a Cayenne catalog. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                params.catalog_name, params.schema_name, params.table_name
            )));
        }
        let iceberg_catalog = Self::get_iceberg_catalog(&params.catalog_name, &catalog_list)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Catalog '{}' is not an Iceberg catalog",
                    params.catalog_name
                ))
            })?;
        let namespace = iceberg::NamespaceIdent::new(params.schema_name.clone());
        let dataset_options = params.extension.dataset.clone();
        let acceleration = params.extension.acceleration.clone();
        let partition_expr_sql = params.extension.partition_by.map(|e| e.to_string());

        Ok(Arc::new(IcebergCreateTableExec::new(
            iceberg_catalog,
            namespace,
            params.table_name,
            params.arrow_schema,
            params.if_not_exists,
            params.or_replace,
            params.catalog_name,
            params.schema_name,
            catalog_list,
            acceleration,
            dataset_options,
            partition_expr_sql,
            self.datafusion_weak(),
        )))
    }

    fn create_table_as_exec(
        &self,
        params: CreateTableParams,
        query: Arc<dyn ExecutionPlan>,
        catalog_list: Arc<dyn CatalogProviderList>,
        session_state: &SessionState,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        // On a scheduler, `INSERT` into an accelerated table forwards the rows to the
        // executors' accelerations. The append here would not.
        let accelerated = params
            .extension
            .acceleration
            .as_ref()
            .is_some_and(|acceleration| acceleration.enabled);
        let on_scheduler = self.datafusion_weak().upgrade().is_some_and(|datafusion| {
            matches!(
                datafusion.cluster_config.effective_role(),
                Some(crate::config::ClusterRole::Scheduler)
            )
        });
        if accelerated && on_scheduler {
            return Err(DataFusionError::Plan(format!(
                "Failed to create table '{}.{}.{}' (iceberg): CREATE TABLE ... AS SELECT with acceleration is not supported on a cluster scheduler. Create the table with CREATE TABLE, then load it with INSERT INTO ... SELECT.",
                params.catalog_name, params.schema_name, params.table_name
            )));
        }
        datafusion_ddl::plan_create_table_as(self, params, query, catalog_list, session_state)
    }

    fn drop_table_exec(
        &self,
        params: DropTableParams,
        catalog_list: Arc<dyn CatalogProviderList>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let iceberg_catalog = Self::get_iceberg_catalog(&params.catalog_name, &catalog_list)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Catalog '{}' is not an Iceberg catalog",
                    params.catalog_name
                ))
            })?;
        let namespace = iceberg::NamespaceIdent::new(params.schema_name.clone());
        Ok(Arc::new(IcebergDropTableExec::new(
            iceberg_catalog,
            namespace,
            params.table_name,
            params.if_exists,
            params.catalog_name,
            params.schema_name,
            catalog_list,
            self.datafusion_weak(),
        )))
    }

    fn create_schema_exec(
        &self,
        params: CreateSchemaParams,
        catalog_list: Arc<dyn CatalogProviderList>,
        _session_state: &SessionState,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let iceberg_catalog = Self::get_iceberg_catalog(&params.catalog_name, &catalog_list)
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Catalog '{}' is not an Iceberg catalog",
                    params.catalog_name
                ))
            })?;
        let namespace = iceberg::NamespaceIdent::new(params.schema_name.clone());
        Ok(Arc::new(IcebergCreateSchemaExec::new(
            iceberg_catalog,
            namespace,
            params.if_not_exists,
            params.catalog_name,
            params.schema_name,
            catalog_list,
            self.datafusion_weak(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::{Arc, RwLock};

    use arrow::array::{AsArray as _, RecordBatch};
    use arrow::datatypes::Int64Type;
    use data_components::catalog_filter::TableSelector;
    use data_components::iceberg::provider::IcebergCatalogProvider;
    use datafusion::error::Result as DFResult;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_ddl::{DdlAnalyzerRule, DdlExtensionPlanner, new_shared_store};
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
    use runtime_datafusion::extension::ExtensionPlanQueryPlanner;

    use super::IcebergDdlHandler;
    use crate::datafusion::iceberg_ddl::new_shared_datafusion_ref;

    /// A session whose `lake` catalog is `catalog`, with DDL enabled while
    /// `ddl_enabled_catalogs` lives.
    async fn session_with_iceberg_catalog(
        catalog: Arc<dyn Catalog>,
        ddl_enabled_catalogs: &Arc<RwLock<HashSet<String>>>,
    ) -> SessionContext {
        let provider =
            IcebergCatalogProvider::try_new(catalog, None, &TableSelector::new(None, None), None)
                .await
                .expect("catalog provider");
        let ctx = SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_default_features()
                .with_query_planner(Arc::new(
                    ExtensionPlanQueryPlanner::from_extension_planners(vec![Arc::new(
                        DdlExtensionPlanner,
                    )]),
                ))
                .build(),
        );
        ctx.register_catalog("lake", Arc::new(provider));
        ctx.add_analyzer_rule(Arc::new(DdlAnalyzerRule::new(
            ctx.state().catalog_list(),
            ddl_enabled_catalogs,
            new_shared_store("spice", "public"),
            Arc::new(IcebergDdlHandler::new(new_shared_datafusion_ref())),
            "public",
            "spice",
        )));
        ctx
    }

    /// An in-memory Iceberg catalog over a temporary warehouse, with namespace `demo`.
    async fn memory_catalog() -> (tempfile::TempDir, Arc<dyn Catalog>) {
        let warehouse = tempfile::tempdir().expect("temp dir");
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    format!("file://{}", warehouse.path().display()),
                )]),
            )
            .await
            .expect("memory catalog");
        catalog
            .create_namespace(&NamespaceIdent::new("demo".to_string()), HashMap::new())
            .await
            .expect("namespace");
        (warehouse, Arc::new(catalog))
    }

    fn demo_table(name: &str) -> TableIdent {
        TableIdent::new(NamespaceIdent::new("demo".to_string()), name.to_string())
    }

    /// Plans and runs `sql` the way the runtime does: the logical plan goes through the
    /// analyzer and physical planner, not `SessionContext`'s own DDL handling.
    async fn try_run(ctx: &SessionContext, sql: &str) -> DFResult<Vec<RecordBatch>> {
        let state = ctx.state();
        let plan = state.create_logical_plan(sql).await?;
        let physical = state.create_physical_plan(&plan).await?;
        collect(physical, state.task_ctx()).await
    }

    async fn run(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
        try_run(ctx, sql).await.expect("statement runs")
    }

    async fn count(ctx: &SessionContext, table: &str) -> i64 {
        let batches = run(ctx, &format!("SELECT count(*) FROM {table}")).await;
        batches[0].column(0).as_primitive::<Int64Type>().value(0)
    }

    #[tokio::test]
    async fn create_table_as_select_writes_the_query_rows() {
        let (_warehouse, catalog) = memory_catalog().await;
        let ddl_enabled_catalogs = Arc::new(RwLock::new(HashSet::from(["lake".to_string()])));
        let ctx = session_with_iceberg_catalog(Arc::clone(&catalog), &ddl_enabled_catalogs).await;

        run(
            &ctx,
            "CREATE TABLE lake.demo.t AS \
             SELECT id, CAST(id AS VARCHAR) AS label, \
             CAST('2024-01-01T00:00:00' AS TIMESTAMP) AS loaded_at \
             FROM (VALUES (1), (2), (3)) AS v(id)",
        )
        .await;

        let table = catalog
            .load_table(&demo_table("t"))
            .await
            .expect("the table is in the Iceberg catalog");
        assert!(
            table.metadata().current_snapshot().is_some(),
            "the rows are committed to the Iceberg table"
        );
        let labels = run(&ctx, "SELECT label FROM lake.demo.t ORDER BY id").await;
        let labels: Vec<Option<String>> = labels
            .iter()
            .flat_map(|batch| {
                arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Utf8)
                    .expect("label is a string")
                    .as_string::<i32>()
                    .iter()
                    .map(|label| label.map(str::to_string))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            labels,
            vec![
                Some("1".to_string()),
                Some("2".to_string()),
                Some("3".to_string())
            ]
        );
    }

    #[tokio::test]
    async fn create_table_as_if_not_exists_writes_no_rows_into_an_existing_table() {
        let (_warehouse, catalog) = memory_catalog().await;
        let ddl_enabled_catalogs = Arc::new(RwLock::new(HashSet::from(["lake".to_string()])));
        let ctx = session_with_iceberg_catalog(Arc::clone(&catalog), &ddl_enabled_catalogs).await;
        run(
            &ctx,
            "CREATE TABLE lake.demo.t AS SELECT * FROM (VALUES (1), (2)) AS v(id)",
        )
        .await;

        run(
            &ctx,
            "CREATE TABLE IF NOT EXISTS lake.demo.t AS SELECT * FROM (VALUES (3)) AS v(id)",
        )
        .await;

        assert_eq!(count(&ctx, "lake.demo.t").await, 2);
    }

    #[tokio::test]
    async fn create_table_as_drops_the_new_table_when_its_rows_fail() {
        let (_warehouse, catalog) = memory_catalog().await;
        let ddl_enabled_catalogs = Arc::new(RwLock::new(HashSet::from(["lake".to_string()])));
        let ctx = session_with_iceberg_catalog(Arc::clone(&catalog), &ddl_enabled_catalogs).await;

        let result = try_run(
            &ctx,
            "CREATE TABLE lake.demo.t AS \
             SELECT id / zero AS q FROM (VALUES (1, 0)) AS v(id, zero)",
        )
        .await;

        let error = result.expect_err("dividing by zero fails the statement");
        assert!(
            error.to_string().contains("Divide by zero"),
            "unexpected error: {error}"
        );
        assert!(
            !catalog
                .table_exists(&demo_table("t"))
                .await
                .expect("the catalog answers"),
            "the new table is dropped"
        );
    }
}
