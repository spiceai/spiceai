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

use std::sync::Arc;

use datafusion::{
    common::{
        plan_err,
        tree_node::{TreeNode, TreeNodeRecursion},
    },
    error::DataFusionError,
    logical_expr::{DdlStatement, Expr, LogicalPlan, Statement},
};

use crate::{config::Role, datafusion::DataFusion};

// Re-export the single-source-of-truth list of write-capable extension node
// names. The `cache` crate owns this list so that both the read-only validator
// below and the SQL results-cache eligibility check in `cache` stay in lockstep
// — any write-capable extension must be non-cacheable AND blocked by read-only.
pub(super) use cache::WRITE_CAPABLE_EXTENSION_NAMES;

/// Validates that a logical plan only performs allowed operations on datasets.
///
/// Reads (SELECT queries) are allowed on all tables.
/// INSERT and DELETE operations are only allowed on datasets that are configured as writable,
/// and are not allowed on internal Spice tables.
/// UPDATE operations are only allowed on writable Cayenne catalog tables.
/// DDL operations are only allowed on catalogs configured with `access: read_write_create`,
/// and never on a sidecar (`--role sidecar`), which serves an application's reads.
/// DML (other than allowed INSERT/DELETE/UPDATE), COPY, and Statement operations are not permitted.
///
/// # Returns
/// * `Ok(())` if the plan is valid
/// * `Err(DataFusionError)` if the plan contains invalid operations, such as DDL, DML on read-only datasets,
///   or INSERT on internal datasets
pub fn validate_sql_query_operations(
    plan: &LogicalPlan,
    df: &Arc<DataFusion>,
) -> Result<(), DataFusionError> {
    let sidecar = df.role() == Role::Sidecar;
    plan.apply_with_subqueries(|node| match node {
        // Data Definition Language (DDL): CREATE / DROP TABLES / VIEWS / SCHEMAS
        LogicalPlan::Ddl(_) if sidecar => Err(sidecar_ddl_error()),
        // Spice's planner can also represent DDL as an extension node, for
        // example `CREATE TABLE ... LIKE`.
        LogicalPlan::Extension(extension)
            if sidecar && extension.node.as_any().is::<datafusion_ddl::DdlExtensionNode>() =>
        {
            Err(sidecar_ddl_error())
        }
        LogicalPlan::Ddl(ddl) => {
            validate_ddl_operation(ddl, df)
        }
        // DDL the planner builds as an extension node is authorized like any other DDL.
        LogicalPlan::Extension(extension) => extension
            .node
            .as_any()
            .downcast_ref::<datafusion_ddl::DdlExtensionNode>()
            .map_or(Ok(TreeNodeRecursion::Continue), |ddl| {
                validate_ddl_extension_operation(ddl, df)
            }),
        // Data Manipulation Language (DML): Insert / Update / Delete
        LogicalPlan::Dml(dml) => {
            df.refuse_read_replica_write(&dml.table_name)
                .map_err(|error| DataFusionError::Plan(error.to_string()))?;
            if let datafusion::logical_expr::WriteOp::Insert(op) = &dml.op {
                if op != &datafusion_expr::dml::InsertOp::Append {
                    return plan_err!("Only Append (`INSERT INTO`) operations are permitted: '{op}' is not allowed");
                }

                if super::is_spice_internal_dataset(&dml.table_name) {
                    return plan_err!(
                        "INSERT operations are not allowed on Spice system dataset '{}'.",
                        dml.table_name
                    );
                }

                // Check if attempting to write into a catalog.
                if let Some(catalog) = dml.table_name.catalog()
                    && df.is_catalog_writable(catalog)
                {
                    return Ok(TreeNodeRecursion::Continue);
                }

                // Fall back to per-table writable check
                if df.is_writable(&dml.table_name) || df.is_catalog_writable(super::SPICE_DEFAULT_CATALOG) {
                    Ok(TreeNodeRecursion::Continue)
                } else {
                    plan_err!(
                        "INSERT operations are not allowed on read-only dataset '{}'. Verify the dataset is configured with 'access: read_write' and try again.",
                        dml.table_name
                    )
                }
            } else if matches!(&dml.op, datafusion::logical_expr::WriteOp::Delete) {
                if super::is_spice_internal_dataset(&dml.table_name) {
                    return plan_err!(
                        "DELETE operations are not allowed on Spice system dataset '{}'.",
                        dml.table_name
                    );
                }

                // Check if attempting to delete from a catalog table.
                if let Some(catalog) = dml.table_name.catalog() && catalog != super::SPICE_DEFAULT_CATALOG {
                    if !df.is_catalog_writable(catalog) {
                        return plan_err!(
                            "DELETE operations are not allowed on read-only catalog table '{}'. Verify the catalog is configured with 'access: read_write' and try again.",
                            dml.table_name
                        );
                    }
                    return Ok(TreeNodeRecursion::Continue);
                }

                if df.is_writable(&dml.table_name) || df.is_catalog_writable(super::SPICE_DEFAULT_CATALOG) {
                    Ok(TreeNodeRecursion::Continue)
                } else {
                    plan_err!(
                        "DELETE operations are not allowed on read-only dataset '{}'. Verify the dataset is configured with 'access: read_write' and try again.",
                        dml.table_name
                    )
                }
            } else if matches!(&dml.op, datafusion::logical_expr::WriteOp::Update) {
                if super::is_spice_internal_dataset(&dml.table_name) {
                    return plan_err!(
                        "UPDATE operations are not allowed on Spice system dataset '{}'.",
                        dml.table_name
                    );
                }

                // Check if attempting to update a catalog table.
                if let Some(catalog) = dml.table_name.catalog() && catalog != super::SPICE_DEFAULT_CATALOG {
                    if !df.is_catalog_writable(catalog) {
                        return plan_err!(
                            "UPDATE operations are not allowed on read-only catalog table '{}'. Verify the catalog is configured with 'access: read_write' and try again.",
                            dml.table_name
                        );
                    }
                    return Ok(TreeNodeRecursion::Continue);
                }

                if df.is_writable(&dml.table_name) || df.is_catalog_writable(super::SPICE_DEFAULT_CATALOG) {
                    Ok(TreeNodeRecursion::Continue)
                } else {
                    plan_err!(
                        "UPDATE operations are not allowed on read-only dataset '{}'. Verify the dataset is configured with 'access: read_write' and try again.",
                        dml.table_name
                    )
                }
            } else { plan_err!("Operation is not allowed: {}", dml.name()) }
        }
        LogicalPlan::Copy(_) => {
            plan_err!("COPY operations are not allowed")
        }
        LogicalPlan::Statement(stmt) => {
            // Allow PREPARE, EXECUTE, and DEALLOCATE statements using enum pattern matching
            match stmt {
                Statement::Prepare(_) | Statement::Execute(_) | Statement::Deallocate(_) => {
                    Ok(TreeNodeRecursion::Continue)
                }
                _ => plan_err!("Statements are not allowed: {}", stmt.name()),
            }
        }
        _ => Ok(TreeNodeRecursion::Continue),
    })?;
    Ok(())
}

/// The error for DDL sent to a sidecar. A sidecar's catalog is its
/// application's view of data the cluster owns, so tables and schemas are
/// created and dropped on the cluster instead.
fn sidecar_ddl_error() -> DataFusionError {
    DataFusionError::Plan(
        "DDL is not allowed on a sidecar. Run CREATE and DROP statements on the Spice runtime \
         the sidecar reads from, or start Spice without `--role sidecar`."
            .to_string(),
    )
}

/// Validates DDL operations. DDL is only allowed on catalogs with `access: read_write_create`.
fn validate_ddl_operation(
    ddl: &DdlStatement,
    df: &Arc<DataFusion>,
) -> Result<TreeNodeRecursion, DataFusionError> {
    // Extract the catalog name from the DDL statement's table reference
    let catalog_name = match ddl {
        DdlStatement::CreateExternalTable(create) => create.name.catalog().map(String::from),
        DdlStatement::CreateMemoryTable(create) => create.name.catalog().map(String::from),
        DdlStatement::DropTable(drop) => drop.name.catalog().map(String::from),
        DdlStatement::CreateView(create) => create.name.catalog().map(String::from),
        DdlStatement::DropView(drop) => drop.name.catalog().map(String::from),
        // Schema-level operations - schema_name is a string that may contain catalog.schema format
        DdlStatement::CreateCatalogSchema(create) => {
            // schema_name may be in format "catalog.schema" or just "schema"
            create
                .schema_name
                .split('.')
                .next()
                .filter(|_| create.schema_name.contains('.'))
                .map(String::from)
        }
        DdlStatement::DropCatalogSchema(drop) => {
            // Extract catalog from SchemaReference if it's a full reference
            match &drop.name {
                datafusion::common::SchemaReference::Full { catalog, .. } => {
                    Some(catalog.to_string())
                }
                datafusion::common::SchemaReference::Bare { .. } => None,
            }
        }
        // Catalogs come from the Spicepod. These statements name a whole catalog, so no
        // catalog's `access` setting can allow them.
        DdlStatement::CreateExternalCatalog(_) | DdlStatement::DropCatalog(_) => {
            return plan_err!(
                "DDL operation '{}' is not allowed. Add or remove catalogs in the `catalogs` section of the Spicepod instead.",
                ddl.name()
            );
        }
        // Catalog-level operations - use the catalog name directly
        DdlStatement::CreateCatalog(_)
        | DdlStatement::CreateIndex(_)
        | DdlStatement::CreateFunction(_)
        | DdlStatement::DropFunction(_) => None,
    };

    // Check if the operation is targeting a DDL-enabled catalog
    if let Some(catalog) = catalog_name {
        if df.is_catalog_ddl_enabled(&catalog) {
            return Ok(TreeNodeRecursion::Continue);
        }
        return Err(ddl_not_allowed_on_catalog(ddl.name(), &catalog));
    }

    // No catalog specified — check if the default catalog is DDL-enabled
    if df.is_catalog_ddl_enabled(super::SPICE_DEFAULT_CATALOG) {
        return Ok(TreeNodeRecursion::Continue);
    }

    // DDL on the default catalog or without a catalog is not allowed
    plan_err!(
        "DDL operation '{}' is not allowed. DDL operations are only supported on catalogs configured with 'access: read_write_create'.",
        ddl.name()
    )
}

/// Validates DDL that Spice's planner builds as a [`datafusion_ddl::DdlExtensionNode`]
/// (such as `CREATE TABLE ... LIKE`), which names its catalog explicitly. Like any other
/// DDL, it is only allowed on catalogs with `access: read_write_create`.
fn validate_ddl_extension_operation(
    ddl: &datafusion_ddl::DdlExtensionNode,
    df: &Arc<DataFusion>,
) -> Result<TreeNodeRecursion, DataFusionError> {
    let catalog = ddl.op.catalog_name();
    if df.is_catalog_ddl_enabled(catalog) {
        Ok(TreeNodeRecursion::Continue)
    } else {
        Err(ddl_not_allowed_on_catalog(ddl.op.kind_label(), catalog))
    }
}

/// The error for DDL on a catalog that is not configured with `access: read_write_create`.
pub(super) fn ddl_not_allowed_on_catalog(operation: &str, catalog: &str) -> DataFusionError {
    DataFusionError::Plan(format!(
        "DDL operation '{operation}' is not allowed on catalog '{catalog}'. Verify the catalog is configured with 'access: read_write_create' and try again."
    ))
}

/// Strict read-only validator.
///
/// Rejects any plan containing DDL, DML, COPY, or any `LogicalPlan::Statement` node
/// (including `PREPARE` / `EXECUTE` / `DEALLOCATE`). `EXECUTE` can indirectly invoke a
/// prepared DDL/DML statement and `PREPARE` / `DEALLOCATE` mutate session state, so all
/// three are disallowed on surfaces that must guarantee read-only execution — notably
/// the built-in `sql` tool and the LLM-generated SQL path in `/v1/nsql`.
///
/// Spice's planner can also represent DDL/DML as [`LogicalPlan::Extension`] nodes
/// (for example, `DdlExtensionNode` from `datafusion-ddl`, `DmlExtensionNode` from
/// `datafusion-dml`, and the `DistributedCayenne{Insert,Update,Delete,Merge}` /
/// `CayenneMerge` distributed DML nodes). Those nodes are matched here by their
/// stable [`UserDefinedLogicalNodeCore::name`] so that write-capable plans produced
/// by Spice's custom planner cannot bypass the read-only guarantee. Any new
/// write-capable extension node type MUST be added to [`WRITE_CAPABLE_EXTENSION_NAMES`].
///
/// Each refusal is explained for `caller`: a read-only key, or a request without credentials.
///
/// # Returns
/// * `Ok(())` if the plan contains only read operations.
/// * `Err(DataFusionError)` if the plan contains any write, schema-mutating, or
///   session-mutating operation.
pub fn validate_sql_query_read_only(
    plan: &LogicalPlan,
    caller: ReadOnlyCaller,
) -> Result<(), DataFusionError> {
    plan.apply_with_subqueries(|node| match node {
        LogicalPlan::Ddl(ddl) => Err(caller.refusal(&format!("DDL operation '{}' is", ddl.name()))),
        LogicalPlan::Dml(dml) => Err(caller.refusal(&match caller {
            // Today's wording names the plan node, which a read-only key's callers match on.
            ReadOnlyCaller::Principal | ReadOnlyCaller::ReadOnlyKey => {
                format!("{} operations are", dml.name())
            }
            ReadOnlyCaller::Anonymous => format!("{} operations are", sql_statement_of(&dml.op)),
        })),
        LogicalPlan::Copy(_) => Err(caller.refusal("COPY operations are")),
        LogicalPlan::Statement(stmt) => {
            Err(caller.refusal(&format!("Statement '{}' is", stmt.name())))
        }
        LogicalPlan::Extension(ext) => {
            let name = ext.node.name();
            if WRITE_CAPABLE_EXTENSION_NAMES.contains(&name) {
                Err(caller.refusal(&format!("Write-capable extension plan '{name}' is")))
            } else {
                validate_no_code_executing_functions(node, caller)?;
                Ok(TreeNodeRecursion::Continue)
            }
        }
        _ => {
            validate_no_code_executing_functions(node, caller)?;
            Ok(TreeNodeRecursion::Continue)
        }
    })?;
    Ok(())
}

/// How every refusal [`validate_sql_query_read_only`] gives a request without credentials ends
/// the refused operation's subject.
const ANONYMOUS_READ_ONLY_MARKER: &str = "not allowed for a request without credentials";

/// Whom a read-only query is read-only for, which decides how a refused operation is explained.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadOnlyCaller {
    /// Any other principal, or the runtime's own work: one that may write, running a query
    /// that is read-only for another reason (generated SQL, a peer's read), or one without
    /// write access that is not an API key.
    Principal,
    /// A request authenticated with an API key that does not allow writes (a
    /// `runtime.auth.api-key.keys` entry without `:rw`).
    ReadOnlyKey,
    /// A request without credentials that reached Spice over the network or through a proxy,
    /// which is served read-only.
    Anonymous,
}

impl ReadOnlyCaller {
    /// The caller of `context`: a request from a client that carries no principal is
    /// anonymous; the runtime's own work is not. A request whose API key does not allow writes
    /// is a read-only key's.
    #[must_use]
    pub fn of(context: &runtime_request_context::RequestContext) -> Self {
        match runtime_auth::AuthRequestContext::auth_principal(context) {
            None if !matches!(
                context.protocol(),
                runtime_request_context::Protocol::Internal
            ) =>
            {
                Self::Anonymous
            }
            Some(principal)
                if runtime_auth::is_api_key(principal.as_ref())
                    && !runtime_auth::principal_has_write_access(principal) =>
            {
                Self::ReadOnlyKey
            }
            _ => Self::Principal,
        }
    }

    /// The refusal of `subject`, an operation the plan contains with its verb (`DELETE
    /// operations are`), for this caller.
    fn refusal(self, subject: &str) -> DataFusionError {
        match self {
            Self::Principal => {
                DataFusionError::Plan(format!("{subject} not allowed in read-only SQL context."))
            }
            Self::ReadOnlyKey => DataFusionError::Plan(format!(
                "{subject} not allowed in read-only SQL context: the request uses a read-only API key. {}",
                runtime_auth::HOW_TO_WRITE_WITH_A_KEY,
            )),
            Self::Anonymous => DataFusionError::Plan(format!(
                "{subject} {ANONYMOUS_READ_ONLY_MARKER}, which this runtime serves read-only {}. {}",
                runtime_auth::anonymous::READ_ONLY_BECAUSE,
                runtime_auth::anonymous::HOW_TO_WRITE,
            )),
        }
    }
}

/// The SQL that writes with `op`, as a caller would name the statement. A write `DataFusion`
/// adds later is named as its plan node is.
fn sql_statement_of(op: &datafusion::logical_expr::WriteOp) -> &str {
    use datafusion::logical_expr::{WriteOp, dml::InsertOp};
    match op {
        WriteOp::Insert(InsertOp::Append) => "INSERT",
        WriteOp::Insert(InsertOp::Overwrite) => "INSERT OVERWRITE",
        WriteOp::Insert(InsertOp::Replace) => "REPLACE",
        WriteOp::Delete => "DELETE",
        WriteOp::Update => "UPDATE",
        WriteOp::Ctas => "CREATE TABLE AS",
        WriteOp::Truncate => "TRUNCATE",
        WriteOp::MergeInto(_) => "MERGE",
        other => other.name(),
    }
}

fn validate_no_code_executing_functions(
    plan: &LogicalPlan,
    caller: ReadOnlyCaller,
) -> Result<(), DataFusionError> {
    for expr in plan.expressions() {
        expr.apply(|expr| {
            if let Expr::ScalarFunction(function) = expr {
                let function_name = function.func.name();
                if crate::datafusion::udf::is_code_executing_function(function_name) {
                    return Err(caller.refusal(&match caller {
                        ReadOnlyCaller::Principal => {
                            format!(
                                "Function '{function_name}' requires a read-write API key and is"
                            )
                        }
                        ReadOnlyCaller::ReadOnlyKey | ReadOnlyCaller::Anonymous => {
                            format!("Function '{function_name}' is")
                        }
                    }));
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{
        dataaccelerator::AcceleratorEngineRegistry,
        datafusion::{SPICE_RUNTIME_SCHEMA, builder::DataFusionBuilder},
        status::RuntimeStatus,
    };

    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use data_components::arrow::write::MemTable;
    use datafusion::{catalog::MemoryCatalogProvider, common::TableReference};
    use runtime_datafusion::schema_provider::SpiceSchemaProvider;
    use std::sync::Arc;
    use tokio::runtime::Handle;

    fn create_test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
        ]))
    }

    fn create_test_datafusion() -> Arc<DataFusion> {
        create_test_datafusion_with_role(Role::Server)
    }

    fn create_test_datafusion_with_role(role: Role) -> Arc<DataFusion> {
        let df = Arc::new(
            DataFusionBuilder::new(
                RuntimeStatus::new(),
                Arc::new(AcceleratorEngineRegistry::new()),
                Handle::current(),
            )
            .role(role)
            .build(),
        );

        let mem_table = Arc::new(
            MemTable::try_new(create_test_schema(), vec![]).expect("mem table should be created"),
        );

        df.ctx
            .register_table(
                "tbl_read_only",
                Arc::<data_components::arrow::write::MemTable>::clone(&mem_table),
            )
            .expect("table should be registered");

        df.ctx
            .register_table(
                "tbl_writable",
                Arc::<data_components::arrow::write::MemTable>::clone(&mem_table),
            )
            .expect("table should be registered");

        df.data_writers
            .write()
            .expect("data writers should be acquired")
            .insert("tbl_writable".into());

        let internal_table = TableReference::partial(SPICE_RUNTIME_SCHEMA, "spice_table");
        df.ctx
            .register_table(
                internal_table.clone(),
                Arc::<data_components::arrow::write::MemTable>::clone(&mem_table),
            )
            .expect("table should be registered");

        df.data_writers
            .write()
            .expect("data writers should be acquired")
            .insert(internal_table);

        df.ctx.register_catalog(
            "readonly_catalog".to_string(),
            Arc::new(MemoryCatalogProvider::new()),
        );

        df.ctx
            .catalog("readonly_catalog")
            .expect("catalog should be found")
            .register_schema("public", Arc::new(SpiceSchemaProvider::new()))
            .expect("schema should be registered");

        df.ctx
            .register_table(
                TableReference::full("readonly_catalog", "public", "test_table"),
                Arc::<data_components::arrow::write::MemTable>::clone(&mem_table),
            )
            .expect("table should be registered");

        df.ctx.register_catalog(
            "writable_catalog".to_string(),
            Arc::new(MemoryCatalogProvider::new()),
        );

        df.ctx
            .catalog("writable_catalog")
            .expect("catalog should be found")
            .register_schema("public", Arc::new(SpiceSchemaProvider::new()))
            .expect("schema should be registered");

        df.ctx
            .register_table(
                TableReference::full("writable_catalog", "public", "test_table"),
                mem_table,
            )
            .expect("table should be registered");

        // Mark writable_catalog as writable
        df.mark_catalog_writable("writable_catalog")
            .expect("catalog should be marked as writable");

        // Add a DDL-enabled catalog for testing DDL operations
        df.ctx.register_catalog(
            "ddl_enabled_catalog".to_string(),
            Arc::new(MemoryCatalogProvider::new()),
        );

        df.ctx
            .catalog("ddl_enabled_catalog")
            .expect("catalog should be found")
            .register_schema("public", Arc::new(SpiceSchemaProvider::new()))
            .expect("schema should be registered");

        // Mark ddl_enabled_catalog as DDL-enabled (which also makes it writable)
        df.mark_catalog_ddl_enabled("ddl_enabled_catalog")
            .expect("catalog should be marked as DDL-enabled");

        df
    }

    #[tokio::test]
    async fn test_validate_read_only_query_allowed() {
        let df = create_test_datafusion();

        let sql = "SELECT * FROM tbl_read_only";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_ok(), "Read-only queries should be allowed");
    }

    #[tokio::test]
    async fn test_validate_insert_on_writable_dataset() {
        let df = create_test_datafusion();

        let sql = "INSERT INTO tbl_writable VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        // INSERT should be allowed on writable dataset
        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "INSERT should be allowed on writable dataset"
        );
    }

    #[tokio::test]
    async fn test_validate_insert_on_writable_dataset_full_reference() {
        let df = create_test_datafusion();

        let sql = "INSERT INTO spice.public.tbl_writable VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        // INSERT should be allowed on writable dataset
        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "INSERT should be allowed on writable dataset with full reference"
        );
    }

    #[tokio::test]
    async fn test_validate_insert_on_readonly_dataset_blocked() {
        let df = create_test_datafusion();

        let sql = "INSERT INTO tbl_read_only VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_err(), "INSERT should fail on read-only dataset");
    }

    #[tokio::test]
    async fn test_validate_insert_on_internal_table_blocked() {
        let df = create_test_datafusion();

        let sql = "INSERT INTO runtime.spice_table VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_err(),
            "INSERT should fail on Spice internal dataset"
        );
    }

    #[tokio::test]
    async fn test_validate_update_operation_blocked() {
        let df = create_test_datafusion();

        let sql = "UPDATE tbl_read_only SET name = 'updated' WHERE id = 1";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        // UPDATE on a read-only dataset should be blocked
        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_err(),
            "UPDATE operations should be blocked on read-only datasets"
        );
    }

    #[tokio::test]
    async fn test_validate_delete_on_writable_dataset_allowed() {
        let df = create_test_datafusion();

        let sql = "DELETE FROM tbl_writable WHERE id = 1";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        // DELETE operations should be allowed on writable datasets
        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "DELETE should be allowed on writable dataset"
        );
    }

    #[tokio::test]
    async fn test_validate_delete_on_readonly_dataset_blocked() {
        let df = create_test_datafusion();

        let sql = "DELETE FROM tbl_read_only WHERE id = 1";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        // DELETE operations should be blocked on read-only datasets
        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_err(), "DELETE should fail on read-only dataset");
    }

    #[tokio::test]
    async fn test_validate_delete_on_internal_table_blocked() {
        let df = create_test_datafusion();

        let sql = "DELETE FROM runtime.spice_table WHERE id = 1";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        // DELETE operations should be blocked on internal tables
        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_err(),
            "DELETE should fail on Spice internal dataset"
        );
    }

    #[tokio::test]
    async fn test_validate_ddl_operations_blocked() {
        let df = create_test_datafusion();

        // Test CREATE TABLE
        let sql = "CREATE TABLE test_table (id INT, name VARCHAR(50))";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_err(), "CREATE TABLE should be blocked");
    }

    /// A sidecar refuses every DDL statement, even on a catalog configured with
    /// `access: read_write_create` where a server runs it. Reads and permitted
    /// writes are unaffected.
    #[tokio::test]
    async fn sidecar_refuses_ddl_on_every_catalog() {
        let server = create_test_datafusion();
        let sidecar = create_test_datafusion_with_role(Role::Sidecar);
        assert_eq!(sidecar.role(), Role::Sidecar);
        let plan = |df: &Arc<DataFusion>, sql: &'static str| {
            let df = Arc::clone(df);
            async move {
                df.ctx
                    .state()
                    .create_logical_plan(sql)
                    .await
                    .expect("plan should be created")
            }
        };
        for sql in [
            "CREATE TABLE ddl_enabled_catalog.public.new_table (id INT, name VARCHAR(50))",
            "DROP TABLE IF EXISTS ddl_enabled_catalog.public.some_table",
            "CREATE SCHEMA ddl_enabled_catalog.new_schema",
            "CREATE VIEW ddl_enabled_catalog.public.v AS SELECT 1 AS one",
        ] {
            validate_sql_query_operations(&plan(&server, sql).await, &server)
                .unwrap_or_else(|e| panic!("a server runs {sql}: {e}"));
            let error = validate_sql_query_operations(&plan(&sidecar, sql).await, &sidecar)
                .expect_err("a sidecar refuses DDL");
            assert_eq!(
                error.strip_backtrace(),
                "Error during planning: DDL is not allowed on a sidecar. Run CREATE and DROP \
                 statements on the Spice runtime the sidecar reads from, or start Spice without \
                 `--role sidecar`.",
                "{sql}"
            );
        }
        for sql in [
            "SELECT * FROM tbl_read_only",
            "INSERT INTO writable_catalog.public.test_table VALUES (1, 'a', 1.0)",
        ] {
            validate_sql_query_operations(&plan(&sidecar, sql).await, &sidecar)
                .unwrap_or_else(|e| panic!("a sidecar runs {sql}: {e}"));
        }
    }

    #[tokio::test]
    async fn test_validate_ddl_operations_allowed_on_ddl_enabled_catalog() {
        let df = create_test_datafusion();

        // Test CREATE TABLE on DDL-enabled catalog
        let sql = "CREATE TABLE ddl_enabled_catalog.public.new_table (id INT, name VARCHAR(50))";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "CREATE TABLE should be allowed on DDL-enabled catalog"
        );

        // Test DROP TABLE on DDL-enabled catalog
        let sql = "DROP TABLE IF EXISTS ddl_enabled_catalog.public.some_table";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "DROP TABLE should be allowed on DDL-enabled catalog"
        );

        // Test CREATE SCHEMA on DDL-enabled catalog
        let sql = "CREATE SCHEMA ddl_enabled_catalog.new_schema";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "CREATE SCHEMA should be allowed on DDL-enabled catalog"
        );
    }

    #[tokio::test]
    async fn test_validate_ddl_blocked_on_writable_but_not_ddl_enabled_catalog() {
        let df = create_test_datafusion();

        // Test CREATE TABLE on writable_catalog (which is only read_write, not read_write_create)
        let sql = "CREATE TABLE writable_catalog.public.new_table (id INT, name VARCHAR(50))";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_err(),
            "CREATE TABLE should be blocked on writable (but not DDL-enabled) catalog"
        );
    }

    #[tokio::test]
    async fn test_validate_copy_operations_blocked() {
        let df = create_test_datafusion();

        // Test COPY TO using the registered table
        let sql = "COPY tbl_read_only TO 'output.csv'";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_err(), "COPY operations should be blocked");
    }

    #[tokio::test]
    async fn test_validate_statement_operations_blocked() {
        let df = create_test_datafusion();

        // Test SET statement
        let sql = "SET datafusion.execution.batch_size = 1000";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_err(), "SET statements should be blocked");
    }

    #[tokio::test]
    async fn test_validate_complex_read_query_allowed() {
        let df = create_test_datafusion();

        let sql = "SELECT name, SUM(value) as total FROM tbl_read_only WHERE value > 0.0 GROUP BY name ORDER BY total DESC LIMIT 10";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_ok(), "Complex read queries should be allowed");
    }

    #[tokio::test]
    async fn test_validate_subquery_operations() {
        let df = create_test_datafusion();

        let sql =
            "SELECT * FROM tbl_writable WHERE id IN (SELECT id FROM tbl_read_only WHERE id > 5)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_ok(), "Read-only subqueries should be allowed");
    }

    async fn validate_sql(df: &Arc<DataFusion>, sql: &str) -> Result<(), DataFusionError> {
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");
        validate_sql_query_operations(&plan, df)
    }

    /// A catalog registered again under the same name, as a Spicepod reload does, keeps
    /// only the access its new configuration allows.
    #[tokio::test]
    async fn a_catalog_registered_again_keeps_only_its_new_access() {
        use crate::component::access::AccessMode;

        let df = create_test_datafusion();
        let insert = "INSERT INTO ddl_enabled_catalog.public.t VALUES (1)";
        let create = "CREATE TABLE ddl_enabled_catalog.public.new_table (id INT)";
        df.ctx
            .register_table(
                TableReference::full("ddl_enabled_catalog", "public", "t"),
                Arc::new(
                    datafusion::datasource::MemTable::try_new(
                        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)])),
                        vec![vec![]],
                    )
                    .expect("table"),
                ),
            )
            .expect("table should be registered");
        let provider = df.ctx.catalog("ddl_enabled_catalog").expect("catalog");
        validate_sql(&df, create)
            .await
            .expect("DDL is allowed with read_write_create");

        df.register_catalog(
            "ddl_enabled_catalog",
            &AccessMode::ReadWrite,
            Arc::clone(&provider),
        )
        .await
        .expect("registered again");
        validate_sql(&df, create)
            .await
            .expect_err("DDL access is withdrawn");
        validate_sql(&df, insert).await.expect("write access stays");

        df.register_catalog("ddl_enabled_catalog", &AccessMode::Read, provider)
            .await
            .expect("registered again");
        validate_sql(&df, insert)
            .await
            .expect_err("write access is withdrawn");
        assert!(!df.is_catalog_writable("ddl_enabled_catalog"));
        assert!(!df.is_catalog_ddl_enabled("ddl_enabled_catalog"));
    }

    #[tokio::test]
    async fn test_validate_insert_on_writable_catalog() {
        let df = create_test_datafusion();

        let sql = "INSERT INTO writable_catalog.public.test_table VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "INSERT should be allowed on writable catalog table"
        );
    }

    #[tokio::test]
    async fn test_validate_insert_on_readonly_catalog_blocked() {
        let df = create_test_datafusion();

        let sql = "INSERT INTO readonly_catalog.public.test_table VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_err(), "INSERT should fail on read-only catalog");
    }

    #[tokio::test]
    async fn test_validate_insert_overwrite_blocked() {
        let df = create_test_datafusion();

        let sql = "INSERT OVERWRITE tbl_writable VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(result.is_err(), "INSERT OVERWRITE should be blocked");
    }

    #[tokio::test]
    async fn test_validate_default_catalog_table_uses_dataset_rules() {
        let df = create_test_datafusion();

        // Default catalog should follow dataset writable rules, not catalog rules
        let sql = "INSERT INTO spice.public.tbl_writable VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "INSERT should be allowed on writable dataset in default catalog"
        );

        // Test read-only dataset in default catalog
        let sql = "INSERT INTO spice.public.tbl_read_only VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_err(),
            "INSERT should fail on read-only dataset in default catalog"
        );
    }

    /// `DROP CATALOG` names any catalog, a read-only one included, so DDL being allowed on
    /// the default catalog does not allow it.
    #[tokio::test]
    async fn catalog_statements_are_refused_on_a_ddl_enabled_default_catalog() {
        let df = create_test_datafusion();
        df.mark_catalog_ddl_enabled("spice")
            .expect("should mark default catalog as DDL-enabled");

        for (sql, operation) in [
            ("DROP CATALOG writable_catalog CASCADE", "DropCatalog"),
            ("DROP CATALOG IF EXISTS spice", "DropCatalog"),
            (
                "CREATE EXTERNAL CATALOG lake STORED AS iceberg LOCATION 'http://localhost'",
                "CreateExternalCatalog",
            ),
        ] {
            let plan = df
                .ctx
                .state()
                .create_logical_plan(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql} should plan: {e}"));
            let error =
                validate_sql_query_operations(&plan, &df).expect_err("the statement is refused");
            assert_eq!(
                error.strip_backtrace(),
                format!(
                    "Error during planning: DDL operation '{operation}' is not allowed. Add or \
                     remove catalogs in the `catalogs` section of the Spicepod instead."
                ),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn test_validate_ddl_on_default_catalog_when_ddl_enabled() {
        let df = create_test_datafusion();

        // Mark the default catalog as DDL-enabled (simulates Iceberg catalog override)
        df.mark_catalog_ddl_enabled("spice")
            .expect("should mark default catalog as DDL-enabled");

        // CREATE TABLE on default catalog (bare name) should be allowed
        let sql = "CREATE TABLE new_table (id INT, name VARCHAR(50))";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "CREATE TABLE should be allowed on DDL-enabled default catalog (bare name)"
        );

        // CREATE TABLE with explicit spice catalog should also work
        let sql = "CREATE TABLE spice.public.another_table (id INT, name VARCHAR(50))";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "CREATE TABLE should be allowed on DDL-enabled default catalog (explicit name)"
        );

        // DROP TABLE should also work
        let sql = "DROP TABLE IF EXISTS new_table";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "DROP TABLE should be allowed on DDL-enabled default catalog"
        );
    }

    #[tokio::test]
    async fn test_validate_dml_on_default_catalog_when_writable() {
        let df = create_test_datafusion();

        // Mark the default catalog as DDL-enabled (which also marks it writable)
        df.mark_catalog_ddl_enabled("spice")
            .expect("should mark default catalog as DDL-enabled");

        // Register a test table to INSERT into
        let mem_table = Arc::new(
            MemTable::try_new(create_test_schema(), vec![]).expect("mem table should be created"),
        );
        df.ctx
            .register_table("catalog_table", mem_table)
            .expect("table should be registered");

        // INSERT on a catalog-managed table (not individually marked writable) should work
        // because the default catalog is writable
        let sql = "INSERT INTO catalog_table VALUES (1, 'foo', 42.0)";
        let plan = df
            .ctx
            .state()
            .create_logical_plan(sql)
            .await
            .expect("plan should be created");

        let result = validate_sql_query_operations(&plan, &df);
        assert!(
            result.is_ok(),
            "INSERT should be allowed on table in writable default catalog"
        );
    }

    /// [`validate_sql_query_read_only`] must allow SELECT but reject every class of
    /// write/schema-mutating plan, independent of per-catalog writability. This is the
    /// contract that the built-in `sql` tool and `/v1/nsql` rely on to contain
    /// LLM-generated SQL.
    #[tokio::test]
    async fn test_read_only_validator_allows_select() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan("SELECT * FROM tbl_writable")
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect("SELECT must be allowed in read-only context");
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_insert_on_writable_dataset() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan("INSERT INTO tbl_writable VALUES (1, 'foo', 42.0)")
            .await
            .expect("plan should be created");

        let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("INSERT must be rejected in read-only context");
        assert!(
            err.to_string().contains("read-only"),
            "error should cite read-only context, got: {err}"
        );
    }

    /// A request without credentials is told which statement was refused, why, and how to get
    /// write access. A read-only key's refusal keeps the plan node's name, which its callers
    /// match on, and adds why and how to get write access.
    #[tokio::test]
    async fn read_only_refusals_name_the_statement_for_a_request_without_credentials() {
        let df = create_test_datafusion();
        let because_and_how = "which this runtime serves read-only because it reached Spice over the network or through a proxy and `runtime.auth` is not configured. Configure `runtime.auth` with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`) and send it with the request. See https://spiceai.org/docs/api/auth";

        for (sql, statement) in [
            ("INSERT INTO tbl_writable VALUES (1, 'foo', 42.0)", "INSERT"),
            ("DELETE FROM tbl_writable WHERE id = 1", "DELETE"),
            (
                "UPDATE tbl_writable SET name = 'bar' WHERE id = 1",
                "UPDATE",
            ),
        ] {
            let plan = df
                .ctx
                .state()
                .create_logical_plan(sql)
                .await
                .expect("plan should be created");
            let LogicalPlan::Dml(dml) = &plan else {
                panic!("{sql} plans as DML: {plan}");
            };
            let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::Anonymous)
                .expect_err("a write is refused to a request without credentials");
            assert_eq!(
                err.to_string(),
                format!(
                    "Error during planning: {statement} operations are not allowed for a request without credentials, {because_and_how}"
                ),
                "{sql}"
            );
            let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::ReadOnlyKey)
                .expect_err("a write is refused to a read-only key");
            assert_eq!(
                err.to_string(),
                format!(
                    "Error during planning: {} operations are not allowed in read-only SQL context: the request uses a read-only API key. Retry with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`). See https://spiceai.org/docs/api/auth",
                    dml.name()
                ),
                "{sql}"
            );
            let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
                .expect_err("a write is refused in a query that is read-only for another reason");
            assert_eq!(
                err.to_string(),
                format!(
                    "Error during planning: {} operations are not allowed in read-only SQL context.",
                    dml.name()
                ),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_code_executing_function() {
        use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
        use datafusion::scalar::ScalarValue;

        let df = create_test_datafusion();
        let function_name = "code_exec_test_fn";
        let _cleanup = scopeguard::guard(function_name, |name| {
            crate::datafusion::udf::remove_code_executing_function(name);
        });

        let udf = create_udf(
            function_name,
            vec![],
            DataType::Utf8,
            Volatility::Volatile,
            Arc::new(|_| {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                    "ok".to_string(),
                ))))
            }),
        );
        df.ctx.register_udf(udf);
        crate::datafusion::udf::add_code_executing_function(function_name);

        let plan = df
            .ctx
            .state()
            .create_logical_plan("SELECT code_exec_test_fn()")
            .await
            .expect("plan should be created");

        let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("code-executing functions must be rejected");
        assert_eq!(
            err.to_string(),
            "Error during planning: Function 'code_exec_test_fn' requires a read-write API key and is not allowed in read-only SQL context."
        );
        let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::ReadOnlyKey)
            .expect_err("code-executing functions must be rejected for a read-only key");
        assert_eq!(
            err.to_string(),
            "Error during planning: Function 'code_exec_test_fn' is not allowed in read-only SQL context: the request uses a read-only API key. Retry with a read-write API key (a `runtime.auth.api-key.keys` entry ending in `:rw`). See https://spiceai.org/docs/api/auth"
        );
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_delete_on_writable_dataset() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan("DELETE FROM tbl_writable WHERE id = 1")
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("DELETE must be rejected in read-only context");
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_update_on_writable_dataset() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan("UPDATE tbl_writable SET name = 'bar' WHERE id = 1")
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("UPDATE must be rejected in read-only context");
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_insert_on_writable_catalog() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan(
                "INSERT INTO writable_catalog.public.test_table VALUES (1, 'foo', 42.0)",
            )
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("INSERT into a writable catalog must be rejected in read-only context");
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_ddl() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan("DROP TABLE IF EXISTS tbl_writable")
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("DDL must be rejected in read-only context");
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_copy() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan("COPY tbl_writable TO '/tmp/out.parquet'")
            .await
            .expect("plan should be created");

        let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("COPY must be rejected in read-only context");
        assert!(
            err.to_string().contains("COPY"),
            "error should cite COPY, got: {err}"
        );
    }

    /// `PREPARE` mutates session state and the prepared statement could later be
    /// `EXECUTE`d to run DDL/DML. The strict read-only validator must reject it.
    #[tokio::test]
    async fn test_read_only_validator_rejects_prepare() {
        let df = create_test_datafusion();

        let plan = df
            .ctx
            .state()
            .create_logical_plan("PREPARE my_plan AS SELECT * FROM tbl_writable")
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("PREPARE must be rejected in read-only context");
    }

    /// `EXECUTE` can invoke a prepared DDL/DML statement and must therefore be
    /// rejected by the strict read-only validator.
    #[tokio::test]
    async fn test_read_only_validator_rejects_execute() {
        let df = create_test_datafusion();

        // PREPARE first to get a prepared plan on the session, then verify EXECUTE
        // is rejected. PREPARE itself is also rejected, so run it through the
        // non-strict path by bypassing the validator.
        df.ctx
            .sql("PREPARE my_plan AS SELECT 1")
            .await
            .expect("prepare should succeed");

        let plan = df
            .ctx
            .state()
            .create_logical_plan("EXECUTE my_plan")
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("EXECUTE must be rejected in read-only context");
    }

    #[tokio::test]
    async fn test_read_only_validator_rejects_deallocate() {
        let df = create_test_datafusion();

        df.ctx
            .sql("PREPARE my_plan AS SELECT 1")
            .await
            .expect("prepare should succeed");

        let plan = df
            .ctx
            .state()
            .create_logical_plan("DEALLOCATE my_plan")
            .await
            .expect("plan should be created");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("DEALLOCATE must be rejected in read-only context");
    }

    /// Spice's custom planner represents DDL/DML as [`LogicalPlan::Extension`]
    /// nodes (e.g. `DdlExtensionNode`, `DmlExtensionNode`, `DistributedCayenne*Node`).
    /// The strict read-only validator must reject those by
    /// [`UserDefinedLogicalNodeCore::name`] so a write-capable plan cannot
    /// bypass the check by being wrapped in an extension node.
    ///
    /// Constructing a real `DmlExtensionNode` requires a full catalog-handler
    /// wiring, so this test uses a minimal stub extension node whose `.name()`
    /// matches one of the names in [`WRITE_CAPABLE_EXTENSION_NAMES`] to
    /// exercise the name-based deny directly.
    #[tokio::test]
    async fn test_read_only_validator_rejects_write_capable_extension_node() {
        use datafusion::{
            common::{DFSchema, DFSchemaRef},
            logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore},
        };
        use std::cmp::Ordering;
        use std::fmt;

        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        struct StubWriteExtension {
            schema: DFSchemaRef,
            name: &'static str,
        }

        impl PartialOrd for StubWriteExtension {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                self.name.partial_cmp(other.name)
            }
        }

        impl UserDefinedLogicalNodeCore for StubWriteExtension {
            fn name(&self) -> &'static str {
                self.name
            }
            fn inputs(&self) -> Vec<&LogicalPlan> {
                vec![]
            }
            fn schema(&self) -> &DFSchemaRef {
                &self.schema
            }
            fn expressions(&self) -> Vec<Expr> {
                vec![]
            }
            fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "StubWriteExtension({})", self.name)
            }
            fn with_exprs_and_inputs(
                &self,
                _exprs: Vec<Expr>,
                _inputs: Vec<LogicalPlan>,
            ) -> Result<Self, DataFusionError> {
                Ok(self.clone())
            }
        }

        let schema: DFSchemaRef = Arc::new(DFSchema::empty());

        for banned_name in super::WRITE_CAPABLE_EXTENSION_NAMES {
            let plan = LogicalPlan::Extension(Extension {
                node: Arc::new(StubWriteExtension {
                    schema: Arc::clone(&schema),
                    name: banned_name,
                }),
            });
            let err = validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
                .err()
                .unwrap_or_else(|| {
                    panic!("extension '{banned_name}' must be rejected in read-only context")
                });
            let err_msg = err.to_string();
            assert!(
                err_msg.contains(banned_name) && err_msg.contains("read-only"),
                "error should cite '{banned_name}' and read-only, got: {err}"
            );
        }

        // A benign (non-write) extension name must still be allowed so
        // read-only optimizer extensions such as `IndexTableScanNode` are not
        // blocked.
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(StubWriteExtension {
                schema,
                name: "IndexTableScanNode",
            }),
        });
        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect("non-write extension must be allowed in read-only context");
    }

    /// Integration check: DDL/DML produced through Spice's planner wrapper
    /// ([`DataFusion::create_logical_plan`]) — rather than `DataFusion`'s raw
    /// planner — must still be rejected. This covers the statement-level
    /// rewrites (`plan_distributed_dml`, `plan_create_table`, etc.) that can
    /// emit `LogicalPlan::Extension` instead of `LogicalPlan::{Ddl,Dml}`.
    #[tokio::test]
    async fn test_read_only_validator_rejects_dml_via_spice_planner() {
        let df = create_test_datafusion();
        let session = df.ctx.state();

        // INSERT is dispatched through Spice's `plan_distributed_dml`. Without a
        // distributed cluster it returns a standard `LogicalPlan::Dml`, still
        // covered by the read-only arm — but this exercises the Spice wrapper
        // rather than `SessionState::create_logical_plan` directly.
        let (plan, _) = df
            .create_logical_plan(
                &session,
                "INSERT INTO tbl_writable VALUES (1, 'foo', 42.0)",
                None,
            )
            .await
            .expect("plan should be created via Spice planner");

        validate_sql_query_read_only(&plan, ReadOnlyCaller::Principal)
            .expect_err("INSERT via Spice planner must be rejected in read-only context");
    }
}
