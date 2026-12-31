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

//! `CREATE` and `DROP` statements for the tables and schemas of a `DuckLake` catalog.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use data_components::ducklake::provider::{
    DdlLock, DuckLakeCatalogProvider, Error as ProviderError,
};
use datafusion::catalog::{CatalogProvider, CatalogProviderList};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, SchemaReference};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::{CreateCatalogSchema, DdlStatement, EmptyRelation, LogicalPlan};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::sql::parser::Statement as ParsedStatement;
use datafusion::sql::sqlparser::ast::{
    ArrayElemTypeDef, ColumnOption, CreateTable, DataType as SqlType, ExactNumberInfo, ObjectType,
    SchemaName, Statement as SqlStatement, TimezoneInfo,
};
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use datafusion_ddl::{
    CatalogDdlHandler, CreateSchemaParams, CreateTableParams, DropSchemaParams, DropTableParams,
    ddl_output_schema, parse_qualified_schema_name,
};

use runtime_datafusion::url_table::DynamicUrlCatalogProvider;

use super::SPICE_DEFAULT_CATALOG;
use super::composed_catalog::ComposedCatalogProvider;
use super::iceberg_ddl::SharedDataFusionRef;
use crate::catalogconnector::RefreshingCatalogProvider;
use crate::config::ClusterRole;

/// The `DuckLake` provider behind the runtime's catalog wrappers.
fn ducklake_provider(provider: &dyn CatalogProvider) -> Option<&DuckLakeCatalogProvider> {
    if let Some(ducklake) = provider.downcast_ref::<DuckLakeCatalogProvider>() {
        return Some(ducklake);
    }
    if let Some(refreshing) = provider.downcast_ref::<RefreshingCatalogProvider>() {
        return ducklake_provider(refreshing.inner_catalog());
    }
    if let Some(with_urls) = provider.downcast_ref::<DynamicUrlCatalogProvider>() {
        return ducklake_provider(with_urls.inner().as_ref());
    }
    provider
        .downcast_ref::<ComposedCatalogProvider>()
        .and_then(|composed| ducklake_provider(composed.external().as_ref()))
}

/// Whether Spice keeps tables of its own in schemas of `provider`.
fn has_internal_schemas(provider: &dyn CatalogProvider) -> bool {
    match provider.downcast_ref::<DynamicUrlCatalogProvider>() {
        Some(with_urls) => has_internal_schemas(with_urls.inner().as_ref()),
        None => provider.downcast_ref::<ComposedCatalogProvider>().is_some(),
    }
}

/// Whether `plan` is, or holds, a `CREATE` or `DROP` statement on a `DuckLake` catalog.
pub(super) fn changes_ducklake(plan: &LogicalPlan, catalog_list: &dyn CatalogProviderList) -> bool {
    let changes = |plan: &LogicalPlan| {
        let LogicalPlan::Ddl(ddl) = plan else {
            return false;
        };
        let catalog = match ddl {
            DdlStatement::CreateMemoryTable(create) => create.name.catalog().map(str::to_string),
            DdlStatement::DropTable(drop) => drop.name.catalog().map(str::to_string),
            DdlStatement::CreateCatalogSchema(create) => {
                Some(parse_qualified_schema_name(&create.schema_name, SPICE_DEFAULT_CATALOG).0)
            }
            DdlStatement::DropCatalogSchema(drop) => match &drop.name {
                SchemaReference::Full { catalog, .. } => Some(catalog.to_string()),
                SchemaReference::Bare { .. } => None,
            },
            _ => return false,
        };
        catalog_list
            .catalog(catalog.as_deref().unwrap_or(SPICE_DEFAULT_CATALOG))
            .is_some_and(|catalog| ducklake_provider(catalog.as_ref()).is_some())
    };
    changes(plan)
        || plan
            .inputs()
            .into_iter()
            .any(|input| changes_ducklake(input, catalog_list))
}

/// The name in a `CREATE SCHEMA` statement, in the case it is written in.
pub(super) fn created_schema_name(statement: &ParsedStatement) -> Option<String> {
    let ParsedStatement::Statement(statement) = statement else {
        return None;
    };
    let SqlStatement::CreateSchema {
        schema_name: SchemaName::Simple(name),
        ..
    } = statement.as_ref()
    else {
        return None;
    };
    let parts: Option<Vec<&str>> = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
        .collect();
    Some(parts?.join("."))
}

/// `plan` with the schema named `name`, if it creates one in a `DuckLake` catalog. `DataFusion`
/// always lowercases that name, but keeps the case of the schema in `CREATE TABLE` and `DROP`.
/// A catalog in another case than its own is not found then, as in every other statement.
pub(super) fn with_schema_name(
    plan: LogicalPlan,
    name: Option<String>,
    catalog_list: &dyn CatalogProviderList,
) -> LogicalPlan {
    let (LogicalPlan::Ddl(DdlStatement::CreateCatalogSchema(create)), Some(schema_name)) =
        (&plan, name)
    else {
        return plan;
    };
    let named = LogicalPlan::Ddl(DdlStatement::CreateCatalogSchema(CreateCatalogSchema {
        schema_name,
        ..create.clone()
    }));
    if changes_ducklake(&named, catalog_list) || changes_ducklake(&plan, catalog_list) {
        named
    } else {
        plan
    }
}

/// The first clause of a `CREATE` or `DROP` that a `DuckLake` catalog does not run and that is
/// not in the plan. [`with_declared_columns`] checks the other clauses of a `CREATE TABLE`.
/// `DataFusion` leaves these out of the plan, so a `CLONE` would create an empty schema, and a
/// `DROP TABLE ... CASCADE` would leave the views that read the table.
pub(super) fn unsupported_statement_clause(
    statement: &SqlStatement,
    sql: &str,
    dialect: &str,
) -> Option<String> {
    let clauses = match statement {
        SqlStatement::CreateSchema {
            schema_name,
            or_replace,
            if_not_exists: _,
            with,
            options,
            default_collate_spec,
            clone,
        } => {
            let prefix = words_before(sql, dialect, Keyword::SCHEMA, |keyword| {
                !matches!(keyword, Keyword::CREATE | Keyword::OR | Keyword::REPLACE)
            });
            if let Some(prefix) = prefix {
                return Some(format!("`{prefix}`"));
            }
            // The plan holds the name as one text, in which `"rw.made"` is schema `made` of `rw`,
            // and `rw.one.two` is schema `one.two`.
            if let SchemaName::Simple(name) = schema_name
                && name.0.len() > 2
            {
                return Some("a schema name of more than two parts".to_string());
            }
            if let SchemaName::Simple(name) = schema_name
                && name.0.iter().any(|part| {
                    part.as_ident()
                        .is_none_or(|ident| ident.value.contains('.'))
                })
            {
                return Some("a dot inside a quoted name".to_string());
            }
            vec![
                (*or_replace, "`OR REPLACE`"),
                (clone.is_some(), "`CLONE`"),
                (with.is_some(), "`WITH (...)`"),
                (options.is_some(), "`OPTIONS (...)`"),
                (default_collate_spec.is_some(), "`DEFAULT COLLATE`"),
                (
                    !matches!(schema_name, SchemaName::Simple(_)),
                    "`AUTHORIZATION`",
                ),
            ]
        }
        SqlStatement::CreateTable(_) => {
            return words_before(sql, dialect, Keyword::TABLE, |keyword| {
                !matches!(keyword, Keyword::CREATE | Keyword::OR | Keyword::REPLACE)
            })
            .map(|words| match words.as_str() {
                "ALTER" => "`OR ALTER`".to_string(),
                words => format!("`{words}`"),
            });
        }
        SqlStatement::Drop {
            object_type,
            if_exists: _,
            names: _,
            cascade,
            // What `DuckDB` does without the word.
            restrict: _,
            purge,
            temporary,
            table,
        } => vec![
            // The handler refuses the `CASCADE` of a schema, and says what to do instead.
            (*cascade && *object_type == ObjectType::Table, "`CASCADE`"),
            (*purge, "`PURGE`"),
            (*temporary, "`TEMPORARY`"),
            (table.is_some(), "`ON`"),
        ],
        _ => return None,
    };
    clauses
        .into_iter()
        .find_map(|(present, clause)| present.then(|| clause.to_string()))
}

/// The words of `sql` before `object` whose keyword is `unread`, such as the `TEMPORARY` of a
/// `CREATE SCHEMA`: the parser accepts them and leaves them out of the statement.
fn words_before(
    sql: &str,
    dialect: &str,
    object: Keyword,
    unread: impl Fn(Keyword) -> bool,
) -> Option<String> {
    let Some(tokens) = dialect_from_str(dialect)
        .and_then(|dialect| Tokenizer::new(dialect.as_ref(), sql).tokenize().ok())
    else {
        return Some("CREATE".to_string());
    };
    let words: Vec<&str> = tokens
        .iter()
        .filter_map(|token| match token {
            Token::Word(word) => Some(word),
            _ => None,
        })
        .take_while(|word| word.keyword != object)
        .filter(|word| unread(word.keyword))
        .map(|word| word.value.as_str())
        .collect();
    (!words.is_empty()).then(|| words.join(" ").to_uppercase())
}

/// # Errors
/// Returns an error if `plan` changes a `DuckLake` catalog and has `clause`, or is only part of
/// another statement: a `PREPARE` runs when parameters are bound to it, and an `EXPLAIN ANALYZE`
/// runs what it explains.
pub(super) fn refuse_unsupported(
    plan: &LogicalPlan,
    clause: Option<&str>,
    catalog_list: &dyn CatalogProviderList,
) -> DFResult<()> {
    if !changes_ducklake(plan, catalog_list) {
        return Ok(());
    }
    let (action, target) = match plan {
        LogicalPlan::Ddl(DdlStatement::CreateCatalogSchema(create)) => {
            ("create", format!("schema '{}'", create.schema_name))
        }
        LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create)) => {
            ("create", format!("table '{}'", create.name))
        }
        LogicalPlan::Ddl(DdlStatement::DropCatalogSchema(drop)) => {
            ("drop", format!("schema '{}'", drop.name))
        }
        LogicalPlan::Ddl(DdlStatement::DropTable(drop)) => {
            ("drop", format!("table '{}'", drop.name))
        }
        LogicalPlan::Ddl(_) => return Ok(()),
        LogicalPlan::Statement(_) => {
            return Err(DataFusionError::Plan(PREPARED.to_string()));
        }
        _ => {
            return Err(DataFusionError::Plan(
                "CREATE and DROP in a DuckLake catalog cannot be explained. Run the statement itself."
                    .to_string(),
            ));
        }
    };
    match clause {
        Some(clause) => Err(DataFusionError::Plan(message(
            action,
            &target,
            &not_supported(clause),
        ))),
        None => Ok(()),
    }
}

/// # Errors
/// Returns an error if the prepared statement `plan` changes a `DuckLake` catalog.
pub(super) fn refuse_prepared(
    plan: &LogicalPlan,
    catalog_list: &dyn CatalogProviderList,
) -> DFResult<()> {
    if changes_ducklake(plan, catalog_list) {
        return Err(DataFusionError::Plan(PREPARED.to_string()));
    }
    Ok(())
}

pub(super) const PREPARED: &str =
    "CREATE and DROP in a DuckLake catalog cannot be prepared. Run the statement itself.";

/// Schema metadata set by [`with_declared_columns`]. The handler creates no table without it,
/// so a `CREATE TABLE` that reaches it another way, as `PREPARE` does, loses no clause.
const DECLARED_COLUMNS: &str = "spice.ducklake.declared_columns";

/// `plan`, with the time columns of a `CREATE TABLE` in a `DuckLake` catalog typed as the
/// statement declares them. `DataFusion` reads `TIMESTAMP` and `TIME` as nanoseconds, which
/// `DuckDB` does not, and drops `WITH TIME ZONE` when the session has no time zone.
///
/// # Errors
/// Returns an error if the statement declares more of a column than its type and whether it
/// is nullable: the plan leaves most such clauses out, and the table would not have them.
pub(super) fn with_declared_columns(
    plan: LogicalPlan,
    table: &CreateTable,
    catalog_list: &dyn CatalogProviderList,
) -> DFResult<LogicalPlan> {
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(mut create)) = plan else {
        return Ok(plan);
    };
    let in_ducklake = catalog_list
        .catalog(create.name.catalog().unwrap_or(SPICE_DEFAULT_CATALOG))
        .is_some_and(|catalog| ducklake_provider(catalog.as_ref()).is_some());
    if !in_ducklake {
        return Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create)));
    }
    let column_clause = table.columns.iter().find_map(|column| {
        column
            .options
            .iter()
            .find(|o| {
                o.name.is_some() || !matches!(o.option, ColumnOption::Null | ColumnOption::NotNull)
            })
            .map(|option| format!("`{option}` on column '{}'", column.name.value))
            .or_else(|| {
                (!type_fits(&column.data_type))
                    .then(|| format!("`{}` on column '{}'", column.data_type, column.name.value))
            })
    });
    if let Some(clause) =
        column_clause.or_else(|| table.constraints.first().map(|c| format!("`{c}`")))
    {
        return Err(DataFusionError::Plan(message(
            "create",
            &format!("table '{}'", create.name),
            &not_supported(&clause),
        )));
    }
    if let LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema,
    }) = create.input.as_ref()
    {
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .map(|field| {
                let field = field.as_ref().clone();
                match table.columns.iter().find(|c| {
                    c.name.value == *field.name()
                        || (c.name.quote_style.is_none()
                            && c.name.value.eq_ignore_ascii_case(field.name()))
                }) {
                    Some(column) => {
                        let declared = declared_type(field.data_type(), &column.data_type);
                        field.with_data_type(declared)
                    }
                    None => field,
                }
            })
            .collect();
        create.input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(Schema::new_with_metadata(
                fields,
                HashMap::from([(DECLARED_COLUMNS.to_string(), String::new())]),
            ))?),
        }));
    }
    Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create)))
}

/// Whether a column can be created as it is declared. The plan does not tell: in it,
/// `DECIMAL(258, 1)` is `DECIMAL(2, 1)`, a `FLOAT` has no precision, `JSON` is text, and
/// `TIMESTAMP(3) WITH TIME ZONE` would become a `TIMESTAMPTZ`, which keeps microseconds.
fn type_fits(declared: &SqlType) -> bool {
    match declared {
        SqlType::Numeric(info) | SqlType::Decimal(info) | SqlType::Dec(info) => match info {
            ExactNumberInfo::None => true,
            ExactNumberInfo::Precision(precision) => (1..=38).contains(precision),
            ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                (1..=38).contains(precision)
                    && u64::try_from(*scale).is_ok_and(|scale| scale <= *precision)
            }
        },
        SqlType::Float(info) => {
            matches!(
                info,
                ExactNumberInfo::None | ExactNumberInfo::Precision(1..=53)
            )
        }
        SqlType::Array(
            ArrayElemTypeDef::AngleBracket(item)
            | ArrayElemTypeDef::SquareBracket(item, _)
            | ArrayElemTypeDef::Parenthesis(item),
        ) => type_fits(item),
        SqlType::JSON | SqlType::JSONB => false,
        SqlType::Timestamp(Some(precision), TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) => {
            *precision >= 6
        }
        _ => true,
    }
}

/// The Arrow type of a column declared as `declared`, which `DataFusion` planned as `planned`.
fn declared_type(planned: &DataType, declared: &SqlType) -> DataType {
    match (planned, declared) {
        (DataType::Timestamp(unit, _), SqlType::Timestamp(precision, zone)) => DataType::Timestamp(
            if precision.is_none() {
                TimeUnit::Microsecond
            } else {
                *unit
            },
            matches!(zone, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz).then(|| "UTC".into()),
        ),
        // `DuckDB` gives a precision of 25 bits or more a `DOUBLE`.
        (DataType::Float32, SqlType::Float(ExactNumberInfo::Precision(25..))) => DataType::Float64,
        (DataType::Time64(_), SqlType::Time(None, _)) => DataType::Time64(TimeUnit::Microsecond),
        (
            DataType::List(item),
            SqlType::Array(
                ArrayElemTypeDef::AngleBracket(declared)
                | ArrayElemTypeDef::SquareBracket(declared, _)
                | ArrayElemTypeDef::Parenthesis(declared),
            ),
        ) => {
            let item_type = declared_type(item.data_type(), declared);
            DataType::List(Arc::new(item.as_ref().clone().with_data_type(item_type)))
        }
        _ => planned.clone(),
    }
}

#[derive(Debug)]
pub struct DuckLakeDdlHandler {
    datafusion: SharedDataFusionRef,
}

impl DuckLakeDdlHandler {
    #[must_use]
    pub fn new(datafusion: SharedDataFusionRef) -> Self {
        Self { datafusion }
    }

    fn plan(
        &self,
        statement: Statement,
        catalog_list: &Arc<dyn CatalogProviderList>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        // Executors list the lake themselves and would not see the change.
        let on_scheduler = self
            .datafusion
            .get()
            .and_then(std::sync::Weak::upgrade)
            .is_some_and(|df| {
                matches!(
                    df.cluster_config.effective_role(),
                    Some(ClusterRole::Scheduler)
                )
            });
        if on_scheduler {
            return Err(statement.refused(
                "a cluster scheduler does not run it. Run it with DuckDB, or on a Spice runtime outside the cluster",
            ));
        }
        let catalog = catalog_list
            .catalog(statement.catalog_name())
            .ok_or_else(|| statement.refused("the catalog is no longer loaded"))?;
        if has_internal_schemas(catalog.as_ref())
            && ComposedCatalogProvider::is_internal_schema(statement.schema_name())
        {
            return Err(statement.refused("Spice keeps its own tables in this schema"));
        }
        Ok(Arc::new(DuckLakeDdlExec {
            statement,
            catalog,
            datafusion: Arc::clone(&self.datafusion),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(ddl_output_schema().inner())),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        }))
    }
}

impl CatalogDdlHandler for DuckLakeDdlHandler {
    fn name(&self) -> &'static str {
        "ducklake"
    }

    fn is_target_catalog(
        &self,
        catalog_name: &str,
        catalog_list: &Arc<dyn CatalogProviderList>,
    ) -> bool {
        catalog_list
            .catalog(catalog_name)
            .is_some_and(|catalog| ducklake_provider(catalog.as_ref()).is_some())
    }

    fn create_table_exec(
        &self,
        params: CreateTableParams,
        catalog_list: Arc<dyn CatalogProviderList>,
        _session_state: &SessionState,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let unsupported = unsupported_clause(&params);
        let declared = params
            .arrow_schema
            .metadata()
            .contains_key(DECLARED_COLUMNS);
        let statement = Statement::CreateTable(Box::new(params));
        if let Some(clause) = unsupported {
            return Err(statement.refused(&not_supported(clause)));
        }
        if !declared {
            return Err(statement.refused(
                "it cannot be part of PREPARE or EXPLAIN. Run the CREATE TABLE statement itself",
            ));
        }
        self.plan(statement, &catalog_list)
    }

    fn drop_table_exec(
        &self,
        params: DropTableParams,
        catalog_list: Arc<dyn CatalogProviderList>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.plan(Statement::DropTable(params), &catalog_list)
    }

    fn create_schema_exec(
        &self,
        params: CreateSchemaParams,
        catalog_list: Arc<dyn CatalogProviderList>,
        _session_state: &SessionState,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.plan(Statement::CreateSchema(params), &catalog_list)
    }

    fn drop_schema_exec(
        &self,
        params: DropSchemaParams,
        catalog_list: Arc<dyn CatalogProviderList>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let cascade = params.cascade;
        let statement = Statement::DropSchema(params);
        if cascade {
            return Err(statement.refused(
                "CASCADE is not supported in a DuckLake catalog. Drop the schema's tables first, then the schema without CASCADE",
            ));
        }
        self.plan(statement, &catalog_list)
    }
}

/// The first clause of a `CREATE TABLE`, outside its columns, that a `DuckLake` catalog does
/// not run. [`with_declared_columns`] refuses those of the columns.
fn unsupported_clause(params: &CreateTableParams) -> Option<&'static str> {
    let extension = &params.extension;
    [
        (params.or_replace, "`OR REPLACE`"),
        (extension.partition_by.is_some(), "`PARTITION BY`"),
        (!extension.cluster_by.is_empty(), "`CLUSTER BY`"),
        (
            extension.acceleration.is_some()
                || extension.dataset.time_column.is_some()
                || extension.dataset.time_format.is_some(),
            "`WITH (...)`",
        ),
    ]
    .into_iter()
    .find_map(|(present, clause)| present.then_some(clause))
}

fn not_supported(clause: &str) -> String {
    format!("{clause} is not supported in a DuckLake catalog. Remove it from the statement")
}

fn message(action: &str, target: &str, cause: &str) -> String {
    format!(
        "Failed to {action} {target} (ducklake): {cause}. For details, visit: https://spiceai.org/docs/components/catalogs/ducklake"
    )
}

#[derive(Debug, Clone)]
enum Statement {
    CreateTable(Box<CreateTableParams>),
    DropTable(DropTableParams),
    CreateSchema(CreateSchemaParams),
    DropSchema(DropSchemaParams),
}

impl Statement {
    fn catalog_name(&self) -> &str {
        match self {
            Self::CreateTable(p) => &p.catalog_name,
            Self::DropTable(p) => &p.catalog_name,
            Self::CreateSchema(p) => &p.catalog_name,
            Self::DropSchema(p) => &p.catalog_name,
        }
    }

    fn schema_name(&self) -> &str {
        match self {
            Self::CreateTable(p) => &p.schema_name,
            Self::DropTable(p) => &p.schema_name,
            Self::CreateSchema(p) => &p.schema_name,
            Self::DropSchema(p) => &p.schema_name,
        }
    }

    fn action(&self) -> &'static str {
        match self {
            Self::CreateTable(_) | Self::CreateSchema(_) => "create",
            Self::DropTable(_) | Self::DropSchema(_) => "drop",
        }
    }

    /// What the statement creates or drops, such as `table 'lake.main.orders'`.
    fn target(&self) -> String {
        match self {
            Self::CreateTable(p) => {
                format!(
                    "table '{}.{}.{}'",
                    p.catalog_name, p.schema_name, p.table_name
                )
            }
            Self::DropTable(p) => {
                format!(
                    "table '{}.{}.{}'",
                    p.catalog_name, p.schema_name, p.table_name
                )
            }
            Self::CreateSchema(p) => format!("schema '{}.{}'", p.catalog_name, p.schema_name),
            Self::DropSchema(p) => format!("schema '{}.{}'", p.catalog_name, p.schema_name),
        }
    }

    fn message(&self, cause: &str) -> String {
        message(self.action(), &self.target(), cause)
    }

    fn refused(&self, cause: &str) -> DataFusionError {
        DataFusionError::Plan(self.message(cause))
    }

    /// Runs the statement and returns whether it changed the lake.
    async fn run(
        &self,
        provider: &DuckLakeCatalogProvider,
        lock: &DdlLock,
    ) -> Result<bool, ProviderError> {
        match self {
            Self::CreateTable(p) => {
                provider
                    .create_table(
                        &p.schema_name,
                        &p.table_name,
                        &p.arrow_schema,
                        p.if_not_exists,
                        lock,
                    )
                    .await
            }
            Self::DropTable(p) => {
                provider
                    .drop_table(&p.schema_name, &p.table_name, p.if_exists, lock)
                    .await
            }
            Self::CreateSchema(p) => {
                provider
                    .create_schema(&p.schema_name, p.if_not_exists, lock)
                    .await
            }
            Self::DropSchema(p) => {
                provider
                    .drop_schema(&p.schema_name, p.if_exists, lock)
                    .await
            }
        }
    }
}

struct DuckLakeDdlExec {
    statement: Statement,
    catalog: Arc<dyn CatalogProvider>,
    datafusion: SharedDataFusionRef,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for DuckLakeDdlExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeDdlExec")
            .field("statement", &self.statement)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for DuckLakeDdlExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "DuckLakeDdlExec: {} {}",
            self.statement.action(),
            self.statement.target()
        )
    }
}

impl ExecutionPlan for DuckLakeDdlExec {
    fn name(&self) -> &'static str {
        "DuckLakeDdlExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let statement = self.statement.clone();
        let catalog = Arc::clone(&self.catalog);
        let datafusion = Arc::clone(&self.datafusion);
        let schema = self.schema();
        let stream = futures::stream::once(async move {
            let not_ducklake = |statement: &Statement| {
                statement.refused("the catalog is no longer a DuckLake catalog")
            };
            let lock = ducklake_provider(catalog.as_ref())
                .ok_or_else(|| not_ducklake(&statement))?
                .lock_for_ddl()
                .await;
            // Once the statement has started it runs to the end, also when the query is
            // cancelled: `DuckDB` does not stop, and what follows must match what it did.
            let running = statement.clone();
            let changed = tokio::spawn(async move {
                let provider =
                    ducklake_provider(catalog.as_ref()).ok_or_else(|| not_ducklake(&running))?;
                let datafusion = datafusion.get().and_then(std::sync::Weak::upgrade);
                // A reload can have changed the catalog's access or patterns during the wait.
                if let Some(df) = &datafusion
                    && !df.ctx.catalog(running.catalog_name()).is_some_and(|current| {
                        ducklake_provider(current.as_ref())
                            .is_some_and(|current| std::ptr::eq(current, provider))
                    })
                {
                    return Err(running.refused(
                        "the catalog was reloaded or removed while the statement waited. Run the statement again",
                    ));
                }
                let changed = running.run(provider, &lock).await.map_err(|error| {
                    let cause = error.to_string();
                    DataFusionError::Execution(running.message(cause.trim_end_matches('.')))
                });
                // A plan or result cached for a table of this name reads the table that was
                // there. Also when another writer made the change and this statement failed.
                if let Some(df) = datafusion {
                    df.clear_cached_plans_and_results().await;
                }
                changed
            })
            .await
            .map_err(|error| DataFusionError::Execution(statement.message(&error.to_string())))??;
            let outcome = match (statement.action(), changed) {
                ("create", true) => "created",
                ("create", false) => "already exists",
                (_, true) => "dropped",
                (_, false) => "does not exist",
            };
            let mut target = statement.target();
            if let Some(first) = target.get_mut(..1) {
                first.make_ascii_uppercase();
            }
            Ok(RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(vec![format!(
                    "{target} {outcome}"
                )]))],
            )?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}
