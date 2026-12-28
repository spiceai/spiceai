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

use std::fmt::Write;
use std::sync::Arc;

use crate::error::format_datafusion_error;
use arrow_schema::SchemaRef;
use arrow_tools::metadata_keys::INFERRED_INDEXES_METADATA_KEY;
use arrow_tools::schema::schema_meta_get_computed_columns;
use datafusion::arrow::datatypes::Schema;
use datafusion::error::DataFusionError;
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::ast::{Expr, GroupByExpr, SelectItem, SetExpr};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::{common::TableReference, sql::sqlparser};
use datafusion_expr::sqlparser::ast::LimitClause;
use itertools::Itertools;
use runtime_query_engine::sql_depth_guard::{
    ensure_data_types_within_depth_limit, ensure_statement_within_depth_limits,
};
use snafu::prelude::*;
use sqlparser::ast::Statement as SQLStatement;

/// Columns selected in the refresh SQL.
#[derive(Clone, Debug)]
pub enum RefreshSQLColumns {
    /// SELECT * — all columns from source.
    All,
    /// SELECT col1, col2, ... — specific columns preserving original quoting/case.
    Named(Vec<sqlparser::ast::Ident>),
}

/// Structured representation of refresh SQL, decomposed into validated parts.
/// The user's `refresh_sql` config is parsed into columns + `user_filters` + limit.
/// System-generated filters (partitions) are stored separately.
#[derive(Clone, Debug)]
pub struct RefreshSQL {
    /// The source table this refresh targets.
    table: TableReference,
    /// Column projection (All or specific named columns).
    columns: RefreshSQLColumns,
    /// User-provided WHERE predicates from `refresh_sql`, split on top-level `AND`.
    /// Stored as sqlparser `AST` `Expr`s so they can be recombined with system filters.
    user_filters: Vec<sqlparser::ast::Expr>,
    /// LIMIT clause from user SQL, if any.
    limit: Option<usize>,
    /// Cluster partition filter expressions (`DataFusion` Exprs), applied as
    /// `DataFrame` `.filter()` calls at refresh time. Three-state:
    /// - `None` — the table is not partition-scoped (non-clustered, or this
    ///   node is not an executor); apply no partition predicate and retrieve
    ///   everything.
    /// - `Some(filters)` (non-empty) — apply the assigned partitions' predicate.
    /// - `Some(empty)` — this executor owns no partition of the table; apply a
    ///   `false` predicate so no rows are loaded, rather than the whole table.
    partition_filters: Option<Vec<datafusion_expr::Expr>>,
}

impl RefreshSQL {
    /// Create a new `RefreshSQL` with the given parts.
    #[must_use]
    pub fn new(
        table: TableReference,
        columns: RefreshSQLColumns,
        user_filters: Vec<sqlparser::ast::Expr>,
        limit: Option<usize>,
    ) -> Self {
        Self {
            table,
            columns,
            user_filters,
            limit,
            partition_filters: None,
        }
    }

    /// Reconstruct the user SQL from parts: `SELECT {columns} FROM {table} WHERE {user_filters} LIMIT {limit}`.
    /// This does NOT include partition filters — those are applied as `DataFrame` filters.
    #[must_use]
    pub fn to_sql(&self) -> String {
        let columns_str = match &self.columns {
            RefreshSQLColumns::All => "*".to_string(),
            RefreshSQLColumns::Named(idents) => idents
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        };

        let mut sql = format!("SELECT {columns_str} FROM {}", self.table);

        if !self.user_filters.is_empty() {
            let where_clause = self
                .user_filters
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" AND ");
            let _ = write!(sql, " WHERE {where_clause}");
        }

        if let Some(limit) = self.limit {
            let _ = write!(sql, " LIMIT {limit}");
        }

        sql
    }

    /// Whether the user's WHERE clause leaves out every row in which `column` is NULL.
    ///
    /// Only a comparison, `BETWEEN`, `IN` or `IS NOT NULL` on the column itself counts,
    /// alone or joined by `AND`. For anything else the answer is `false`.
    #[must_use]
    pub fn excludes_null(&self, column: &str) -> bool {
        self.user_filters
            .iter()
            .any(|filter| self.filter_excludes_null(filter, column))
    }

    fn filter_excludes_null(&self, filter: &sqlparser::ast::Expr, column: &str) -> bool {
        use sqlparser::ast::{BinaryOperator as Op, Expr};
        // An unquoted name that is not lowercase may stand for another column.
        let names = |ident: &sqlparser::ast::Ident, name: &str| {
            ident.value == name
                && (ident.quote_style.is_some() || !name.contains(|c: char| c.is_uppercase()))
        };
        let is_column = |expr: &Expr| match expr {
            Expr::Identifier(ident) => names(ident, column),
            Expr::CompoundIdentifier(idents) => matches!(
                idents.as_slice(),
                [table, ident] if names(table, self.table.table()) && names(ident, column)
            ),
            _ => false,
        };
        match filter {
            Expr::Nested(inner) => self.filter_excludes_null(inner, column),
            Expr::BinaryOp { left, op, right } => match op {
                Op::And => {
                    self.filter_excludes_null(left, column)
                        || self.filter_excludes_null(right, column)
                }
                Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq => {
                    is_column(left) || is_column(right)
                }
                _ => false,
            },
            Expr::IsNotNull(expr)
            | Expr::Between {
                expr,
                negated: false,
                ..
            }
            | Expr::InList {
                expr,
                negated: false,
                ..
            } => is_column(expr),
            _ => false,
        }
    }

    /// The partition filters as stored: `None` when the table is not
    /// partition-scoped, `Some` (possibly empty) when it is. Callers applying
    /// the predicate to a refresh should use
    /// [`Self::extend_effective_partition_filters`], which resolves the
    /// empty-`Some` case to a `false` predicate.
    #[must_use]
    pub fn partition_filters(&self) -> Option<&[datafusion_expr::Expr]> {
        self.partition_filters.as_deref()
    }

    /// Set the partition filters. Pass `None` for a non-partition-scoped table,
    /// or `Some(filters)` for the assigned partitions — where an empty `Vec`
    /// means this executor owns no partition of the table and should load no
    /// rows (see [`Self::extend_effective_partition_filters`]).
    pub fn set_partition_filters(&mut self, filters: Option<Vec<datafusion_expr::Expr>>) {
        self.partition_filters = filters;
    }

    /// Append the partition predicate(s) to AND into the refresh query onto
    /// `out`, resolving the three stored states without allocating a temporary
    /// `Vec`:
    /// - `None` → nothing appended (retrieve everything).
    /// - `Some(filters)` (non-empty) → the assigned partitions' predicate.
    /// - `Some(empty)` → a single `false` predicate, so an executor with no
    ///   assigned partition loads no rows instead of the whole table.
    pub fn extend_effective_partition_filters(&self, out: &mut Vec<datafusion_expr::Expr>) {
        match &self.partition_filters {
            None => {}
            Some(filters) if filters.is_empty() => out.push(datafusion_expr::lit(false)),
            Some(filters) => out.extend(filters.iter().cloned()),
        }
    }

    /// For logging/status display. Shows the user SQL and annotates the
    /// partition-filter state.
    #[must_use]
    pub fn display_sql(&self) -> String {
        let base = self.to_sql();
        match &self.partition_filters {
            None => base,
            Some(filters) if filters.is_empty() => {
                format!("{base} [partition filter: no partitions assigned — no rows]")
            }
            Some(filters) => format!("{base} [+{} partition filter(s)]", filters.len()),
        }
    }

    /// Returns the table reference.
    #[must_use]
    pub fn table(&self) -> &TableReference {
        &self.table
    }

    /// Returns the columns selection.
    #[must_use]
    pub fn columns(&self) -> &RefreshSQLColumns {
        &self.columns
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "The provided Refresh SQL could not be parsed. {} Check the SQL for syntax errors.",
        format_datafusion_error(source)
    ))]
    UnableToParseSql { source: DataFusionError },

    #[snafu(display(
        "The provided Refresh SQL is too complex to run. {}",
        format_datafusion_error(source)
    ))]
    TooComplex { source: DataFusionError },

    #[snafu(display(
        "Expected a single SQL statement for the refresh SQL, found {num_statements}. Rewrite the SQL to only contain a single SELECT statement."
    ))]
    ExpectedSingleSqlStatement { num_statements: usize },

    #[snafu(display(
        "Expected a SQL query starting with SELECT <columns> FROM {expected_table}. {issue}"
    ))]
    InvalidSqlStatement {
        expected_table: TableReference,
        issue: String,
    },

    #[snafu(display(
        "Unexpected '{expr}' in the Refresh SQL statement. Rewrite the SQL to only perform WHERE filters, i.e. SELECT col1, col2, col3 FROM {expected_table} WHERE col1 = 'foo'"
    ))]
    UnexpectedExpression {
        expr: &'static str,
        expected_table: TableReference,
    },

    #[snafu(display(
        "Only column references are allowed in the SELECT clause of the refresh SQL, custom expressions and aliases are not supported. Change the SQL to only use columns references, i.e. SELECT col1, col2, col3 FROM {expected_table}"
    ))]
    OnlyColumnReferences { expected_table: TableReference },

    #[snafu(display(
        "The column '{column}' is not present in the source table '{expected_table}', valid columns are: {valid_columns} Rewrite the SQL to only select columns that exist in the source table."
    ))]
    ColumnNotFoundInSource {
        column: Arc<str>,
        valid_columns: Arc<str>,
        expected_table: TableReference,
    },

    #[snafu(display("Missing expected SQL statement - this is a bug in Spice.ai"))]
    MissingStatement,
}

macro_rules! ensure_no_expr {
    ($condition:expr, $expr_name:expr, $expected_table:expr) => {
        ensure!(
            $condition,
            UnexpectedExpressionSnafu {
                expr: $expr_name,
                expected_table: $expected_table.clone(),
            }
        );
    };
}

/// Parse and validate a refresh SQL string, returning both a structured
/// [`RefreshSQL`] and the schema the projection yields.
///
/// # Errors
///
/// Returns an error if `refresh_sql` is not a single `SELECT` statement, exceeds
/// the query engine's SQL depth limits (as a query over `/v1/sql` would), selects
/// from a table other than `expected_table`, projects a column absent from
/// `source_schema`, or uses a construct the refresh path cannot honor (`GROUP BY`,
/// a non-column projection, or an unsupported `LIMIT` clause).
pub fn parse_refresh_sql(
    expected_table: TableReference,
    refresh_sql: &str,
    source_schema: Arc<Schema>,
) -> Result<(RefreshSQL, Arc<Schema>)> {
    ensure_data_types_within_depth_limit(refresh_sql, &PostgreSqlDialect {})
        .context(TooComplexSnafu)?;
    let mut statements = DFParser::parse_sql_with_dialect(refresh_sql, &PostgreSqlDialect {})
        .context(UnableToParseSqlSnafu)?;
    if statements.len() != 1 {
        ExpectedSingleSqlStatementSnafu {
            num_statements: statements.len(),
        }
        .fail()?;
    }

    let statement = statements.pop_front().context(MissingStatementSnafu)?;
    ensure_statement_within_depth_limits(&statement).context(TooComplexSnafu)?;
    match statement {
        Statement::Statement(statement) => match statement.as_ref() {
            SQLStatement::Query(query) => {
                ensure_no_expr!(query.fetch.is_none(), "FETCH", expected_table);
                ensure_no_expr!(query.with.is_none(), "WITH", expected_table);
                ensure_no_expr!(query.order_by.is_none(), "ORDER BY", expected_table);
                ensure_no_expr!(query.for_clause.is_none(), "FOR", expected_table);

                let limit_value = parse_limit(query.limit_clause.as_ref(), &expected_table)?;

                ensure_no_expr!(query.format_clause.is_none(), "FORMAT", expected_table);
                ensure_no_expr!(query.settings.is_none(), "SETTINGS", expected_table);

                match query.body.as_ref() {
                    SetExpr::Select(select) => {
                        let (columns, refresh_schema) = validate_and_extract_columns(
                            &select.projection,
                            source_schema,
                            &expected_table,
                        )?;
                        ensure!(
                            select.from.len() == 1,
                            InvalidSqlStatementSnafu {
                                expected_table,
                                issue: format!(
                                    "A single FROM clause with table reference is expected, found {}",
                                    select.from.len()
                                )
                            }
                        );

                        ensure_no_expr!(select.cluster_by.is_empty(), "CLUSTER BY", expected_table);
                        ensure_no_expr!(select.connect_by.is_empty(), "CONNECT BY", expected_table);
                        ensure_no_expr!(select.distinct.is_none(), "DISTINCT", expected_table);
                        ensure_no_expr!(
                            select.distribute_by.is_empty(),
                            "DISTRIBUTE BY",
                            expected_table
                        );

                        match &select.group_by {
                            GroupByExpr::All(modifiers) => {
                                ensure_no_expr!(modifiers.is_empty(), "GROUP BY", expected_table);
                            }
                            GroupByExpr::Expressions(exprs, modifiers) => {
                                ensure_no_expr!(exprs.is_empty(), "GROUP BY", expected_table);
                                ensure_no_expr!(modifiers.is_empty(), "GROUP BY", expected_table);
                            }
                        }

                        ensure_no_expr!(select.having.is_none(), "HAVING", expected_table);
                        ensure_no_expr!(select.into.is_none(), "INTO", expected_table);
                        ensure_no_expr!(
                            select.lateral_views.is_empty(),
                            "LATERAL VIEW",
                            expected_table
                        );
                        ensure_no_expr!(select.named_window.is_empty(), "WINDOW", expected_table);
                        ensure_no_expr!(select.prewhere.is_none(), "PREWHERE", expected_table);
                        ensure_no_expr!(select.qualify.is_none(), "QUALIFY", expected_table);
                        ensure_no_expr!(select.sort_by.is_empty(), "SORT BY", expected_table);
                        ensure_no_expr!(select.top.is_none(), "TOP", expected_table);
                        ensure_no_expr!(
                            select.value_table_mode.is_none(),
                            "AS VALUE",
                            expected_table
                        );

                        match &select.from[0].relation {
                            sqlparser::ast::TableFactor::Table { name, .. } => {
                                let table_name_with_schema = name
                                    .0
                                    .iter()
                                    .map(ToString::to_string)
                                    .collect::<Vec<_>>()
                                    .join(".");
                                if TableReference::parse_str(&table_name_with_schema)
                                    != expected_table
                                {
                                    return InvalidSqlStatementSnafu {
                                        expected_table: expected_table.clone(),
                                        issue: format!(
                                            "Table name in refresh_sql should be {expected_table}, is {name}",
                                        ),
                                    }
                                    .fail();
                                }
                            }
                            _ => {
                                return InvalidSqlStatementSnafu {
                                    expected_table,
                                    issue:
                                        "No FROM clause with table reference found in SQL statement"
                                            .to_string(),
                                }
                                .fail();
                            }
                        }

                        // Extract user WHERE filters, split on top-level AND
                        let user_filters = select
                            .selection
                            .as_ref()
                            .map_or_default(|expr| split_conjunction(expr.clone()));

                        let refresh_sql =
                            RefreshSQL::new(expected_table, columns, user_filters, limit_value);

                        Ok((refresh_sql, refresh_schema))
                    }
                    _ => InvalidSqlStatementSnafu {
                        expected_table,
                        issue: format!(
                            "Expected a basic Select SQL query statement, found {}",
                            query.body
                        ),
                    }
                    .fail()?,
                }
            }
            _ => InvalidSqlStatementSnafu {
                expected_table,
                issue: format!("Expected a Select SQL query statement, found {statement}"),
            }
            .fail()?,
        },
        _ => InvalidSqlStatementSnafu {
            expected_table,
            issue: format!("Expected a SQL Statement, found {statement}"),
        }
        .fail()?,
    }
}

/// Extract and validate the LIMIT clause, ensuring it is a simple non-negative integer literal if present, and that no unsupported features like OFFSET or LIMIT BY are used.
fn parse_limit(limit: Option<&LimitClause>, tbl: &TableReference) -> Result<Option<usize>> {
    let (limit, offset, limit_by) = match limit {
        Some(LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) => (limit, offset, limit_by),
        None => return Ok(None), // No LIMIT clause specified, treated as no limit
        _ => {
            return UnexpectedExpressionSnafu {
                expr: "unsupported LIMIT clause; expected LIMIT <non-negative integer literal>",
                expected_table: tbl.clone(),
            }
            .fail();
        }
    };

    ensure_no_expr!(limit_by.is_empty(), "LIMIT BY", tbl.clone());
    ensure_no_expr!(offset.is_none(), "OFFSET", tbl.clone());

    match &limit {
        Some(Expr::Value(v)) => v
            .to_string()
            .parse::<usize>()
            .map_err(|_| Error::UnexpectedExpression {
                expr: "non-negative integer literal LIMIT",
                expected_table: tbl.clone(),
            })
            .map(Some),
        None => Ok(None), // No LIMIT value specified, treated as no limit
        _ => UnexpectedExpressionSnafu {
            expr: "non-negative integer literal LIMIT",
            expected_table: tbl.clone(),
        }
        .fail(),
    }
}

/// Validate select columns and extract both the `RefreshSQLColumns` and the resulting schema.
fn validate_and_extract_columns(
    select: &Vec<SelectItem>,
    source_schema: Arc<Schema>,
    expected_table: &TableReference,
) -> Result<(RefreshSQLColumns, Arc<Schema>)> {
    // Wildcard will select all columns
    if select.len() == 1 && matches!(select[0], SelectItem::Wildcard(_)) {
        return Ok((RefreshSQLColumns::All, source_schema));
    }

    let mut fields = vec![];
    let mut column_idents = vec![];
    for select_item in select {
        match select_item {
            SelectItem::UnnamedExpr(expr) => match expr {
                Expr::Identifier(ident) => {
                    let column_name = ident.value.as_str();
                    let Ok(field) = source_schema.field_with_name(column_name) else {
                        return ColumnNotFoundInSourceSnafu {
                            column: Arc::from(column_name),
                            valid_columns: Arc::from(
                                source_schema.fields().iter().map(|f| f.name()).join(", "),
                            ),
                            expected_table: expected_table.clone(),
                        }
                        .fail();
                    };
                    fields.push(field.clone());
                    column_idents.push(ident.clone());
                }
                _ => {
                    return OnlyColumnReferencesSnafu {
                        expected_table: expected_table.clone(),
                    }
                    .fail();
                }
            },
            SelectItem::ExprWithAlias { .. }
            | SelectItem::ExprWithAliases { .. }
            | SelectItem::QualifiedWildcard(..)
            | SelectItem::Wildcard(..) => {
                return OnlyColumnReferencesSnafu {
                    expected_table: expected_table.clone(),
                }
                .fail();
            }
        }
    }

    // If the refresh SQL defines a subset of columns to fetch, computed columns (e.g., embeddings)
    // are not included automatically. We verify their presence in the source schema and add them manually if needed.
    fields = include_computed_columns(&fields, &source_schema);

    // Keep the source's inferred secondary indexes, which the unprojected schema above
    // carries in full: the `DuckDB` accelerator reads them to find the indexes an earlier
    // schema inference copied onto a stored table. The other inferred hints (sizing,
    // column statistics) describe every source row and do not hold once a refresh SQL
    // selects fewer.
    let metadata = source_schema
        .metadata()
        .get(INFERRED_INDEXES_METADATA_KEY)
        .map_or_default(|indexes| {
            std::collections::HashMap::from([(
                INFERRED_INDEXES_METADATA_KEY.to_string(),
                indexes.clone(),
            )])
        });

    Ok((
        RefreshSQLColumns::Named(column_idents),
        Arc::new(Schema::new_with_metadata(fields, metadata)),
    ))
}

/// Split a WHERE expression on top-level AND into individual predicates.
fn split_conjunction(expr: Expr) -> Vec<Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: sqlparser::ast::BinaryOperator::And,
            right,
        } => {
            let mut parts = split_conjunction(*left);
            parts.extend(split_conjunction(*right));
            parts
        }
        other => vec![other],
    }
}

/// Checks the source schema for associated computed columns (e.g., embeddings)
/// and adds any missing computed fields to the target schema if they are found.
fn include_computed_columns(
    fields: &[arrow_schema::Field],
    source_schema: &SchemaRef,
) -> Vec<arrow_schema::Field> {
    let mut extended_fields = fields.to_owned();
    for field in fields {
        if let Some(computed_cols) = schema_meta_get_computed_columns(source_schema, field.name()) {
            for computed_col in computed_cols {
                // Add field only if it does not exist in target schema
                if !extended_fields
                    .iter()
                    .any(|f| f.name() == computed_col.name())
                {
                    extended_fields.push((*computed_col).clone());
                }
            }
        }
    }

    extended_fields
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    fn create_test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
        ]))
    }

    fn create_test_schema_with_enmbeddings() -> Arc<Schema> {
        let mut schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
            Field::new(
                "name_embedding",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, false)),
                        1536,
                    ),
                    false,
                ))),
                false,
            ),
            Field::new(
                "name_offset",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Int32, false)),
                        2,
                    ),
                    false,
                ))),
                false,
            ),
        ]);

        // mark `name_embedding` and `name_offset` as computed columns for `name`
        let mut computed_columns_meta = std::collections::HashMap::new();
        computed_columns_meta.insert(
            "name".to_string(),
            vec!["name_embedding".to_string(), "name_offset".to_string()],
        );
        arrow_tools::schema::set_computed_columns_meta(&mut schema, &computed_columns_meta);

        Arc::new(schema)
    }

    #[test]
    fn test_valid_select_all() -> Result<()> {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT * FROM test_table";

        let (refresh_sql, result_schema) = parse_refresh_sql(table, sql, Arc::clone(&schema))?;
        assert_eq!(result_schema.fields().len(), 3);
        assert!(matches!(refresh_sql.columns(), RefreshSQLColumns::All));
        assert_eq!(refresh_sql.to_sql(), "SELECT * FROM test_table");
        Ok(())
    }

    #[test]
    fn test_valid_select_columns() -> Result<()> {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id, name FROM test_table";

        let (refresh_sql, result_schema) = parse_refresh_sql(table, sql, Arc::clone(&schema))?;
        assert_eq!(result_schema.fields().len(), 2);
        assert_eq!(result_schema.field(0).name(), "id");
        assert_eq!(result_schema.field(1).name(), "name");
        assert!(matches!(refresh_sql.columns(), RefreshSQLColumns::Named(_)));
        assert_eq!(refresh_sql.to_sql(), "SELECT id, name FROM test_table");
        Ok(())
    }

    // Regression test for #13929: the DuckDB accelerator reads the inferred indexes from
    // the projected schema to drop the ones an earlier inference installed.
    #[test]
    fn test_select_columns_keeps_only_the_inferred_indexes_metadata() -> Result<()> {
        use arrow_tools::metadata_keys::INFERRED_ROW_COUNT_METADATA_KEY;

        let source = create_test_schema();
        let mut metadata = source.metadata().clone();
        metadata.insert(
            INFERRED_INDEXES_METADATA_KEY.to_string(),
            r#"[{"columns":["name"],"unique":false}]"#.to_string(),
        );
        metadata.insert(
            INFERRED_ROW_COUNT_METADATA_KEY.to_string(),
            "1000".to_string(),
        );
        let schema = Arc::new(source.as_ref().clone().with_metadata(metadata));
        let table = TableReference::parse_str("test_table");

        let (_, result_schema) =
            parse_refresh_sql(table, "SELECT id, name FROM test_table", schema)?;
        assert_eq!(
            result_schema
                .metadata()
                .get(INFERRED_INDEXES_METADATA_KEY)
                .map(String::as_str),
            Some(r#"[{"columns":["name"],"unique":false}]"#)
        );
        assert!(
            !result_schema
                .metadata()
                .contains_key(INFERRED_ROW_COUNT_METADATA_KEY),
            "a row count inferred over the whole source does not describe a projection"
        );
        Ok(())
    }

    #[test]
    fn test_invalid_column() {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id, invalid_column FROM test_table";

        let result = parse_refresh_sql(table, sql, Arc::clone(&schema));
        assert!(matches!(result, Err(Error::ColumnNotFoundInSource { .. })));
    }

    #[test]
    fn test_invalid_table() {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id FROM wrong_table";

        let result = parse_refresh_sql(table, sql, Arc::clone(&schema));
        assert!(matches!(result, Err(Error::InvalidSqlStatement { .. })));
    }

    #[test]
    fn test_invalid_expression() {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id + 1 FROM test_table";

        let result = parse_refresh_sql(table, sql, Arc::clone(&schema));
        assert!(matches!(result, Err(Error::OnlyColumnReferences { .. })));
    }

    #[test]
    fn test_invalid_alias() {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id as user_id FROM test_table";

        let result = parse_refresh_sql(table, sql, Arc::clone(&schema));
        assert!(matches!(result, Err(Error::OnlyColumnReferences { .. })));
    }

    #[test]
    fn test_invalid_group_by() {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id FROM test_table GROUP BY id";

        let result = parse_refresh_sql(table, sql, Arc::clone(&schema));
        assert!(matches!(result, Err(Error::UnexpectedExpression { .. })));
    }

    #[test]
    fn test_multiple_statements() {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id FROM test_table; SELECT name FROM test_table";

        let result = parse_refresh_sql(table, sql, Arc::clone(&schema));
        assert!(matches!(
            result,
            Err(Error::ExpectedSingleSqlStatement { .. })
        ));
    }

    #[test]
    fn test_valid_select_columns_with_embeddings() -> Result<()> {
        let schema = create_test_schema_with_enmbeddings();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT id, name FROM test_table";

        let (_, result_schema) = parse_refresh_sql(table, sql, Arc::clone(&schema))?;
        assert_eq!(result_schema.fields().len(), 4);
        assert_eq!(result_schema.field(0).name(), "id");
        assert_eq!(result_schema.field(1).name(), "name");
        assert_eq!(result_schema.field(2).name(), "name_embedding");
        assert_eq!(result_schema.field(3).name(), "name_offset");
        Ok(())
    }

    #[test]
    fn test_valid_where_with_scalar_function() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("organization_id", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
        ]));
        let table = TableReference::parse_str("test_table");

        // bucket() in a WHERE clause should be accepted by refresh SQL validation.
        let sql = "SELECT * FROM test_table WHERE bucket(50, organization_id) = 0";
        let (refresh_sql, result_schema) =
            parse_refresh_sql(table.clone(), sql, Arc::clone(&schema))?;
        assert_eq!(result_schema.fields().len(), 3);
        assert_eq!(
            refresh_sql.to_sql(),
            "SELECT * FROM test_table WHERE bucket(50, organization_id) = 0"
        );

        // Multiple OR'd bucket() filters (as generated by partition assignment).
        let sql = "SELECT * FROM test_table WHERE bucket(50, organization_id) = 0 OR bucket(50, organization_id) = 1";
        let (refresh_sql, result_schema) = parse_refresh_sql(table, sql, Arc::clone(&schema))?;
        assert_eq!(result_schema.fields().len(), 3);
        // The OR expression stays as a single filter since OR is not top-level AND
        assert_eq!(
            refresh_sql.to_sql(),
            "SELECT * FROM test_table WHERE bucket(50, organization_id) = 0 OR bucket(50, organization_id) = 1"
        );

        Ok(())
    }

    #[test]
    fn test_where_with_and() -> Result<()> {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT * FROM test_table WHERE id > 10 AND name = 'foo'";

        let (refresh_sql, _) = parse_refresh_sql(table, sql, Arc::clone(&schema))?;
        // Should split on top-level AND into 2 user_filters
        let reconstructed = refresh_sql.to_sql();
        assert!(reconstructed.contains("WHERE"));
        assert!(reconstructed.contains("id > 10"));
        assert!(reconstructed.contains("name = 'foo'"));
        Ok(())
    }

    #[test]
    fn test_with_limit() -> Result<()> {
        let schema = create_test_schema();
        let table = TableReference::parse_str("test_table");
        let sql = "SELECT * FROM test_table LIMIT 100";

        let (refresh_sql, _) = parse_refresh_sql(table, sql, Arc::clone(&schema))?;
        assert!(refresh_sql.to_sql().contains("LIMIT 100"));
        Ok(())
    }

    #[test]
    fn test_split_conjunction() {
        use sqlparser::ast::{BinaryOperator, Value};

        let expr = Expr::BinaryOp {
            left: Box::new(Expr::Value(Value::Number("1".to_string(), false).into())),
            op: BinaryOperator::And,
            right: Box::new(Expr::BinaryOp {
                left: Box::new(Expr::Value(Value::Number("2".to_string(), false).into())),
                op: BinaryOperator::And,
                right: Box::new(Expr::Value(Value::Number("3".to_string(), false).into())),
            }),
        };

        let parts = split_conjunction(expr);
        assert_eq!(parts.len(), 3);
    }

    #[test]
    fn test_quoted_identifiers_preserved() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("MyCol", DataType::Int64, false),
            Field::new("another col", DataType::Utf8, false),
        ]));
        let table = TableReference::parse_str("test_table");
        let sql = r#"SELECT "MyCol", "another col" FROM test_table"#;

        let (refresh_sql, result_schema) = parse_refresh_sql(table, sql, Arc::clone(&schema))?;
        assert_eq!(result_schema.fields().len(), 2);
        // to_sql() should preserve the double-quoting
        let reconstructed = refresh_sql.to_sql();
        assert!(
            reconstructed.contains(r#""MyCol""#),
            "Expected quoted identifier in: {reconstructed}"
        );
        assert!(
            reconstructed.contains(r#""another col""#),
            "Expected quoted identifier in: {reconstructed}"
        );
        Ok(())
    }
}
