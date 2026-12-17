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
#![allow(clippy::missing_errors_doc)]

use std::sync::Arc;

use cache::key::SearchKey;
use datafusion::common::Column;
use datafusion::common::TableReference;
use datafusion::sql::sqlparser::ast::{Expr, SelectItem, TableFactor, TableWithJoins};
use datafusion::sql::sqlparser::dialect::{GenericDialect, PostgreSqlDialect};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;
use runtime_query_engine::sql_depth_guard::{
    ensure_data_types_within_depth_limit, ensure_filter_within_depth_limit,
};
use schemars::JsonSchema;
use search::pipeline::valid_keywords;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;

use crate::error::{Error, Result, WhereConditionTooDeepSnafu};

#[derive(Debug, Clone, JsonSchema, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub struct SearchRequestBaseJson {
    /// The text to search documents for similarity. Must contain at least one non-whitespace character.
    pub text: String,

    /// The datasets to search for similarity. If None, search across all datasets. For available datasets, use the `list_datasets` tool and ensure `can_search_documents==true`.
    #[serde(default)]
    pub datasets: Option<Vec<String>>,

    /// Number of documents to return for each dataset, from 1 to 10000 (default 3). A response can therefore hold up to 10,000 rows for each dataset searched.
    #[serde(default)]
    #[schemars(range(min = 1, max = 10000))]
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 10000))]
    pub limit: Option<usize>,

    /// A SQL predicate, without the `WHERE` keyword, that returned rows must match (e.g. `author = 'ann'`).
    // `where_cond` is accepted too: earlier releases' `search` tool description named the
    // argument that, so tool definitions a client cached from them keep filtering.
    #[serde(rename = "where", alias = "where_cond", default)]
    pub where_cond: Option<String>,

    /// Additional columns to return from the dataset. If the column is a primary key, it will be
    ///  returned within the response under `.primary_key`, not `.data`.
    #[serde(default)]
    pub additional_columns: Vec<String>,
}

/// HTTP request schema is separate from AI requests, so that keywords can be supplied as an optional field for HTTP calls.
/// `schemars` doesn't allow setting `#[serde(default)]` as well as `#[schemars(required)]` - the field does not become required.
/// When the field is not required, the model ignores it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub struct SearchRequestHTTPJson {
    #[serde(flatten)]
    pub base: SearchRequestBaseJson,

    // A list of optional keywords, to pre-filter on the embedding column in SQL before performing the vector search.
    #[serde(default)]
    pub keywords: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
#[expect(clippy::doc_markdown)]
pub struct SearchRequest {
    /// The text to search documents for similarity
    pub text: String,

    /// The datasets to search for similarity. If None, search across all datasets. For available datasets, use the 'list_datasets' tool and ensure `can_search_documents==true`.
    pub datasets: Option<Vec<String>>,

    /// Number of documents to return for each dataset
    pub limit: usize,

    /// An SQL filter predicate to apply. Format: 'WHERE <where_cond>'.
    pub where_cond: Option<Expr>,

    /// Additional columns to return from the dataset.
    pub additional_columns: Vec<Column>,

    /// Keywords to perform a lexical search and pre-filter the embedding column.
    pub keywords: Vec<String>,
}

/// The most results a search returns for each dataset: `/v1/search`, the `search` tool, and the
/// `limit` argument of the SQL `text_search` and `vector_search` functions.
pub const MAX_SEARCH_LIMIT: usize = 10_000;

/// `limit` when it is between 1 and [`MAX_SEARCH_LIMIT`]; otherwise the error `/v1/search` and the
/// `search` tool return, which states the range, the value received and the fix.
pub fn check_search_limit(limit: usize) -> std::result::Result<usize, String> {
    if (1..=MAX_SEARCH_LIMIT).contains(&limit) {
        Ok(limit)
    } else {
        Err(format!(
            "`limit` must be between 1 and {MAX_SEARCH_LIMIT}, but was {limit}. Request fewer results, or use /v1/sql to read every row. See https://spiceai.org/docs/api/http/search"
        ))
    }
}

/// `limit` when it is between 1 and [`MAX_SEARCH_LIMIT`]; otherwise the planning error of the SQL
/// `text_search` and `vector_search` functions, with the fix written for SQL.
pub fn check_sql_search_limit(limit: u64) -> datafusion::error::Result<u64> {
    if usize::try_from(limit).is_ok_and(|limit| (1..=MAX_SEARCH_LIMIT).contains(&limit)) {
        Ok(limit)
    } else {
        Err(datafusion::error::DataFusionError::Plan(format!(
            "`limit` must be between 1 and {MAX_SEARCH_LIMIT}, but was {limit}. Request fewer results, or query the table without a search function to read every row. See https://spiceai.org/docs/reference/sql/search"
        )))
    }
}

/// Rejects empty or whitespace-only search text for every consumer of
/// [`SearchRequestBaseJson`] / [`SearchRequestHTTPJson`] (HTTP `/v1/search` and
/// the MCP/search tool).
fn reject_empty_search_text(text: &str) -> std::result::Result<(), String> {
    if text.trim().is_empty() {
        return Err("Search text must not be empty".to_string());
    }
    Ok(())
}

impl TryFrom<SearchRequestHTTPJson> for SearchRequest {
    type Error = String;

    fn try_from(req: SearchRequestHTTPJson) -> Result<Self, Self::Error> {
        reject_empty_search_text(&req.base.text)?;
        let limit = check_search_limit(req.base.limit.unwrap_or(default_limit()))?;
        Ok(SearchRequest::new(
            req.base.text,
            req.base.datasets,
            limit,
            req.base
                .where_cond
                .map(|r| SearchRequest::parse_where_cond(r).map_err(|e| e.to_string()))
                .transpose()?,
            SearchRequest::parse_additional_columns(&req.base.additional_columns)
                .map_err(|e| e.to_string())?,
            valid_keywords(&req.keywords.unwrap_or_default()).map_err(|e| e.to_string())?,
        ))
    }
}

impl TryFrom<SearchRequestBaseJson> for SearchRequest {
    type Error = String;

    fn try_from(req: SearchRequestBaseJson) -> Result<Self, Self::Error> {
        reject_empty_search_text(&req.text)?;
        let limit = check_search_limit(req.limit.unwrap_or(default_limit()))?;
        Ok(SearchRequest::new(
            req.text,
            req.datasets,
            limit,
            req.where_cond
                .map(|r| SearchRequest::parse_where_cond(r).map_err(|e| e.to_string()))
                .transpose()?,
            SearchRequest::parse_additional_columns(&req.additional_columns)
                .map_err(|e| e.to_string())?,
            Vec::new(),
        ))
    }
}

impl From<SearchRequest> for SearchKey {
    fn from(req: SearchRequest) -> Self {
        SearchKey::new(
            req.text.into(),
            req.datasets
                .map(|d| d.into_iter().map(Into::into).collect()),
            req.limit,
            req.where_cond,
            Some(
                req.additional_columns
                    .into_iter()
                    .map(|c| c.to_string().into())
                    .collect(),
            ),
            req.keywords.into_iter().map(Into::into).collect(),
        )
    }
}

impl From<&SearchRequest> for SearchKey {
    fn from(req: &SearchRequest) -> Self {
        SearchKey::new(
            Arc::from(req.text.as_str()),
            req.datasets
                .as_ref()
                .map(|d| d.iter().map(|s| Arc::from(s.as_str())).collect()),
            req.limit,
            req.where_cond.clone(),
            Some(
                req.additional_columns
                    .iter()
                    .map(|c| Arc::from(c.to_string()))
                    .collect(),
            ),
            req.keywords.iter().map(|k| Arc::from(k.as_str())).collect(),
        )
    }
}

#[must_use]
fn default_limit() -> usize {
    3
}

impl SearchRequest {
    /// Create new [`SearchRequest`].
    ///
    /// [`where_cond`] should already be sanitized. For raw WHERE conditions,
    /// use [`TryFrom<SearchRequestJson>`].
    #[must_use]
    pub fn new(
        text: String,
        datasets: Option<Vec<String>>,
        limit: usize,
        where_cond: Option<Expr>,
        additional_columns: Vec<Column>,
        keywords: Vec<String>,
    ) -> Self {
        SearchRequest {
            text,
            datasets,
            limit,
            where_cond,
            additional_columns,
            keywords,
        }
    }

    pub fn parse_where_cond(where_cond: String) -> Result<Expr> {
        ensure_data_types_within_depth_limit(&where_cond, &PostgreSqlDialect {})
            .context(WhereConditionTooDeepSnafu)?;
        let parser = Parser::new(&PostgreSqlDialect {});
        let mut parser =
            parser
                .try_with_sql(&where_cond)
                .map_err(|_| Error::InvalidWhereCondition {
                    where_cond: where_cond.clone(),
                })?;

        // Parse the WHERE keyword if its there, otherwise ignore it.
        let _ = parser.parse_keyword(Keyword::WHERE);

        // Parse the expression after the WHERE keyword.
        let expr = parser
            .parse_expr()
            .map_err(|_| Error::InvalidWhereCondition {
                where_cond: where_cond.clone(),
            })?;

        // Ensure the WHERE clause is the last token.
        let next_token = parser.next_token();
        if next_token != Token::EOF {
            return Err(Error::InvalidWhereCondition { where_cond });
        }

        // The request's cache key clones and hashes the condition recursively.
        ensure_filter_within_depth_limit(&expr).context(WhereConditionTooDeepSnafu)?;

        Ok(expr)
    }

    pub fn parse_additional_columns(additional_columns: &[String]) -> Result<Vec<Column>> {
        additional_columns
            .iter()
            .map(|c| {
                let select_statement = format!("SELECT {c} FROM testing");
                ensure_data_types_within_depth_limit(&select_statement, &GenericDialect)
                    .map_err(|_| Error::InvalidAdditionalColumns {
                        additional_column: c.clone(),
                    })?;
                let parser = Parser::new(&GenericDialect);
                let mut parser = parser.try_with_sql(&select_statement).map_err(|err| {
                    tracing::trace!("parsing 'additional_columns' for search failed. {err}");
                    Error::InvalidAdditionalColumns {
                        additional_column: c.clone(),
                    }
                })?;

                // parse the SELECT
                let expr = parser.parse_select().map_err(|err| {
                    tracing::trace!("parsing 'additional_columns' for search failed. {err}");
                    Error::InvalidAdditionalColumns{
                        additional_column: c.clone(),
                    }
                })?;

                if expr.projection.len() > 1 || expr.from.len() > 1 {
                    tracing::trace!("parsing 'additional_columns' for search failed. Expected 1 projection and 1 table, but got {expr:?}");
                    return Err(Error::InvalidAdditionalColumns {
                        additional_column: c.clone(),
                    });
                }

                let Some(SelectItem::UnnamedExpr(select_expr)) = expr.projection.first() else {
                    tracing::trace!("parsing 'additional_columns' for search failed. Expected an identifier, but got {expr:?}");
                    return Err(Error::InvalidAdditionalColumns {
                        additional_column: c.clone(),
                    });
                };

                // Find the projected column. Must handle single and compound identifiers separately.
                let idents = match select_expr {
                    Expr::Identifier(ident) => {
                        vec![ident.clone()]
                    }
                    Expr::CompoundIdentifier(idents) => {
                        idents.clone()
                    }
                    _ => {
                        tracing::trace!("parsing 'additional_columns' for search failed. Expected an identifier, but got {expr:?}");
                        return Err(Error::InvalidAdditionalColumns {
                            additional_column: c.clone(),
                        });
                    }
                };

                let Some(TableWithJoins { relation, .. }) = expr.from.first() else {
                    tracing::trace!("parsing 'additional_columns' for search failed. Expected a table, but got {expr:?}");
                    return Err(Error::InvalidAdditionalColumns{
                        additional_column: c.clone(),
                    });
                };

                let TableFactor::Table { name, .. } = relation else {
                    tracing::trace!("parsing 'additional_columns' for search failed. Expected a table, but got {relation:?}");
                    return Err(Error::InvalidAdditionalColumns{
                        additional_column: c.clone(),
                    });
                };

                if name.to_string() != "testing" {
                    tracing::trace!("parsing 'additional_columns' for search failed. Expected 'testing', but got {name}");
                    return Err(Error::InvalidAdditionalColumns{
                        additional_column: c.clone(),
                    });
                }

                let next_token = parser.next_token();
                if next_token != Token::EOF {
                    tracing::trace!("parsing 'additional_columns' for search failed. Expected EOF, but got {next_token:?}");
                    return Err(Error::InvalidAdditionalColumns{
                        additional_column: c.clone(),
                    });
                }

                // `..._ignore_case` actually means preserve case.
                let col = Column::from_qualified_name_ignore_case(c);

                // Check equality whilst ignoring quotation.
                let mut parts = col.relation.as_ref().map(TableReference::to_vec).unwrap_or_default();
                parts.push(col.name.clone());
                let from_ident: Vec<_> = idents.iter().map(|i| i.value.clone()).collect();
                if parts != from_ident {
                    tracing::trace!("parsing 'additional_columns' for search failed. Expected final column {parts:?} to be like parsed AST {from_ident:?}");
                    return Err(Error::InvalidAdditionalColumns {
                        additional_column: c.clone(),
                    });
                }

                Ok(col)
            })
            .collect::<Result<Vec<Column>>>()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use datafusion::sql::sqlparser::ast::{BinaryOperator, Expr};

    fn run_parse_additional_columns(input: &[&str]) -> String {
        let input: Vec<_> = input.iter().map(|s| (*s).to_string()).collect();
        let resp = SearchRequest::parse_additional_columns(&input)
            .expect("failed to parse additional columns");
        format!("{resp:?}")
    }

    #[test]
    fn test_parse_additional_columns_good() {
        insta::assert_snapshot!(
            "additional_columns_bare_column",
            run_parse_additional_columns(&["column"]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_quoted_column",
            run_parse_additional_columns(&["\"quoted_column\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_table_qualified",
            run_parse_additional_columns(&["tbl.column"]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_schema_qualified",
            run_parse_additional_columns(&["schema.tbl.column"]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_catalog_qualified",
            run_parse_additional_columns(&["catalog.schema.tbl.column"]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_catalog_qualified_quoted_column",
            run_parse_additional_columns(&["catalog.schema.tbl.\"quoted_column\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_catalog_qualified_quoted_dotted_column",
            run_parse_additional_columns(&["catalog.schema.tbl.\"quoted.with_dot\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_schema_qualified_quoted_dotted_column",
            run_parse_additional_columns(&["schema.tbl.\"quoted.with_dot\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_table_qualified_quoted_dotted_column",
            run_parse_additional_columns(&["tbl.\"quoted.with_dot\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_quoted_dotted_column",
            run_parse_additional_columns(&["\"quoted.with_dot\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_quoted_column_with_spaces",
            run_parse_additional_columns(&["table.\"column with spaces\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_quoted_table_with_spaces",
            run_parse_additional_columns(&["schema.\"table with spaces\".column"]).as_str()
        );
    }

    #[test]
    fn test_parse_additional_columns_casing() {
        insta::assert_snapshot!(
            "additional_columns_mixed_case_column",
            run_parse_additional_columns(&["CoLuMn"]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_mixed_case_quoted_dotted_column",
            run_parse_additional_columns(&["CaTaLoG.sChEmA.tBl.\"QuOtEd.WiTh_DoT\""]).as_str()
        );
        insta::assert_snapshot!(
            "additional_columns_mixed_case_catalog_qualified",
            run_parse_additional_columns(&["CaTaLoG.sChEmA.tBl.CoLuMn"]).as_str()
        );
    }

    #[test]
    fn test_parse_additional_columns_bad() {
        for bad in [
            vec!["COUNT(*)".to_string()],
            vec!["col1, col2".to_string()],
            // SQL injection attempts
            vec!["column; DROP TABLE users".to_string()],
            vec!["column' OR '1'='1".to_string()],
            vec!["column--".to_string()],
            vec!["column); DROP TABLE users; --".to_string()],
            // Function calls and expressions
            vec!["SUM(column)".to_string()],
            vec!["AVG(column)".to_string()],
            vec!["MAX(column)".to_string()],
            vec!["column + 1".to_string()],
            vec!["column * 2".to_string()],
            vec!["column = 'value'".to_string()],
            vec!["CASE WHEN column THEN 1 END".to_string()],
            vec!["CAST(column AS INT)".to_string()],
            vec!["column::integer".to_string()],
            // Subqueries
            vec!["(SELECT * FROM table)".to_string()],
            vec!["column IN (SELECT id FROM table)".to_string()],
            // Multiple columns/comma-separated
            vec!["col1, col2, col3".to_string()],
            vec!["table.col1, table.col2".to_string()],
            // Wildcards
            vec!["*".to_string()],
            vec!["table.*".to_string()],
            vec!["schema.table.*".to_string()],
            // Invalid quoting
            vec!["'column'".to_string()],
            vec!["\"unclosed".to_string()],
            vec!["unclosed\"".to_string()],
            vec!["column\"".to_string()],
            vec!["\"column".to_string()],
            // Special characters and operators
            vec!["column > 10".to_string()],
            vec!["column AND other".to_string()],
            vec!["column OR other".to_string()],
            vec!["NOT column".to_string()],
            vec!["column IS NULL".to_string()],
            vec!["column LIKE '%test%'".to_string()],
            vec!["column BETWEEN 1 AND 10".to_string()],
            // Empty or whitespace
            vec![String::new()],
            vec![" ".to_string()],
            vec!["  \t\n  ".to_string()],
            // Too many parts
            vec!["a.b.c.d.e".to_string()],
            vec!["catalog.schema.table.column.extra".to_string()],
            // Parentheses without functions
            vec!["(column)".to_string()],
            vec!["table.(column)".to_string()],
        ] {
            // The validator itself must reject the value, and name it back to the user.
            match SearchRequest::parse_additional_columns(&bad) {
                Err(Error::InvalidAdditionalColumns { additional_column }) => assert_eq!(
                    additional_column, bad[0],
                    "the error must name the rejected additional column"
                ),
                other => panic!(
                    "'additional_columns'={bad:?} must be rejected as an invalid additional column, got {other:?}"
                ),
            }
        }
    }

    #[test]
    fn test_parse_additional_columns_empty() {
        assert_eq!(
            SearchRequest::parse_additional_columns(&[])
                .expect("failed to parse additional columns")
                .len(),
            0
        );
    }

    #[test]
    fn test_valid_where_conditions() {
        // Test basic comparison
        match SearchRequest::parse_where_cond("column = 'value'".to_string()) {
            Ok(r) => assert_eq!(r.to_string(), "column = 'value'"),
            Err(e) => panic!("{}", e),
        }

        // Test with WHERE keyword
        let result = SearchRequest::parse_where_cond("WHERE column = 'value'".to_string());
        result.expect("should parse WHERE condition with WHERE keyword");

        // Test numeric comparison
        let result = SearchRequest::parse_where_cond("age > 18".to_string());
        result.expect("should parse numeric comparison");
        // Test boolean condition
        let result = SearchRequest::parse_where_cond("is_active = true".to_string());
        result.expect("should parse boolean condition");

        // Test AND condition
        let result = SearchRequest::parse_where_cond("age > 18 AND is_active = true".to_string());
        result.expect("should parse AND condition");
    }

    #[test]
    fn test_malformed_conditions() {
        for (where_cond, case) in [
            ("column = 'value'; DROP TABLE users;", "semicolon injection"),
            (
                "column = 'value' UNION SELECT * FROM users",
                "UNION injection",
            ),
            (
                "column = 'value'; SELECT * FROM users",
                "multiple statements",
            ),
            (
                "column = 'value'); SELECT * FROM users; --",
                "stacked queries",
            ),
            ("column =", "incomplete expression"),
            ("column === value", "invalid operator"),
            ("column = 'value", "unclosed string"),
            ("", "empty condition"),
        ] {
            // Each must be rejected by the WHERE validator, which names the condition
            // back to the user.
            match SearchRequest::parse_where_cond(where_cond.to_string()) {
                Err(Error::InvalidWhereCondition {
                    where_cond: rejected,
                }) => assert_eq!(
                    rejected, where_cond,
                    "the {case} error must name the rejected condition"
                ),
                other => panic!(
                    "{case} ({where_cond:?}) must be rejected as an invalid WHERE condition, got {other:?}"
                ),
            }
        }

        // A quoted string on the left of a comparison is still valid SQL syntax.
        let parsed = SearchRequest::parse_where_cond("'column' = 'value'".to_string())
            .expect("should parse valid SQL syntax with quoted column name");
        assert_eq!(parsed.to_string(), "'column' = 'value'");
    }

    #[test]
    fn test_complex_valid_conditions() {
        // Each condition must parse to an expression that prints back as written, so a
        // mis-grouped (the nested AND/OR) or truncated parse fails.
        for (where_cond, case) in [
            (
                "age > 18 AND (is_active = true OR role = 'admin')",
                "nested AND/OR",
            ),
            ("status IN ('active', 'pending')", "IN clause"),
            ("age BETWEEN 18 AND 65", "BETWEEN clause"),
            ("last_login IS NULL", "IS NULL clause"),
        ] {
            let parsed = SearchRequest::parse_where_cond(where_cond.to_string())
                .unwrap_or_else(|err| panic!("should parse the {case} condition: {err}"));
            assert_eq!(parsed.to_string(), where_cond, "the {case} condition");
        }
    }

    #[test]
    fn test_expression_structure() {
        // Test basic equality expression structure
        let result = SearchRequest::parse_where_cond("column = 'value'".to_string())
            .expect("Should parse successfully");

        if let Expr::BinaryOp {
            left: _,
            op,
            right: _,
        } = result
        {
            assert_eq!(op, BinaryOperator::Eq);
        } else {
            panic!("Expected BinaryOp expression");
        }

        // Test AND expression structure
        let result = SearchRequest::parse_where_cond("col1 = 'val1' AND col2 = 'val2'".to_string())
            .expect("Should parse successfully");

        if let Expr::BinaryOp {
            left: _,
            op,
            right: _,
        } = result
        {
            assert_eq!(op, BinaryOperator::And);
        } else {
            panic!("Expected BinaryOp expression");
        }
    }

    #[test]
    fn try_from_rejects_empty_and_whitespace_text() {
        for text in ["", "   ", "\t\n "] {
            let base = SearchRequestBaseJson {
                text: text.to_string(),
                datasets: Some(vec!["products".to_string()]),
                limit: Some(3),
                where_cond: None,
                additional_columns: vec![],
            };
            let err = SearchRequest::try_from(base).expect_err("empty text must fail");
            assert_eq!(err, "Search text must not be empty", "text={text:?}");

            let http = SearchRequestHTTPJson {
                base: SearchRequestBaseJson {
                    text: text.to_string(),
                    datasets: Some(vec!["products".to_string()]),
                    limit: Some(3),
                    where_cond: None,
                    additional_columns: vec![],
                },
                keywords: None,
            };
            let err = SearchRequest::try_from(http).expect_err("empty text must fail");
            assert_eq!(err, "Search text must not be empty", "text={text:?}");
        }
    }

    #[test]
    fn try_from_accepts_non_empty_text() {
        let base = SearchRequestBaseJson {
            text: " boots ".to_string(),
            datasets: Some(vec!["products".to_string()]),
            limit: Some(3),
            where_cond: None,
            additional_columns: vec![],
        };
        let req = SearchRequest::try_from(base).expect("non-empty text must succeed");
        assert_eq!(req.text, " boots ");
    }

    /// Regression test: a long `where` chain overflowed the stack while the
    /// request's cache key cloned and hashed it, aborting the process. On a
    /// 2 MiB thread, the default worker stack, it is now rejected when the
    /// request is parsed, and a condition at the cap still builds a key.
    #[test]
    fn deep_where_condition_is_rejected_before_the_cache_key() {
        use runtime_query_engine::sql_depth_guard::MAX_UNPROTECTED_EXPR_DEPTH;

        let request = |where_cond: String| SearchRequestBaseJson {
            text: "x".to_string(),
            datasets: None,
            limit: None,
            where_cond: Some(where_cond),
            additional_columns: vec![],
        };
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let deep = vec!["1=1"; 2000].join(" AND ");
                match SearchRequest::try_from(request(deep)) {
                    Ok(parsed) => {
                        let _ = SearchKey::from(&parsed);
                        panic!("a 2000-term where condition was accepted");
                    }
                    Err(err) => assert_eq!(
                        err,
                        format!(
                            "Invalid WHERE condition: it is nested more than \
                             {MAX_UNPROTECTED_EXPR_DEPTH} levels deep. Simplify it (for example, \
                             replace a long chain of OR conditions with an IN list)."
                        )
                    ),
                }

                let at = vec!["true"; MAX_UNPROTECTED_EXPR_DEPTH].join(" AND ");
                let parsed = SearchRequest::try_from(request(at))
                    .expect("a where condition at the cap is accepted");
                let _ = SearchKey::from(&parsed);
            })
            .expect("test thread spawns")
            .join()
            .expect("test thread completes");
    }
}
