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

//! The table side of the `text_match(column, query)` SQL predicate.
//!
//! The planner replaces the scan of a table filtered by `text_match` with a scan of a
//! [`TextMatchProvider`]. The provider returns the table's rows that match the query, with the
//! table's schema, and gets the matching rows from a [`TextMatchBackend`].

use std::fmt::{Debug, Display};
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    common::{Column, JoinType, TableReference},
    datasource::{TableType, provider_as_source},
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{
        Expr, LogicalPlanBuilder, TableProviderFilterPushDown, expr_rewriter::unnormalize_cols,
        utils::conjunction,
    },
    physical_plan::ExecutionPlan,
};

use super::{FullTextSearchFieldIndex, exec::TextMatchExec};

/// A `text_match` query string, in the Tantivy query syntax.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TextMatchQuery(String);

impl TextMatchQuery {
    #[must_use]
    pub fn new(query: impl Into<String>) -> Self {
        Self(query.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for TextMatchQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// One scan of a [`TextMatchProvider`]: the arguments of [`TableProvider::scan`] plus the query.
#[derive(Debug, Clone, Copy)]
pub struct TextMatchScan<'a> {
    pub query: &'a TextMatchQuery,
    /// Indexes into [`TextMatchBackend::schema`].
    pub projection: Option<&'a Vec<usize>>,
    /// Unqualified filters that [`TextMatchBackend::supports_filters_pushdown`] accepted.
    pub filters: &'a [Expr],
    pub limit: Option<usize>,
}

/// Finds the rows of one table that match a `text_match` query.
///
/// The backend decides how matching rows are read. The Tantivy sidecar backend
/// ([`TantivyTextMatchBackend`]) gets row ids from its index and semi-joins them back to the
/// table. A backend that is native to the table's storage can return, for each hit, the file and
/// row number, and read only those rows from the files, with no join. Both fit this trait,
/// because [`Self::scan`] returns a complete [`ExecutionPlan`].
#[async_trait]
pub trait TextMatchBackend: Debug + Send + Sync {
    /// Schema of the rows the backend returns. This is the schema of the indexed table.
    fn schema(&self) -> SchemaRef;

    /// Returns an error if the backend cannot run `query`. Called at planning time, so a bad
    /// query fails before any data is read.
    fn validate_query(&self, query: &TextMatchQuery) -> DataFusionResult<()>;

    /// How the backend applies each filter. See [`TableProvider::supports_filters_pushdown`].
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>>;

    /// Plans the rows that match `request.query`, with the projection, filters and limit of
    /// `request` applied.
    async fn scan(
        &self,
        state: &dyn Session,
        request: TextMatchScan<'_>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>>;
}

/// The rows of a table that match a `text_match` query. It has the same schema as the table.
#[derive(Debug)]
pub struct TextMatchProvider {
    backend: Arc<dyn TextMatchBackend>,
    query: TextMatchQuery,
}

impl TextMatchProvider {
    /// Returns an error if `backend` cannot run `query`.
    pub fn try_new(
        backend: Arc<dyn TextMatchBackend>,
        query: TextMatchQuery,
    ) -> DataFusionResult<Self> {
        backend.validate_query(&query)?;
        Ok(Self { backend, query })
    }

    #[must_use]
    pub fn query(&self) -> &TextMatchQuery {
        &self.query
    }

    #[must_use]
    pub fn backend(&self) -> &Arc<dyn TextMatchBackend> {
        &self.backend
    }
}

#[async_trait]
impl TableProvider for TextMatchProvider {
    fn schema(&self) -> SchemaRef {
        self.backend.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        self.backend.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.backend
            .scan(
                state,
                TextMatchScan {
                    query: &self.query,
                    projection,
                    filters,
                    limit,
                },
            )
            .await
    }
}

/// Alias of the table scan in the plan [`TantivyTextMatchBackend`] builds.
const BASE_TABLE_ALIAS: &str = "text_match_base";
/// Alias of the index hits in the plan [`TantivyTextMatchBackend`] builds.
const HITS_ALIAS: &str = "text_match_hits";

/// A [`TextMatchBackend`] over a Tantivy full-text index kept beside the table.
///
/// The index returns the primary key of each matching document ([`TextMatchExec`]). A
/// `LeftSemi` join on the primary key then keeps the table rows that have a hit:
///
/// ```text
/// Limit (scan limit)
///   Projection (scan projection)
///     LeftSemi Join: base.pk = hits.pk
///       Filter (pushed filters)
///         TableScan: table
///       TableScan: hits (TextMatchExec)
/// ```
///
/// The table decides which rows exist: a stale index entry whose key is not in the table
/// matches nothing.
#[derive(Debug)]
pub struct TantivyTextMatchBackend {
    index: Arc<FullTextSearchFieldIndex>,
    table: Arc<dyn TableProvider>,
}

impl TantivyTextMatchBackend {
    /// `index` must index a column of `table`, keyed on columns of `table`.
    #[must_use]
    pub fn new(index: FullTextSearchFieldIndex, table: Arc<dyn TableProvider>) -> Self {
        Self {
            index: Arc::new(index),
            table,
        }
    }
}

#[async_trait]
impl TextMatchBackend for TantivyTextMatchBackend {
    fn schema(&self) -> SchemaRef {
        self.table.schema()
    }

    fn validate_query(&self, query: &TextMatchQuery) -> DataFusionResult<()> {
        self.index
            .parse_text_match_query(query.as_str())
            .map(|_| ())
            .map_err(|e| DataFusionError::Plan(format!("text_match: {e}")))
    }

    /// Every filter is applied exactly: the plan filters the table before the join.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        request: TextMatchScan<'_>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let schema = self.table.schema();
        let output_schema = match request.projection {
            Some(projection) => Arc::new(schema.project(projection)?),
            None => Arc::clone(&schema),
        };

        let mut base = LogicalPlanBuilder::scan(
            BASE_TABLE_ALIAS,
            provider_as_source(Arc::clone(&self.table)),
            None,
        )?;
        if let Some(filter) = conjunction(unnormalize_cols(request.filters.iter().cloned())) {
            base = base.filter(filter)?;
        }

        let hits = LogicalPlanBuilder::scan(
            HITS_ALIAS,
            provider_as_source(Arc::new(TextMatchHits {
                index: Arc::clone(&self.index),
                query: request.query.clone(),
            })),
            None,
        )?
        .build()?;

        let (base_keys, hit_keys): (Vec<Column>, Vec<Column>) = self
            .index
            .primary_key
            .iter()
            .map(|pk| {
                (
                    Column::new(Some(TableReference::bare(BASE_TABLE_ALIAS)), pk),
                    Column::new(Some(TableReference::bare(HITS_ALIAS)), pk),
                )
            })
            .unzip();

        let mut plan = base
            .join(hits, JoinType::LeftSemi, (base_keys, hit_keys), None)?
            .project(output_schema.fields().iter().map(|f| {
                Expr::Column(Column::new(
                    Some(TableReference::bare(BASE_TABLE_ALIAS)),
                    f.name(),
                ))
            }))?;
        if let Some(limit) = request.limit {
            plan = plan.limit(0, Some(limit))?;
        }

        state.create_physical_plan(&plan.build()?).await
    }
}

/// The primary keys of the documents that match a query, as a table for the join in
/// [`TantivyTextMatchBackend::scan`].
#[derive(Debug)]
struct TextMatchHits {
    index: Arc<FullTextSearchFieldIndex>,
    query: TextMatchQuery,
}

#[async_trait]
impl TableProvider for TextMatchHits {
    fn schema(&self) -> SchemaRef {
        self.index.primary_key_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(
            TextMatchExec::try_new(&self.index, self.query.to_string(), projection)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int32Array, Int64Array, RecordBatch, record_batch};
    use datafusion::{catalog::TableProvider, datasource::MemTable, prelude::SessionContext};
    use spice_table::Index;

    use super::{TantivyTextMatchBackend, TextMatchProvider, TextMatchQuery};
    use crate::generation::text_search::index::FullTextDatabaseIndex;

    /// A table of five rows, with `content` indexed for full-text search and keyed on `id`.
    async fn indexed_table() -> (Arc<dyn TableProvider>, FullTextDatabaseIndex) {
        let batch = record_batch!(
            ("id", Int32, [1, 2, 3, 4, 5]),
            (
                "service",
                Utf8,
                ["checkout", "checkout", "cart", "cart", "checkout"]
            ),
            (
                "content",
                Utf8,
                [
                    "failed to place order",
                    "order placed",
                    "failed to load cart",
                    "cart loaded",
                    "connection refused"
                ]
            )
        )
        .expect("valid test batch");
        let table: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).expect("valid test table"),
        );
        let index = FullTextDatabaseIndex::try_new(
            Arc::clone(&table),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[],
            false,
        )
        .expect("valid full-text index");
        index
            .compute_index(vec![batch])
            .await
            .expect("documents are indexed");
        index.reader.reload().expect("reader reloads");
        (table, index)
    }

    async fn provider(query: &str) -> TextMatchProvider {
        let (table, index) = indexed_table().await;
        let field_index = index
            .full_text_search_field_index("content")
            .expect("content is indexed");
        TextMatchProvider::try_new(
            Arc::new(TantivyTextMatchBackend::new(field_index, table)),
            TextMatchQuery::new(query),
        )
        .expect("query is valid")
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i32> {
        let mut ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .expect("id is projected")
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("id is Int32")
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    #[tokio::test]
    async fn scan_returns_the_matching_rows_of_the_table() {
        let ctx = SessionContext::new();
        ctx.register_table("m", Arc::new(provider("failed").await))
            .expect("table registers");

        let batches = ctx
            .sql("SELECT id, service, content FROM m")
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("query runs");
        assert_eq!(ids(&batches), vec![1, 3]);
        assert!(
            batches.iter().all(|batch| batch.num_columns() == 3),
            "the table's columns are kept"
        );
    }

    #[tokio::test]
    async fn scan_applies_pushed_filters_and_an_empty_projection() {
        let ctx = SessionContext::new();
        ctx.register_table("m", Arc::new(provider("+failed +order").await))
            .expect("table registers");
        let batches = ctx
            .sql("SELECT id FROM m WHERE service = 'checkout'")
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("query runs");
        assert_eq!(ids(&batches), vec![1]);

        let ctx = SessionContext::new();
        ctx.register_table("m", Arc::new(provider("failed OR cart").await))
            .expect("table registers");
        let batches = ctx
            .sql("SELECT count(*) AS n FROM m")
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("query runs");
        let n = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count is Int64")
            .value(0);
        assert_eq!(n, 3, "rows 1, 3 and 4 match");
    }

    #[tokio::test]
    async fn an_invalid_query_is_rejected_at_planning() {
        let (table, index) = indexed_table().await;
        let field_index = index
            .full_text_search_field_index("content")
            .expect("content is indexed");
        let err = TextMatchProvider::try_new(
            Arc::new(TantivyTextMatchBackend::new(field_index, table)),
            TextMatchQuery::new("no_such_field:order"),
        )
        .expect_err("a query on a field the index does not have is invalid");
        assert!(err.to_string().contains("text_match"), "{err}");
    }

    #[tokio::test]
    async fn explain_shows_the_unscored_match() {
        let ctx = SessionContext::new();
        ctx.register_table("m", Arc::new(provider("failed").await))
            .expect("table registers");
        let batches = ctx
            .sql("EXPLAIN SELECT id FROM m")
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("explain runs");
        let explain = arrow::util::pretty::pretty_format_batches(&batches)
            .expect("explain formats")
            .to_string();
        assert!(
            explain.contains("TextMatchExec q=failed, unscored"),
            "{explain}"
        );
        // The physical planner may swap the join sides, so match either semi join.
        assert!(explain.contains("Semi"), "{explain}");
    }
}
