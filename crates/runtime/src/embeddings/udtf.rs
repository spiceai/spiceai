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
//! A user-defined table function (UDTF) for performing vector search on a preexisting table that has an embedding configured on at least one of its columns.
//!
//! `vector_search(tbl`: `TableReference`, query: &str, col: Option<str>, limit: Option<usize>, `include_score`: Option<bool>)
//!
//! - tbl: Table to perform full text search upon. If the table does not support it (i.e. no index), and empty table is returned.
//! - query: Query to perform full text search against.
//! - col: If provided, use this column to compare vector search results against.
//! - limit:
//! - `include_score` (default true): If false, do not return `score` in the table projection.
//!
//! The schema of the resultant table will be: `schema(tbl) ∪ {score}`, where:
//!  - `score` (f32): The similarity score of the row with the request `query`.
//!  - `value` (UTF8): The subset of the column most relevant. For non-chunked embedding columns, `value` is the entire value.

use arrow::{
    array::{Array, FixedSizeListArray, StringArray},
    datatypes::Float32Type,
};
use arrow_schema::{DataType, Field, SchemaRef};
use async_openai::types::embeddings::EmbeddingInput;
use datafusion::common::exec_err;
use datafusion::datasource::ViewTable;
use datafusion::logical_expr::{ColumnarValue, DocSection, Documentation, Signature, Volatility};
use datafusion::{
    catalog::{Session, TableFunctionImpl, TableProvider},
    common::Column,
    datasource::{DefaultTableSource, TableType},
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{Operator, SortExpr, expr::ScalarFunction},
    physical_plan::ExecutionPlan,
    prelude::{Expr, lit},
    scalar::ScalarValue,
};

use datafusion_expr::{
    LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDFImpl, TableProviderFilterPushDown,
    binary_expr, ident,
};
#[cfg(any(feature = "s3_vectors", feature = "elasticsearch"))]
use futures::FutureExt;
#[cfg(feature = "models")]
use runtime_datafusion_udfs::embed::EMBED_UDF_NAME;
#[cfg(not(feature = "models"))]
const EMBED_UDF_NAME: &str = "embed";
use search::generation::CandidateGeneration;
use search::generation::util::get_primary_keys;
use std::{
    cmp::min,
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock, Weak},
};

use runtime_datafusion_udfs::cosine_distance::COSINE_DISTANCE_UDF_NAME;
use search::{SEARCH_SCORE_COLUMN_NAME, generation::util::append_fields, provider::UdtfSource};
use snafu::ResultExt;

use crate::datafusion::{SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA};
use crate::{datafusion::DataFusion, model::EmbeddingModelStore};

use runtime_request_context::{AsyncMarker, RequestContext};
use runtime_search::{
    candidate::vector::ChunkedNonIndexVectorGeneration,
    embeddings::table::EmbeddingTable,
    search_engine::ExplicitPrimaryKeys,
    udtf::{EmbeddingColumnConfig, table_ref_from_column_expr},
};

#[cfg(any(feature = "s3_vectors", feature = "elasticsearch"))]
use {
    crate::search::util::find_index_in_table_provider, search::index::SearchIndex,
    search::provider::SearchQueryProvider,
};

#[cfg(feature = "elasticsearch")]
use crate::accelerated::AcceleratedTable;

#[cfg(feature = "s3_vectors")]
use search::index::s3_vectors::S3Vector;

#[cfg(any(feature = "s3_vectors", feature = "elasticsearch"))]
use search::index::chunking::ChunkedSearchIndex;

#[cfg(feature = "elasticsearch")]
use search::index::elasticsearch::ElasticsearchIndex;

use tokio::sync::RwLock;

use runtime_search::udtf::{DistanceMetric, VECTOR_SEARCH_UDTF_NAME, VectorSearchTableFuncArgs};

/// Upper bound on the number of query strings accepted by `vector_search` when
/// invoked in late-interaction (multi-query) mode. Each query produces its own
/// subplan that is `UNIONed` together, so unbounded arrays can blow up the
/// logical plan size and runtime work.
const VECTOR_SEARCH_MAX_QUERIES: usize = 32;

/// Creates a `UserDefined` signature that allows named parameters (like `rank_weight => X`)
/// to pass through for RRF (Reciprocal Rank Fusion) operations.
///
/// This is required because `DataFusion` v51+ rejects named arguments for functions that use
/// `VariadicAny` signature. The `UserDefined` signature type allows us to:
/// 1. Accept any types (like `VariadicAny`)
/// 2. Support named parameters via `with_parameter_names()`
pub static VECTOR_SEARCH_SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    // Parameter names that can be passed as named arguments.
    // These are passthrough parameters used by RRF and other table functions.
    let param_names = vec![
        "tbl".to_string(),
        "query".to_string(),
        "column".to_string(),
        "limit".to_string(),
        "include_score".to_string(),
        "rank_weight".to_string(),
        "distance_metric".to_string(),
    ];
    match Signature::user_defined(Volatility::Stable).with_parameter_names(param_names) {
        Ok(sig) => sig,
        Err(_) => Signature::variadic_any(Volatility::Stable),
    }
});

static VECTOR_SEARCH_DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| Documentation {
    doc_section: DocSection::default(),
    description: "Runs vector search over a configured embedding/vector index.".to_string(),
    syntax_example: "vector_search(tbl, 'query text'[, column])".to_string(),
    sql_example: None,
    arguments: Some(vec![
        (
            "tbl".to_string(),
            "Dataset or table reference with an embedding/vector index.".to_string(),
        ),
        ("query".to_string(), "Search query text.".to_string()),
        (
            "column".to_string(),
            "Optional indexed column to search when the dataset has multiple vector indexes."
                .to_string(),
        ),
        (
            "limit".to_string(),
            "Optional maximum number of search results.".to_string(),
        ),
        (
            "include_score".to_string(),
            "Whether to include the search score column; defaults to true.".to_string(),
        ),
        (
            "rank_weight".to_string(),
            "Optional per-query weighting factor when nested inside rrf().".to_string(),
        ),
        (
            "distance_metric".to_string(),
            "Optional vector distance metric such as cosine or l2.".to_string(),
        ),
    ]),
    alternative_syntax: None,
    related_udfs: Some(vec!["rrf".to_string(), "rerank".to_string()]),
});

#[derive(Debug, Clone)]
pub struct VectorSearchTableFunc {
    // This needs to be a weak reference because the DataFusion instance contains the SessionContext which contains this UDTF.
    df: Weak<DataFusion>,

    // store a pointer to use for Hash/Eq since UDTF impls require this trait bound but we cannot feasibly make `DataFusion` implement them.
    df_ptr: u64,

    explicit_pks: ExplicitPrimaryKeys,
}

impl PartialEq for VectorSearchTableFunc {
    fn eq(&self, other: &Self) -> bool {
        self.df_ptr == other.df_ptr && self.explicit_pks.ptr_eq(&other.explicit_pks)
    }
}

impl Eq for VectorSearchTableFunc {}

impl std::hash::Hash for VectorSearchTableFunc {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.df_ptr.hash(state);
    }
}

pub fn parse_limit_scalar(scalar: &ScalarValue) -> Result<u64, DataFusionError> {
    runtime_search::request::check_sql_search_limit(parse_non_negative_limit(scalar)?)
}

fn parse_non_negative_limit(scalar: &ScalarValue) -> Result<u64, DataFusionError> {
    match scalar {
        ScalarValue::Int64(Some(limit)) => u64::try_from(*limit).map_err(|_| {
            DataFusionError::Plan(format!(
                "Limit argument must be a non-negative integer, but got {limit}."
            ))
        }),
        ScalarValue::UInt64(Some(limit)) => Ok(*limit),
        ScalarValue::Utf8(Some(limit_str)) => limit_str.parse::<u64>().map_err(|_| {
            DataFusionError::Plan(format!(
                "Limit argument must be a non-negative integer, but got '{limit_str}'."
            ))
        }),
        _ => Err(DataFusionError::Plan(format!(
            "Limit argument must be a non-negative integer, but got {scalar}."
        ))),
    }
}

impl VectorSearchTableFunc {
    /// The columns that order rows tied on `_score`: the table's primary key, else the configured
    /// `row_id` (`explicit_pks`). This is the order `/v1/search` uses for the same table, so a
    /// tie at a generator's cutoff and at the response's cutoff is broken by the same key.
    fn tie_break_keys(
        &self,
        tbl: &datafusion::common::TableReference,
        table_provider: &Arc<dyn TableProvider>,
    ) -> Vec<String> {
        get_primary_keys(table_provider)
            .ok()
            .filter(|keys| !keys.is_empty())
            .or_else(|| self.explicit_pks.get(tbl))
            .unwrap_or_default()
    }

    #[must_use]
    pub fn new(df: Weak<DataFusion>, explicit_pks: ExplicitPrimaryKeys) -> Self {
        let ptr = df.as_ptr().addr() as u64;
        Self {
            df,
            explicit_pks,
            df_ptr: ptr,
        }
    }

    fn scalar_invocation_error<T>() -> Result<T, DataFusionError> {
        exec_err!("{VECTOR_SEARCH_UDTF_NAME} does not support scalar invocation.")
    }
}

impl VectorSearchTableFunc {
    pub fn to_expr(args: &VectorSearchTableFuncArgs) -> DataFusionResult<Vec<Expr>> {
        args.to_expr()
    }

    /// Parse the query argument of `vector_search(tbl, <query>, ...)`.
    /// Accepts either a single Utf8 string literal, or a `make_array(...)`
    /// (i.e. SQL `[...]` / `ARRAY[...]`) whose elements are all Utf8
    /// literals. Returns a non-empty `Vec<String>`.
    fn parse_query_arg(query: Option<&Expr>) -> DataFusionResult<Vec<String>> {
        match query {
            Some(Expr::Literal(ScalarValue::Utf8(Some(q)), None)) => Ok(vec![q.clone()]),
            Some(Expr::ScalarFunction(ScalarFunction { func, args }))
                if func.name().eq_ignore_ascii_case("make_array") =>
            {
                if args.is_empty() {
                    return Err(DataFusionError::Plan(
                        "Multi-query array must contain at least one query string.".to_string(),
                    ));
                }
                if args.len() > VECTOR_SEARCH_MAX_QUERIES {
                    return Err(DataFusionError::Plan(format!(
                        "Multi-query array is limited to {VECTOR_SEARCH_MAX_QUERIES} query strings, got {}.",
                        args.len()
                    )));
                }
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    match a {
                        Expr::Literal(ScalarValue::Utf8(Some(s)), _) => out.push(s.clone()),
                        other => {
                            return Err(DataFusionError::Plan(format!(
                                "Multi-query array elements must be string literals, got {other:?}."
                            )));
                        }
                    }
                }
                Ok(out)
            }
            // SQL array literal syntax: ['a', 'b', 'c'] parses as ScalarValue::List
            Some(Expr::Literal(ScalarValue::List(arr), None)) => {
                let inner = arr.value(0);
                let strings = inner
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Plan(
                            "Multi-query array elements must be strings.".to_string(),
                        )
                    })?;
                if strings.is_empty() {
                    return Err(DataFusionError::Plan(
                        "Multi-query array must contain at least one query string.".to_string(),
                    ));
                }
                if strings.len() > VECTOR_SEARCH_MAX_QUERIES {
                    return Err(DataFusionError::Plan(format!(
                        "Multi-query array is limited to {VECTOR_SEARCH_MAX_QUERIES} query strings, got {}.",
                        strings.len()
                    )));
                }
                let mut out = Vec::with_capacity(strings.len());
                for i in 0..strings.len() {
                    if strings.is_null(i) {
                        return Err(DataFusionError::Plan(
                            "Multi-query array elements cannot be null.".to_string(),
                        ));
                    }
                    out.push(strings.value(i).to_string());
                }
                Ok(out)
            }
            other => Err(DataFusionError::Plan(format!(
                "Second argument must be a query string or array of query strings, but got {other:?}."
            ))),
        }
    }

    fn parse_args(args: &[Expr]) -> DataFusionResult<VectorSearchTableFuncArgs> {
        let (positional, named) = split_named_args(args);

        // Extract distance_metric from named args (vector_search-specific).
        // A non-string value is an error, so the search never silently runs
        // with the default metric instead of the requested one.
        let distance_metric = match named.get("distance_metric") {
            None => None,
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _)) => Some(DistanceMetric::parse(s)?),
            Some(other) => {
                return Err(DataFusionError::Plan(format!(
                    "Named 'distance_metric' argument must be a string literal, got {other}."
                )));
            }
        };

        let mut pos = positional.into_iter();

        let tbl = pos.next();
        let Some(Expr::Column(c)) = tbl else {
            return Err(DataFusionError::Plan(format!(
                "First argument must be a table reference, but got a different expression: {tbl:?}."
            )));
        };

        let tbl_ref = table_ref_from_column_expr(c);

        let query = pos.next();
        let queries = Self::parse_query_arg(query)?;
        let q = queries.first().cloned().ok_or_else(|| {
            DataFusionError::Plan(
                "Invalid arguments: vector_search query argument must contain at least one query value.".to_string(),
            )
        })?;

        let (column, limit, include_score) =
            parse_column_limit_score(&mut pos, &named, &tbl_ref.to_string(), &q)?;

        Ok(VectorSearchTableFuncArgs {
            tbl: tbl_ref
                .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                .into(),
            query: q,
            queries,
            column,
            limit,
            include_score,
            distance_metric,
        })
    }

    #[cfg(any(feature = "s3_vectors", feature = "elasticsearch"))]
    fn index_based_vector_table(
        tbl: &Arc<dyn TableProvider>,
        args: &VectorSearchTableFuncArgs,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let mut vector_indexes: Vec<Arc<dyn SearchIndex>> = Vec::new();

        #[cfg(feature = "s3_vectors")]
        {
            if let Some((s3_indexes, _)) = find_index_in_table_provider::<S3Vector>(tbl) {
                vector_indexes.extend(
                    s3_indexes
                        .into_iter()
                        .map(|c| Arc::new(c.clone()) as Arc<dyn SearchIndex>),
                );
            }
        }

        #[cfg(feature = "elasticsearch")]
        {
            if let Some((es_indexes, _)) = find_index_in_table_provider::<ElasticsearchIndex>(tbl) {
                vector_indexes.extend(
                    es_indexes
                        .into_iter()
                        .map(|c| Arc::new(c.clone()) as Arc<dyn SearchIndex>),
                );
            }
        }

        // Chunked search indexes (used by both S3 Vectors and Elasticsearch engines
        // when chunking is enabled) are discovered once here to avoid registering
        // the same `ChunkedSearchIndex` twice when both features are enabled.
        if let Some((chunked_indexes, _)) = find_index_in_table_provider::<ChunkedSearchIndex>(tbl)
        {
            vector_indexes.extend(
                chunked_indexes
                    .into_iter()
                    .map(|c| Arc::new(c.clone()) as Arc<dyn SearchIndex>),
            );
        }

        // Compound (writethrough) vector indexes: an in-memory warm index paired with a
        // vector engine index. Registered instead of the engine's concrete index, so
        // this arm is what discovers a warm-wrapped engine index.
        if let Some((compound_indexes, _)) =
            find_index_in_table_provider::<search::index::compound::CompoundVectorIndex>(tbl)
        {
            vector_indexes.extend(
                compound_indexes
                    .into_iter()
                    .map(|c| Arc::new(c.clone()) as Arc<dyn SearchIndex>),
            );
        }

        if vector_indexes.is_empty() {
            return Ok(None);
        }

        let vector_index_opt = if let Some(col) = &args.column {
            vector_indexes
                .into_iter()
                .find(|idx| *idx.search_column() == *col)
        } else {
            if vector_indexes.len() > 1 {
                return Err(DataFusionError::Plan(format!(
                    "User function 'vector_search' is called on table '{}' that has {} vector search columns. Must call 'vector_search' with column parameter, e.g. `vector_search(\"my table\", 'my query', my_embedded_col)`",
                    args.tbl,
                    vector_indexes.len()
                )));
            }
            vector_indexes.pop()
        };
        let Some(vector_index) = vector_index_opt else {
            return Ok(None);
        };

        // Index-backed providers (S3 vectors, Elasticsearch, DuckDB, chunked) ignore
        // `args.distance_metric` because their underlying `SearchIndex::query_table_provider`
        // takes only the query string and uses the metric the index was configured with.
        // Silently picking an index-configured metric while accepting a different one
        // from the user would produce surprising rankings — fail fast instead.
        if let Some(metric) = args.distance_metric {
            return Err(DataFusionError::Plan(format!(
                "vector_search on table '{}': distance_metric '{}' is not honored by the index-backed provider for this column ('{}'); the index uses its configured metric. Drop the distance_metric argument or remove the index to use the JIT path.",
                args.tbl,
                metric.as_str(),
                vector_index.search_column(),
            )));
        }

        // For Elasticsearch indexes, normalize the base table provider schema to strip any
        // List/FixedSizeList columns (e.g. the embedding vector). ES does not return these
        // columns, so they must be projected out of the base-table schema before
        // `SearchQueryProvider` builds the join — otherwise Arrow rejects the type mismatch.
        //
        // Prefer the federated provider's schema when the top-level table is an
        // `AcceleratedTable`, since the federated side already has the correct Arrow types
        // (e.g. FixedSizeList) whereas the accelerator may store them differently.
        #[cfg(feature = "elasticsearch")]
        let federated_tbl_storage: Arc<dyn TableProvider>;
        #[cfg(feature = "elasticsearch")]
        let normalized_tbl_storage: Arc<dyn TableProvider>;
        // For Elasticsearch indexes, normalize the base table provider schema to match
        // what the ES HTTP client produces (e.g. LargeUtf8 → Utf8). This ensures that
        // HashJoinExec key types match on both sides of the join.
        #[cfg(feature = "elasticsearch")]
        let tbl: &Arc<dyn TableProvider> = if let Some(es_index) =
            vector_index.as_any().downcast_ref::<ElasticsearchIndex>()
        {
            let source_for_normalize = if let Some(acc) = spice_table::find_layer::<AcceleratedTable>(
                tbl.as_ref(),
                spice_table::LayerWalk::Read,
            ) && let Some(fed) =
                acc.get_federated_table_ref().try_table_provider_sync_ref()
            {
                federated_tbl_storage = Arc::clone(fed);
                &federated_tbl_storage
            } else {
                tbl
            };
            normalized_tbl_storage =
                es_index.normalize_source_table(Arc::clone(source_for_normalize))?;
            &normalized_tbl_storage
        } else {
            tbl
        };

        Ok(Some(Arc::new(
            SearchQueryProvider::try_from_index(
                &vector_index,
                Arc::clone(tbl),
                args.query.as_str(),
                args.limit,
            )?
            .with_udtf_source(UdtfSource::VectorSearch {
                table: args.tbl.to_string(),
                query: args.query.clone(),
                column: args.column.clone(),
                limit: args.limit,
                include_score: args.include_score,
                distance_metric: args.distance_metric.map(|m| m.as_str().to_string()),
            })
            .with_include_score(args.include_score.unwrap_or(true))
            .call_on_scan(Arc::new(|| {
                async {
                    let request_context = RequestContext::current(AsyncMarker::new().await);
                    telemetry::track_vector_search(&request_context.to_dimensions());
                }
                .boxed()
            })),
        )))
    }
}

impl TableFunctionImpl for VectorSearchTableFunc {
    fn volatility(&self) -> Volatility {
        Volatility::Stable
    }

    /// Runs the search once for each row of a `LATERAL` input whose query reads its columns,
    /// as in `FROM q CROSS JOIN LATERAL vector_search(docs, q.term)`. A row with a NULL query
    /// finds nothing.
    fn bind_with_input(
        &self,
        args: datafusion::catalog::TableFunctionArgs,
        input: &datafusion::common::DFSchema,
    ) -> datafusion::common::Result<
        Option<datafusion::physical_plan::table_function::TableFunctionBinding>,
    > {
        runtime_datafusion_udfs::lateral::bind_per_row(
            VECTOR_SEARCH_UDTF_NAME,
            Arc::new(self.clone()),
            &args,
            input,
            runtime_datafusion_udfs::lateral::NullRows::Skip,
        )
    }

    fn call(&self, args: &[Expr]) -> DataFusionResult<Arc<dyn TableProvider>> {
        let args = Self::parse_args(args)?;
        let table = args.tbl.clone();
        // Every provider a call returns leaves through here, so each names the table
        // the call searches, whichever index answers it.
        let provider = self.search(args)?;
        if searched_table(provider.as_ref()).is_some() {
            return Ok(provider);
        }
        Ok(search::provider::naming_searched_table(provider, &table))
    }
}

impl VectorSearchTableFunc {
    /// The provider that answers one `vector_search` call, from the index or the
    /// embeddings the table has.
    fn search(&self, args: VectorSearchTableFuncArgs) -> DataFusionResult<Arc<dyn TableProvider>> {
        let df = self.df.upgrade().ok_or_else(|| {
            DataFusionError::Plan(format!(
                "An unexpected error occurred when calling {VECTOR_SEARCH_UDTF_NAME}(). Report an issue on GitHub: https://github.com/spiceai/spiceai/issues.\nDetails: DataFusion instance has been dropped."
            ))
        })?;
        let Some(table_provider) = df.get_table_sync(&args.tbl) else {
            return Err(DataFusionError::Plan(format!(
                "Table '{}' does not exist.",
                args.tbl
            )));
        };

        // For table with a vector engine, use it.
        #[cfg(any(feature = "s3_vectors", feature = "elasticsearch"))]
        if let Some(table_provider) = Self::index_based_vector_table(&table_provider, &args)? {
            return Ok(table_provider);
        }

        // If an embedding column is defined, fallback to JIT or.
        let Some(embedding_table_provider) = spice_table::find_layer::<EmbeddingTable>(
            table_provider.as_ref(),
            spice_table::LayerWalk::Read,
        ) else {
            // A sidecar's Spice table is searched by the upstream that holds its
            // embeddings. One call carries one query.
            if args.queries.len() <= 1
                && let Some(delegated) = runtime_search::delegated::delegated_search(
                    table_provider.as_ref(),
                    &UdtfSource::VectorSearch {
                        table: args.tbl.to_string(),
                        query: args.query.clone(),
                        column: args.column.clone(),
                        limit: args.limit,
                        include_score: args.include_score,
                        distance_metric: args.distance_metric.map(|m| m.as_str().to_string()),
                    },
                )
            {
                return Ok(delegated);
            }
            return Err(DataFusionError::Plan(format!(
                "Table '{}' does not have an embedding index.",
                args.tbl
            )));
        };

        let (col, _) = args.get_column_and_config(&embedding_table_provider.embedded_columns)?;
        // Both chunked-scalar and multi-vector (list-typed) columns use
        // the same UNNEST-based non-indexed search path, but with
        // different scan modes.
        let is_multi_vector = embedding_table_provider.is_multi_vector(col.as_str());
        if embedding_table_provider.is_chunked(col.as_str()) || is_multi_vector {
            let state = df.ctx.state();
            let Some(embed_udf) = state.scalar_functions().get(EMBED_UDF_NAME) else {
                return Err(DataFusionError::Plan(format!(
                    "'{VECTOR_SEARCH_UDTF_NAME}()' requires missing UDF: '{EMBED_UDF_NAME}'",
                )));
            };

            // Unsafe: worse case is metric without dimensions.
            let mut dimensions = unsafe { RequestContext::current_sync().to_dimensions() };
            if is_multi_vector {
                dimensions.push(opentelemetry::KeyValue::new("multi_vector", true));
                if let Some(agg) = embedding_table_provider.multi_vector_aggregation(col.as_str()) {
                    dimensions.push(opentelemetry::KeyValue::new(
                        "multi_vector_aggregation",
                        agg.to_string(),
                    ));
                }
            }
            telemetry::track_vector_search(&dimensions);
            let pks = self
                .explicit_pks
                .get(&args.tbl)
                .or_else(|| get_primary_keys(&table_provider).ok());

            let model_name = embedding_table_provider
                .get_embedding_model_used_by(&col)
                .unwrap_or_default();
            let pks_vec = pks.unwrap_or_default();
            let tie_break_columns = self.tie_break_keys(&args.tbl, &table_provider);

            let table = if is_multi_vector {
                if args.queries.len() > 1 {
                    // Multi-query × multi-vector → ColBERT-style
                    // late-interaction: `SUM_{q in Q} MAX_{d in D} cos(q, d)`.
                    ChunkedNonIndexVectorGeneration::new_late_interaction(
                        &table_provider,
                        &args.tbl,
                        embed_udf,
                        model_name,
                        pks_vec,
                        &col,
                        args.queries.clone(),
                    )
                    .search(args.query, None)?
                } else {
                    let aggregation = embedding_table_provider
                        .multi_vector_aggregation(col.as_str())
                        .unwrap_or_default();
                    ChunkedNonIndexVectorGeneration::new_list_multi(
                        &table_provider,
                        &args.tbl,
                        embed_udf,
                        model_name,
                        pks_vec,
                        &col,
                        aggregation,
                    )
                    .search(args.query, None)?
                }
            } else {
                if args.queries.len() > 1 {
                    return Err(DataFusionError::Plan(format!(
                        "Multi-query `vector_search(tbl, [q1, q2, ...], col)` requires a multi-vector (list-typed) column; column '{col}' is scalar."
                    )));
                }
                ChunkedNonIndexVectorGeneration::new(
                    &table_provider,
                    &args.tbl,
                    embed_udf,
                    model_name,
                    pks_vec,
                    &col,
                )
                .search(args.query, None)?
            };
            return Ok(Arc::new(TopKByScoreProvider {
                searched_table: args.tbl.clone(),
                candidates: alias_value_to_match(table)?,
                base_columns: table_provider
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect(),
                limit: args.limit,
                tie_break_columns,
            }));
        }

        let primary_keys = self.tie_break_keys(&args.tbl, &table_provider);
        Ok(Arc::new(VectorSearchUDTFProvider {
            args,
            underlying: Arc::clone(&table_provider),
            primary_keys,
            embedded_columns: embedding_table_provider.embedded_columns.clone(),
            embedding_models: Arc::clone(&embedding_table_provider.embedding_models),
        }))
    }
}

/// This is a stub implementation, so that we can nest UDTF function invocations
impl ScalarUDFImpl for VectorSearchTableFunc {
    fn name(&self) -> &str {
        VECTOR_SEARCH_UDTF_NAME
    }

    fn signature(&self) -> &Signature {
        &VECTOR_SEARCH_SIGNATURE
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&*VECTOR_SEARCH_DOCUMENTATION)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DataFusionResult<DataType> {
        Self::scalar_invocation_error()
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        Self::scalar_invocation_error()
    }

    /// Required for `UserDefined` signature - accepts any types like `VariadicAny` would.
    fn coerce_types(&self, arg_types: &[DataType]) -> DataFusionResult<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }
}

/// A [`TableProvider`] produced from the [`VECTOR_SEARCH_UDTF_NAME`] UDTF for tables that do not have an explicit vector index.
///
/// This provider computes vector similarity scores on-the-fly using the embedding model,
/// without relying on a pre-built vector index.
#[derive(Debug, Clone)]
pub struct VectorSearchUDTFProvider {
    args: VectorSearchTableFuncArgs,
    underlying: Arc<dyn TableProvider>,
    /// Columns that order rows tied on `_score`: the table's primary key, else the configured
    /// `row_id`. Empty when the table has neither.
    primary_keys: Vec<String>,
    embedded_columns: HashMap<String, EmbeddingColumnConfig>,
    embedding_models: Arc<RwLock<EmbeddingModelStore>>,
}

impl VectorSearchUDTFProvider {
    /// Returns the arguments used to create this provider.
    #[must_use]
    pub fn args(&self) -> &VectorSearchTableFuncArgs {
        &self.args
    }

    /// Embed the query argument and convert to [`Float32Array`].
    async fn vector(
        &self,
        col: &str,
        cfg: &EmbeddingColumnConfig,
    ) -> Result<FixedSizeListArray, Box<dyn std::error::Error + Send + Sync>> {
        // Not held while embedding, so a model load or reload does not wait on the provider.
        let embedding_model = self
            .embedding_models
            .read()
            .await
            .get(&cfg.model_name)
            .cloned();
        let Some(embedding_model) = embedding_model else {
            return Err(Box::from(format!(
                "Column '{col}' in '{}' requires '{}' embedding model, but is not available.",
                self.args.tbl, cfg.model_name
            )));
        };
        let resp = embedding_model
            .embed(EmbeddingInput::String(self.args.query.clone()))
            .await
            .boxed()?;
        let Some(v) = resp.first().cloned() else {
            return Err(Box::from(format!(
                "Embedding model '{}' produced no embedding for the query '{}'.",
                cfg.model_name,
                self.args.query.clone()
            )));
        };
        let Ok(size) = i32::try_from(v.len()) else {
            return Err(Box::from(format!(
                "Embedding vector size '{}' is greater that 32-bit integer.",
                v.len()
            )));
        };

        Ok(
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                vec![Some(v.into_iter().map(Some).collect::<Vec<_>>())],
                size,
            ),
        )
    }
}

#[async_trait::async_trait]
impl TableProvider for VectorSearchUDTFProvider {
    fn schema(&self) -> SchemaRef {
        // When the caller asked `include_score => false`, don't advertise `_score`
        // in the schema. The scan body also omits it from the final projection.
        if matches!(self.args.include_score, Some(false)) {
            return self.underlying.schema();
        }
        // `_score` is nullable. Every scoring function `scan` can pick
        // (`cosine_distance`, `array_distance`, `inner_product`) returns NULL when the
        // distance is undefined (a NaN component, a NULL element), so the plan `scan`
        // builds reports `_score` as nullable. This schema is what the logical plan,
        // and so Flight SQL `GetFlightInfo`, advertises; it must match the batches the
        // scan streams, or clients that check the two (ADBC, arrow-go) reject the result.
        append_fields(
            &self.underlying.schema(),
            vec![Arc::new(Field::new(
                SEARCH_SCORE_COLUMN_NAME.to_string(),
                arrow_schema::DataType::Float64,
                true,
            ))],
        )
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        let schema = self.underlying.schema();
        let base_field_names: HashSet<&str> =
            schema.fields().iter().map(|f| f.name().as_str()).collect();

        filters
            .iter()
            .map(|f| {
                // Only push down filters whose columns all exist in the underlying table.
                // Filters on computed columns (e.g. _score) are not pushable.
                let pushable = f
                    .column_refs()
                    .iter()
                    .all(|c| base_field_names.contains(c.name()));

                Ok(if pushable {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                })
            })
            .collect()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let request_context = RequestContext::current(AsyncMarker::new().await);
        telemetry::track_vector_search(&request_context.to_dimensions());
        let (embed_col, cfg) = self.args.get_column_and_config(&self.embedded_columns)?;

        let query_vector = self
            .vector(&embed_col, &cfg)
            .await
            .map_err(DataFusionError::External)?;

        // TODO: eventually this will need to be a join on underlying, and auxiliary table.
        let mut scan = LogicalPlanBuilder::scan(
            self.args.tbl.clone(),
            Arc::new(DefaultTableSource::new(Arc::clone(&self.underlying))),
            None,
        )?;

        if let Some(f) = filters.iter().cloned().reduce(Expr::and) {
            scan = scan.filter(f)?;
        }

        // Whether this invocation wants the `_score` column projected to the caller.
        // Defaults to true for backward compatibility. When false, we skip it in the
        // final projection (and the schema already omits it — see `schema()`).
        let include_score = self.args.include_score.unwrap_or(true);
        let search_field_index = if include_score {
            Some(
                self.schema()
                    .index_of(SEARCH_SCORE_COLUMN_NAME)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
            )
        } else {
            None
        };

        let mut final_expr: Vec<Expr> = self
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(i, f)| {
                // `SEARCH_SCORE_COLUMN_NAME` not a simple projection, constructed below.
                if f.name() == SEARCH_SCORE_COLUMN_NAME {
                    return None;
                }
                // Check it is in projection
                if projection.is_none_or(|proj| proj.contains(&i)) {
                    Some(ident(f.name()))
                } else {
                    None
                }
            })
            .collect();

        let mut base_expr = final_expr.clone();

        // Keep the embedding column in the inner projection even when it is not requested
        // in the final output. This gives `_score` a stable slot that does not collide
        // with other projected columns (e.g. recency columns used by RRF rewrites).
        let embedding_col_name = runtime_search::embedding_col!(embed_col);
        if !base_expr
            .iter()
            .any(|expr| expr.qualified_name().1 == embedding_col_name)
        {
            base_expr.push(ident(embedding_col_name.clone()));
        }

        // Rows with NULL embeddings cannot participate in vector search. Exclude
        // them before scoring and limiting so a caller's outer `ORDER BY _score
        // DESC` cannot promote NULL scores ahead of real matches.
        scan = scan.filter(ident(embedding_col_name.clone()).is_not_null())?;

        // Pick the scoring expression based on the requested distance metric.
        // In all cases the result is monotonically increasing with similarity
        // (higher == more similar) so the downstream `ORDER BY _score DESC` is correct.
        let metric = self.args.distance_metric.unwrap_or(DistanceMetric::Cosine);
        let embed_expr = ident(embedding_col_name);
        let query_lit = lit(ScalarValue::FixedSizeList(Arc::new(query_vector)));

        let score_expr: Expr = match metric {
            DistanceMetric::Cosine => {
                let Some(cosine_distance_udf) = state
                    .scalar_functions()
                    .get(COSINE_DISTANCE_UDF_NAME)
                    .cloned()
                else {
                    return Err(DataFusionError::Execution(format!(
                        "UDF '{COSINE_DISTANCE_UDF_NAME}' is required to perform {VECTOR_SEARCH_UDTF_NAME}, but it is not defined."
                    )));
                };
                // score = 1 - cosine_distance (higher == closer)
                binary_expr(
                    lit(1.0),
                    Operator::Minus,
                    Expr::ScalarFunction(ScalarFunction {
                        func: cosine_distance_udf,
                        args: vec![query_lit.clone(), embed_expr.clone()],
                    }),
                )
            }
            DistanceMetric::L2 => {
                // DataFusion's `array_distance` is Euclidean (L2). Negate so higher == closer.
                let Some(array_distance_udf) =
                    state.scalar_functions().get("array_distance").cloned()
                else {
                    return Err(DataFusionError::Execution(format!(
                        "UDF 'array_distance' is required for distance_metric => 'l2' in {VECTOR_SEARCH_UDTF_NAME}, but it is not registered."
                    )));
                };
                binary_expr(
                    lit(0.0),
                    Operator::Minus,
                    Expr::ScalarFunction(ScalarFunction {
                        func: array_distance_udf,
                        args: vec![query_lit.clone(), embed_expr.clone()],
                    }),
                )
            }
            DistanceMetric::Dot => {
                // inner_product already returns higher-is-more-similar; no negation needed.
                let Some(inner_product_udf) = state
                    .scalar_functions()
                    .get(runtime_datafusion_udfs::inner_product::INNER_PRODUCT_UDF_NAME)
                    .cloned()
                else {
                    return Err(DataFusionError::Execution(format!(
                        "UDF '{}' is required for distance_metric => 'dot' in {VECTOR_SEARCH_UDTF_NAME}, but it is not registered.",
                        runtime_datafusion_udfs::inner_product::INNER_PRODUCT_UDF_NAME
                    )));
                };
                Expr::ScalarFunction(ScalarFunction {
                    func: inner_product_udf,
                    args: vec![query_lit, embed_expr],
                })
            }
        };

        base_expr.push(score_expr.clone().alias(SEARCH_SCORE_COLUMN_NAME));

        // Rows tied on `_score` (duplicate or identical embeddings) are ordered by primary key so
        // `limit` keeps the same rows on every run; without a primary key, by the embedded column.
        let mut tie_break = self.primary_keys.clone();
        if tie_break.is_empty() {
            tie_break.push(embed_col.clone());
        }
        for name in &tie_break {
            if !base_expr
                .iter()
                .any(|expr| expr.qualified_name().1 == *name)
            {
                base_expr.push(ident(name));
            }
        }
        let mut sort_exprs = vec![SortExpr::new(score_expr.clone(), false, false)];
        sort_exprs.extend(
            tie_break
                .iter()
                .map(|name| SortExpr::new(ident(name), true, true)),
        );

        // Only project `_score` into the output when the caller asked for it
        // AND either asked for all columns or explicitly projected that index.
        if let Some(idx) = search_field_index
            && projection.is_none_or(|proj| proj.contains(&idx))
        {
            final_expr.push(score_expr.clone().alias(SEARCH_SCORE_COLUMN_NAME));
        }

        let final_plan = scan
            .project(base_expr)?
            .sort(sort_exprs)?
            .limit(0, Some(resolve_limit(self.args.limit, limit)))?
            // Keep the score calculation and helper columns in a subquery,
            // then project the user-visible output schema.
            .alias("tbl")?
            .project(final_expr)?
            .build()?;

        state.create_physical_plan(&final_plan).await
    }
}

/// The number of rows `vector_search` returns when neither its `limit` argument nor the
/// enclosing query bounds it.
const DEFAULT_VECTOR_SEARCH_LIMIT: usize = 1000;

/// Pick the number of rows a `vector_search` scan returns from
///   1. the `limit` argument of `vector_search`, and
///   2. the limit the enclosing query pushed into the scan,
///
/// taking the smaller when both are set.
fn resolve_limit(requested: Option<usize>, scan_limit: Option<usize>) -> usize {
    match (requested, scan_limit) {
        (Some(l), None) | (None, Some(l)) => l,
        (None, None) => DEFAULT_VECTOR_SEARCH_LIMIT,
        (Some(a), Some(b)) => min(a, b),
    }
}

/// Create a new [`TableProvider`] where columns named `value` are aliased to `match`.
///
/// This is used in chunked table providers which expose 'value' for [`CandidateGeneration`], but match in [`VECTOR_SEARCH_UDTF_NAME`] UDTF.
fn alias_value_to_match(
    tbl: Arc<dyn TableProvider>,
) -> Result<Arc<dyn TableProvider>, DataFusionError> {
    let bldr = LogicalPlanBuilder::scan("tbl", Arc::new(DefaultTableSource::new(tbl)), None)?;
    let cols = Arc::clone(bldr.schema())
        .columns()
        .into_iter()
        .map(|c| {
            if c.name() == "value" {
                Expr::Column(c).alias("_match")
            } else {
                Expr::Column(c)
            }
        })
        .collect::<Vec<Expr>>();
    Ok(Arc::new(ViewTable::new(bldr.project(cols)?.build()?, None)))
}

/// The table a provider this module defines searches for [`VectorSearchTableFunc`], or
/// `None` for any other provider. [`search::provider::searched_table`] reads the table of
/// the others a call returns.
pub(crate) fn searched_table(
    provider: &dyn TableProvider,
) -> Option<datafusion::common::TableReference> {
    if let Some(provider) = provider.downcast_ref::<VectorSearchUDTFProvider>() {
        return Some(provider.args.tbl.clone());
    }
    provider
        .downcast_ref::<TopKByScoreProvider>()
        .map(|provider| provider.searched_table.clone())
}

/// A [`TableProvider`] that returns a candidate table's best `limit` rows by `_score`.
///
/// The chunked and multi-vector `vector_search` paths take their candidates from
/// [`ChunkedNonIndexVectorGeneration`], whose plan ends in a join that adds the base table's
/// columns back. An `ORDER BY` under a join does not order the join's output, so the candidates
/// carry neither the score order nor `k`; this provider applies both above them. A filter that
/// reads only the base table's columns is applied before the limit, as [`VectorSearchUDTFProvider`]
/// applies it, so `k` counts the rows the filter keeps. A filter on a column the search adds
/// (`_score`, `_match`, `_value`, ...) is left above the limit.
#[derive(Debug)]
struct TopKByScoreProvider {
    /// The table `vector_search` was called on.
    searched_table: datafusion::common::TableReference,
    candidates: Arc<dyn TableProvider>,
    base_columns: HashSet<String>,
    limit: Option<usize>,
    /// Columns that order rows tied on `_score` (the primary key), so `limit` keeps the same rows
    /// on every run. A column the candidates do not carry is skipped.
    tie_break_columns: Vec<String>,
}

#[async_trait::async_trait]
impl TableProvider for TopKByScoreProvider {
    fn schema(&self) -> SchemaRef {
        self.candidates.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| {
                let reads_only_base_columns = f
                    .column_refs()
                    .iter()
                    .all(|c| self.base_columns.contains(c.name()));
                if reads_only_base_columns {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let mut plan = LogicalPlanBuilder::scan(
            "tbl",
            Arc::new(DefaultTableSource::new(Arc::clone(&self.candidates))),
            None,
        )?;
        if let Some(f) = filters.iter().cloned().reduce(Expr::and) {
            plan = plan.filter(f)?;
        }
        let candidate_schema = self.candidates.schema();
        let mut sort_exprs = vec![ident(SEARCH_SCORE_COLUMN_NAME).sort(false, false)];
        sort_exprs.extend(
            self.tie_break_columns
                .iter()
                .filter(|name| candidate_schema.field_with_name(name).is_ok())
                .map(|name| ident(name).sort(true, true)),
        );
        plan = plan
            .sort(sort_exprs)?
            .limit(0, Some(resolve_limit(self.limit, limit)))?;
        if let Some(projection) = projection {
            let schema = self.schema();
            plan = plan.project(projection.iter().map(|&i| ident(schema.field(i).name())))?;
        }
        state.create_physical_plan(&plan.build()?).await
    }
}

/// Split UDTF `args` into positional and named arguments.
///
/// Named args are those carrying a `spice.parameter_name` key in their
/// [`FieldMetadata`] (set by  `name => value` SQL syntax). Returns `(positional, named)`
/// where `named` maps parameter names to the corresponding expression.
fn split_named_args(args: &[Expr]) -> (Vec<&Expr>, HashMap<&str, &Expr>) {
    fn named_param(e: &Expr) -> Option<(&str, &Expr)> {
        match e {
            Expr::Literal(_, Some(meta)) => meta
                .inner()
                .get("spice.parameter_name")
                .map(|n| (n.as_str(), e)),
            Expr::Alias(alias) => alias
                .metadata
                .as_ref()
                .and_then(|m| m.inner().get("spice.parameter_name"))
                .map(|n| (n.as_str(), alias.expr.as_ref())),
            _ => None,
        }
    }
    let mut named: HashMap<&str, &Expr> = HashMap::new();
    let positional: Vec<&Expr> = args
        .iter()
        .filter(|a| {
            if let Some((name, inner)) = named_param(a) {
                named.insert(name, inner);
                false
            } else {
                true
            }
        })
        .collect();
    (positional, named)
}

/// Resolve a single UDTF parameter from its positional and named-arg sources.
///
/// Returns `Err` if the parameter was supplied both positionally and as a
/// named argument (ambiguous). Otherwise returns the positional value, the
/// named value (via `extract`), or `None`.
fn resolve_positional_or_named<T>(
    positional: Option<T>,
    named: &HashMap<&str, &Expr>,
    name: &str,
    extract: impl FnOnce(&Expr) -> DataFusionResult<Option<T>>,
) -> DataFusionResult<Option<T>> {
    if positional.is_some() && named.contains_key(name) {
        return Err(DataFusionError::Plan(format!(
            "Duplicate '{name}' argument: provided both positionally and as a named argument."
        )));
    }
    if positional.is_none()
        && let Some(expr) = named.get(name)
    {
        return extract(expr);
    }
    Ok(positional)
}

/// Parse the optional `(column, limit, include_score)` triplet shared by
/// `vector_search` and `text_search` UDTFs.
///
/// Reads up to three remaining positional args (after `tbl` and `query` have
/// been consumed), then merges any matching named overrides from `named`.
/// The `include_score` default (`true`) is applied only after the named-arg
/// merge so that `include_score => false` is never silently dropped.
///
/// `tbl_display` and `query_display` are used only in error messages.
fn parse_column_limit_score<'a>(
    positional: &mut impl Iterator<Item = &'a Expr>,
    named: &HashMap<&str, &Expr>,
    tbl_display: &str,
    query_display: &str,
) -> DataFusionResult<(Option<String>, Option<usize>, Option<bool>)> {
    let (column, limit, include_score) = match (
        positional.next(),
        positional.next(),
        positional.next(),
    ) {
        // No arguments
        (None, None, None) => (None, None, None),

        // Single argument cases
        (Some(Expr::Column(Column { name: col, .. })), None, None) => {
            (Some(col.clone()), None, None)
        }
        (Some(Expr::Literal(scalar, None)), None, None) => {
            if let ScalarValue::Boolean(Some(include_score)) = *scalar {
                (None, None, Some(include_score))
            } else {
                (None, Some(parse_limit_scalar(scalar)?), None)
            }
        }

        // 2 of 3 arguments
        (Some(Expr::Column(Column { name: col, .. })), Some(Expr::Literal(scalar, None)), None) => {
            if let ScalarValue::Boolean(Some(include_score)) = *scalar {
                (Some(col.clone()), None, Some(include_score))
            } else {
                (Some(col.clone()), Some(parse_limit_scalar(scalar)?), None)
            }
        }
        (
            Some(Expr::Literal(scalar, None)),
            Some(Expr::Literal(ScalarValue::Boolean(Some(include_score)), None)),
            None,
        ) => (
            None,
            Some(parse_limit_scalar(scalar)?),
            Some(*include_score),
        ),

        // All three arguments provided
        (
            Some(Expr::Column(Column { name: col, .. })),
            Some(Expr::Literal(scalar, None)),
            Some(Expr::Literal(ScalarValue::Boolean(Some(include_score)), None)),
        ) => (
            Some(col.clone()),
            Some(parse_limit_scalar(scalar)?),
            Some(*include_score),
        ),

        // Invalid argument combinations
        (a, b, c) => {
            return Err(DataFusionError::Plan(format!(
                "Invalid arguments: ({tbl_display}, {query_display}, {a:?}, {b:?}, {c:?}. Expected (table, query, [column, limit, include_score])."
            )));
        }
    };

    // Merge named overrides (with conflict detection).
    let column = resolve_positional_or_named(column, named, "column", |e| match e {
        Expr::Column(Column { name, .. }) => Ok(Some(name.clone())),
        Expr::Literal(ScalarValue::Utf8(Some(s)), _) => Ok(Some(s.clone())),
        other => Err(DataFusionError::Plan(format!(
            "Named 'column' argument must be a column reference or string, got {other:?}."
        ))),
    })?;
    let limit = resolve_positional_or_named(limit, named, "limit", |e| match e {
        Expr::Literal(scalar, _) => parse_limit_scalar(scalar).map(Some),
        other => Err(DataFusionError::Plan(format!(
            "Named 'limit' argument must be an integer, got {other:?}."
        ))),
    })?;
    let include_score =
        resolve_positional_or_named(include_score, named, "include_score", |e| match e {
            Expr::Literal(ScalarValue::Boolean(Some(b)), _) => Ok(Some(*b)),
            other => Err(DataFusionError::Plan(format!(
                "Named 'include_score' argument must be a boolean, got {other:?}."
            ))),
        })?;
    // Apply the `include_score` default once named-arg merge is done.
    let include_score = include_score.or(Some(true));

    let limit_usize = limit
        .map(|l| {
            usize::try_from(l).map_err(|_| {
                DataFusionError::Plan(format!("limit value {l} is out of range for usize."))
            })
        })
        .transpose()?;

    Ok((column, limit_usize, include_score))
}

#[cfg(test)]
mod tests {
    use super::{VectorSearchTableFunc, VectorSearchTableFuncArgs};
    use crate::embeddings::udtf::VectorSearchUDTFProvider;
    use crate::model::EmbeddingModelStore;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::TableProvider;
    use datafusion::common::TableReference;
    use datafusion::datasource::MemTable;
    use datafusion::error::DataFusionError;
    use datafusion::logical_expr::expr::FieldMetadata;
    use datafusion::prelude::Expr;
    use datafusion::scalar::ScalarValue;
    use datafusion_expr::TableProviderFilterPushDown;
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{col, lit};
    use runtime_search::udtf::closest_column;
    use search::SEARCH_SCORE_COLUMN_NAME;
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    fn fields(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| (*s).to_string()).collect()
    }

    fn lit_utf8(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(s.to_string())), None)
    }

    #[test]
    fn closest_column_returns_close_match() {
        let cands = fields(&["content", "title", "body"]);
        assert_eq!(
            closest_column("contnet", &cands),
            Some("content".to_string())
        );
        // Case-insensitive
        assert_eq!(
            closest_column("CONTENT", &cands),
            Some("content".to_string())
        );
        // Exact match
        assert_eq!(closest_column("title", &cands), Some("title".to_string()));
    }

    #[test]
    fn closest_column_returns_none_for_distant() {
        let cands = fields(&["content", "title"]);
        assert_eq!(closest_column("xyzabc_unrelated", &cands), None);
    }

    #[test]
    fn closest_column_handles_empty_candidates() {
        assert_eq!(closest_column("anything", &[]), None);
    }

    #[test]
    fn test_parse_query_arg_single_string() {
        let q = lit_utf8("hello");
        let out = VectorSearchTableFunc::parse_query_arg(Some(&q)).expect("ok");
        assert_eq!(out, vec!["hello".to_string()]);
    }

    #[test]
    fn test_parse_query_arg_make_array() {
        use datafusion::functions_nested::make_array::make_array_udf;
        let make_array = make_array_udf();
        let q = Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::clone(&make_array),
            vec![lit_utf8("red"), lit_utf8("round")],
        ));
        let out = VectorSearchTableFunc::parse_query_arg(Some(&q)).expect("ok");
        assert_eq!(out, vec!["red".to_string(), "round".to_string()]);
    }

    #[test]
    fn test_parse_query_arg_make_array_non_string_element_rejected() {
        use datafusion::functions_nested::make_array::make_array_udf;
        let make_array = make_array_udf();
        let q = Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::clone(&make_array),
            vec![
                lit_utf8("red"),
                Expr::Literal(ScalarValue::Int32(Some(42)), None),
            ],
        ));
        let err = VectorSearchTableFunc::parse_query_arg(Some(&q)).expect_err("expected rejection");
        assert!(err.to_string().contains("must be string literals"));
    }

    #[test]
    fn test_parse_query_arg_empty_make_array_rejected() {
        use datafusion::functions_nested::make_array::make_array_udf;
        let make_array = make_array_udf();
        let q = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(&make_array), vec![]));
        let err = VectorSearchTableFunc::parse_query_arg(Some(&q)).expect_err("expected rejection");
        assert!(err.to_string().contains("at least one query string"));
    }

    fn list_literal(strs: &[&str]) -> Expr {
        use arrow::datatypes::DataType;
        let scalars: Vec<ScalarValue> = strs
            .iter()
            .map(|s| ScalarValue::Utf8(Some((*s).to_string())))
            .collect();
        let arr = ScalarValue::new_list_nullable(&scalars, &DataType::Utf8);
        Expr::Literal(ScalarValue::List(arr), None)
    }

    #[test]
    fn test_parse_query_arg_sql_array_literal() {
        let q = list_literal(&["climate", "economy", "anxiety"]);
        let out = VectorSearchTableFunc::parse_query_arg(Some(&q)).expect("ok");
        assert_eq!(
            out,
            vec![
                "climate".to_string(),
                "economy".to_string(),
                "anxiety".to_string()
            ]
        );
    }

    #[test]
    fn test_parse_query_arg_sql_array_single_element() {
        let q = list_literal(&["hello world"]);
        let out = VectorSearchTableFunc::parse_query_arg(Some(&q)).expect("ok");
        assert_eq!(out, vec!["hello world".to_string()]);
    }

    #[test]
    fn test_parse_query_arg_sql_array_empty_rejected() {
        let q = list_literal(&[]);
        let err = VectorSearchTableFunc::parse_query_arg(Some(&q)).expect_err("expected rejection");
        assert!(err.to_string().contains("at least one query string"));
    }

    /// Create a minimal `VectorSearchUDTFProvider` with the given underlying schema for testing.
    fn make_provider(schema: Schema) -> VectorSearchUDTFProvider {
        let schema = Arc::new(schema);
        let underlying: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(Arc::clone(&schema), vec![vec![]]).expect("valid MemTable"));
        VectorSearchUDTFProvider {
            args: VectorSearchTableFuncArgs {
                tbl: TableReference::bare("test_table"),
                query: "test query".to_string(),
                queries: vec!["test query".to_string()],
                column: None,
                limit: Some(5),
                include_score: Some(true),
                distance_metric: None,
            },
            underlying,
            primary_keys: Vec::new(),
            embedded_columns: HashMap::new(),
            embedding_models: Arc::new(RwLock::new(EmbeddingModelStore::default())),
        }
    }

    #[test]
    fn test_filter_pushdown_base_column() {
        let provider = make_provider(Schema::new(vec![
            Field::new("review_date", DataType::Date32, false),
            Field::new("review_body", DataType::Utf8, false),
        ]));

        let filter = col("review_date").gt(lit("2015-08-30"));
        let result = provider
            .supports_filters_pushdown(&[&filter])
            .expect("pushdown check should succeed");

        assert_eq!(result, vec![TableProviderFilterPushDown::Exact]);
    }

    #[test]
    fn test_filter_pushdown_computed_column_unsupported() {
        let provider = make_provider(Schema::new(vec![Field::new(
            "review_date",
            DataType::Date32,
            false,
        )]));

        let filter = col(SEARCH_SCORE_COLUMN_NAME).gt(lit(0.5));
        let result = provider
            .supports_filters_pushdown(&[&filter])
            .expect("pushdown check should succeed");

        assert_eq!(result, vec![TableProviderFilterPushDown::Unsupported]);
    }

    #[test]
    fn test_filter_pushdown_mixed_filters() {
        let provider = make_provider(Schema::new(vec![
            Field::new("review_date", DataType::Date32, false),
            Field::new("star_rating", DataType::Int32, false),
        ]));

        let base_filter = col("review_date").gt(lit("2015-08-30"));
        let score_filter = col(SEARCH_SCORE_COLUMN_NAME).gt(lit(0.5));
        let multi_base_filter = col("star_rating").gt_eq(lit(4));

        let result = provider
            .supports_filters_pushdown(&[&base_filter, &score_filter, &multi_base_filter])
            .expect("pushdown check should succeed");

        assert_eq!(
            result,
            vec![
                TableProviderFilterPushDown::Exact,
                TableProviderFilterPushDown::Unsupported,
                TableProviderFilterPushDown::Exact,
            ]
        );
    }

    #[test]
    fn test_filter_pushdown_mixed_column_expr_unsupported() {
        let provider = make_provider(Schema::new(vec![Field::new(
            "review_date",
            DataType::Date32,
            false,
        )]));

        // A filter referencing both a base column and a computed column should not be pushed down.
        let filter = col("review_date")
            .gt(lit("2015-08-30"))
            .and(col(SEARCH_SCORE_COLUMN_NAME).gt(lit(0.5)));
        let result = provider
            .supports_filters_pushdown(&[&filter])
            .expect("pushdown check should succeed");

        assert_eq!(result, vec![TableProviderFilterPushDown::Unsupported]);
    }

    #[test]
    fn test_filter_pushdown_constant_expr_exact() {
        let provider = make_provider(Schema::new(vec![Field::new(
            "review_date",
            DataType::Date32,
            false,
        )]));

        // A constant expression with no column refs (e.g. `WHERE true`) references no computed
        // columns, so it is safe to push down — consistent with EmbeddingTable behavior.
        let filter = lit(true);
        let result = provider
            .supports_filters_pushdown(&[&filter])
            .expect("pushdown check should succeed");

        assert_eq!(result, vec![TableProviderFilterPushDown::Exact]);
    }

    fn named_arg(name: &str, value: ScalarValue) -> Expr {
        let meta = FieldMetadata::new(BTreeMap::from([(
            "spice.parameter_name".to_string(),
            name.to_string(),
        )]));
        Expr::Literal(value, Some(meta))
    }

    #[test]
    fn parse_args_named_limit_is_honored() {
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            named_arg("limit", ScalarValue::Int64(Some(50))),
        ];
        let parsed = VectorSearchTableFunc::parse_args(&exprs).expect("Named limit should parse");
        assert_eq!(parsed.limit, Some(50));
    }

    #[test]
    fn parse_args_named_include_score_overrides_default() {
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            named_arg("include_score", ScalarValue::Boolean(Some(false))),
        ];
        let parsed =
            VectorSearchTableFunc::parse_args(&exprs).expect("Named include_score should parse");
        assert_eq!(parsed.include_score, Some(false));
    }

    #[test]
    fn parse_args_named_column_is_honored() {
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            named_arg("column", ScalarValue::Utf8(Some("body".to_string()))),
        ];
        let parsed = VectorSearchTableFunc::parse_args(&exprs).expect("Named column should parse");
        assert_eq!(parsed.column.as_deref(), Some("body"));
    }

    #[test]
    fn parse_args_named_distance_metric_is_honored() {
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            named_arg(
                "distance_metric",
                ScalarValue::Utf8(Some("dot".to_string())),
            ),
        ];
        let parsed =
            VectorSearchTableFunc::parse_args(&exprs).expect("Named distance_metric should parse");
        assert_eq!(parsed.distance_metric, Some(super::DistanceMetric::Dot));
    }

    #[test]
    fn parse_args_named_non_literal_arguments_are_rejected() {
        // `limit => k` or `distance_metric => m` where the value did not
        // plan to a literal must fail, not silently fall back to a default.
        for name in ["limit", "include_score", "distance_metric"] {
            let meta = FieldMetadata::new(BTreeMap::from([(
                "spice.parameter_name".to_string(),
                name.to_string(),
            )]));
            let exprs = vec![
                Expr::Column(datafusion::common::Column::new_unqualified("docs")),
                lit_utf8("hello"),
                Expr::Column(datafusion::common::Column::new_unqualified("k"))
                    .alias_with_metadata(name, Some(meta)),
            ];
            let err = VectorSearchTableFunc::parse_args(&exprs)
                .expect_err("Non-literal named argument should be rejected");
            assert!(
                matches!(&err, DataFusionError::Plan(message) if message.contains(&format!("Named '{name}' argument must be"))),
                "unexpected error for {name}: {err:?}"
            );
        }
    }

    #[test]
    fn parse_args_positional_limit_still_works() {
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            Expr::Literal(ScalarValue::Int64(Some(25)), None),
        ];
        let parsed =
            VectorSearchTableFunc::parse_args(&exprs).expect("Positional limit should parse");
        assert_eq!(parsed.limit, Some(25));
    }

    #[test]
    fn parse_args_passthrough_named_arg_is_filtered() {
        // rank_weight is a passthrough for RRF, should be ignored by vector_search
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            named_arg("rank_weight", ScalarValue::Float64(Some(2.0))),
        ];
        let parsed = VectorSearchTableFunc::parse_args(&exprs)
            .expect("Passthrough named arg should be ignored");
        assert_eq!(parsed.query, "hello");
        assert_eq!(parsed.limit, None);
    }

    /// Asserts `err` is a planning error carrying exactly `expected`.
    fn assert_plan_error(err: &DataFusionError, expected: &str) {
        assert!(
            matches!(err, DataFusionError::Plan(message) if message == expected),
            "expected DataFusionError::Plan({expected:?}), got {err:?}"
        );
    }

    #[test]
    fn parse_args_duplicate_positional_and_named_limit_rejected() {
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            Expr::Literal(ScalarValue::Int64(Some(10)), None), // positional limit
            named_arg("limit", ScalarValue::Int64(Some(50))),  // named limit
        ];
        let err = VectorSearchTableFunc::parse_args(&exprs)
            .expect_err("Duplicate limit should be rejected");
        assert_plan_error(
            &err,
            "Duplicate 'limit' argument: provided both positionally and as a named argument.",
        );
    }

    #[test]
    fn parse_args_named_limit_wrong_type_rejected() {
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            named_arg("limit", ScalarValue::Boolean(Some(true))),
        ];
        let err = VectorSearchTableFunc::parse_args(&exprs)
            .expect_err("Boolean limit should be rejected");
        assert_plan_error(
            &err,
            "Limit argument must be a non-negative integer, but got true.",
        );
    }

    #[test]
    fn parse_args_named_column_wrong_type_rejected() {
        let named_column = named_arg("column", ScalarValue::Int64(Some(42)));
        let exprs = vec![
            Expr::Column(datafusion::common::Column::new_unqualified("docs")),
            lit_utf8("hello"),
            named_column.clone(),
        ];
        let err = VectorSearchTableFunc::parse_args(&exprs)
            .expect_err("Integer column should be rejected");
        // The message names the offending argument as it was written.
        assert_plan_error(
            &err,
            &format!(
                "Named 'column' argument must be a column reference or string, got {named_column:?}."
            ),
        );
    }

    /// An embedding model that embeds every query as the same vector.
    #[derive(Debug)]
    struct FixedEmbed;

    #[async_trait::async_trait]
    impl llms::embeddings::Embed for FixedEmbed {
        async fn embed(
            &self,
            _input: llms::embeddings::EmbeddingInput,
        ) -> llms::embeddings::Result<Arc<Vec<Vec<f32>>>> {
            Ok(Arc::new(vec![vec![1.0, 0.0, 0.0]]))
        }

        fn size(&self) -> i32 {
            3
        }
    }

    /// A `vector_search` provider over three rows of `content` with a 3-dimension
    /// embedding. The third row's embedding has a NaN component, which
    /// `cosine_distance` answers with NULL.
    fn scored_provider(
        distance_metric: Option<runtime_search::udtf::DistanceMetric>,
    ) -> VectorSearchUDTFProvider {
        use arrow::array::{Array as _, FixedSizeListArray, Int64Array, RecordBatch, StringArray};
        use arrow::datatypes::Float32Type;
        use runtime_search::udtf::{EmbeddingColumnConfig, EmbeddingInputMode};

        let embeddings = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            vec![
                Some(vec![Some(1.0), Some(0.0), Some(0.0)]),
                Some(vec![Some(0.0), Some(1.0), Some(0.0)]),
                Some(vec![Some(f32::NAN), Some(0.0), Some(0.0)]),
            ],
            3,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("content", DataType::Utf8, true),
            Field::new("content_embedding", embeddings.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(embeddings),
            ],
        )
        .expect("valid batch");
        let underlying: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("valid MemTable"));

        let mut models = EmbeddingModelStore::default();
        models.insert(
            "fixed".to_string(),
            Arc::new(FixedEmbed) as Arc<dyn llms::embeddings::Embed>,
        );
        VectorSearchUDTFProvider {
            args: VectorSearchTableFuncArgs {
                tbl: TableReference::bare("test_table"),
                query: "q".to_string(),
                queries: vec!["q".to_string()],
                column: None,
                limit: Some(5),
                include_score: Some(true),
                distance_metric,
            },
            underlying,
            primary_keys: Vec::new(),
            embedded_columns: HashMap::from([(
                "content".to_string(),
                EmbeddingColumnConfig {
                    model_name: "fixed".to_string(),
                    vector_size: 3,
                    in_base_table: true,
                    chunker: None,
                    input_mode: EmbeddingInputMode::Scalar,
                },
            )]),
            embedding_models: Arc::new(RwLock::new(models)),
        }
    }

    /// The schema the logical plan reports for a `vector_search` scan (what Flight SQL
    /// `GetFlightInfo` advertises) must equal the schema of the batches it streams
    /// (what `DoGet` sends), `_score` nullability included, for every distance metric.
    /// ADBC and arrow-go reject a result whose two schemas differ.
    #[tokio::test]
    async fn score_column_schema_matches_streamed_batches() {
        use datafusion::logical_expr::ScalarUDF;
        use datafusion::prelude::SessionContext;
        use runtime_datafusion_udfs::{
            cosine_distance::CosineDistance, inner_product::InnerProduct,
        };
        use runtime_search::udtf::DistanceMetric;

        for metric in [None, Some(DistanceMetric::L2), Some(DistanceMetric::Dot)] {
            let ctx = SessionContext::new();
            ctx.register_udf(ScalarUDF::from(CosineDistance::new()));
            ctx.register_udf(ScalarUDF::from(InnerProduct::new()));
            ctx.register_table("vs", Arc::new(scored_provider(metric)))
                .expect("register provider");

            for sql in [
                "SELECT id, _score FROM vs",
                "SELECT * FROM vs",
                "SELECT id, _score FROM vs WHERE id > 0",
            ] {
                let df = ctx.sql(sql).await.expect("plan");
                let advertised = df.schema().as_arrow().clone();
                let batches = df.collect().await.expect("execute");
                let streamed = batches.first().expect("at least one batch").schema();
                let fields = |s: &Schema| {
                    s.fields()
                        .iter()
                        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
                        .collect::<Vec<_>>()
                };
                assert_eq!(
                    fields(&advertised),
                    fields(streamed.as_ref()),
                    "{metric:?} `{sql}`: the advertised schema must equal the streamed one"
                );
                let score = streamed
                    .index_of(SEARCH_SCORE_COLUMN_NAME)
                    .expect("`_score` is projected");
                assert!(
                    advertised.field(score).is_nullable(),
                    "{metric:?} `{sql}`: `_score` is NULL when the distance is undefined"
                );
            }
        }
    }
}
