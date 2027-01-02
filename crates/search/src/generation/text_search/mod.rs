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
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use crate::{
    SEARCH_SCORE_COLUMN_NAME, SEARCH_VALUE_COLUMN_NAME,
    generation::text_search::query::FullTextSearchQuery,
};
use arrow::{
    array::{
        ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
        UInt64Array,
    },
    datatypes::{Field, FieldRef, Schema, SchemaRef},
    error::ArrowError,
};
use arrow_json::reader::Decoder;
use async_stream::stream;
use async_trait::async_trait;
use datafusion::{
    catalog::TableProvider,
    error::DataFusionError,
    execution::SendableRecordBatchStream,
    logical_expr::{Expr, TableProviderFilterPushDown},
    physical_plan::{
        metrics::{Count, Time},
        stream::RecordBatchStreamAdapter,
    },
};

use ::util::format_datafusion_error;
use futures::Stream;
use serde_json::{Number, Value};
use snafu::{ResultExt, Snafu};
use tantivy::{
    DocAddress, DocId, IndexReader, Score, Searcher, SegmentOrdinal, SegmentReader, TantivyError,
    collector::{Collector, SegmentCollector, TopDocs},
    columnar::Column,
    fastfield::FastFieldReaders,
    query::{BooleanQuery, ConstScoreQuery, Occur, Query, QueryParser, QueryParserError},
    query_grammar::{Delimiter, UserInputAst, UserInputLeaf, UserInputLiteral},
    schema::{FieldType, OwnedValue},
    tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer, TokenizerManager},
};

use super::{CandidateGeneration, Result as GenerationResult};

/// Maximum number of results in a single full-text search request, before any pagination.
/// This size is designated for latency performance on the underlying index.
pub static DEFAULT_BATCH_SIZE: usize = 100;

/// Maximum number of results to return for a given full-text search.
pub static DEFAULT_LIMIT_MAXIMUM: usize = 1000;

/// Rows per batch of primary keys emitted by [`FullTextSearchFieldIndex::text_match`].
pub static TEXT_MATCH_BATCH_SIZE: usize = 8192;

pub mod exec;
pub mod index;
mod instance_directory;
mod negative_query;
pub mod query;
pub mod text_match;
mod tie_break;
mod util;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display("Error occurred during text search: {source}"))]
    TextSearchError { source: TantivyError },

    #[snafu(display("Error occurred during indexing text search index: {source}"))]
    TextSearchIndexingError { source: TantivyError },

    #[snafu(display("User provided query '{query}' is invalid: {source}"))]
    InvalidTextSearchQueryError {
        source: QueryParserError,
        query: String,
    },

    #[snafu(display(
        "Search index is missing the column `{missing}`. The index has the following columns: {}", index_columns.join(", ")
    ))]
    TextSearchIndexMissingColummn {
        missing: String,
        index_columns: Vec<String>,
    },

    #[snafu(display("Failed to infer an Arrow schema from JSON format. Error: {source}"))]
    ArrowSchemaError { source: ArrowError },

    #[snafu(display(
        "Failed to convert JSON values to Arrow format. Error: {}",
        format_datafusion_error(source)
    ))]
    ArrowConversionError { source: DataFusionError },

    #[snafu(display("Failed to convert underlying search data into JSON format. Error: {source}"))]
    SerdeJsonConversionError { source: serde_json::Error },

    #[snafu(display("Full text search does not support filters."))]
    UnsupportedFiltersError,

    #[snafu(display("Full text search does not support retrieving additional columns."))]
    UnsupportedAdditionalColumnsError,

    #[snafu(display("Failed to create a full text search index: {source}.",))]
    IndexCreationError { source: TantivyError },

    #[snafu(display("Failed to insert or update data into a full text search index: {source}.",))]
    IndexInsertionError { source: TantivyError },

    #[snafu(display(
        "Failed to create the full text search index. Context: {context}. Error: {source}.",
    ))]
    InvalidIndexingError {
        source: Box<dyn std::error::Error + Send + Sync>,
        context: String,
    },

    #[snafu(display(
        "Failed to create the full text search index. Context: Failed to create an index directory in '{path}'. Error: {source}.",
    ))]
    InstanceDirectoryError {
        source: Box<dyn std::error::Error + Send + Sync>,
        path: String,
    },

    #[snafu(display("Failed to retrieve the data from the full text search index: {source}.",))]
    FailedToRetrieveDataFromIndex { source: TantivyError },

    #[snafu(display(
        "Failed to retrieve the data from the underlying table: {}.",
        format_datafusion_error(source)
    ))]
    FailedToRetrieveDataFromSource { source: DataFusionError },

    #[snafu(display("Failed to insert data into the full text search index: {source}.",))]
    FailedToInsertDataIntoIndex { source: TantivyError },

    #[snafu(display("Full text search requires a primary key, and the table did not have one.",))]
    NoPrimaryKey,

    #[snafu(display(
        "Full text search removes a deleted row's document by its `row_id` column(s) {}, which the change stream's keys do not include. \
        Set `row_id` to the dataset's primary key. \
        See: https://spiceai.org/docs/features/search/full-text",
        columns.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ")
    ))]
    DeleteKeyMissing { columns: Vec<String> },

    #[snafu(display(
        "Primary key column '{column}' used in search index has unsupported data type: '{data_type}'",
    ))]
    PrimaryKeyInvalidType {
        column: String,
        data_type: arrow::datatypes::DataType,
    },

    #[snafu(display("Primary key column '{column}' used in search index is not allowed.",))]
    PrimaryKeyInvalidName { column: String },

    #[snafu(display("Primary key column '{column}' not found in table.",))]
    PrimaryKeyNotFound { column: String },

    #[snafu(display("Failed to retrieve primary key from the table: {source}."))]
    FailedToRetrievePrimaryKey { source: ArrowError },

    #[snafu(display("Temporarily failed to access full text search index"))]
    TemporarilyFailedToAccessSearchIndex {},

    #[snafu(display(
        "Failed to open the full text search index at '{path}': it was created without the column(s) {} that the index is now configured to hold. \
        Delete '{path}' so the index is rebuilt from the dataset, or set 'index_path' to a new directory. \
        See: https://spiceai.org/docs/features/search/full-text-search",
        columns.join(", ")
    ))]
    PersistedIndexMissingColumns { path: String, columns: Vec<String> },

    #[snafu(display(
        "Failed to open the full text search index at '{path}': column '{column}' is indexed as {persisted} but is now configured as {configured}. \
        Delete '{path}' so the index is rebuilt from the dataset, or set 'index_path' to a new directory. \
        See: https://spiceai.org/docs/features/search/full-text-search"
    ))]
    PersistedIndexColumnChanged {
        path: String,
        column: String,
        persisted: String,
        configured: String,
    },
}
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether building an index failed for the dataset's configuration alone: its key, which
    /// no retry or change on disk can make valid until the spicepod changes. A failure of the
    /// index's storage, or of an index on disk that disagrees with the spicepod, is not: it
    /// clears once the directory can be opened, or is deleted or repointed.
    #[must_use]
    pub fn is_configuration_error(&self) -> bool {
        matches!(
            self,
            Error::NoPrimaryKey
                | Error::PrimaryKeyInvalidType { .. }
                | Error::PrimaryKeyInvalidName { .. }
                | Error::PrimaryKeyNotFound { .. }
                | Error::FailedToRetrievePrimaryKey { .. }
                | Error::DeleteKeyMissing { .. }
        )
    }

    /// Whether the operator caused the failure and can fix it from their own configuration.
    ///
    /// The persisted-index mismatches qualify: the index on disk and the spicepod disagree,
    /// and the message names the directory to delete or repoint. They surface while the
    /// dataset loads rather than from a query, so nothing maps them to a status code today.
    #[must_use]
    pub fn is_user_error(&self) -> bool {
        matches!(
            self,
            Error::InvalidTextSearchQueryError { .. }
                | Error::TextSearchIndexMissingColummn { .. }
                | Error::PersistedIndexMissingColumns { .. }
                | Error::PersistedIndexColumnChanged { .. }
        )
    }
}

impl std::fmt::Debug for FullTextSearchFieldIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullTextSearchFieldIndex")
            .field("schema", &self.index_schema)
            .field("field", &self.field)
            .field("primary_key", &self.primary_key)
            .field("type_hints", &self.type_hints)
            .finish_non_exhaustive()
    }
}

/// A [`FullTextSearchFieldIndex`] performs a search on a [`tantivy::Index`]  for a single field of a table.
#[derive(Clone)]
pub struct FullTextSearchFieldIndex {
    /// A reader, not a [`Searcher`], so an instance that outlives one query (for example, in a
    /// cached logical plan) still searches the latest commit. Each search takes its own
    /// [`Searcher`] when it executes.
    reader: IndexReader,
    /// Schema and tokenizers of the underlying [`tantivy::Index`]. These do not change between commits.
    index_schema: tantivy::schema::Schema,
    tokenizers: TokenizerManager,

    pub field: String,
    pub primary_key: Vec<String>,

    /// Cached names of stored fields in the underlying index (for O(1) membership checks).
    stored_columns: HashSet<String>,

    /// Provide hints to the final Arrow datatype for a given column. Keys are column names.
    /// Tantivy [`FieldType`]s are less specific than [`arrow::datatypes::DataType`], so source-schema type hints preserve the original Arrow types.
    /// For columns present, use the associated [`arrow::datatypes::Field`].
    type_hints: HashMap<String, Arc<arrow::datatypes::Field>>,
}

impl FullTextSearchFieldIndex {
    pub fn try_new(reader: IndexReader, field: String, primary_key: Vec<String>) -> Result<Self> {
        let searcher = reader.searcher();
        let index_schema = searcher.schema().clone();
        let tokenizers = searcher.index().tokenizers().clone();
        let stored_columns: HashSet<String> = index_schema
            .fields()
            .filter(|&(_, f)| f.is_stored())
            .map(|(_, f)| f.name().to_string())
            .collect();

        let fts = Self {
            reader,
            index_schema,
            tokenizers,
            field,
            primary_key,
            stored_columns,
            type_hints: HashMap::from([(
                SEARCH_SCORE_COLUMN_NAME.to_string(),
                Arc::new(Field::new(
                    SEARCH_SCORE_COLUMN_NAME,
                    arrow::datatypes::DataType::Float64,
                    false,
                )),
            )]),
        };

        // Ensure that the index has the required primary key columns.
        for pk in &fts.primary_key {
            if !fts.stored_columns.contains(pk) {
                return Err(Error::TextSearchIndexMissingColummn {
                    missing: pk.clone(),
                    index_columns: fts.stored_columns.iter().cloned().collect(),
                });
            }
        }

        Ok(fts)
    }

    /// Schema is based on the [`tantivy::schema::Schema`] with `self.type_hints` applied.
    /// Field order follows the underlying tantivy schema (not the `HashSet` cache).
    fn schema(&self) -> Arc<Schema> {
        let search_schema = &self.index_schema;
        let fields = search_schema
            .fields()
            .filter_map(|(_, f)| {
                if !f.is_stored() {
                    return None;
                }
                let field_name = f.name();
                let (data_type, nullable) = if let Some(hint) = self.get_type_hint(field_name) {
                    (hint.data_type().clone(), hint.is_nullable())
                } else {
                    (tantivy_to_arrow_type(f.field_type())?, false)
                };
                Some(Field::new(field_name, data_type, nullable))
            })
            .collect::<Vec<_>>();

        Arc::new(Schema::new(fields))
    }

    /// Schema for every result page produced by [`Self::search`].
    ///
    /// Tantivy omits absent stored values from a document's JSON. Supplying this
    /// fixed schema to the JSON decoder makes those absent nullable values Arrow
    /// nulls instead of removing their columns from a result page.
    fn result_schema(&self) -> Arc<Schema> {
        let schema = self.schema();
        let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();

        if let Some((_, value_field)) = schema.column_with_name(self.field.as_str()) {
            fields.push(Arc::new(Field::new(
                SEARCH_VALUE_COLUMN_NAME,
                value_field.data_type().clone(),
                value_field.is_nullable(),
            )));
        }

        fields.push(Arc::new(Field::new(
            SEARCH_SCORE_COLUMN_NAME,
            arrow::datatypes::DataType::Float64,
            false,
        )));

        Arc::new(Schema::new(fields))
    }

    /// Add type hints for all fields in [`SchemaRef`].
    ///
    /// Fields in `schema` but not in the underlying [`FullTextSearchIndex::idx`] are added.
    pub fn add_type_hints(&mut self, schema: &SchemaRef) {
        for f in schema.fields() {
            self.add_type_hint(f.name(), Arc::clone(f));
        }
    }

    pub fn add_type_hint(&mut self, name: impl Into<String>, field: impl Into<Arc<Field>>) {
        self.type_hints.insert(name.into(), field.into());
    }

    #[must_use]
    pub fn get_type_hint(&self, name: &str) -> Option<&FieldRef> {
        self.type_hints.get(name)
    }

    /// Returns the cached set of stored column names in the underlying index.
    #[must_use]
    pub fn all_columns(&self) -> &HashSet<String> {
        &self.stored_columns
    }

    fn query_parser(&self) -> QueryParser {
        let default_field = self
            .index_schema
            .find_field(self.field.as_str())
            .map_or_default(|(f, _)| vec![f]);
        QueryParser::new(
            self.index_schema.clone(),
            default_field,
            self.tokenizers.clone(),
        )
    }

    /// Classify each pushed-down filter for [`TableProvider::supports_filters_pushdown`].
    ///
    /// Every column is classified against the underlying tantivy schema and field types, so the
    /// classification stays in lockstep with what [`Self::translate_filters`] can actually build.
    #[must_use]
    pub fn classify_filters(&self, filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
        let schema = &self.index_schema;
        filters
            .iter()
            .map(|f| tantivy_datafusion_filter::classify_filter(schema, f))
            .collect()
    }

    /// Translate the filters DataFusion pushed into this scan into tantivy queries.
    ///
    /// A filter DataFusion pushes was previously advertised as `Exact`/`Inexact` by
    /// [`Self::classify_filters`], so it must translate; a filter that cannot be translated is a
    /// lockstep violation and is surfaced as an error rather than silently dropped (which would
    /// return wrong results for a filter DataFusion believes was applied).
    pub fn translate_filters(
        &self,
        filters: &[Expr],
    ) -> Result<Vec<Box<dyn Query>>, DataFusionError> {
        let schema = &self.index_schema;
        filters
            .iter()
            .map(|f| {
                tantivy_datafusion_filter::translate_filter(schema, f).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Full text search received a filter it advertised as pushable but cannot translate: {f}"
                    ))
                })
            })
            .collect()
    }

    pub fn search(
        &self,
        query: String,
        filters: Vec<Box<dyn Query>>,
        limit: usize,
    ) -> GenerationResult<SendableRecordBatchStream> {
        let strm = make_stream(self.clone(), query, filters, limit);
        let schema = self.result_schema();

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, strm)) as SendableRecordBatchStream)
    }

    /// Score the query against the index in a single `TopDocs` pass, bounded to `limit`.
    /// Returns lightweight (score, address) pairs without resolving any stored document
    /// contents — see [`Self::hits_to_json`], which resolves them in bounded chunks so a
    /// large `limit` doesn't force every matched document's stored fields into memory at once.
    fn search_top_docs(
        &self,
        searcher: &Searcher,
        literal: &str,
        filters: &[Box<dyn Query>],
        limit: usize,
    ) -> Result<Vec<(Score, DocAddress)>> {
        let text_query = parse_user_query(&self.query_parser(), &self.index_schema, literal)?;

        // `Must`-combine each pushed-down SQL filter with the full-text clause so the top-K is
        // computed over the filtered document set (the filter is applied inside the index, not
        // above the candidate cap).
        let q: Box<dyn Query> = if filters.is_empty() {
            text_query
        } else {
            let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(filters.len() + 1);
            clauses.push((
                Occur::Must,
                negative_query::keep_range_score(text_query, &self.index_schema),
            ));
            for f in filters {
                clauses.push((
                    Occur::Must,
                    Box::new(ConstScoreQuery::new(f.box_clone(), 0.0)),
                ));
            }
            Box::new(BooleanQuery::new(clauses))
        };

        let limit = top_docs_limit(limit, searcher.num_docs());
        if limit == 0 {
            return Ok(Vec::new());
        }

        // One hit past `limit` shows whether documents tie at the cutoff.
        let probe = top_docs_limit(limit.saturating_add(1), searcher.num_docs());
        let hits = searcher
            .search(&q, &TopDocs::with_limit(probe).order_by_score())
            .context(TextSearchSnafu)?;

        // `TopDocs` breaks score ties by `DocAddress`, which differs between index builds of the
        // same data; re-draw the cutoff by primary key so a search returns the same rows on every
        // start. See `tie_break`.
        tie_break::rank_hits(
            searcher,
            q.as_ref(),
            &self.primary_key_fields(),
            hits,
            limit,
        )
        .context(TextSearchSnafu)
    }

    /// The index fields that hold the primary key, in primary-key order. Primary-key columns are
    /// always stored (see `index::FullTextDatabaseIndex`); a column missing from the index is
    /// skipped.
    fn primary_key_fields(&self) -> Vec<tantivy::schema::Field> {
        self.primary_key
            .iter()
            .filter_map(|pk| self.index_schema.get_field(pk).ok())
            .collect()
    }

    /// Resolve a slice of scored hits' stored document contents into JSON. Kept separate from
    /// [`Self::search_top_docs`] so callers can decode `hits` in bounded chunks. `searcher` must
    /// be the one that produced `hits`: a [`DocAddress`] is only valid for its segments.
    fn hits_to_json(
        &self,
        searcher: &Searcher,
        hits: &[(Score, DocAddress)],
    ) -> Result<Vec<Value>> {
        hits.iter()
            .map(|&(score, addr)| {
                let doc: HashMap<tantivy::schema::Field, OwnedValue> =
                    searcher.doc(addr).context(TextSearchSnafu)?;

                let mut doc_w_col_names = doc
                    .into_iter()
                    .map(|(f, v)| (self.index_schema.get_field_name(f), v))
                    // `HashSet<String>::contains` accepts `&str` via `Borrow<str>`.
                    .filter(|(name, _)| self.stored_columns.contains(*name))
                    .collect::<HashMap<_, _>>();

                // Keep `self.field` and also expose it as `SEARCH_VALUE_COLUMN_NAME`.
                // Both columns are required by the direct-search result schema.
                if let Some(value) = doc_w_col_names.get(self.field.as_str()).cloned() {
                    doc_w_col_names.insert(SEARCH_VALUE_COLUMN_NAME, value);
                }

                let mut v =
                    serde_json::to_value(&doc_w_col_names).context(SerdeJsonConversionSnafu)?;

                if let Some(num) = Number::from_f64(f64::from(score)) {
                    v[SEARCH_SCORE_COLUMN_NAME] = Value::Number(num);
                }
                Ok(v)
            })
            .collect()
    }

    fn tantivy_json_to_arrow_decoder(
        &self,
        hits: &[Value],
    ) -> std::result::Result<Decoder, ArrowError> {
        let mut decoder = arrow_json::ReaderBuilder::new(self.result_schema()).build_decoder()?;

        decoder.serialize(hits)?;

        Ok(decoder)
    }
}

/// Clamp a requested result count to the number of documents in the index. `TopDocs` allocates
/// space for `limit` hits up front, and no query can return more hits than the index holds.
fn top_docs_limit(requested: usize, num_docs: u64) -> usize {
    usize::try_from(num_docs).map_or(requested, |num_docs| requested.min(num_docs))
}

/// Parse a user-provided full-text query.
///
/// Prefer Tantivy's full `QueryParser` so operators (AND/OR/NOT), phrases ("exact match"),
/// field-scoped queries (title:foo) and boosts (term^2) are honored. Fall back to a bag-of-words
/// OR clause for inputs the parser rejects (e.g. unbalanced quotes, lone special characters in
/// conversational queries).
///
/// The parsed query is rewritten so `AND NOT` and a leading `NOT` match documents; see
/// [`negative_query`].
fn parse_user_query(
    parser: &QueryParser,
    schema: &tantivy::schema::Schema,
    literal: &str,
) -> Result<Box<dyn Query>> {
    match parser.parse_query(literal) {
        Ok(parsed) => Ok(negative_query::rewrite_negative_clauses(parsed, schema)),
        // Tantivy rejects a query of only excluding terms (`NOT x`, `-x`). Its
        // lenient parser already inserts `AllQuery`; the rewrite below turns that
        // into `Must(AllQuery)` plus the `MustNot` clauses (every document except
        // `x`). Other parse failures still fall back to a bag-of-words OR.
        Err(QueryParserError::AllButQueryForbidden) => {
            let (parsed, _) = parser.parse_query_lenient(literal);
            Ok(negative_query::rewrite_negative_clauses(parsed, schema))
        }
        Err(_) => parser
            .build_query_from_user_input_ast(parse_query_literal(literal))
            .map(|parsed| negative_query::rewrite_negative_clauses(parsed, schema))
            .context(InvalidTextSearchQuerySnafu {
                query: literal.to_string(),
            }),
    }
}

/// Parse a `text_match` query.
///
/// Unlike [`parse_user_query`], a query the parser rejects is an error: `text_match` is a
/// boolean predicate, and a bag-of-words fallback would silently match a different set of rows.
/// A query of only excluding terms (`-x`, `NOT x`) and `AND NOT` are handled as in
/// [`parse_user_query`].
fn parse_match_query(
    parser: &QueryParser,
    schema: &tantivy::schema::Schema,
    literal: &str,
) -> Result<Box<dyn Query>> {
    match parser.parse_query(literal) {
        Ok(parsed) => Ok(negative_query::rewrite_negative_clauses(parsed, schema)),
        Err(QueryParserError::AllButQueryForbidden) => {
            let (parsed, _) = parser.parse_query_lenient(literal);
            Ok(negative_query::rewrite_negative_clauses(parsed, schema))
        }
        Err(source) => Err(Error::InvalidTextSearchQueryError {
            source,
            query: literal.to_string(),
        }),
    }
}

/// Parse a `text_match` query against `schema`. The index path and the in-memory fallback
/// ([`text_match::InMemoryTextMatcher`]) both call this, so they accept the same syntax.
pub(crate) fn parse_text_match(
    schema: &tantivy::schema::Schema,
    default_field: Option<tantivy::schema::Field>,
    tokenizers: &TokenizerManager,
    literal: &str,
) -> Result<Box<dyn Query>> {
    let mut parser = QueryParser::new(
        schema.clone(),
        default_field.into_iter().collect(),
        tokenizers.clone(),
    );
    parser.allow_regexes();
    parse_match_query(&parser, schema, literal)
}

/// Unscored, unlimited matching for the `text_match` SQL predicate.
impl FullTextSearchFieldIndex {
    /// Arrow schema of the primary-key columns, in primary-key order. Each column uses the
    /// source table's type when a type hint is known.
    #[must_use]
    pub fn primary_key_schema(&self) -> SchemaRef {
        let fields = self
            .primary_key
            .iter()
            .filter_map(|pk| {
                let (data_type, nullable) = if let Some(hint) = self.get_type_hint(pk) {
                    (hint.data_type().clone(), hint.is_nullable())
                } else {
                    let field = self.index_schema.get_field(pk).ok()?;
                    let field_type = self.index_schema.get_field_entry(field).field_type();
                    (tantivy_to_arrow_type(field_type)?, false)
                };
                Some(Field::new(pk.as_str(), data_type, nullable))
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new(fields))
    }

    /// Parse `literal` as a `text_match` query on this index. Regex queries
    /// (`field:/pattern/`) are allowed. See [`parse_match_query`].
    pub fn parse_text_match_query(&self, literal: &str) -> Result<Box<dyn Query>> {
        let default_field = self
            .index_schema
            .find_field(self.field.as_str())
            .map(|(f, _)| f);
        parse_text_match(&self.index_schema, default_field, &self.tokenizers, literal)
    }

    /// Stream the primary key of every document that matches `query`, without scoring and
    /// without a limit. Batches hold at most [`TEXT_MATCH_BATCH_SIZE`] rows.
    #[must_use]
    pub fn text_match(&self, query: String) -> SendableRecordBatchStream {
        self.text_match_with_metrics(query, TextMatchMetrics::default())
    }

    /// [`Self::text_match`], recording its work in `metrics`.
    #[must_use]
    pub fn text_match_with_metrics(
        &self,
        query: String,
        metrics: TextMatchMetrics,
    ) -> SendableRecordBatchStream {
        let schema = self.primary_key_schema();
        let strm = make_match_stream(self.clone(), query, Arc::clone(&schema), metrics);
        Box::pin(RecordBatchStreamAdapter::new(schema, strm))
    }

    /// The address of every live document that matches `literal`, in document order.
    fn match_doc_addresses(&self, searcher: &Searcher, literal: &str) -> Result<Vec<DocAddress>> {
        let query = self.parse_text_match_query(literal)?;
        searcher
            .search(&*query, &DocAddressCollector)
            .context(TextSearchSnafu)
    }

    /// Read the stored primary-key values of `hits` into a batch with `schema`
    /// (see [`Self::primary_key_schema`]). `searcher` must be the one that produced `hits`.
    fn primary_key_batch(
        &self,
        searcher: &Searcher,
        hits: &[DocAddress],
        schema: &SchemaRef,
    ) -> std::result::Result<RecordBatch, DataFusionError> {
        if let Some(batch) = self.fast_primary_key_batch(searcher, hits, schema)? {
            return Ok(batch);
        }
        self.stored_primary_key_batch(searcher, hits, schema)
    }

    /// [`Self::primary_key_batch`] from fast fields: a columnar read per segment, with no
    /// stored document to decode. `None` when a primary-key field is not a numeric fast field,
    /// for example in an index built before primary keys were fast fields.
    fn fast_primary_key_batch(
        &self,
        searcher: &Searcher,
        hits: &[DocAddress],
        schema: &SchemaRef,
    ) -> std::result::Result<Option<RecordBatch>, DataFusionError> {
        let mut arrays = Vec::with_capacity(self.primary_key.len());
        for (pk, target) in self.primary_key.iter().zip(schema.fields()) {
            let Ok(field) = self.index_schema.get_field(pk) else {
                return Ok(None);
            };
            let entry = self.index_schema.get_field_entry(field);
            if !entry.is_fast() {
                return Ok(None);
            }
            let array: ArrayRef = match entry.field_type() {
                FieldType::I64(_) => Arc::new(Int64Array::from(read_fast_column(
                    searcher,
                    hits,
                    pk,
                    FastFieldReaders::i64,
                )?)),
                FieldType::U64(_) => Arc::new(UInt64Array::from(read_fast_column(
                    searcher,
                    hits,
                    pk,
                    FastFieldReaders::u64,
                )?)),
                FieldType::F64(_) => Arc::new(Float64Array::from(read_fast_column(
                    searcher,
                    hits,
                    pk,
                    FastFieldReaders::f64,
                )?)),
                FieldType::Bool(_) => Arc::new(BooleanArray::from(read_fast_column(
                    searcher,
                    hits,
                    pk,
                    FastFieldReaders::bool,
                )?)),
                // Text and bytes keys are not fast fields; use stored values.
                _ => return Ok(None),
            };
            let array = if array.data_type() == target.data_type() {
                array
            } else {
                arrow::compute::cast(&array, target.data_type())?
            };
            arrays.push(array);
        }
        RecordBatch::try_new(Arc::clone(schema), arrays)
            .map(Some)
            .map_err(DataFusionError::from)
    }

    /// [`Self::primary_key_batch`] from stored documents.
    fn stored_primary_key_batch(
        &self,
        searcher: &Searcher,
        hits: &[DocAddress],
        schema: &SchemaRef,
    ) -> std::result::Result<RecordBatch, DataFusionError> {
        let pk_fields = self
            .primary_key
            .iter()
            .map(|pk| {
                self.index_schema
                    .get_field(pk)
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let mut columns: Vec<Vec<Option<OwnedValue>>> = (0..pk_fields.len())
            .map(|_| Vec::with_capacity(hits.len()))
            .collect();
        for &addr in hits {
            let mut doc: HashMap<tantivy::schema::Field, OwnedValue> = searcher
                .doc(addr)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            for (column, field) in columns.iter_mut().zip(&pk_fields) {
                column.push(doc.remove(field));
            }
        }

        let arrays = columns
            .into_iter()
            .zip(&pk_fields)
            .zip(schema.fields())
            .map(|((values, field), target)| {
                let field_type = self.index_schema.get_field_entry(*field).field_type();
                let array = owned_values_to_array(values, field_type)?;
                if array.data_type() == target.data_type() {
                    Ok(array)
                } else {
                    arrow::compute::cast(&array, target.data_type()).map_err(DataFusionError::from)
                }
            })
            .collect::<std::result::Result<Vec<_>, DataFusionError>>()?;

        RecordBatch::try_new(Arc::clone(schema), arrays).map_err(DataFusionError::from)
    }
}

/// The first value of fast field `name` for each of `hits`, in order. `hits` must be sorted, as
/// [`DocAddressCollector`] returns them, so each segment's documents are one contiguous run.
fn read_fast_column<T>(
    searcher: &Searcher,
    hits: &[DocAddress],
    name: &str,
    open: impl Fn(&FastFieldReaders, &str) -> tantivy::Result<Column<T>>,
) -> std::result::Result<Vec<Option<T>>, DataFusionError>
where
    T: PartialOrd + Copy + std::fmt::Debug + Send + Sync + 'static,
{
    let mut values = vec![None; hits.len()];
    let mut doc_ids = Vec::new();
    let mut start = 0;
    for run in hits.chunk_by(|a, b| a.segment_ord == b.segment_ord) {
        let segment = searcher.segment_reader(run[0].segment_ord);
        let column = open(segment.fast_fields(), name)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        doc_ids.clear();
        doc_ids.extend(run.iter().map(|addr| addr.doc_id));
        column.first_vals(&doc_ids, &mut values[start..start + run.len()]);
        start += run.len();
    }
    Ok(values)
}

/// Convert stored values of one tantivy field into an Arrow array of that field's type.
/// A missing value becomes null.
fn owned_values_to_array(
    values: Vec<Option<OwnedValue>>,
    field_type: &FieldType,
) -> std::result::Result<ArrayRef, DataFusionError> {
    let array: ArrayRef = match field_type {
        FieldType::I64(_) => Arc::new(
            values
                .into_iter()
                .map(|v| match v {
                    Some(OwnedValue::I64(x)) => Some(x),
                    _ => None,
                })
                .collect::<Int64Array>(),
        ),
        FieldType::U64(_) => Arc::new(
            values
                .into_iter()
                .map(|v| match v {
                    Some(OwnedValue::U64(x)) => Some(x),
                    _ => None,
                })
                .collect::<UInt64Array>(),
        ),
        FieldType::F64(_) => Arc::new(
            values
                .into_iter()
                .map(|v| match v {
                    Some(OwnedValue::F64(x)) => Some(x),
                    _ => None,
                })
                .collect::<Float64Array>(),
        ),
        FieldType::Bool(_) => Arc::new(
            values
                .into_iter()
                .map(|v| match v {
                    Some(OwnedValue::Bool(x)) => Some(x),
                    _ => None,
                })
                .collect::<BooleanArray>(),
        ),
        FieldType::Str(_) => Arc::new(
            values
                .into_iter()
                .map(|v| match v {
                    Some(OwnedValue::Str(x)) => Some(x),
                    _ => None,
                })
                .collect::<StringArray>(),
        ),
        FieldType::Bytes(_) => Arc::new(
            values
                .into_iter()
                .map(|v| match v {
                    Some(OwnedValue::Bytes(x)) => Some(x),
                    _ => None,
                })
                .collect::<BinaryArray>(),
        ),
        other => {
            return Err(DataFusionError::NotImplemented(format!(
                "text_match cannot read a primary key column of type {other:?}"
            )));
        }
    };
    Ok(array)
}

/// A tantivy [`Collector`] that keeps the address of every matching document and computes no
/// scores, so tantivy can iterate the matching documents in blocks.
pub(crate) struct DocAddressCollector;

impl Collector for DocAddressCollector {
    type Fruit = Vec<DocAddress>;
    type Child = SegmentDocAddressCollector;

    fn for_segment(
        &self,
        segment_ord: SegmentOrdinal,
        _segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(SegmentDocAddressCollector {
            segment_ord,
            docs: Vec::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segment_fruits: Vec<Vec<DocAddress>>) -> tantivy::Result<Self::Fruit> {
        let mut docs: Vec<DocAddress> = segment_fruits.into_iter().flatten().collect();
        // Document order keeps stored-field reads sequential within each segment's doc store.
        docs.sort_unstable();
        Ok(docs)
    }
}

pub(crate) struct SegmentDocAddressCollector {
    segment_ord: SegmentOrdinal,
    docs: Vec<DocAddress>,
}

impl SegmentCollector for SegmentDocAddressCollector {
    type Fruit = Vec<DocAddress>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.docs.push(DocAddress::new(self.segment_ord, doc));
    }

    fn collect_block(&mut self, docs: &[DocId]) {
        let segment_ord = self.segment_ord;
        self.docs
            .extend(docs.iter().map(|&doc| DocAddress::new(segment_ord, doc)));
    }

    fn harvest(self) -> Self::Fruit {
        self.docs
    }
}

/// Work recorded by [`FullTextSearchFieldIndex::text_match_with_metrics`]. Times are measured
/// inside the blocking tasks that do the work, so time spent on `spawn_blocking` threads counts.
#[derive(Debug, Clone, Default)]
pub struct TextMatchMetrics {
    /// Running the query with the unscored collector, including sorting the hits.
    pub match_time: Time,
    /// Reading the hits' stored primary keys and building the Arrow arrays.
    pub read_ids_time: Time,
    /// Documents that matched.
    pub matches: Count,
    /// The sum of `match_time` and `read_ids_time`.
    pub elapsed_compute: Time,
}

impl TextMatchMetrics {
    fn record_match(&self, elapsed: std::time::Duration, matches: usize) {
        self.match_time.add_duration(elapsed);
        self.elapsed_compute.add_duration(elapsed);
        self.matches.add(matches);
    }

    fn record_read_ids(&self, elapsed: std::time::Duration) {
        self.read_ids_time.add_duration(elapsed);
        self.elapsed_compute.add_duration(elapsed);
    }
}

/// Stream for [`FullTextSearchFieldIndex::text_match`]. Matching collects only document
/// addresses; stored primary keys are then read [`TEXT_MATCH_BATCH_SIZE`] documents at a time,
/// so memory for stored values stays bounded by the batch size.
fn make_match_stream(
    fts: FullTextSearchFieldIndex,
    query: String,
    schema: SchemaRef,
    metrics: TextMatchMetrics,
) -> impl Stream<Item = std::result::Result<RecordBatch, DataFusionError>> {
    stream! {
        // Take the searcher when the query runs, so a cached plan sees the latest commit.
        let searcher = fts.reader.searcher();
        let fts = Arc::new(fts);

        let blocking_fts = Arc::clone(&fts);
        let blocking_searcher = searcher.clone();
        let blocking_metrics = metrics.clone();
        let hits = match tokio::task::spawn_blocking(move || {
            let start = std::time::Instant::now();
            let hits = blocking_fts.match_doc_addresses(&blocking_searcher, query.as_str());
            blocking_metrics.record_match(start.elapsed(), hits.as_ref().map_or(0, Vec::len));
            hits
        }).await {
            Ok(Ok(hits)) => hits,
            Ok(Err(e)) => {
                yield Err(DataFusionError::Execution(e.to_string()));
                return;
            }
            Err(e) => {
                yield Err(DataFusionError::Internal(format!(
                    "text_match task failed: {e}"
                )));
                return;
            }
        };

        for chunk in hits.chunks(TEXT_MATCH_BATCH_SIZE) {
            let blocking_fts = Arc::clone(&fts);
            let blocking_searcher = searcher.clone();
            let batch_schema = Arc::clone(&schema);
            let chunk = chunk.to_vec();
            let blocking_metrics = metrics.clone();
            match tokio::task::spawn_blocking(move || {
                let start = std::time::Instant::now();
                let batch = blocking_fts.primary_key_batch(&blocking_searcher, &chunk, &batch_schema);
                blocking_metrics.record_read_ids(start.elapsed());
                batch
            }).await {
                Ok(Ok(batch)) => yield Ok(batch),
                Ok(Err(e)) => {
                    yield Err(e);
                    return;
                }
                Err(e) => {
                    yield Err(DataFusionError::Internal(format!(
                        "text_match task failed: {e}"
                    )));
                    return;
                }
            }
        }
    }
}

// Parse a user-provided query to interpret it without terms (e.g. `IN ['foo', 'bar']`) or clauses (foo AND bar).
//
// A query, q, is interpreted as a space-delimited, OR-conjuncted set of string literals.
//
// Examples:
//  - q="'foo and' bar" -> ["foo", "and", "bar"]
//  - q="title:sea^20 body:whale^70" -> ["title", "sea", "20", "body", "whale", "70"]
//  - q="How much (in USD) don't I get?" -> ["how", "much", "in", "usd", "don", "t", "i", "get"]
fn parse_query_literal(q: &str) -> UserInputAst {
    let mut literal = vec![];
    let mut tok = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .build();

    let mut s = tok.token_stream(q);
    while s.advance() {
        literal.push(s.token().text.clone());
    }

    UserInputAst::Clause(
        literal
            .into_iter()
            .map(|phrase| {
                (
                    Some(Occur::Should),
                    UserInputAst::Leaf(Box::new(UserInputLeaf::Literal(UserInputLiteral {
                        field_name: None,
                        phrase,
                        delimiter: Delimiter::None,
                        slop: 0,
                        prefix: false,
                    }))),
                )
            })
            .collect(),
    )
}

impl From<FullTextSearchFieldIndex> for FullTextSearchCandidate {
    fn from(inner: FullTextSearchFieldIndex) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

impl From<Arc<FullTextSearchFieldIndex>> for FullTextSearchCandidate {
    fn from(inner: Arc<FullTextSearchFieldIndex>) -> Self {
        Self {
            inner: Arc::clone(&inner),
        }
    }
}

pub struct FullTextSearchCandidate {
    inner: Arc<FullTextSearchFieldIndex>,
}

#[async_trait]
impl CandidateGeneration for FullTextSearchCandidate {
    fn search(
        &self,
        query: String,
        limit: Option<usize>,
    ) -> Result<Arc<dyn TableProvider>, DataFusionError> {
        Ok(Arc::new(FullTextSearchQuery {
            index: Arc::clone(&self.inner),
            query,
            pre_limit: limit,
        }))
    }

    /// Returns the name of the column that is used to derive the value in the [`SEARCH_VALUE_COLUMN_NAME`] column.
    fn value_derived_from(&self) -> String {
        self.inner.field.clone()
    }
}

fn make_stream(
    fts: FullTextSearchFieldIndex,
    query: String,
    filters: Vec<Box<dyn Query>>,
    limit: usize,
) -> impl Stream<Item = std::result::Result<RecordBatch, DataFusionError>> {
    stream! {
        if limit == 0 {
            return;
        }

        // Take the searcher when the query runs, not when it is planned, so that a cached plan
        // sees the latest commit. Scoring and document lookups below all use this one searcher.
        let searcher = fts.reader.searcher();

        // Share the index into the blocking tasks that run synchronous tantivy work
        // (mmap/disk reads + scoring + stored-field decode) off the async runtime thread
        // (which also serves `/health`, `/v1/search`).
        let fts = std::sync::Arc::new(fts);

        // Score the whole result set in a single `TopDocs` pass (bounded by `limit`), without
        // resolving any stored document contents yet. The searcher is a fixed snapshot, so
        // paging with `TopDocs` offsets would rescore the whole growing prefix on every page;
        // a single pass avoids that, and these lightweight (score, address) pairs are cheap to
        // hold in full even when `limit` is large, unlike the stored documents they address.
        let blocking_fts = std::sync::Arc::clone(&fts);
        let blocking_searcher = searcher.clone();
        let query = query.clone();
        let top_docs = match tokio::task::spawn_blocking(move || {
            blocking_fts.search_top_docs(&blocking_searcher, query.as_str(), filters.as_slice(), limit)
        }).await {
            Ok(Ok(h)) => h,
            Ok(Err(e)) => {
                yield Err(DataFusionError::Internal(e.to_string()));
                return;
            }
            Err(e) => {
                yield Err(DataFusionError::Internal(format!(
                    "full text search task failed: {e}"
                )));
                return;
            }
        };

        // Resolve stored documents and emit Arrow batches `DEFAULT_BATCH_SIZE` hits at a
        // time, so memory stays bounded by the batch size rather than by `limit`.
        for chunk in top_docs.chunks(DEFAULT_BATCH_SIZE) {
            let blocking_fts = std::sync::Arc::clone(&fts);
            let blocking_searcher = searcher.clone();
            let chunk = chunk.to_vec();
            let hits = match tokio::task::spawn_blocking(move || blocking_fts.hits_to_json(&blocking_searcher, &chunk)).await {
                Ok(Ok(h)) => h,
                Ok(Err(e)) => {
                    yield Err(DataFusionError::Internal(e.to_string()));
                    return;
                }
                Err(e) => {
                    yield Err(DataFusionError::Internal(format!(
                        "full text search task failed: {e}"
                    )));
                    return;
                }
            };

            let mut decoder = match fts.tantivy_json_to_arrow_decoder(&hits)
                .map_err(DataFusionError::from) {
                    Ok(h) => h,
                    Err(e) => {
                        yield Err(e);
                        return
                    }
                };

            match decoder.flush() {
                Ok(Some(rb)) => yield Ok(rb),
                Ok(None) => {},
                Err(e) => yield Err(DataFusionError::from(e))
            }
        }
    }
}

#[must_use]
pub fn tantivy_to_arrow_type(t: &FieldType) -> Option<arrow::datatypes::DataType> {
    match t {
        FieldType::Str(_) => Some(arrow::datatypes::DataType::Utf8),
        FieldType::I64(_) => Some(arrow::datatypes::DataType::Int64),
        FieldType::U64(_) => Some(arrow::datatypes::DataType::UInt64),
        FieldType::F64(_) => Some(arrow::datatypes::DataType::Float64),
        FieldType::Date(_) => Some(arrow::datatypes::DataType::Date32),
        FieldType::Bool(_) => Some(arrow::datatypes::DataType::Boolean),
        FieldType::Bytes(_) => Some(arrow::datatypes::DataType::Binary),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::generation::text_search::{parse_query_literal, parse_user_query, top_docs_limit};
    use tantivy::{
        Index,
        query::QueryParser,
        schema::{Schema, TEXT},
    };

    /// An in-memory index over (`id`, `content`) with one segment per entry of `segments`, each
    /// holding the given ids in that order. Every id below 100 gets the same `content`, so those
    /// documents tie on score; id 100 repeats the term and outranks them.
    fn tied_index(segments: &[&[i64]]) -> super::FullTextSearchFieldIndex {
        let mut builder = Schema::builder();
        let id = builder.add_i64_field("id", tantivy::schema::STORED | tantivy::schema::INDEXED);
        let content = builder.add_text_field("content", TEXT);
        let index = Index::create_in_ram(builder.build());
        let mut writer: tantivy::IndexWriter = index
            .writer_with_num_threads(1, 15_000_000)
            .expect("index writer");
        writer.set_merge_policy(Box::new(tantivy::indexer::NoMergePolicy));
        for segment in segments {
            for &doc_id in *segment {
                let text = if doc_id == 100 {
                    "notornis notornis pearls"
                } else {
                    "notornis pearls quickly"
                };
                writer
                    .add_document(tantivy::doc!(id => doc_id, content => text))
                    .expect("add document");
            }
            writer.commit().expect("commit segment");
        }
        let reader = index.reader().expect("index reader");
        reader.reload().expect("reload reader");
        super::FullTextSearchFieldIndex::try_new(
            reader,
            "content".to_string(),
            vec!["id".to_string()],
        )
        .expect("full-text index")
    }

    fn top_ids(fts: &super::FullTextSearchFieldIndex, limit: usize) -> Vec<i64> {
        let searcher = fts.reader.searcher();
        let id = fts.index_schema.get_field("id").expect("id field");
        fts.search_top_docs(&searcher, "notornis", &[], limit)
            .expect("search")
            .into_iter()
            .map(|(_, address)| {
                let doc: tantivy::TantivyDocument = searcher.doc(address).expect("stored doc");
                match tantivy::schema::OwnedValue::from(doc.get_first(id).expect("stored id")) {
                    tantivy::schema::OwnedValue::I64(id) => id,
                    other => panic!("expected an i64 id, got {other:?}"),
                }
            })
            .collect()
    }

    /// A conjunction inside an `OR` adds neither rows nor score to documents that hold only one of
    /// its terms: <https://github.com/quickwit-oss/tantivy/issues/3086>.
    #[test]
    fn a_nested_conjunction_does_not_match_or_score_a_partial_match() {
        for (last, expected) in [
            ("driver left pad", vec![0, 6000]),
            ("driver left other", vec![0, 6000, 6001]),
        ] {
            let mut builder = Schema::builder();
            let content = builder.add_text_field("content", TEXT);
            let index = Index::create_in_ram(builder.build());
            let mut writer: tantivy::IndexWriter = index
                .writer_with_num_threads(1, 15_000_000)
                .expect("index writer");
            for id in 0..=6001 {
                let text = match id {
                    0 | 6000 => "driver other pad",
                    1..=3 => "right pad pad",
                    5000 => "left right pad",
                    6001 => last,
                    _ => "pad pad pad",
                };
                writer
                    .add_document(tantivy::doc!(content => text))
                    .expect("add document");
            }
            writer.commit().expect("commit segment");
            let searcher = index.reader().expect("index reader").searcher();
            assert_eq!(searcher.segment_readers().len(), 1);

            let parser = QueryParser::for_index(&index, vec![content]);
            let query = parse_user_query(
                &parser,
                searcher.schema(),
                "driver AND ((left AND right) OR other)",
            )
            .expect("query parses");
            let mut hits = searcher
                .search(
                    &query,
                    &tantivy::collector::TopDocs::with_limit(10).order_by_score(),
                )
                .expect("search");
            hits.sort_by_key(|(_, address)| address.doc_id);

            let ids: Vec<_> = hits.iter().map(|(_, address)| address.doc_id).collect();
            assert_eq!(ids, expected, "last document {last:?}");
            assert!(
                hits.windows(2)
                    .all(|pair| pair[0].0.total_cmp(&pair[1].0).is_eq()),
                "equal documents score alike: {hits:?}"
            );
        }
    }

    /// Documents tied on score at the `limit` cutoff are chosen by primary key, not by where the
    /// index happened to write them. Tantivy alone breaks ties by `DocAddress`, which made
    /// `text_search(supplier, 'notornis', s_comment, 5)` return a different set of rows on each
    /// fresh start (8 rows tied for 4 slots).
    #[test]
    fn test_ties_at_the_limit_are_broken_by_primary_key() {
        let layouts: [&[&[i64]]; 4] = [
            &[&[100, 8, 7, 6, 5, 4, 3, 2, 1]],
            &[&[100, 1, 2, 3, 4, 5, 6, 7, 8]],
            &[&[8, 7, 6, 5], &[100], &[4, 3, 2, 1]],
            &[&[5, 1], &[7, 3, 100], &[8, 2], &[6, 4]],
        ];
        for layout in layouts {
            let fts = tied_index(layout);
            assert_eq!(top_ids(&fts, 1), vec![100], "layout {layout:?}");
            assert_eq!(top_ids(&fts, 5), vec![100, 1, 2, 3, 4], "layout {layout:?}");
            // Fewer matches than `limit`: every hit, ties ordered by primary key.
            assert_eq!(
                top_ids(&fts, 20),
                vec![100, 1, 2, 3, 4, 5, 6, 7, 8],
                "layout {layout:?}"
            );
        }
    }

    fn text_parser() -> (QueryParser, Schema) {
        let mut builder = Schema::builder();
        let text = builder.add_text_field("text", TEXT);
        let index = Index::create_in_ram(builder.build());
        (QueryParser::for_index(&index, vec![text]), index.schema())
    }

    /// A `*` that Tantivy's grammar read as an exists query with no field panicked inside the
    /// parser (quickwit-oss/tantivy#3031), failing the whole search request. Regression test for
    /// the vendored `tantivy-query-grammar` fix.
    #[test]
    fn test_fieldless_star_does_not_panic() {
        let (parser, schema) = text_parser();
        let mut queries = vec![
            "- *".to_string(),
            "+ *".to_string(),
            "a - *".to_string(),
            "/'/ *(".to_string(),
            "text:[a' TO z] *(".to_string(),
            "\"it's\" *(".to_string(),
            "a \"\"**(".to_string(),
            "(+ *)".to_string(),
            "-  * b".to_string(),
        ];
        for prefix in ["", "a ", "(", "+", "-", "NOT ", "a AND ", "a\t", "\"x\" "] {
            for end in [
                '^', '`', ':', '{', '}', '"', '\'', '[', ']', '\\', '(', '\u{a0}', '\u{b}',
                '\u{c}', '\u{3000}',
            ] {
                queries.push(format!("{prefix}*{end}b"));
            }
        }
        for q in &queries {
            parse_user_query(&parser, &schema, q).unwrap_or_else(|e| panic!("{q:?}: {e}"));
        }
    }

    /// Every query of up to four characters over the grammar's operator and delimiter characters,
    /// plus whitespace the grammar's rules disagree on, parses without a panic.
    #[test]
    fn test_short_queries_never_panic() {
        let (parser, schema) = text_parser();
        let alphabet: Vec<char> = "a* ()\"[]:^'{}\\+-/\u{a0}".chars().collect();
        let mut digits = Vec::new();
        loop {
            let q: String = digits.iter().map(|&d| alphabet[d]).collect();
            parse_user_query(&parser, &schema, &q).unwrap_or_else(|e| panic!("{q:?}: {e}"));
            // Advance `digits` as an odometer over `alphabet`, growing to four characters.
            let mut pos = digits.len();
            loop {
                if pos == 0 {
                    if digits.len() == 4 {
                        return;
                    }
                    digits.fill(0);
                    digits.push(0);
                    break;
                }
                pos -= 1;
                digits[pos] += 1;
                if digits[pos] < alphabet.len() {
                    break;
                }
                digits[pos] = 0;
            }
        }
    }

    #[test]
    fn test_top_docs_limit_clamps_to_index_size() {
        assert_eq!(top_docs_limit(10, 1_000), 10);
        assert_eq!(top_docs_limit(1_000, 1_000), 1_000);
        assert_eq!(top_docs_limit(1_001, 1_000), 1_000);
        assert_eq!(top_docs_limit(usize::MAX, 1_000), 1_000);
        assert_eq!(top_docs_limit(10, 0), 0);
    }

    /// A query nested deeper than the grammar accepts is searched as its words.
    #[test]
    fn test_deeply_nested_query_falls_back_to_words() {
        let (parser, schema) = text_parser();
        let q = format!("{}a{}", "(".repeat(32), ")".repeat(32));
        parse_user_query(&parser, &schema, &q).unwrap_or_else(|e| panic!("{q:?}: {e}"));
    }

    #[test]
    fn test_parse_query_literal() {
        insta::assert_json_snapshot!("and_conjunction", parse_query_literal("foo and bar"));
        insta::assert_json_snapshot!("quotes_conjunction", parse_query_literal("'foo and' bar"));
        insta::assert_json_snapshot!(
            "special_characters",
            parse_query_literal("title:sea^20 body:whale^70")
        );
        insta::assert_json_snapshot!(
            "operators",
            parse_query_literal("How much (in USD) don't I get?")
        );
    }
}
