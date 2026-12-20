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

use std::collections::HashMap;
use std::fmt::{Debug, Display};
use std::sync::{Arc, Mutex, PoisonError};

use arrow::{
    array::{Array, AsArray, BooleanArray},
    datatypes::{DataType, SchemaRef},
};
use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    common::{DFSchema, JoinType, NullEquality},
    datasource::TableType,
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{
        Expr, LogicalPlanBuilder, TableProviderFilterPushDown, expr_rewriter::unnormalize_cols,
        utils::conjunction,
    },
    physical_expr::{PhysicalExprRef, expressions::Column as PhysicalColumn},
    physical_plan::{
        ExecutionPlan,
        coalesce_partitions::CoalescePartitionsExec,
        filter::FilterExec,
        joins::{HashJoinExec, PartitionMode},
        projection::ProjectionExec,
    },
};

use tantivy::{
    IndexBuilder, ReloadPolicy, TantivyDocument,
    directory::RamDirectory,
    query::Query,
    schema::{Field, Schema, is_valid_field_name},
    tokenizer::TokenizerManager,
};

use crate::index::native_text::NativeTextIndex;
use crate::provider::base_table_scan;

use super::{
    DocAddressCollector, FullTextSearchFieldIndex, exec::TextMatchExec,
    index::tokenized_text_options, parse_text_match,
};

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

/// A [`TextMatchBackend`] over a Tantivy full-text index kept beside the table.
///
/// The index returns the primary key of each matching document ([`TextMatchExec`]). A hash
/// join on the primary key then keeps the table rows that have a hit. The hits are the build
/// side and the table is streamed through the probe side, as for `text_search`:
///
/// ```text
/// [CoalescePartitions with fetch = scan limit]
///   HashJoinExec: mode=CollectLeft, join_type=RightSemi, on=[pk = pk], projection = scan columns
///     TextMatchExec                                   (build: hits)
///     plan of: Filter (other filters) <- base_table_scan (probe: the table)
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
        let output_columns: Vec<String> = output_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let filters = unnormalize_cols(request.filters.iter().cloned());

        let hits = TextMatchExec::try_new(&self.index, request.query.to_string(), None)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let hits_schema = hits.schema();
        let hits_df_schema = Arc::new(DFSchema::try_from(hits_schema.as_ref().clone())?);

        // The table side, shared with `text_search`. It applies the filters the table accepts;
        // the rest are applied here, before the join.
        let mut base = LogicalPlanBuilder::from(base_table_scan(
            &self.table,
            &self.index.primary_key,
            output_columns.clone(),
            &filters,
            &hits_df_schema,
        )?);
        let filter_refs: Vec<&Expr> = filters.iter().collect();
        let unsupported = filters
            .iter()
            .zip(self.table.supports_filters_pushdown(&filter_refs)?)
            .filter(|(_, support)| matches!(support, TableProviderFilterPushDown::Unsupported))
            .map(|(f, _)| f.clone());
        if let Some(filter) = conjunction(unsupported) {
            base = base.filter(filter)?;
        }
        let base = state.create_physical_plan(&base.build()?).await?;
        let base_schema = base.schema();

        let on = self
            .index
            .primary_key
            .iter()
            .map(
                |pk| -> DataFusionResult<(PhysicalExprRef, PhysicalExprRef)> {
                    Ok((
                        Arc::new(PhysicalColumn::new_with_schema(pk, &hits_schema)?)
                            as PhysicalExprRef,
                        Arc::new(PhysicalColumn::new_with_schema(pk, &base_schema)?)
                            as PhysicalExprRef,
                    ))
                },
            )
            .collect::<DataFusionResult<Vec<_>>>()?;
        let projection = output_columns
            .iter()
            .map(|name| base_schema.index_of(name))
            .collect::<Result<Vec<_>, _>>()?;

        // `CollectLeft` with the hits on the left keeps them as the build side. `JoinSelection`
        // swaps a `CollectLeft` join only when both inputs report a size and the left one is
        // larger; `TextMatchExec` reports none, so the hits stay the build side.
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            Arc::new(hits),
            base,
            on,
            None,
            &JoinType::RightSemi,
            Some(projection),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);

        Ok(match request.limit {
            Some(limit) => Arc::new(CoalescePartitionsExec::new(join).with_fetch(Some(limit))),
            None => join,
        })
    }
}

/// Reads `text_match` hits from an index that the table's accelerator stores and reads itself
/// (a [`NativeTextIndex`]), such as Cayenne's index runs. The accelerator returns the matching
/// rows directly, so there is no join back to the table.
#[derive(Debug)]
pub struct NativeTextMatchBackend {
    index: NativeTextIndex,
    schema: SchemaRef,
}

impl NativeTextMatchBackend {
    /// `schema` is the schema of the table that `index` indexes.
    #[must_use]
    pub fn new(index: NativeTextIndex, schema: SchemaRef) -> Self {
        Self { index, schema }
    }
}

#[async_trait]
impl TextMatchBackend for NativeTextMatchBackend {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn validate_query(&self, query: &TextMatchQuery) -> DataFusionResult<()> {
        self.index.matches(query.as_str()).map(|_| ())
    }

    /// Every filter is applied exactly: [`Self::scan`] filters the accelerator's rows itself.
    /// Exact filters let DataFusion push a `LIMIT` into the scan, so the accelerator can stop
    /// reading rows once enough of them pass the filters.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    /// ```text
    /// [CoalescePartitions with fetch = scan limit]
    ///   ProjectionExec (scan columns)
    ///     FilterExec (filters)
    ///       accelerator scan (scan columns + filter columns, filters, limit)
    /// ```
    ///
    /// The accelerator gets the filters and the limit. It may skip rows that fail the filters,
    /// and may stop after `limit` rows that pass them.
    async fn scan(
        &self,
        state: &dyn Session,
        request: TextMatchScan<'_>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let provider = self.index.matches(request.query.as_str())?;
        let filters = unnormalize_cols(request.filters.iter().cloned());
        let Some(predicate) = conjunction(filters.iter().cloned()) else {
            return provider
                .scan(state, request.projection, &[], request.limit)
                .await;
        };
        let output: Vec<usize> = request
            .projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let mut scanned = output.clone();
        for column in predicate.column_refs() {
            let index = self.schema.index_of(&column.name)?;
            if !scanned.contains(&index) {
                scanned.push(index);
            }
        }
        let input = provider
            .scan(state, Some(&scanned), &filters, request.limit)
            .await?;
        let input_schema = input.schema();
        let predicate = state.create_physical_expr(
            predicate,
            &DFSchema::try_from(input_schema.as_ref().clone())?,
        )?;
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, input)?);
        // The scanned columns start with the output columns, in output order.
        let columns = input_schema
            .fields()
            .iter()
            .take(output.len())
            .enumerate()
            .map(|(index, field)| {
                (
                    Arc::new(PhysicalColumn::new(field.name(), index)) as PhysicalExprRef,
                    field.name().clone(),
                )
            })
            .collect::<Vec<_>>();
        let projected: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(columns, filtered)?);
        Ok(match request.limit {
            Some(limit) => Arc::new(CoalescePartitionsExec::new(projected).with_fetch(Some(limit))),
            None => projected,
        })
    }
}

/// A condition every row that matches a query meets, over the query's analyzed terms: a row
/// that fails it cannot match, so the fallback does not index it. Built from the term,
/// phrase, regex, fuzzy and Boolean parts of a parsed query; anything else imposes no
/// condition.
enum Necessary {
    /// No condition.
    Anything,
    /// The row has an analyzed term that meets the slot with this index in
    /// [`NecessaryTerms::slots`].
    Has(usize),
    All(Vec<Necessary>),
    AnyOf(Vec<Necessary>),
}

/// What a row's analyzed terms must contain for one bit of its term mask.
enum TermSlot {
    /// This analyzed term.
    Term(String),
    /// Any analyzed term that a single-term query (regex or fuzzy) matches. Such a query
    /// matches a document exactly when the document has one of those terms.
    Matching(Box<dyn Query>),
}

/// The slots a [`Necessary`] condition refers to.
#[derive(Default)]
struct NecessaryTerms {
    slots: Vec<TermSlot>,
}

/// Slots a condition may name: each sets one bit of a row's term mask.
const MAX_NECESSARY_TERMS: usize = 64;

impl NecessaryTerms {
    fn has(&mut self, term: &tantivy::Term) -> Necessary {
        let value = term.value();
        let Some(text) = value.as_str() else {
            return Necessary::Anything;
        };
        let known = self
            .slots
            .iter()
            .position(|slot| matches!(slot, TermSlot::Term(known) if known == text));
        match known {
            Some(index) => Necessary::Has(index),
            None => self.push(TermSlot::Term(text.to_owned())),
        }
    }

    fn push(&mut self, slot: TermSlot) -> Necessary {
        if self.slots.len() >= MAX_NECESSARY_TERMS {
            return Necessary::Anything;
        }
        self.slots.push(slot);
        Necessary::Has(self.slots.len() - 1)
    }

    fn has_any_term_of(&mut self, query: &dyn Query) -> Necessary {
        self.push(TermSlot::Matching(query.box_clone()))
    }
}

impl Necessary {
    fn of(query: &dyn Query, terms: &mut NecessaryTerms) -> Self {
        use tantivy::query::{BooleanQuery, FuzzyTermQuery, Occur, PhraseQuery, RegexQuery, TermQuery};
        if let Some(term) = query.downcast_ref::<TermQuery>() {
            return terms.has(term.term());
        }
        if query.downcast_ref::<RegexQuery>().is_some()
            || query.downcast_ref::<FuzzyTermQuery>().is_some()
        {
            return terms.has_any_term_of(query);
        }
        if let Some(phrase) = query.downcast_ref::<PhraseQuery>() {
            return Self::all(phrase.phrase_terms().iter().map(|term| terms.has(term)).collect());
        }
        if let Some(boolean) = query.downcast_ref::<BooleanQuery>() {
            let musts: Vec<_> = boolean
                .clauses()
                .iter()
                .filter(|(occur, _)| *occur == Occur::Must)
                .map(|(_, query)| Self::of(query.as_ref(), terms))
                .collect();
            if !musts.is_empty() {
                return Self::all(musts);
            }
            // Without a Must clause, a match matches at least one Should clause.
            let shoulds: Vec<_> = boolean
                .clauses()
                .iter()
                .filter(|(occur, _)| *occur == Occur::Should)
                .map(|(_, query)| Self::of(query.as_ref(), terms))
                .collect();
            return Self::any_of(shoulds);
        }
        Self::Anything
    }

    fn all(children: Vec<Self>) -> Self {
        let mut children: Vec<_> = children
            .into_iter()
            .filter(|child| !matches!(child, Self::Anything))
            .collect();
        match children.len() {
            0 => Self::Anything,
            1 => children.pop().unwrap_or(Self::Anything),
            _ => Self::All(children),
        }
    }

    fn any_of(children: Vec<Self>) -> Self {
        if children.is_empty() || children.iter().any(|child| matches!(child, Self::Anything)) {
            Self::Anything
        } else {
            Self::AnyOf(children)
        }
    }

    /// Whether a row whose analyzed terms set the bits of `mask` meets the condition.
    fn holds(&self, mask: u64) -> bool {
        match self {
            Self::Anything => true,
            Self::Has(index) => mask & (1 << index) != 0,
            Self::All(children) => children.iter().all(|child| child.holds(mask)),
            Self::AnyOf(children) => children.iter().any(|child| child.holds(mask)),
        }
    }
}

/// Field name the fallback uses when the argument has no usable name.
const DEFAULT_FIELD_NAME: &str = "text";
/// The tokenizer of [`tokenized_text_options`], registered by Tantivy's default manager.
const EN_STEM_TOKENIZER: &str = "en_stem";
/// Initial memory for the fallback's single-segment writer. Tantivy's minimum writer budget;
/// the single-segment writer grows past it as needed and never flushes.
const IN_MEMORY_WRITER_BUDGET: usize = 15_000_000;
/// Parsed queries kept per [`InMemoryTextMatcher`]. The cache is cleared when it is full.
const MAX_CACHED_QUERIES: usize = 256;

/// Evaluates `text_match` row by row, for a column with no full-text index (or a plan the
/// index rewrite does not apply to).
///
/// Each call builds a temporary in-memory Tantivy index over one batch, with the same
/// tokenizer and query parsing as the full-text index, so both give the same answer. The
/// schema and parsed queries are cached across batches; the index is rebuilt each batch.
pub struct InMemoryTextMatcher {
    tokenizers: TokenizerManager,
    schemas: Mutex<HashMap<String, (Schema, Field)>>,
    queries: Mutex<HashMap<(String, String), Box<dyn Query>>>,
}

impl Debug for InMemoryTextMatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryTextMatcher")
            .finish_non_exhaustive()
    }
}

impl Default for InMemoryTextMatcher {
    fn default() -> Self {
        Self {
            tokenizers: TokenizerManager::default(),
            schemas: Mutex::new(HashMap::new()),
            queries: Mutex::new(HashMap::new()),
        }
    }
}

impl InMemoryTextMatcher {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// For each row of `values` (a Utf8, LargeUtf8 or Utf8View array): `true` if it matches
    /// `query`, `false` if not, and null if the row is null.
    ///
    /// `field_name` names the single indexed field, so field-qualified queries such as
    /// `Body:/charg.*/` resolve. An invalid Tantivy field name falls back to a default name;
    /// unqualified queries still work then.
    pub fn evaluate(
        &self,
        field_name: &str,
        values: &dyn Array,
        query: &str,
    ) -> DataFusionResult<BooleanArray> {
        let rows: Vec<Option<&str>> = match values.data_type() {
            DataType::Utf8 => values.as_string::<i32>().iter().collect(),
            DataType::LargeUtf8 => values.as_string::<i64>().iter().collect(),
            DataType::Utf8View => values.as_string_view().iter().collect(),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "text_match needs a string column as its first argument, but got {other}."
                )));
            }
        };

        let field_name = if is_valid_field_name(field_name) {
            field_name
        } else {
            DEFAULT_FIELD_NAME
        };
        let (schema, field) = self.schema(field_name);
        let query = self.query(field_name, &schema, field, query)?;

        let candidates = self.candidate_rows(&*query, &schema, field, &rows);
        let tantivy_err = |e: tantivy::TantivyError| {
            DataFusionError::Execution(format!("text_match: in-memory index failed: {e}"))
        };
        let mut writer = IndexBuilder::new()
            .schema(schema)
            .tokenizers(self.tokenizers.clone())
            .single_segment_index_writer::<TantivyDocument>(
                RamDirectory::create(),
                IN_MEMORY_WRITER_BUDGET,
            )
            .map_err(tantivy_err)?;

        // One segment, documents added in order: a document's `DocId` is its index in
        // `doc_rows`, which maps it back to its row.
        let mut doc_rows: Vec<usize> = Vec::with_capacity(rows.len());
        for (row, text) in rows.iter().enumerate() {
            let Some(text) = text else { continue };
            if !candidates.as_ref().is_none_or(|candidates| candidates[row]) {
                continue;
            }
            let mut doc = TantivyDocument::new();
            doc.add_text(field, text);
            writer.add_document(doc).map_err(tantivy_err)?;
            doc_rows.push(row);
        }

        let mut matched = vec![false; rows.len()];
        if !doc_rows.is_empty() {
            let index = writer.finalize().map_err(tantivy_err)?;
            let reader = index
                .reader_builder()
                .reload_policy(ReloadPolicy::Manual)
                .try_into()
                .map_err(tantivy_err)?;
            let hits = reader
                .searcher()
                .search(&*query, &DocAddressCollector)
                .map_err(tantivy_err)?;
            for hit in hits {
                let row = (hit.segment_ord == 0)
                    .then(|| doc_rows.get(hit.doc_id as usize))
                    .flatten()
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "text_match: in-memory index returned an unknown document {hit:?}"
                        ))
                    })?;
                matched[*row] = true;
            }
        }

        Ok(rows
            .iter()
            .zip(matched)
            .map(|(value, is_match)| value.map(|_| is_match))
            .collect())
    }

    /// Which rows can match `query`, or `None` when the query imposes no term condition.
    /// Analyzes each row as the index does (`en_stem`), analyzing each distinct lowercased
    /// word once: the stemmer is the last filter and works on one token at a time.
    fn candidate_rows(
        &self,
        query: &dyn Query,
        schema: &Schema,
        field: Field,
        rows: &[Option<&str>],
    ) -> Option<Vec<bool>> {
        use tantivy::tokenizer::{LowerCaser, RemoveLongFilter, SimpleTokenizer, TextAnalyzer, TokenStream};
        let mut terms = NecessaryTerms::default();
        let necessary = Necessary::of(query, &mut terms);
        if matches!(necessary, Necessary::Anything) {
            return None;
        }
        let mut stemmer = self.tokenizers.get(EN_STEM_TOKENIZER)?;
        // `en_stem` without its stemmer.
        let mut analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(RemoveLongFilter::limit(40))
            .filter(LowerCaser)
            .build();

        // Each row's words, as ids into `words`.
        let mut ids: HashMap<String, u32> = HashMap::new();
        let mut words: Vec<String> = Vec::new();
        let mut row_words: Vec<u32> = Vec::new();
        let mut row_ends: Vec<usize> = Vec::with_capacity(rows.len());
        for text in rows {
            if let Some(text) = text {
                let mut tokens = analyzer.token_stream(text);
                while tokens.advance() {
                    let word = &tokens.token().text;
                    let id = match ids.get(word.as_str()) {
                        Some(&id) => id,
                        None => {
                            let id = u32::try_from(words.len()).ok()?;
                            ids.insert(word.clone(), id);
                            words.push(word.clone());
                            id
                        }
                    };
                    row_words.push(id);
                }
            }
            row_ends.push(row_words.len());
        }

        // Slot bits by word.
        let mut bits = vec![0_u64; words.len()];
        for (word, mask) in words.iter().zip(&mut bits) {
            let mut stems = stemmer.token_stream(word);
            while stems.advance() {
                for (index, slot) in terms.slots.iter().enumerate() {
                    if matches!(slot, TermSlot::Term(term) if *term == stems.token().text) {
                        *mask |= 1 << index;
                    }
                }
            }
        }
        if terms.slots.iter().any(|slot| matches!(slot, TermSlot::Matching(_))) {
            // One document per distinct word, analyzed as the rows are: a single-term query
            // matches a word's document exactly when it matches the word's analyzed term.
            let matched = self.matching_words(schema, field, &words, &terms.slots)?;
            for (index, word_ids) in matched {
                for id in word_ids {
                    bits[id as usize] |= 1 << index;
                }
            }
        }

        let mut start = 0;
        Some(
            rows.iter()
                .zip(row_ends)
                .map(|(text, end)| {
                    let mask = row_words[start..end]
                        .iter()
                        .fold(0_u64, |mask, &id| mask | bits[id as usize]);
                    start = end;
                    text.is_some() && necessary.holds(mask)
                })
                .collect(),
        )
    }

    /// For each [`TermSlot::Matching`] slot, by slot index: the ids of the `words` whose
    /// analyzed term its query matches. `None` if the word index cannot be built.
    fn matching_words(
        &self,
        schema: &Schema,
        field: Field,
        words: &[String],
        slots: &[TermSlot],
    ) -> Option<Vec<(usize, Vec<u32>)>> {
        let mut writer = IndexBuilder::new()
            .schema(schema.clone())
            .tokenizers(self.tokenizers.clone())
            .single_segment_index_writer::<TantivyDocument>(
                RamDirectory::create(),
                IN_MEMORY_WRITER_BUDGET,
            )
            .ok()?;
        for word in words {
            let mut doc = TantivyDocument::new();
            doc.add_text(field, word);
            writer.add_document(doc).ok()?;
        }
        let index = writer.finalize().ok()?;
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .ok()?;
        let searcher = reader.searcher();
        slots
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| match slot {
                TermSlot::Matching(query) => Some((index, query)),
                TermSlot::Term(_) => None,
            })
            .map(|(index, query)| {
                let hits = searcher.search(query.as_ref(), &DocAddressCollector).ok()?;
                Some((index, hits.into_iter().map(|hit| hit.doc_id).collect()))
            })
            .collect()
    }

    /// The one-field schema for `field_name`, built once.
    fn schema(&self, field_name: &str) -> (Schema, Field) {
        let mut schemas = self.schemas.lock().unwrap_or_else(PoisonError::into_inner);
        schemas
            .entry(field_name.to_string())
            .or_insert_with(|| {
                let mut builder = Schema::builder();
                let field = builder.add_text_field(field_name, tokenized_text_options());
                (builder.build(), field)
            })
            .clone()
    }

    /// `query` parsed for the schema of `field_name`, cached by (field name, query text).
    fn query(
        &self,
        field_name: &str,
        schema: &Schema,
        field: Field,
        query: &str,
    ) -> DataFusionResult<Box<dyn Query>> {
        let key = (field_name.to_string(), query.to_string());
        let mut queries = self.queries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(parsed) = queries.get(&key) {
            return Ok(parsed.box_clone());
        }
        let parsed = parse_text_match(schema, Some(field), &self.tokenizers, query)
            .map_err(|e| DataFusionError::Plan(format!("text_match: {e}")))?;
        if queries.len() >= MAX_CACHED_QUERIES {
            queries.clear();
        }
        queries.insert(key, parsed.box_clone());
        Ok(parsed)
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
        // The hits are the build (left) side, and the table is streamed through the probe side.
        assert!(
            explain.contains("mode=CollectLeft, join_type=RightSemi"),
            "{explain}"
        );
        let hits_at = explain.find("TextMatchExec").expect("hits are planned");
        let table_at = explain.find("DataSourceExec").expect("table is planned");
        assert!(hits_at < table_at, "hits must be the left input: {explain}");
    }

    #[tokio::test]
    async fn text_match_exec_reports_its_metrics() {
        use crate::generation::text_search::exec::TextMatchExec;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::metrics::MetricValue;

        let (_, index) = indexed_table().await;
        let field_index = Arc::new(
            index
                .full_text_search_field_index("content")
                .expect("content is indexed"),
        );
        let exec = Arc::new(
            TextMatchExec::try_new(&field_index, "failed OR cart".to_string(), None)
                .expect("exec builds"),
        );
        let batches = datafusion::physical_plan::collect(
            Arc::clone(&exec) as Arc<dyn ExecutionPlan>,
            SessionContext::new().task_ctx(),
        )
        .await
        .expect("exec runs");
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 3, "rows 1, 3 and 4 match");

        let metrics = exec.metrics().expect("TextMatchExec reports metrics");
        assert_eq!(
            metrics.sum_by_name("matches").map(|m| m.as_usize()),
            Some(3)
        );
        assert_eq!(metrics.output_rows(), Some(3));
        // `sum_by_name` skips the dedicated `OutputBatches` variant.
        assert_eq!(
            metrics
                .sum(|m| matches!(m.value(), MetricValue::OutputBatches(_)))
                .map(|m| m.as_usize()),
            Some(1)
        );
        assert!(metrics.sum_by_name("match_time").is_some());
        assert!(metrics.sum_by_name("read_ids_time").is_some());
        assert!(metrics.elapsed_compute().is_some());
    }

    #[tokio::test]
    async fn scan_applies_a_limit() {
        let ctx = SessionContext::new();
        ctx.register_table("m", Arc::new(provider("failed OR cart").await))
            .expect("table registers");
        let batches = ctx
            .sql("SELECT id FROM m LIMIT 2")
            .await
            .expect("query plans")
            .collect()
            .await
            .expect("query runs");
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 2);
    }

    mod fallback {
        use arrow::array::{Array, BooleanArray, LargeStringArray, StringArray, StringViewArray};

        use super::super::InMemoryTextMatcher;

        fn rows() -> StringArray {
            StringArray::from(vec![
                Some("failed to place order"),
                Some("order placed"),
                None,
                Some("connection refused"),
                Some("orders shipped"),
            ])
        }

        fn matches(field: &str, values: &dyn Array, query: &str) -> Vec<Option<bool>> {
            InMemoryTextMatcher::new()
                .evaluate(field, values, query)
                .unwrap_or_else(|e| panic!("{query}: {e}"))
                .iter()
                .collect()
        }

        #[test]
        fn matches_a_term_and_keeps_nulls() {
            assert_eq!(
                matches("Body", &rows(), "failed"),
                vec![Some(true), Some(false), None, Some(false), Some(false)]
            );
        }

        #[test]
        fn matches_required_and_excluded_terms() {
            assert_eq!(
                matches("Body", &rows(), "+order -failed"),
                vec![Some(false), Some(true), None, Some(false), Some(true)]
            );
            assert_eq!(
                matches("Body", &rows(), "-order"),
                vec![Some(false), Some(false), None, Some(true), Some(false)],
                "a query of only excluded terms matches every other non-null row"
            );
        }

        #[test]
        fn matches_a_phrase() {
            assert_eq!(
                matches("Body", &rows(), "\"place order\""),
                vec![Some(true), Some(false), None, Some(false), Some(false)]
            );
        }

        #[test]
        fn matches_a_field_qualified_regex() {
            assert_eq!(
                matches("Body", &rows(), "Body:/conn.*/"),
                vec![Some(false), Some(false), None, Some(true), Some(false)]
            );
        }

        #[test]
        fn matches_stemmed_terms() {
            // `orders` and `order` share the stem `order`.
            assert_eq!(
                matches("Body", &rows(), "orders"),
                vec![Some(true), Some(true), None, Some(false), Some(true)]
            );
        }

        #[test]
        fn accepts_every_string_type() {
            let large = LargeStringArray::from(vec![Some("order placed"), None]);
            let view = StringViewArray::from(vec![Some("order placed"), None]);
            assert_eq!(matches("Body", &large, "order"), vec![Some(true), None]);
            assert_eq!(matches("Body", &view, "order"), vec![Some(true), None]);
        }

        #[test]
        fn an_invalid_field_name_still_matches_unqualified_queries() {
            assert_eq!(
                matches("", &rows(), "failed"),
                vec![Some(true), Some(false), None, Some(false), Some(false)]
            );
        }

        #[test]
        fn rejects_a_query_that_does_not_parse() {
            let err = InMemoryTextMatcher::new()
                .evaluate("Body", &rows(), "no_such_field:order")
                .expect_err("a field the index does not have is an error");
            assert!(err.to_string().contains("text_match"), "{err}");
        }

        /// The rows of `rows` that `query` matches in a Tantivy index of every row, with the
        /// same tokenizer and query parsing: the reference the prefilter must not change.
        fn reference(rows: &[&str], query: &str) -> Vec<bool> {
            use tantivy::{
                Index, TantivyDocument, collector::DocSetCollector, schema::Schema,
            };
            let mut builder = Schema::builder();
            let field = builder.add_text_field(
                "Body",
                crate::generation::text_search::index::tokenized_text_options(),
            );
            let index = Index::create_in_ram(builder.build());
            let mut writer = index.writer(15_000_000).expect("writer");
            for text in rows {
                let mut doc = TantivyDocument::new();
                doc.add_text(field, text);
                writer.add_document(doc).expect("add document");
            }
            writer.commit().expect("commit");
            let parsed = crate::generation::text_search::parse_text_match(
                &index.schema(),
                Some(field),
                index.tokenizers(),
                query,
            )
            .expect("query parses");
            let hits = index
                .reader()
                .expect("reader")
                .searcher()
                .search(&*parsed, &DocSetCollector)
                .expect("search");
            let mut matched = vec![false; rows.len()];
            for hit in hits {
                matched[hit.doc_id as usize] = true;
            }
            matched
        }

        #[test]
        fn the_term_prefilter_never_changes_a_result() {
            // Words whose stems are not substrings of the word (dying -> die, skies -> sky,
            // happy -> happi), inflections, case, and a non-ASCII character that lowercases to
            // ASCII (U+212A KELVIN SIGN -> k).
            let rows = [
                "The dying birds",
                "dyed cloth",
                "skies are clear",
                "sky blue",
                "failing orders",
                "Failed to place an ORDER",
                "failed to place order",
                "flies and flying",
                "happy happiness",
                "relational relations",
                "conditional orders",
                "\u{212A}ey rotated",
                "key rotated",
                "",
            ];
            let values = StringArray::from(rows.to_vec());
            for query in [
                "dying",
                "sky",
                "happy",
                "+fail +order",
                "\"failed to place\"",
                "\"failed to place\" condition",
                "happy OR relation",
                "+condition -order",
                "flies",
                "key",
                "-order",
                "Body:/fl.*/",
                // Regexes match analyzed (stemmed) terms, not words.
                "Body:/di.*/",
                "Body:/happi.*/",
                "Body:/happy/",
                "Body:/.*tion.*/",
                "Body:/k.y/",
                "+Body:/fail.*/ +order",
                "Body:/sk.*/ OR dyed",
                "Body:/zzz.*/",
                "missing",
            ] {
                let expected: Vec<Option<bool>> = reference(&rows, query)
                    .into_iter()
                    .map(Some)
                    .collect();
                assert_eq!(matches("Body", &values, query), expected, "{query}");
            }
        }

        #[test]
        fn a_regex_prefilters_rows() {
            let matcher = InMemoryTextMatcher::new();
            let (schema, field) = matcher.schema("Body");
            let query = matcher
                .query("Body", &schema, field, "Body:/fl.*/")
                .expect("query parses");
            let rows = [Some("flies"), Some("sky"), None, Some("a flying bird")];
            assert_eq!(
                matcher.candidate_rows(&*query, &schema, field, &rows),
                Some(vec![true, false, false, true])
            );
        }

        #[test]
        fn reuses_cached_queries_across_batches() {
            let matcher = InMemoryTextMatcher::new();
            let first: BooleanArray = matcher
                .evaluate("Body", &rows(), "failed")
                .expect("query runs");
            let second: BooleanArray = matcher
                .evaluate("Body", &rows(), "failed")
                .expect("query runs");
            assert_eq!(first, second);
        }
    }
}
