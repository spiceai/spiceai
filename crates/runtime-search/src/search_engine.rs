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

#![allow(clippy::missing_errors_doc)]

use std::collections::HashSet;
use std::time::Instant;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use super::embeddings::table::EmbeddingTable;
use crate::candidate::vector::ChunkedNonIndexVectorGeneration;
use crate::candidate::vector_udtf::VectorUDTFGeneration;
use crate::error::{
    AdditionalColumnNotFoundSnafu, CannotSearchDatasetSnafu, DataFusionSnafu, Error,
    FormattingSnafu, Result, SearchPipelineSnafu,
};
use crate::table_provider_explorer::TableProviderExplorer;
use snafu::ensure;

pub const SPICE_DEFAULT_CATALOG: &str = "spice";
pub const SPICE_DEFAULT_SCHEMA: &str = "public";
use arrow::array::RecordBatch;
use async_stream::stream;
use cache::key::{CacheKey, RawCacheKey, SearchKey};
use cache::result::CacheStatus;
use cache::result::query::CachedStream;
use cache::result::search::{CachedAggregationResult, CachedSearchResult};
use cache::{AsTableRefs, Sizeable, TabledCacheProvider};
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::common::{Column, DFSchema, SchemaError};
use datafusion::error::DataFusionError;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_expr::Expr;
use futures::StreamExt;
use itertools::Itertools;
use parking_lot::Mutex;
use runtime_datafusion::schema_provider::table_changes;
#[cfg(feature = "models")]
use runtime_datafusion_udfs::embed::EMBED_UDF_NAME;
#[cfg(not(feature = "models"))]
const EMBED_UDF_NAME: &str = "embed";
use runtime_query_engine::query_engine::QueryEngine;
use runtime_request_context::{AsyncMarker, CacheControl, CacheKeyType, RequestContext};
use search::index::SearchIndex;
use search::index::chunking::ChunkedSearchIndex;
use search::index::compound::CompoundVectorIndex;
use search::index::native_vector::NativeVectorIndex;
#[cfg(feature = "s3_vectors")]
use search::index::s3_vectors::S3Vector;
use search::{
    aggregation::{AggregationResult, reciprocal_rank::ReciprocalRankFusion},
    generation::CandidateGeneration,
    pipeline::SearchPipeline,
};
use snafu::ResultExt;
use tracing::{Instrument, Span};

use crate::request::SearchRequest;
use crate::types::VectorSearchResult;

/// A Component that can perform search operations.
pub struct SearchEngine<E: TableProviderExplorer> {
    pub df: Arc<dyn QueryEngine>,

    explicit_primary_keys: ExplicitPrimaryKeys,

    search_cache: Option<Arc<dyn TabledCacheProvider<CachedSearchResult> + Send + Sync>>,

    explorer: E,

    /// The datasets a complete search of every dataset covers, and the [`table_changes`]
    /// it holds for.
    every_dataset: Mutex<Option<(u64, Arc<HashSet<TableReference>>)>>,
}

impl<E: TableProviderExplorer> SearchEngine<E> {
    pub fn new(
        df: Arc<dyn QueryEngine>,
        explicit_primary_keys: ExplicitPrimaryKeys,
        explorer: E,
    ) -> Self {
        SearchEngine {
            df,
            explicit_primary_keys,
            search_cache: None,
            explorer,
            every_dataset: Mutex::new(None),
        }
    }

    #[must_use]
    pub fn with_search_cache(
        mut self,
        cache: Option<Arc<dyn TabledCacheProvider<CachedSearchResult> + Send + Sync>>,
    ) -> Self {
        self.search_cache = cache;
        self
    }

    #[must_use]
    pub fn search_cache(
        &self,
    ) -> Option<Arc<dyn TabledCacheProvider<CachedSearchResult> + Send + Sync>> {
        self.search_cache.clone()
    }

    /// The datasets a search that names none covers, and whether it leaves one out because it
    /// cannot be searched yet. The answer must not be cached then: nothing would tell the
    /// entry apart once the dataset can be searched.
    async fn searchable_tables(&self) -> (Vec<TableReference>, bool) {
        let mut searchable = Vec::new();
        let mut leaves_one_out = false;
        for tbl in self.df.get_user_table_names() {
            let Some(table_provider) = self.df.get_table(&tbl).await else {
                continue;
            };
            // Checked first: an index that attaches in between is then found by the other.
            // One that awaits its source is not attached, so the dataset does not count as
            // searchable.
            leaves_one_out |= self
                .explorer
                .full_text_unavailable_error(&table_provider)
                .is_some();
            let can_search = self.table_can_search(&tbl).await;
            leaves_one_out |= can_search
                && self
                    .explorer
                    .search_not_ready_error(&table_provider)
                    .is_some();
            if can_search {
                searchable.push(tbl);
            }
        }
        (searchable, leaves_one_out)
    }

    /// The datasets a search that names none covers, or `None` when it would leave one out.
    /// Checks each table only after one was registered or removed: nothing else makes an
    /// answer that was complete incomplete.
    async fn every_dataset(&self, changes: u64) -> Option<Arc<HashSet<TableReference>>> {
        let known = self.every_dataset.lock().clone();
        if let Some((at, tables)) = known
            && at == changes
        {
            return Some(tables);
        }
        let (tables, leaves_one_out) = self.searchable_tables().await;
        (!leaves_one_out)
            .then(|| self.remember_every_dataset(changes, tables.into_iter().collect()))
    }

    fn remember_every_dataset(
        &self,
        changes: u64,
        tables: HashSet<TableReference>,
    ) -> Arc<HashSet<TableReference>> {
        let tables = Arc::new(tables);
        *self.every_dataset.lock() = Some((changes, Arc::clone(&tables)));
        tables
    }

    /// The error a search of `tbl` must fail with, asked before anything is embedded: its
    /// data is not loaded yet, or its full-text index does not hold its rows. Without the
    /// second check the search would silently answer from the dataset's other indexes. An
    /// unknown table is reported as searchable so the not-found handling owns that error.
    async fn search_unavailable_error(&self, tbl: &TableReference) -> Option<DataFusionError> {
        let table_provider = self.df.get_table(tbl).await?;
        self.explorer
            .search_not_ready_error(&table_provider)
            .or_else(|| self.explorer.full_text_unavailable_error(&table_provider))
    }

    async fn full_text_unavailable_error(&self, tbl: &TableReference) -> Option<DataFusionError> {
        let table_provider = self.df.get_table(tbl).await?;
        self.explorer.full_text_unavailable_error(&table_provider)
    }

    async fn full_text_unavailable(&self, tables: &[TableReference]) -> bool {
        for tbl in tables {
            if self.full_text_unavailable_error(tbl).await.is_some() {
                return true;
            }
        }
        false
    }

    async fn embedding_columns_from_table(&self, tbl: &TableReference) -> Option<Vec<String>> {
        let table_provider = self.df.get_table(tbl).await?;
        let mut embedding_columns: HashSet<String> = HashSet::default();

        if let Some(embedding_table) = spice_table::find_layer::<EmbeddingTable>(
            table_provider.as_ref(),
            spice_table::LayerWalk::Read,
        ) {
            for c in embedding_table.get_embedding_columns() {
                embedding_columns.insert(c);
            }
        }

        #[cfg(feature = "s3_vectors")]
        {
            use search::index::s3_vectors::S3Vector;
            if let Some((indexes, _)) = self.explorer.find_index::<S3Vector>(&table_provider) {
                embedding_columns.extend(indexes.iter().map(|i| i.search_column()));
            }
        }

        if let Some((indexes, _)) = self
            .explorer
            .find_index::<ChunkedSearchIndex>(&table_provider)
        {
            embedding_columns.extend(indexes.iter().map(|i| i.search_column()));
        }

        if let Some((indexes, _)) = self
            .explorer
            .find_index::<CompoundVectorIndex>(&table_provider)
        {
            embedding_columns.extend(indexes.iter().map(|i| i.search_column()));
        }

        #[cfg(feature = "elasticsearch")]
        {
            use search::index::elasticsearch::ElasticsearchIndex;
            if let Some((indexes, _)) = self
                .explorer
                .find_index::<ElasticsearchIndex>(&table_provider)
            {
                embedding_columns.extend(indexes.iter().map(|i| i.search_column()));
            }
        }

        // A sidecar's Spice table is searched by the upstream that embeds it.
        if embedding_columns.is_empty() {
            embedding_columns.extend(crate::delegated::delegated_embedding_columns(
                table_provider.as_ref(),
            ));
        }

        // In the table's column order, so the searches run in the same order on every call
        // whatever the set's hash seed.
        let schema = table_provider.schema();
        let mut embedding_columns: Vec<String> = embedding_columns.into_iter().collect();
        embedding_columns.sort_by(|a, b| {
            let position = |column: &String| schema.index_of(column).unwrap_or(usize::MAX);
            position(a).cmp(&position(b)).then_with(|| a.cmp(b))
        });
        Some(embedding_columns)
    }

    async fn full_text_search_candidates(
        &self,
        tbl: &TableReference,
    ) -> Option<Result<Vec<Arc<dyn CandidateGeneration>>>> {
        use crate::full_text::as_candidate_generations;
        #[cfg(feature = "elasticsearch")]
        use crate::full_text::{
            as_compound_text_candidate_generations, as_es_text_candidate_generations,
        };
        use search::generation::text_search::index::FullTextDatabaseIndex;

        let base_table_provider = self.df.get_table(tbl).await?;

        // Compound (write-through) full-text index: a warm Tantivy primary paired with an
        // external Elasticsearch secondary. Registered instead of the concrete indexes for
        // single-column FTS datasets with an external store, so this must precede the concrete
        // `FullTextDatabaseIndex` branch below. A `CompoundSearchIndex` may compose *vector*
        // tiers, so only text compounds (those without a vector view) back FTS discovery.
        #[cfg(feature = "elasticsearch")]
        {
            use search::index::compound::CompoundSearchIndex;
            if let Some((compounds, _)) = self
                .explorer
                .find_index::<CompoundSearchIndex>(&base_table_provider)
                && let Some(compound) = compounds
                    .into_iter()
                    .find(|c| Arc::new((*c).clone()).as_vector_index().is_none())
            {
                return Some(
                    as_compound_text_candidate_generations(
                        compound.search_column(),
                        Arc::clone(&self.df),
                        tbl.clone(),
                    )
                    .await
                    .map_err(|source| Error::SearchGenerationError { source }),
                );
            }
        }

        if let Some((fts, _)) = self
            .explorer
            .find_index::<FullTextDatabaseIndex>(&base_table_provider)
            && let Some(fts) = fts.first()
        {
            return Some(
                as_candidate_generations(
                    &fts.with_new_base(Arc::clone(&base_table_provider)),
                    Arc::clone(&self.df),
                    tbl.clone(),
                )
                .await
                .map_err(|source| Error::SearchGenerationError { source }),
            );
        }

        #[cfg(feature = "elasticsearch")]
        {
            use search::index::elasticsearch::ElasticsearchTextIndex;
            if let Some((es_indexes, _)) = self
                .explorer
                .find_index::<ElasticsearchTextIndex>(&base_table_provider)
                && !es_indexes.is_empty()
            {
                return Some(
                    as_es_text_candidate_generations(es_indexes, Arc::clone(&self.df), tbl.clone())
                        .await
                        .map_err(|source| Error::SearchGenerationError { source }),
                );
            }
        }

        // Cayenne's native index answers `text_search()` for its column, so
        // the candidates come from that function.
        if let Some((native, _)) = self
            .explorer
            .find_index::<search::index::native_text::NativeTextIndex>(&base_table_provider)
            && !native.is_empty()
        {
            return Some(Ok(native
                .into_iter()
                .map(|index| {
                    Arc::new(crate::candidate::udtf_text::UdtfTextSearchCandidate::new(
                        index.column().to_owned(),
                        Arc::clone(&self.df),
                        tbl.clone(),
                    )) as Arc<dyn CandidateGeneration>
                })
                .collect()));
        }

        Some(Ok(vec![]))
    }

    async fn table_can_search(&self, tbl: &TableReference) -> bool {
        self.embedding_columns_from_table(tbl)
            .await
            .is_some_and(|cols| !cols.is_empty())
            || self
                .full_text_search_candidates(tbl)
                .await
                .is_some_and(|res| res.is_ok_and(|c| !c.is_empty()))
    }

    fn get_vector_index(
        &self,
        tbl: &Arc<dyn TableProvider>,
        embedding_column: &str,
    ) -> Option<Arc<dyn SearchIndex>> {
        if let Some((indexes, _)) = self.explorer.find_index::<ChunkedSearchIndex>(tbl)
            && let Some(index) = indexes
                .into_iter()
                .find(|idx| idx.search_column() == embedding_column)
        {
            return Some(Arc::new(index.clone()) as Arc<dyn SearchIndex>);
        }

        #[cfg(feature = "s3_vectors")]
        if let Some((indexes, _)) = self.explorer.find_index::<S3Vector>(tbl)
            && let Some(index) = indexes
                .into_iter()
                .find(|idx| idx.search_column() == embedding_column)
        {
            return Some(Arc::new(index.clone()) as Arc<dyn SearchIndex>);
        }

        if let Some((indexes, _)) = self.explorer.find_index::<CompoundVectorIndex>(tbl)
            && let Some(index) = indexes
                .into_iter()
                .find(|idx| idx.search_column() == embedding_column)
        {
            return Some(Arc::new(index.clone()) as Arc<dyn SearchIndex>);
        }

        if let Some((indexes, _)) = self.explorer.find_index::<NativeVectorIndex>(tbl)
            && let Some(index) = indexes
                .into_iter()
                .find(|idx| idx.search_column() == embedding_column)
        {
            return Some(Arc::new(index.clone()) as Arc<dyn SearchIndex>);
        }

        None
    }

    // Prepare an individual [`impl search::CandidateGeneration`] (specifically a [`VectorGeneration`]) based on the [`TableReference`].
    pub async fn vector_search_generator(
        &self,
        tbl: &TableReference,
        embedding_column: &str,
        primary_keys: &[String],
    ) -> Result<Arc<dyn CandidateGeneration>> {
        let table_provider = self
            .df
            .get_table(tbl)
            .await
            .ok_or(Error::DataSourcesNotFound {
                data_source: vec![tbl.clone()],
            })?;

        if let Some(vector_index) = self.get_vector_index(&table_provider, embedding_column) {
            let is_chunked = vector_index
                .as_any()
                .downcast_ref::<ChunkedSearchIndex>()
                .is_some();

            Ok(Arc::new(VectorUDTFGeneration::new(
                &self.df,
                tbl,
                embedding_column,
                is_chunked,
            )))
        } else {
            let Some(embedding_table) = spice_table::find_layer::<EmbeddingTable>(
                table_provider.as_ref(),
                spice_table::LayerWalk::Read,
            ) else {
                // `vector_search` over a sidecar's Spice table runs on the
                // upstream that embeds the column.
                if crate::delegated::delegated_embedding_columns(table_provider.as_ref())
                    .iter()
                    .any(|column| column == embedding_column)
                {
                    return Ok(Arc::new(VectorUDTFGeneration::new(
                        &self.df,
                        tbl,
                        embedding_column,
                        false,
                    )));
                }
                return Err(Error::CannotVectorSearchDataset {
                    data_source: tbl.clone(),
                });
            };

            // Use UDTF for scalar non-chunked `EmbeddingTable`. Both
            // chunked-scalar and multi-vector (list-typed) sources need
            // the UNNEST-based non-indexed search path.
            let is_multi_vector = embedding_table.is_multi_vector(embedding_column);
            if !embedding_table.is_chunked(embedding_column) && !is_multi_vector {
                return Ok(Arc::new(VectorUDTFGeneration::new(
                    &self.df,
                    tbl,
                    embedding_column,
                    false,
                )));
            }

            let state = self.df.session_context().state();
            let Some(embed_udf) = state.scalar_functions().get(EMBED_UDF_NAME) else {
                return Err(Error::EmbeddingError {
                    source: Box::from(format!(
                        "Vector search on chunked table '{tbl}' requires missing UDF: '{EMBED_UDF_NAME}'",
                    )),
                });
            };

            let Some(model_name) = embedding_table.get_embedding_model_used_by(embedding_column)
            else {
                return Err(Error::CannotVectorSearchDataset {
                    data_source: tbl.clone(),
                });
            };

            if is_multi_vector {
                let aggregation = embedding_table
                    .multi_vector_aggregation(embedding_column)
                    .unwrap_or_default();
                Ok(Arc::new(ChunkedNonIndexVectorGeneration::new_list_multi(
                    &table_provider,
                    tbl,
                    embed_udf,
                    model_name,
                    primary_keys.to_vec(),
                    embedding_column,
                    aggregation,
                )))
            } else {
                Ok(Arc::new(ChunkedNonIndexVectorGeneration::new(
                    &table_provider,
                    tbl,
                    embed_udf,
                    model_name,
                    primary_keys.to_vec(),
                    embedding_column,
                )))
            }
        }
    }

    async fn validate_request(
        &self,
        tables: &[TableReference],
        explicit_datasets_requested: bool,
        additional_columns: &[Column],
    ) -> Result<()> {
        for tbl in tables {
            let table_provider =
                self.df
                    .get_table(tbl)
                    .await
                    .ok_or_else(|| Error::DataSourcesNotFound {
                        data_source: vec![tbl.clone()],
                    })?;

            if explicit_datasets_requested {
                ensure!(
                    self.table_can_search(tbl).await,
                    CannotSearchDatasetSnafu {
                        data_source: tbl.clone()
                    }
                );
            }

            let schema = table_provider.schema();
            for col in additional_columns {
                let col_applies = col.relation.as_ref().is_none_or(|rel| {
                    tbl.clone()
                        .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                        == rel
                            .clone()
                            .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                });

                if col_applies {
                    ensure!(
                        schema.column_with_name(&col.name).is_some(),
                        AdditionalColumnNotFoundSnafu {
                            column: col.name.clone(),
                            data_source: tbl.clone(),
                            available_columns: schema
                                .fields()
                                .iter()
                                .map(|f| f.name().as_str())
                                .collect::<Vec<_>>()
                                .join(", "),
                        }
                    );
                }
            }
        }

        Ok(())
    }

    pub async fn search_with_cache(
        &self,
        req: &SearchRequest,
        cache_provider: Option<Arc<dyn TabledCacheProvider<CachedSearchResult> + Send + Sync>>,
        request_context: Arc<RequestContext>,
    ) -> Result<(VectorSearchResult, CacheStatus)> {
        Ok(if let Some(cache_provider) = cache_provider {
            tracing::trace!("Search cache is enabled");
            let cache_control = request_context.cache_control();
            let changes = table_changes();
            let (every_dataset, unavailable) = if let Some(datasets) = &req.datasets {
                let tables = distinct_tables(datasets.iter().map(TableReference::from));
                (None, self.full_text_unavailable(&tables).await)
            } else {
                let every_dataset = self.every_dataset(changes).await;
                let unavailable = every_dataset.is_none();
                (every_dataset, unavailable)
            };
            if unavailable {
                if matches!(cache_control, CacheControl::OnlyIfCached(_)) {
                    return Err(Error::NotCached {});
                }
                return Ok((self.search(req).await?, CacheStatus::CacheDisabled));
            }
            // An answer of every dataset is only good for the datasets that can be searched now.
            let search_key = SearchKey::from(req);

            let scoped_user_cache_key =
                if cache_control.cache_key_type() == Some(CacheKeyType::ClientSupplied) {
                    request_context.scoped_client_supplied_cache_key()
                } else {
                    None
                };
            // A client key partitions the search key; it never replaces it.
            let search_cache_key = CacheKey::Search(&search_key);
            let cache_key = match scoped_user_cache_key.as_deref() {
                Some(cache_key) => CacheKey::ClientSupplied(cache_key, &search_cache_key),
                _ => search_cache_key,
            };

            let raw_cache_key = {
                let ns = request_context.cache_namespace();
                let (ns_tag, ns_id) = ns.hash_inputs();
                cache_key.as_raw_key_in_namespace(cache_provider.hasher(), ns_tag, ns_id)
            };

            // A bypass never reads the cache, so it must not be counted as a cache request or hit.
            let cached = if matches!(
                cache_control,
                CacheControl::NoCache | CacheControl::Revalidate(_)
            ) {
                None
            } else {
                cache_provider
                    .get_raw_key_validated(&raw_cache_key.as_u64(), &|value| {
                        let searched = value.as_table_refs();
                        every_dataset
                            .as_ref()
                            .is_none_or(|every| *searched == **every)
                            && !cache_provider
                                .tables_changed_since(searched.as_ref(), value.read_started_at())
                    })
                    .await
            };
            match (cache_control, cached) {
                (CacheControl::NoCache | CacheControl::Revalidate(_), _) => {
                    tracing::trace!("Search cache bypass");
                    let read_started_at = Instant::now();
                    let (results, searched) = self.search_reporting_gaps(req).await?;
                    (
                        if let Some(searched) = searched {
                            if req.datasets.is_none() {
                                self.remember_every_dataset(changes, searched.clone());
                            }
                            wrap_cache_to_result(
                                raw_cache_key,
                                results,
                                searched,
                                Arc::clone(&cache_provider),
                                read_started_at,
                            )
                        } else {
                            results
                        },
                        CacheStatus::CacheBypass,
                    )
                }
                // An `only-if-cached` request is answered from the cache or refused.
                (CacheControl::OnlyIfCached(_), None) => {
                    tracing::trace!("Search cache miss with only-if-cached");
                    return Err(Error::NotCached {});
                }
                (
                    CacheControl::Cache(_)
                    | CacheControl::MaxStale(_, _)
                    | CacheControl::MinFresh(_, _),
                    None,
                ) => {
                    tracing::trace!("Search cache miss");
                    let read_started_at = Instant::now();
                    let (results, searched) = self.search_reporting_gaps(req).await?;
                    (
                        if let Some(searched) = searched {
                            if req.datasets.is_none() {
                                self.remember_every_dataset(changes, searched.clone());
                            }
                            wrap_cache_to_result(
                                raw_cache_key,
                                results,
                                searched,
                                Arc::clone(&cache_provider),
                                read_started_at,
                            )
                        } else {
                            results
                        },
                        CacheStatus::CacheMiss,
                    )
                }
                (
                    CacheControl::Cache(_)
                    | CacheControl::MaxStale(_, _)
                    | CacheControl::MinFresh(_, _)
                    | CacheControl::OnlyIfCached(_),
                    Some(cached_result),
                ) => {
                    tracing::trace!("Search cache hit");
                    // each CachedAggregationResult needs to be re-mapped to an AggregationResult
                    let mut results = HashMap::new();
                    for (table_ref, cached_aggregation_result) in cached_result.results.iter() {
                        let result = AggregationResult {
                            data: Box::pin(CachedStream::new(
                                Arc::clone(&cached_aggregation_result.records),
                                cached_aggregation_result.schema.arc(),
                            )),
                            primary_key: cached_aggregation_result.primary_keys.clone(),
                            data_columns: cached_aggregation_result.data_columns.clone(),
                            matches: cached_aggregation_result.matches.clone(),
                        };
                        results.insert(table_ref.clone(), result);
                    }

                    (results, CacheStatus::CacheHit)
                }
            }
        } else {
            tracing::trace!("Search cache is disabled");
            (self.search(req).await?, CacheStatus::CacheDisabled)
        })
    }

    pub async fn search(&self, req: &SearchRequest) -> Result<VectorSearchResult> {
        self.search_reporting_gaps(req)
            .await
            .map(|(results, _searched)| results)
    }

    /// [`Self::search`], and the datasets it searched: `None` when a search that names no
    /// datasets left one out because it could not be searched yet.
    async fn search_reporting_gaps(
        &self,
        req: &SearchRequest,
    ) -> Result<(VectorSearchResult, Option<HashSet<TableReference>>)> {
        let SearchRequest {
            text: query,
            datasets: data_source_opt,
            limit,
            where_cond,
            additional_columns,
            keywords,
        } = req;
        let explicit_datasets_requested = data_source_opt.is_some();

        let (tables, leaves_one_out) = match data_source_opt {
            Some(ts) => (distinct_tables(ts.iter().map(TableReference::from)), false),
            None => self.searchable_tables().await,
        };
        let skipped = AtomicBool::new(leaves_one_out);
        let skipped = &skipped;

        if tables.is_empty() {
            return Err(Error::NoTablesWithSearchFound {});
        }

        // Before the validation, which finds no index on a dataset whose index awaits its source.
        if explicit_datasets_requested {
            for tbl in &tables {
                if let Some(source) = self.full_text_unavailable_error(tbl).await {
                    return Err(Error::DataFusionError { source });
                }
            }
        }

        self.validate_request(&tables, explicit_datasets_requested, additional_columns)
            .await?;
        let searched: HashSet<TableReference> = tables.iter().cloned().collect();

        let span = match Span::current() {
            span if matches!(span.metadata(), Some(metadata) if metadata.name() == "search") => {
                span
            }
            _ => {
                tracing::span!(target: "task_history", tracing::Level::INFO, "search", input = query)
            }
        };

        let search_result = async {
            tracing::info!(target: "task_history", tables = tables.iter().join(","), limit = %limit, "labels");
            let table_primary_keys = get_primary_keys_with_overrides(&self.df, &tables, &self.explicit_primary_keys.snapshot())
                .await?;

            // Stringify the WHERE filter once; per-table work only rebinds it to each schema.
            // `&str` / `&[String]` are `Copy`, so each parallel task can capture them without cloning.
            let where_filter_sql = where_cond.as_ref().map(ToString::to_string);
            let where_filter_sql = where_filter_sql.as_deref();
            let keywords = keywords.as_slice();

            // Search for each table is independent, but done in parallel.
            let response: HashMap<TableReference, AggregationResult> = futures::future::try_join_all(tables.into_iter().map(|tbl| {
                let primary_keys = table_primary_keys.get(&tbl).map_or(&[] as &[String], |v| v.as_slice());

                async move {
                    let request_context = RequestContext::current(AsyncMarker::new().await);

                    // A dataset still loading its initial data cannot serve a search. Check
                    // before building the plan: the query text is embedded during logical
                    // optimization, so reaching this at physical planning instead would mean
                    // paying for an embedding round trip only to be rejected. An explicitly
                    // requested dataset is an error; when searching every searchable dataset,
                    // skip it rather than failing the whole request — mirroring how an
                    // unsearchable dataset is handled below.
                    if let Some(not_ready) = self.search_unavailable_error(&tbl).await {
                        if explicit_datasets_requested {
                            return Err(Error::DataFusionError { source: not_ready });
                        }
                        tracing::debug!("Excluding dataset {tbl} from search: {not_ready}");
                        skipped.store(true, Ordering::Relaxed);
                        return Ok((tbl.clone(), None));
                    }

                    let embedding_columns = self.embedding_columns_from_table(&tbl).await.unwrap_or_default();
                    let mut generators: Vec<Arc<dyn CandidateGeneration>> = Vec::with_capacity(embedding_columns.len());
                    for (i, col) in embedding_columns.iter().enumerate() {
                        generators.insert(i, self.vector_search_generator(
                                &tbl,
                                col.as_str(),
                                primary_keys,
                            ).await?
                        );
                    };

                    // If the dataset is configured with full text search capabilities, add as generator.
                    if let Some(mut fts) = self.full_text_search_candidates(&tbl).await.transpose()? {
                        telemetry::track_text_search(&request_context.to_dimensions());
                        generators.append(&mut fts);
                    }

                    if explicit_datasets_requested && generators.is_empty() {
                        return Err(Error::CannotSearchDataset {
                            data_source: tbl.clone(),
                        });
                    }

                    // Ensure columns for a specific table aren't used on all tables.
                    let table_cols: Vec<_> = additional_columns
                        .iter()
                        .filter(|&c| c.relation.as_ref().is_none_or(|rel| tbl.clone().resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA) == rel.clone().resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)))
                        .cloned()
                        .map(Expr::Column)
                        .collect();

                    let pipe = SearchPipeline::new(generators, ReciprocalRankFusion, Arc::clone(&self.df));
                    let mut agg_result = pipe.run(
                        query.clone(),
                        &tbl,
                        get_filter_for_table(&self.df, &tbl, where_filter_sql).await?,
                        table_cols,
                        primary_keys.iter().map(|pk| Column::from_name(pk.clone()) ).collect::<Vec<Column>>(),
                        keywords,
                        *limit
                    ).await.context(SearchPipelineSnafu)?;

                    // Every result lists its matches in the table's column order.
                    if let (Some(result), Some(table)) = (agg_result.as_mut(), self.df.get_table(&tbl).await) {
                        result.order_matches_by_columns_of(&table.schema());
                    }

                    Ok((tbl.clone(), agg_result))
                }
            })).await?.into_iter().filter_map(|(tbl, result)| Some((tbl, result?))).collect();

            Ok(response)

        }.instrument(span.clone()).await;

        match search_result {
            Ok(result) => {
                let displayable: HashMap<String, serde_json::Value> = result
                    .iter()
                    .map(|(tbl, agg_result)| (tbl.to_string(), agg_result.display_json()))
                    .collect();
                let captured_output_json = serde_json::to_string(&displayable)
                    .boxed()
                    .context(FormattingSnafu)?;
                tracing::info!(target: "task_history", parent: &span, captured_output = %captured_output_json);
                Ok((
                    result,
                    (!skipped.load(Ordering::Relaxed)).then_some(searched),
                ))
            }
            Err(e) => {
                tracing::error!(target: "task_history", parent: &span, "{e}");
                Err(e)
            }
        }
    }
}

/// Each table of `tables` once, under the name it was first given, in that order. `docs`,
/// `public.docs` and `spice.public.docs` name one table: it is searched once, and its matches
/// are returned once.
fn distinct_tables(tables: impl Iterator<Item = TableReference>) -> Vec<TableReference> {
    let mut seen = HashSet::new();
    tables
        .filter(|tbl| {
            seen.insert(
                tbl.clone()
                    .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA),
            )
        })
        .collect()
}

async fn get_filter_for_table(
    df: &Arc<dyn QueryEngine>,
    tbl: &TableReference,
    filter_sql: Option<&str>,
) -> Result<Option<Expr>, Error> {
    let Some(filter_sql) = filter_sql else {
        return Ok(None);
    };

    let table = df.get_table(tbl).await.ok_or(Error::DataSourcesNotFound {
        data_source: vec![tbl.clone()],
    })?;
    let schema = DFSchema::try_from_qualified_schema(tbl.clone(), &table.schema())
        .context(DataFusionSnafu)?;

    match df
        .session_context()
        .state()
        .create_logical_expr(filter_sql, &schema)
    {
        Ok(f) => Ok(Some(f)),
        Err(e) if is_field_not_found_on_unrelated_table(tbl, &e) => {
            tracing::debug!(
                "Ignoring SQL filter ('{filter_sql}') on table {tbl:?} for search request as its columns do not reference this table"
            );
            Ok(None)
        }
        Err(e) => Err(Error::DataFusionError { source: e }),
    }
}

/// Checks if the [`DataFusionError`] is about a specific field not being found in a schema (i.e [`SchemaError`]).
///
/// Returns true iff the error is of this nature AND the field is unrelated (i.e. an explicit
/// [`Column::relation`] to a different table) to the provided `tbl`
fn is_field_not_found_on_unrelated_table(tbl: &TableReference, e: &DataFusionError) -> bool {
    let DataFusionError::Diagnostic(_, inner) = e else {
        return false;
    };
    let DataFusionError::SchemaError(err, _) = &**inner else {
        return false;
    };
    let SchemaError::FieldNotFound { field, .. } = &**err else {
        return false;
    };

    // Unrelated table is only if a different relation is explicit set on the column.
    !field.relation.as_ref().is_none_or(|rel| {
        tbl.clone()
            .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
            == rel
                .clone()
                .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
    })
}

fn wrap_cache_to_result(
    key: RawCacheKey,
    aggregation_result: HashMap<TableReference, AggregationResult>,
    searched: HashSet<TableReference>,
    cache_provider: Arc<dyn TabledCacheProvider<CachedSearchResult> + Send + Sync>,
    read_started_at: Instant,
) -> HashMap<TableReference, AggregationResult> {
    // each hashmap entry is an aggregation result which contains a sendable record batch stream
    // for each table reference, we need to wrap the batch stream in another stream to pull out the record batches
    // because these occur on different streams though, we need a channel to centralise the results
    // once the results are collated, we can cache the result
    let mut wrapped_results = HashMap::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(TableReference, CachedAggregationResult)>(100);
    let tx = Arc::new(tx);
    let expected_keys: HashSet<TableReference> =
        aggregation_result.keys().cloned().collect::<HashSet<_>>();

    for (table_ref, aggregation_result) in aggregation_result {
        let tx = Arc::clone(&tx);
        let primary_key = aggregation_result.primary_key.clone();
        let data_columns = aggregation_result.data_columns.clone();
        let matches = aggregation_result.matches.clone();
        let mut stream = aggregation_result.data;
        let schema = stream.schema();

        let cloned_table_ref = table_ref.clone();
        let cloned_primary_key = primary_key.clone();
        let cloned_data_columns = data_columns.clone();
        let cloned_matches = matches.clone();
        let cloned_schema = Arc::clone(&schema);
        let cloned_cache_provider = Arc::clone(&cache_provider);

        let cached_stream = stream! {
            let mut records: Vec<RecordBatch> = Vec::new();
            let mut records_size: usize = 0;
            let cache_max_size = cloned_cache_provider.max_size();

            while let Some(batch_result) = stream.next().await {
                if records_size < cache_max_size
                    && let Ok(batch) = &batch_result {
                        // Accumulate compacted batches: a top-k plan yields
                        // zero-copy slices, so holding one keeps its whole scan
                        // batch alive and bills the entry for it — which would
                        // reject a small result whose parent happens to be
                        // large. Measure first so the copy is only paid for a
                        // result that can still be cached.
                        records_size = records_size.saturating_add(
                            arrow_tools::record_batch::compacted_memory_size(batch),
                        );
                        if records_size < cache_max_size {
                            records.push(arrow_tools::record_batch::compact_retained_buffers(batch));
                        } else {
                            records.clear();
                            records.shrink_to_fit();
                        }
                    }

                yield batch_result;
            }

            // The compaction above cannot decouple every shape: a dictionary
            // below the top level has no copy at all, so an entry over it would
            // pin the producer's allocation while being billed only for the
            // buffers it declares. The SQL results cache declines such a result
            // at its own admission; this one has the same budget to keep.
            if records_size < cache_max_size && cache::batches_boundable(&records) {
                let cached_result = CachedAggregationResult::new(
                    records,
                    cloned_primary_key,
                    cloned_data_columns,
                    cloned_matches,
                    cloned_schema,
                );
                if tx.send((cloned_table_ref.clone(), cached_result)).await.is_err() {
                    tracing::error!("Failed to send cached search result for {cloned_table_ref}");
                }
            }
        };

        wrapped_results.insert(
            table_ref,
            AggregationResult {
                primary_key,
                data_columns,
                matches,
                data: Box::pin(RecordBatchStreamAdapter::new(
                    schema,
                    Box::pin(cached_stream),
                )),
            },
        );
    }

    // start a background task to collect the results and cache them
    // if we try to do this in this function before returning, we never return results so the stream never gets polled
    // if the stream never gets polled, we never get results on the channel
    // deadlock!
    tokio::spawn(async move {
        let mut results = HashMap::new();
        while let Some((table_ref, cached_result)) = rx.recv().await {
            results.insert(table_ref, cached_result);
        }

        if results.is_empty() {
            tracing::trace!("No results to cache for tables: {expected_keys:?}");
            return;
        } else if expected_keys.iter().any(|key| !results.contains_key(key)) {
            tracing::trace!(
                "Not all expected keys were found in the cached results: {expected_keys:?}"
            );
            return;
        }

        tracing::trace!("Caching search results for key: {}", key.as_u64());

        let result = CachedSearchResult::new(
            Arc::new(results),
            Arc::new(searched.clone()),
            read_started_at,
        );

        if result.get_memory_size() > cache_provider.max_size() {
            tracing::trace!("Search results exceed cache size, not caching");
            return;
        }

        // A table invalidation that landed after this search began must not
        // publish a stale result (the gate alone only orders concurrent inserts
        // against the scan, not work that started earlier and finishes later).
        if cache_provider.tables_changed_since(&searched, read_started_at) {
            tracing::trace!("Skipping search cache put; a table changed since the search began");
            return;
        }

        cache_provider.put_raw_key(&key.as_u64(), result).await;
    });

    wrapped_results
}

async fn get_primary_keys_from_table(
    df: &Arc<dyn QueryEngine>,
    table: &TableReference,
) -> Result<Vec<String>> {
    let tbl_ref = df
        .get_table(table)
        .await
        .ok_or_else(|| Error::DataSourcesNotFound {
            data_source: vec![table.clone()],
        })?;

    search::generation::util::get_primary_keys(&tbl_ref).map_err(|e| Error::DataFusionError {
        source: DataFusionError::from(e),
    })
}

async fn get_primary_keys_with_overrides(
    df: &Arc<dyn QueryEngine>,
    tables: &[TableReference],
    explicit_primary_keys: &HashMap<TableReference, Vec<String>>,
) -> Result<HashMap<TableReference, Vec<String>>> {
    let mut tbl_to_pks: HashMap<TableReference, Vec<String>> = HashMap::new();

    for tbl in tables {
        let resolved_tbl: TableReference = tbl
            .clone()
            .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
            .into();
        let pks = get_primary_keys_from_table(df, &resolved_tbl).await?;
        if !pks.is_empty() {
            tbl_to_pks.insert(tbl.clone(), pks);
        } else if let Some(explicit_pks) = explicit_primary_keys.get(&resolved_tbl) {
            tbl_to_pks.insert(tbl.clone(), explicit_pks.clone());
        }
    }
    Ok(tbl_to_pks)
}

/// The primary keys that the installed app declares for its datasets and views (`row_id`).
/// Clones share one set, which [`Self::update`] replaces when the app changes.
#[derive(Clone, Debug, Default)]
pub struct ExplicitPrimaryKeys(Arc<std::sync::RwLock<HashMap<TableReference, Vec<String>>>>);

impl ExplicitPrimaryKeys {
    /// Replaces the keys with those of the app in `app`.
    pub async fn update(&self, app: Arc<tokio::sync::RwLock<Option<Arc<app::App>>>>) {
        let keys = parse_explicit_primary_keys(app).await;
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = keys;
    }

    #[must_use]
    pub fn get(&self, table: &TableReference) -> Option<Vec<String>> {
        self.read().get(table).cloned()
    }

    #[must_use]
    pub fn snapshot(&self) -> HashMap<TableReference, Vec<String>> {
        self.read().clone()
    }

    #[must_use]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<TableReference, Vec<String>>> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl From<HashMap<TableReference, Vec<String>>> for ExplicitPrimaryKeys {
    fn from(keys: HashMap<TableReference, Vec<String>>) -> Self {
        Self(Arc::new(std::sync::RwLock::new(keys)))
    }
}

/// Compute the primary keys for each table in the app.
pub async fn parse_explicit_primary_keys(
    app: Arc<tokio::sync::RwLock<Option<Arc<app::App>>>>,
) -> HashMap<TableReference, Vec<String>> {
    app.read().await.as_ref().map_or(HashMap::new(), |app| {
        let mut pks = app
            .datasets
            .iter()
            .filter_map(|d| {
                d.primary_key_override().map(|pks| {
                    (
                        TableReference::parse_str(&d.name)
                            .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                            .into(),
                        pks,
                    )
                })
            })
            .collect::<HashMap<TableReference, Vec<_>>>();

        pks.extend(app.views.iter().filter_map(|d| {
            d.primary_key_override().map(|pks| {
                (
                    TableReference::parse_str(&d.name)
                        .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                        .into(),
                    pks,
                )
            })
        }));
        pks
    })
}
