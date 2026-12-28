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
use crate::changes::{Indexes, index_change_envelope, scatter_upserts, take_rows};
use crate::component::ComponentInitialization;
use crate::component::dataset::DatasetSpec;
#[cfg(feature = "duckdb")]
use crate::component::dataset::acceleration::Engine;
#[cfg(feature = "duckdb")]
use crate::component::view::View;
use crate::dataconnector::ConnectorContext;
use crate::dataconnector::{DataConnector, DataConnectorError, DataConnectorResult};
use crate::embeddings::execution_plan::{
    compute_additional_embedding_columns, construct_record_batch,
};
use crate::embeddings::index::table::wrap_table_as_index;
use crate::federated::FederatedTable;
use crate::model::ENABLE_MODEL_SUPPORT_MESSAGE;
use crate::model::EmbeddingModelStore;
use crate::secrets::Secrets;
use arrow::array::RecordBatch;
use async_trait::async_trait;
use data_components::cdc::{
    AccelerationContents, ChangeEnvelope, ChangesStream, StreamError, replace_change_batch_data,
};
use data_connector_api::accelerated::{AcceleratorSetup, RegisteredAcceleratedTable};
use data_connector_api::federated::FederatedTableProvider;
use datafusion::datasource::TableProvider;
use futures::StreamExt;
use itertools::Itertools;
use runtime_metrics::component::MetricsProvider;
use search::generation::text_search::index::FullTextDatabaseIndex;
use search::index::SearchIndex;
use search::index::VectorScanTableProvider;
use search::index::compound::CompoundSearchIndex;
use spice_table::{IndexLayer, LayerWalk, find_layer, peel_to};
use spicepod::component::embeddings::ColumnEmbeddingConfig;
use spicepod::semantic::Column;
#[cfg(feature = "duckdb")]
use spicepod::semantic::ColumnLevelEmbeddingConfig;
use spicepod::vector::VectorStore;
use std::any::Any;
use std::sync::Arc;
use tokio::sync::RwLock;

use runtime_search::embeddings::table::EmbeddingTable;
use runtime_search::embeddings::warm_index_on_zero_results;

pub struct EmbeddingConnector {
    inner_connector: Arc<dyn DataConnector>,
    embedding_models: Arc<RwLock<EmbeddingModelStore>>,
    secrets: Arc<RwLock<Secrets>>,
}

impl std::fmt::Debug for EmbeddingConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddingConnector")
            .field("inner_connector", &self.inner_connector)
            .field("embedding_models", &self.embedding_models)
            .finish_non_exhaustive()
    }
}

impl EmbeddingConnector {
    pub fn new(
        inner_connector: Arc<dyn DataConnector>,
        embedding_models: Arc<RwLock<EmbeddingModelStore>>,
        secrets: Arc<RwLock<Secrets>>,
    ) -> Self {
        Self {
            inner_connector,
            embedding_models,
            secrets,
        }
    }

    /// Wrap an existing [`TableProvider`] with a [`EmbeddingTable`] provider. If no embeddings
    /// are needed for the [`Dataset`], it is not unnecessarily nested.
    pub(crate) async fn wrap_table(
        &self,
        context: &dyn ConnectorContext,
        inner_table_provider: Arc<dyn TableProvider>,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        // Runtime isn't built with model support, but user specified a dataset to use embeddings.
        if !cfg!(feature = "models") {
            return Err(DataConnectorError::InvalidConfigurationNoSource {
                dataconnector: dataset.source().to_string(),
                message: format!(
                    "The dataset is configured with an embedding model, but the runtime is not built with model support.\n{ENABLE_MODEL_SUPPORT_MESSAGE}"
                ),
                connector_component: dataset.into(),
            });
        }

        // If the dataset is enabled for a vector engine, use this instead of JIT.
        if let Some(vector_engine) = &dataset.vectors
            && vector_engine.enabled
        {
            #[cfg(feature = "duckdb")]
            if vector_engine.engine.as_deref() == Some("duckdb")
                && !dataset.acceleration.as_ref().is_some_and(|acceleration| {
                    acceleration.engine.to_unpartitioned() == Engine::DuckDB
                })
            {
                return Err(DataConnectorError::InvalidConfigurationSourceOnly {
                    dataconnector: dataset.source().to_string(),
                    connector_component: dataset.into(),
                    source: Box::<dyn std::error::Error + Send + Sync>::from(
                        duckdb_vector_engine_without_duckdb_message(),
                    ),
                });
            }

            let on_zero_results = warm_index_on_zero_results(dataset.acceleration.as_ref());

            let session_context = context.datafusion_session_context();
            let mut provider = Arc::clone(&inner_table_provider);
            for (effective_vector_store, columns) in vector_index_groups(vector_engine, dataset) {
                provider = wrap_table_as_index(
                    &session_context,
                    &self.embedding_models,
                    &self.secrets,
                    &dataset.name,
                    &columns,
                    dataset.params.get("file_format").map(String::as_str),
                    provider,
                    &effective_vector_store,
                    on_zero_results,
                )
                .await
                .map_err(|e| {
                    DataConnectorError::InvalidConfigurationSourceOnly {
                        dataconnector: dataset.source().to_string(),
                        connector_component: dataset.into(),
                        source: e,
                    }
                })?;
            }

            return Ok(provider);
        }

        // Add in embedding columns from `dataset.columns.embeddings`.
        let from_columns: Vec<ColumnEmbeddingConfig> = dataset
            .columns
            .iter()
            .flat_map(|column| {
                column.embeddings.iter().map(|e| ColumnEmbeddingConfig {
                    column: column.name.clone(),
                    model: e.model.clone(),
                    chunking: e.chunking.clone(),
                    primary_keys: e.row_ids.clone(),
                    vector_size: e.vector_size,
                    aggregation: e.aggregation,
                    max_elements_per_row: e.max_elements_per_row,
                })
            })
            .collect_vec();

        let mut embeddings: Vec<ColumnEmbeddingConfig> = dataset.embeddings.clone();
        embeddings.extend(from_columns);

        EmbeddingTable::from_spicepod_columns(
            inner_table_provider,
            embeddings,
            &self.embedding_models,
            dataset.params.get("file_format").map(String::as_str),
        )
        .await
        .map_err(|e| DataConnectorError::InvalidConfiguration {
            dataconnector: dataset.source().to_string(),
            message: e.to_string(),
            connector_component: dataset.into(),
            source: Box::new(e),
        })
    }

    async fn embed_change_envelope(
        maybe_envelope: Result<ChangeEnvelope, StreamError>,
        embedding_table: Arc<EmbeddingTable>,
    ) -> Result<ChangeEnvelope, StreamError> {
        let envelope = maybe_envelope.map_err(|e| {
            tracing::debug!("Error in underlying base stream: {e:?}");
            e
        })?;

        // Materializes a deferred batch here, on the embedding wrapper's task —
        // this wrapper sits between a (possibly multiplexed) source and the
        // accelerator, so it must build the deferred rows before augmenting them.
        // Offload the synchronous build so a large burst can't stall this worker.
        let (change_committer, batch, is_dataset_ready, history_unavailable) =
            envelope.into_parts_offloaded().await?;

        let changes = batch
            .index_change_set()
            .map_err(|e| StreamError::Arrow(e.to_string()))?;
        let rows = changes.upsert_rows();
        let data = batch.data_batch();
        let embedded = if rows.is_empty() {
            // Control rows carry no values to embed, but need the same columns
            // as upserts when the accelerator coalesces adjacent changes.
            RecordBatch::new_empty(embedding_table.schema())
        } else if rows.len() == data.num_rows() {
            Self::embed_rows(&data, &embedding_table).await?
        } else {
            let input = take_rows(&data, rows).map_err(|e| StreamError::Arrow(e.to_string()))?;
            Self::embed_rows(&input, &embedding_table).await?
        };
        let augmented = scatter_upserts(&data, &[embedded], rows)
            .map_err(|e| StreamError::Arrow(e.to_string()))?;
        let batch = replace_change_batch_data(&augmented, &batch)
            .map_err(|e| StreamError::Arrow(e.to_string()))?;

        // `from_parts` rather than `new`, so every envelope flag survives this
        // wrapper — see the same forwarding in `crate::changes`.
        Ok(ChangeEnvelope::from_parts(
            change_committer,
            batch,
            is_dataset_ready,
            history_unavailable,
        ))
    }

    async fn embed_rows(
        input: &RecordBatch,
        embedding_table: &EmbeddingTable,
    ) -> Result<RecordBatch, StreamError> {
        let embeddings = compute_additional_embedding_columns(
            input,
            &embedding_table.embedded_columns,
            Arc::clone(&embedding_table.embedding_models),
        )
        .await
        .map_err(|e| {
            tracing::debug!("Error when getting embedding columns: {e:?}");
            StreamError::Arrow(e.to_string())
        })?;

        for (column_name, embeddings) in &embeddings {
            tracing::trace!(
                "Embedding column computed: {column_name}, embeddings: {:?}",
                embeddings.len()
            );
        }

        construct_record_batch(input, &embedding_table.schema(), &embeddings)
            .map_err(|e| StreamError::Arrow(e.to_string()))
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl DataConnector for EmbeddingConnector {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        self.wrap_table(
            context,
            self.inner_connector.read_provider(context, dataset).await?,
            dataset,
        )
        .await
    }

    async fn read_write_provider(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> Option<DataConnectorResult<Arc<dyn TableProvider>>> {
        match self
            .inner_connector
            .read_write_provider(context, dataset)
            .await
        {
            Some(Ok(inner)) => Some(self.wrap_table(context, inner, dataset).await),
            Some(Err(e)) => Some(Err(e)),
            None => None,
        }
    }

    async fn metadata_provider(
        &self,
        dataset: &DatasetSpec,
    ) -> Option<DataConnectorResult<Arc<dyn TableProvider>>> {
        self.inner_connector.metadata_provider(dataset).await
    }

    async fn register_object_stores(
        &self,
        dataset: &DatasetSpec,
        runtime_env: &Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> DataConnectorResult<()> {
        self.inner_connector
            .register_object_stores(dataset, runtime_env)
            .await
    }

    fn initialization(&self) -> ComponentInitialization {
        self.inner_connector.initialization()
    }

    fn metrics_provider(&self) -> Option<Arc<dyn MetricsProvider>> {
        self.inner_connector.metrics_provider()
    }

    async fn on_accelerator_setup(
        &self,
        dataset: &DatasetSpec,
        accelerator: &mut dyn AcceleratorSetup,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.inner_connector
            .on_accelerator_setup(dataset, accelerator)
            .await?;

        #[cfg(feature = "duckdb")]
        if let Some(vector_engine) = duckdb_vector_store_for_accelerated_table(dataset) {
            let embedding_columns = duckdb_embedding_columns(dataset);
            if embedding_columns.is_empty() {
                return Ok(());
            }

            tracing::debug!(
                dataset = %dataset.name,
                columns = ?embedding_columns.iter().map(|(col, _)| col.as_str()).collect::<Vec<_>>(),
                "Wrapping accelerator with DuckDB HNSW vector indexes"
            );

            let indexed_accelerator =
                crate::embeddings::index::duckdb::wrap_accelerator_with_duckdb_vector_indexes(
                    &dataset.name,
                    embedding_columns,
                    &vector_engine,
                    accelerator.accelerator(),
                    Arc::clone(&self.embedding_models),
                    Arc::clone(&self.secrets),
                )
                .await?;
            accelerator.set_accelerator(indexed_accelerator);
            return Ok(());
        }

        Ok(())
    }

    async fn on_accelerated_table_registration(
        &self,
        dataset: &DatasetSpec,
        accelerated_table: &mut dyn RegisteredAcceleratedTable,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.inner_connector
            .on_accelerated_table_registration(dataset, accelerated_table)
            .await
    }

    fn supports_changes_stream(&self) -> bool {
        self.inner_connector.supports_changes_stream()
    }

    fn supports_durable_write_back_delivery(&self) -> bool {
        self.inner_connector.supports_durable_write_back_delivery()
    }

    async fn write_back_deliverer(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> Option<
        data_connector_api::DataConnectorResult<Arc<dyn data_connector_api::WriteBackDeliverer>>,
    > {
        self.inner_connector
            .write_back_deliverer(context, dataset)
            .await
    }

    async fn changes_stream(
        &self,
        context: &dyn ConnectorContext,
        federated_table: Arc<dyn FederatedTableProvider>,
        dataset: &DatasetSpec,
        acceleration: AccelerationContents,
    ) -> Option<ChangesStream> {
        let table_provider = federated_table.try_table_provider_sync()?;
        if let Some(indexed_table) =
            find_layer::<IndexLayer>(table_provider.as_ref(), LayerWalk::CdcDetection).cloned()
        {
            let underlying_federated_table =
                underlying_federated_table_for_indexed_table(&table_provider);

            // Re-apply only vector indexes here; full-text indexes are the outer
            // FullTextConnector's responsibility. A `CompoundSearchIndex` names itself
            // the same whether it composes a text or a vector tier, so classify it by
            // `as_vector_index()` (as compound_index_kind / search_engine do): keep
            // vector-composing compounds, drop full-text ones.
            let indexes = Indexes::new(
                indexed_table
                    .get_all_indexes()
                    .into_iter()
                    .filter(|idx| {
                        if idx
                            .as_any()
                            .downcast_ref::<FullTextDatabaseIndex>()
                            .is_some()
                        {
                            return false;
                        }
                        if let Some(compound) = idx.as_any().downcast_ref::<CompoundSearchIndex>() {
                            return Arc::new(compound.clone()).as_vector_index().is_some();
                        }
                        true
                    })
                    .collect(),
            );

            let stream = self
                .inner_connector
                .changes_stream(context, underlying_federated_table, dataset, acceleration)
                .await?
                .then(move |item| index_change_envelope(item, Arc::clone(&indexes)))
                .boxed();

            Some(stream)

        // `VectorScanTableProvider` is generally wrapped by a `IndexLayer` (as above), but in the case both [`Self`] and the [`FullTextConnector`] exist, the latter will unwrap the `IndexLayer` first. It will correctly handle indexing vector indexes as that point.
        } else if let Some(vector_scan) =
            find_layer::<VectorScanTableProvider>(table_provider.as_ref(), LayerWalk::CdcDetection)
        {
            self.inner_connector
                .changes_stream(
                    context,
                    Arc::new(FederatedTable::Immediate(Arc::clone(
                        &vector_scan.table_provider,
                    ))),
                    dataset,
                    acceleration,
                )
                .await
        } else if let Some(embedding_table) =
            find_layer::<EmbeddingTable>(table_provider.as_ref(), LayerWalk::CdcDetection)
        {
            let embedding_table = Arc::new(embedding_table.clone());
            let underlying_table = Arc::clone(&embedding_table.base_table);
            let underlying_federated_table = Arc::new(FederatedTable::Immediate(underlying_table));

            Some(
                self.inner_connector
                    .changes_stream(context, underlying_federated_table, dataset, acceleration)
                    .await?
                    .then(move |item| {
                        Self::embed_change_envelope(item, Arc::clone(&embedding_table))
                    })
                    .boxed(),
            )
        } else {
            None
        }
    }

    fn supports_append_stream(&self) -> bool {
        self.inner_connector.supports_append_stream()
    }

    fn append_stream(
        &self,
        federated_table: Arc<dyn FederatedTableProvider>,
    ) -> Option<ChangesStream> {
        let table_provider = federated_table.try_table_provider_sync()?;

        if let Some(indexed_table) =
            find_layer::<IndexLayer>(table_provider.as_ref(), LayerWalk::CdcDetection).cloned()
        {
            let indexed_table = Arc::new(indexed_table);
            let underlying_federated_table =
                underlying_federated_table_for_indexed_table(&table_provider);

            let indexes = Indexes::new(indexed_table.get_all_indexes());

            let stream = self
                .inner_connector
                .append_stream(underlying_federated_table)?
                .then(move |item| index_change_envelope(item, Arc::clone(&indexes)))
                .boxed();

            return Some(stream);
        }

        // A `VectorScanTableProvider` is usually wrapped by an `IndexLayer` (as
        // above), but when a `FullTextConnector` also exists it peels that layer off before
        // delegating here, so the vector scan is what we see. Mirror `changes_stream`: hand
        // the scan's inner provider down and let the outer connector re-apply the indexes.
        if let Some(vector_scan) =
            find_layer::<VectorScanTableProvider>(table_provider.as_ref(), LayerWalk::CdcDetection)
        {
            return self
                .inner_connector
                .append_stream(Arc::new(FederatedTable::Immediate(Arc::clone(
                    &vector_scan.table_provider,
                ))));
        }

        let embedding_table = Arc::new(
            find_layer::<EmbeddingTable>(table_provider.as_ref(), LayerWalk::CdcDetection)?.clone(),
        );
        let underlying_table = Arc::clone(&embedding_table.base_table);
        let underlying_federated_table = Arc::new(FederatedTable::Immediate(underlying_table));

        let stream = self
            .inner_connector
            .append_stream(underlying_federated_table)?
            .then(move |item| Self::embed_change_envelope(item, Arc::clone(&embedding_table)))
            .boxed();

        Some(stream)
    }

    fn resolve_refresh_mode(
        &self,
        refresh_mode: Option<crate::component::dataset::acceleration::RefreshMode>,
    ) -> crate::component::dataset::acceleration::RefreshMode {
        self.inner_connector.resolve_refresh_mode(refresh_mode)
    }

    fn initialization_for_dataset(
        &self,
        dataset: &DatasetSpec,
    ) -> crate::component::ComponentInitialization {
        self.inner_connector.initialization_for_dataset(dataset)
    }
}

/// The cause reported when a dataset or view sets `vectors.engine: duckdb` on an
/// acceleration that is not `duckdb`. It points at Cayenne rather than at
/// `acceleration.engine: duckdb`: the `DuckDB` accelerator and vector engine are both
/// deprecated, and Cayenne indexes embedding columns without a `vectors` block.
#[cfg(feature = "duckdb")]
pub(crate) fn duckdb_vector_engine_without_duckdb_message() -> String {
    format!(
        "`vectors.engine: duckdb` requires `acceleration.engine: duckdb`, and both are deprecated and will be removed in v2.5. Remove the `vectors` block and use `acceleration.engine: cayenne`, which indexes embedding columns for `vector_search` itself. See: {}#migrating-the-duckdb-vector-engine",
        crate::component::CAYENNE_MIGRATION_DOCS
    )
}

#[cfg(feature = "duckdb")]
fn duckdb_vector_store_for_accelerated_table(dataset: &DatasetSpec) -> Option<VectorStore> {
    if let Some(vector_engine) = &dataset.vectors
        && vector_engine.enabled
        && vector_engine.engine.as_deref() == Some("duckdb")
    {
        return Some(vector_engine.clone());
    }

    if !dataset.has_embeddings()
        || !dataset
            .acceleration
            .as_ref()
            .is_some_and(|acceleration| acceleration.engine.to_unpartitioned() == Engine::DuckDB)
    {
        return None;
    }

    let acceleration = dataset.acceleration.as_ref()?;
    crate::embeddings::index::duckdb::vector_store_from_embedding_params(&acceleration.params)
}

fn vector_index_groups(
    vector_store: &VectorStore,
    dataset: &DatasetSpec,
) -> Vec<(VectorStore, Vec<Column>)> {
    let has_column_overrides = dataset.columns.iter().any(|column| {
        column
            .embeddings
            .first()
            .is_some_and(|embedding| embedding.engine.is_some() || embedding.params.is_some())
    });

    if !has_column_overrides {
        return vec![(vector_store.clone(), dataset.columns.clone())];
    }

    let mut groups: Vec<(VectorStore, Vec<Column>)> = Vec::new();
    for column in &dataset.columns {
        let Some(embedding) = column.embeddings.first() else {
            continue;
        };

        let effective_vector_store = vector_store_for_embedding(vector_store, embedding);
        let mut grouped_column = column.clone();
        grouped_column.embeddings = vec![embedding.clone()];

        if let Some((_, columns)) = groups
            .iter_mut()
            .find(|(group_vector_store, _)| group_vector_store == &effective_vector_store)
        {
            if let Some(candidate) = columns
                .iter_mut()
                .find(|candidate| candidate.name == grouped_column.name)
            {
                candidate.embeddings.clone_from(&grouped_column.embeddings);
            } else {
                columns.push(grouped_column);
            }
        } else {
            let mut columns = dataset.columns.clone();
            for candidate in &mut columns {
                candidate.embeddings.clear();
            }
            if let Some(candidate) = columns
                .iter_mut()
                .find(|candidate| candidate.name == grouped_column.name)
            {
                candidate.embeddings.clone_from(&grouped_column.embeddings);
            }
            groups.push((effective_vector_store, columns));
        }
    }

    groups
}

fn vector_store_for_embedding(
    vector_store: &VectorStore,
    embedding: &spicepod::semantic::ColumnLevelEmbeddingConfig,
) -> VectorStore {
    let mut effective = vector_store.clone();
    if let Some(engine) = embedding.engine.as_ref() {
        effective.engine = Some(engine.clone());
    }

    if let Some(params) = embedding.params.as_ref() {
        let mut merged = effective.params.clone().unwrap_or_default();
        spicepod::param::merge_params(&mut merged, Some(params));
        effective.params = if merged.data.is_empty() {
            None
        } else {
            Some(merged)
        };
    }

    effective
}

#[cfg(feature = "duckdb")]
fn duckdb_embedding_columns(dataset: &DatasetSpec) -> Vec<(String, ColumnLevelEmbeddingConfig)> {
    let mut embedding_columns = dataset
        .embeddings
        .iter()
        .map(|embedding| {
            (
                embedding.column.clone(),
                ColumnLevelEmbeddingConfig {
                    model: embedding.model.clone(),
                    chunking: embedding.chunking.clone(),
                    row_ids: embedding.primary_keys.clone(),
                    vector_size: embedding.vector_size,
                    engine: None,
                    params: None,
                    aggregation: embedding.aggregation,
                    max_elements_per_row: embedding.max_elements_per_row,
                },
            )
        })
        .collect::<Vec<_>>();

    for column in &dataset.columns {
        // Must be `last()` to mimic what model `EmbeddingTable`'s HashMap ends up with.
        let Some(embedding) = column.embeddings.last() else {
            continue;
        };

        if let Some((_, existing)) = embedding_columns
            .iter_mut()
            .find(|(column_name, _)| column_name == &column.name)
        {
            *existing = embedding.clone();
        } else {
            embedding_columns.push((column.name.clone(), embedding.clone()));
        }
    }

    embedding_columns
}

#[cfg(feature = "duckdb")]
pub(crate) fn duckdb_vector_store_for_view(view: &View) -> Option<VectorStore> {
    if let Some(vector_engine) = &view.vectors
        && vector_engine.enabled
        && vector_engine.engine.as_deref() == Some("duckdb")
    {
        return Some(vector_engine.clone());
    }

    if !view.has_embeddings()
        || !view
            .acceleration
            .as_ref()
            .is_some_and(|acceleration| acceleration.engine.to_unpartitioned() == Engine::DuckDB)
    {
        return None;
    }

    let acceleration = view.acceleration.as_ref()?;
    crate::embeddings::index::duckdb::vector_store_from_embedding_params(&acceleration.params)
}

#[cfg(feature = "duckdb")]
pub(crate) fn duckdb_embedding_columns_from_view(
    view: &View,
) -> Vec<(String, ColumnLevelEmbeddingConfig)> {
    let mut embedding_columns = Vec::new();

    for column in &view.columns {
        let Some(embedding) = column.embeddings.last() else {
            continue;
        };

        if let Some((_, existing)) = embedding_columns
            .iter_mut()
            .find(|(column_name, _): &&mut (String, _)| column_name == &column.name)
        {
            *existing = embedding.clone();
        } else {
            embedding_columns.push((column.name.clone(), embedding.clone()));
        }
    }

    embedding_columns
}

/// Wraps the accelerator in `builder` with `DuckDB` HNSW vector indexes if the view
/// has both a `DuckDB` vector engine configured and at least one embedding column.
/// Returns `true` if the accelerator was wrapped, `false` otherwise.
#[cfg(feature = "duckdb")]
pub(crate) async fn try_wrap_view_accelerator_with_hnsw(
    view: &View,
    table: &datafusion::common::TableReference,
    builder: &mut crate::accelerated::Builder,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let Some(vector_engine) = duckdb_vector_store_for_view(view) else {
        return Ok(false);
    };

    let embedding_columns = duckdb_embedding_columns_from_view(view);
    if embedding_columns.is_empty() {
        return Ok(false);
    }

    tracing::debug!(
        view = %table,
        columns = ?embedding_columns.iter().map(|(col, _)| col.as_str()).collect::<Vec<_>>(),
        "Wrapping view accelerator with DuckDB HNSW vector indexes"
    );

    let accelerator = builder.get_accelerator();
    let indexed_accelerator =
        crate::embeddings::index::duckdb::wrap_accelerator_with_duckdb_vector_indexes(
            table,
            embedding_columns,
            &vector_engine,
            accelerator,
            view.runtime.embeds(),
            view.runtime.secrets(),
        )
        .await?;
    builder.set_accelerator(indexed_accelerator);

    Ok(true)
}

/// Peel an [`IndexLayer`]'s index and enrichment layers down to the raw
/// source provider, so the source connector's changes stream sees the schema of the
/// table it actually reads from — only real source columns, never the synthetic
/// `<col>_embedding` columns that a `VectorScanTableProvider` or `EmbeddingTable` merges
/// into its schema (which would make the source's bootstrap `SELECT` reference a column
/// that does not exist in the source table). A metadata-enrichment layer can sit between
/// the `IndexLayer` and its inner provider, so it is peeled too — see
/// [`LayerWalk::Source`], which each layer answers for itself.
///
/// This always resolves to a source provider (never `None`): the caller re-applies the
/// index writes over the returned stream, so a missing source table would otherwise
/// drop the changes stream and leave the index stale.
fn underlying_federated_table_for_indexed_table(
    src_table_provider: &Arc<dyn TableProvider>,
) -> Arc<dyn FederatedTableProvider> {
    let source = peel_to(src_table_provider, LayerWalk::Source);
    Arc::new(FederatedTable::Immediate(Arc::clone(source)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::record_batch;
    use datafusion::datasource::MemTable;
    use datafusion::logical_expr::{EmptyRelation, LogicalPlan};

    /// The one item every [`StreamingSource`] stream yields. An error item
    /// passes through every wrapper arm unchanged, so it identifies the
    /// source's stream wherever it comes out.
    const MARKER: &str = "marker item from the source stream";

    /// A source connector that offers both stream kinds, so a `None` from
    /// [`EmbeddingConnector`] can only come from its own provider resolution.
    /// It records the table each stream is requested for.
    #[derive(Debug, Default)]
    struct StreamingSource {
        handed: parking_lot::Mutex<Vec<Arc<dyn TableProvider>>>,
    }

    impl StreamingSource {
        fn record(&self, federated_table: &Arc<dyn FederatedTableProvider>) -> ChangesStream {
            let table = federated_table
                .try_table_provider_sync()
                .expect("the wrapper hands the source an immediate table");
            self.handed.lock().push(table);
            futures::stream::once(async { Err(StreamError::External(MARKER.to_string())) }).boxed()
        }

        /// Asserts exactly one stream was requested, for `expected` itself.
        fn assert_handed_only(&self, expected: &Arc<dyn TableProvider>) {
            let handed = self.handed.lock();
            assert_eq!(
                handed.len(),
                1,
                "expected one stream request, got {handed:?}"
            );
            assert!(
                Arc::ptr_eq(&handed[0], expected),
                "the source must be handed the wrapped table itself, got {:?}",
                handed[0]
            );
        }
    }

    #[async_trait]
    impl DataConnector for StreamingSource {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn read_provider(
            &self,
            _context: &dyn ConnectorContext,
            _dataset: &DatasetSpec,
        ) -> DataConnectorResult<Arc<dyn TableProvider>> {
            Ok(memtable())
        }

        fn supports_changes_stream(&self) -> bool {
            true
        }

        async fn changes_stream(
            &self,
            _context: &dyn ConnectorContext,
            federated_table: Arc<dyn FederatedTableProvider>,
            _dataset: &DatasetSpec,
            _acceleration: AccelerationContents,
        ) -> Option<ChangesStream> {
            Some(self.record(&federated_table))
        }

        fn supports_append_stream(&self) -> bool {
            true
        }

        fn append_stream(
            &self,
            federated_table: Arc<dyn FederatedTableProvider>,
        ) -> Option<ChangesStream> {
            Some(self.record(&federated_table))
        }
    }

    /// Asserts `stream` yields exactly the source's marker item, then ends.
    async fn assert_yields_only_the_marker(stream: &mut ChangesStream) {
        match stream.next().await {
            Some(Err(StreamError::External(message))) if message == MARKER => {}
            Some(Ok(_)) => panic!("expected the source's marker item, got a change envelope"),
            Some(Err(other)) => panic!("expected the source's marker item, got {other:?}"),
            None => panic!("expected the source's marker item, but the stream ended"),
        }
        assert!(
            stream.next().await.is_none(),
            "the source stream carries only the marker item"
        );
    }

    fn memtable() -> Arc<dyn TableProvider> {
        let batch = record_batch!(("id", Int32, [1]), ("content", Utf8, ["seed"]))
            .expect("failed to create test batch");
        Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch]])
                .expect("failed to create test table"),
        )
    }

    /// The provider stack an `EmbeddingConnector` is handed when the dataset also has
    /// full-text search: the outer `FullTextConnector` peels its own `IndexLayer`
    /// off before delegating, leaving the vector scan (over `table`) on top.
    fn vector_scan_over(table: &Arc<dyn TableProvider>) -> Arc<dyn FederatedTableProvider> {
        let vector_scan = VectorScanTableProvider {
            table_provider: Arc::clone(table),
            primary_key: vec!["id".to_string()],
            index_list_plans: vec![Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(datafusion::common::DFSchema::empty()),
            }))],
        };
        Arc::new(FederatedTable::Immediate(
            Arc::new(vector_scan).into_table() as Arc<dyn TableProvider>,
        ))
    }

    fn embedding_connector(source: &Arc<StreamingSource>) -> EmbeddingConnector {
        EmbeddingConnector::new(
            Arc::clone(source) as Arc<dyn DataConnector>,
            Arc::new(RwLock::new(EmbeddingModelStore::default())),
            Arc::new(RwLock::new(Secrets::default())),
        )
    }

    /// Regression test for #12313: without its own `VectorScanTableProvider` arm,
    /// `append_stream` falls through to the `EmbeddingTable` lookup, and
    /// [`LayerWalk::CdcDetection`] is deliberately opaque at the vector-scan layer, so that
    /// lookup cannot see through a vector scan. It returns `None`, and a `refresh_mode:
    /// append` dataset with no `time_column` then fails registration with
    /// `AppendRequiresTimeColumn` (or, on Cayenne, silently stops streaming).
    ///
    /// `changes_stream` has handled this stack since #12086; the two must not diverge again.
    #[tokio::test]
    async fn append_stream_resolves_through_a_vector_scan() {
        let source = Arc::new(StreamingSource::default());
        let table = memtable();
        let mut stream = embedding_connector(&source)
            .append_stream(vector_scan_over(&table))
            .expect("a vector scan must resolve to the source's append stream");

        // The scan's inner table is what the source streams from, and the
        // source's own stream is what comes back out.
        source.assert_handed_only(&table);
        assert_yields_only_the_marker(&mut stream).await;
    }

    /// The `EmbeddingTable` arm still works, so the new arm did not shadow it.
    #[tokio::test]
    async fn append_stream_resolves_through_an_embedding_table() {
        let source = Arc::new(StreamingSource::default());
        let base_table = memtable();
        let embedding_table = EmbeddingTable {
            base_table: Arc::clone(&base_table),
            embedded_columns: std::collections::HashMap::new(),
            embedding_models: Arc::new(RwLock::new(EmbeddingModelStore::default())),
        };
        let federated_table = Arc::new(FederatedTable::Immediate(
            Arc::new(embedding_table).into_table() as Arc<dyn TableProvider>,
        ));

        let mut stream = embedding_connector(&source)
            .append_stream(federated_table)
            .expect("an embedding table must still resolve to the source's append stream");

        // The base table is what the source streams from, and the items the
        // source emits are forwarded through the embedding step.
        source.assert_handed_only(&base_table);
        assert_yields_only_the_marker(&mut stream).await;
    }

    /// The `changes_stream` half of the invariant the test above pins: it has resolved
    /// this stack since #12086, and nothing asserted it, so the arm could be dropped
    /// without a failing test. Async and heavier than its `append_stream` twin only
    /// because `changes_stream` takes a `Dataset`, which owns an `App` and a `Runtime`.
    #[tokio::test]
    async fn changes_stream_resolves_through_a_vector_scan() {
        let spicepod_dataset =
            spicepod::component::dataset::Dataset::new("test".to_string(), "test".to_string());
        let app = app::AppBuilder::new("test")
            .with_dataset(spicepod_dataset.clone())
            .build();
        let dataset =
            crate::component::dataset::builder::DatasetBuilder::try_from(spicepod_dataset)
                .expect("valid dataset builder")
                .with_app(Arc::new(app))
                .with_runtime(Arc::new(crate::Runtime::builder().build().await))
                .build()
                .expect("valid dataset");

        let context =
            crate::dataconnector::parameters::RuntimeConnectorContext::for_dataset(&dataset);
        let source = Arc::new(StreamingSource::default());
        let table = memtable();
        let mut stream = embedding_connector(&source)
            .changes_stream(
                &context,
                vector_scan_over(&table),
                &dataset,
                AccelerationContents::Unknown,
            )
            .await
            .expect("a vector scan must resolve to the source's changes stream");

        source.assert_handed_only(&table);
        assert_yields_only_the_marker(&mut stream).await;
    }

    #[cfg(feature = "duckdb")]
    #[test]
    fn the_duckdb_vector_engine_error_points_to_cayenne_not_back_to_duckdb() {
        assert_eq!(
            super::duckdb_vector_engine_without_duckdb_message(),
            "`vectors.engine: duckdb` requires `acceleration.engine: duckdb`, and both are deprecated and will be removed in v2.5. Remove the `vectors` block and use `acceleration.engine: cayenne`, which indexes embedding columns for `vector_search` itself. See: https://spiceai.org/docs/components/data-accelerators/cayenne/migration#migrating-the-duckdb-vector-engine"
        );
    }

    #[derive(Debug, Default)]
    struct RecordingEmbed {
        seen: parking_lot::Mutex<Vec<String>>,
    }

    #[async_trait]
    impl llms::embeddings::Embed for RecordingEmbed {
        async fn embed(
            &self,
            input: async_openai::types::embeddings::EmbeddingInput,
        ) -> llms::embeddings::Result<Arc<Vec<Vec<f32>>>> {
            let texts = match input {
                async_openai::types::embeddings::EmbeddingInput::String(s) => vec![s],
                async_openai::types::embeddings::EmbeddingInput::StringArray(arr) => arr,
                other => panic!("unexpected embedding input: {other:?}"),
            };
            self.seen.lock().extend(texts.iter().cloned());
            let vectors = texts
                .iter()
                .map(|s| {
                    let len = u16::try_from(s.len()).expect("short test text");
                    vec![f32::from(len), 1.0]
                })
                .collect();
            Ok(Arc::new(vectors))
        }

        fn size(&self) -> i32 {
            2
        }
    }

    #[derive(Debug)]
    struct FailingEmbed;

    #[async_trait]
    impl llms::embeddings::Embed for FailingEmbed {
        async fn embed(
            &self,
            _input: async_openai::types::embeddings::EmbeddingInput,
        ) -> llms::embeddings::Result<Arc<Vec<Vec<f32>>>> {
            Err(llms::embeddings::Error::FailedToCreateEmbedding {
                source: "refused 401".into(),
            })
        }

        fn size(&self) -> i32 {
            2
        }
    }

    struct NoopCommitChange;

    #[async_trait]
    impl data_components::cdc::CommitChange for NoopCommitChange {
        async fn commit(&self) -> Result<(), data_components::cdc::CommitError> {
            Ok(())
        }
    }

    fn non_nullable_embedding_table(
        embedder: Arc<dyn llms::embeddings::Embed>,
    ) -> Arc<EmbeddingTable> {
        use arrow::array::{Int32Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("content", DataType::Utf8, false),
            Field::new("n", DataType::Int32, false),
        ]));
        let seed = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![0])),
                Arc::new(StringArray::from(vec!["seed"])),
                Arc::new(Int32Array::from(vec![7])),
            ],
        )
        .expect("seed batch");
        let base_table: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(schema, vec![vec![seed]]).expect("memtable"));

        let mut embedded_columns = std::collections::HashMap::new();
        embedded_columns.insert(
            "content".to_string(),
            runtime_search::udtf::EmbeddingColumnConfig {
                model_name: "test_emb".to_string(),
                vector_size: 2,
                in_base_table: false,
                chunker: None,
                input_mode: runtime_search::udtf::EmbeddingInputMode::Scalar,
            },
        );
        let mut models = EmbeddingModelStore::new();
        models.insert("test_emb".to_string(), embedder);

        Arc::new(EmbeddingTable {
            base_table,
            embedded_columns,
            embedding_models: Arc::new(RwLock::new(models)),
        })
    }

    type ChangeRow<'a> = (&'a str, Option<i32>, Option<&'a str>, Option<i32>);

    fn cdc_envelope_with_nullable_data(rows: &[ChangeRow<'_>]) -> ChangeEnvelope {
        use arrow::array::{
            ArrayRef, Int32Array, StringArray, StructArray,
            builder::{ListBuilder, StringBuilder},
        };
        use arrow::datatypes::{DataType, Field, Schema};
        use data_components::cdc::{ChangeBatch, changes_schema};

        let data_schema = Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("content", DataType::Utf8, true),
            Field::new("n", DataType::Int32, true),
        ]);
        let wrapper_schema = changes_schema(&data_schema);

        let data = StructArray::from(vec![
            (
                Arc::new(Field::new("id", DataType::Int32, true)),
                Arc::new(Int32Array::from(
                    rows.iter().map(|(_, id, _, _)| *id).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
            (
                Arc::new(Field::new("content", DataType::Utf8, true)),
                Arc::new(StringArray::from(
                    rows.iter().map(|(_, _, c, _)| *c).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
            (
                Arc::new(Field::new("n", DataType::Int32, true)),
                Arc::new(Int32Array::from(
                    rows.iter().map(|(_, _, _, n)| *n).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ]);

        let mut pk_builder = ListBuilder::new(StringBuilder::new())
            .with_field(Arc::new(Field::new("item", DataType::Utf8, false)));
        for _ in rows {
            pk_builder.values().append_value("id");
            pk_builder.append(true);
        }

        let record = RecordBatch::try_new(
            Arc::new(wrapper_schema),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|(op, _, _, _)| *op).collect::<Vec<_>>(),
                )),
                Arc::new(pk_builder.finish()) as ArrayRef,
                Arc::new(data),
            ],
        )
        .expect("change batch record");
        let change_batch = ChangeBatch::try_new(record).expect("valid change batch");
        ChangeEnvelope::new(Box::new(NoopCommitChange), change_batch, true)
    }

    #[tokio::test]
    async fn embed_change_envelope_preserves_control_rows_with_null_non_nullable_columns() {
        use arrow::array::{Array, FixedSizeListArray, Float32Array, Int32Array, StringArray};
        use data_components::cdc::ChangeOperation;

        let embedder = Arc::new(RecordingEmbed::default());
        let embedding_table =
            non_nullable_embedding_table(Arc::clone(&embedder) as Arc<dyn llms::embeddings::Embed>);

        // Mixed batch: a DELETE whose NOT NULL columns are null (PostgreSQL REPLICA IDENTITY
        // DEFAULT), with an UPDATE and an INSERT beside it.
        let mixed = cdc_envelope_with_nullable_data(&[
            ("d", Some(1), None, None),
            ("u", Some(2), Some("neu"), Some(20)),
            ("c", Some(4), Some("e"), Some(40)),
        ]);
        let mixed_out =
            EmbeddingConnector::embed_change_envelope(Ok(mixed), Arc::clone(&embedding_table))
                .await
                .expect("mixed batch with null non-nullable columns on DELETE must succeed");

        assert_eq!(
            *embedder.seen.lock(),
            vec!["neu".to_string(), "e".to_string()],
            "only upsert rows should be sent to the embedding model"
        );

        let mixed_batch = mixed_out.change_batch().expect("built mixed change batch");
        assert_eq!(mixed_batch.record.num_rows(), 3);
        assert!(matches!(mixed_batch.op(0), ChangeOperation::Delete));
        assert!(matches!(mixed_batch.op(1), ChangeOperation::Update));
        assert!(matches!(mixed_batch.op(2), ChangeOperation::Create));

        let mixed_data = mixed_batch.data_batch();
        let ids = mixed_data
            .column_by_name("id")
            .expect("id column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32Array");
        assert_eq!(ids.value(0), 1);
        assert_eq!(ids.value(1), 2);
        assert_eq!(ids.value(2), 4);

        let contents = mixed_data
            .column_by_name("content")
            .expect("content column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert!(contents.is_null(0));
        assert_eq!(contents.value(1), "neu");
        assert_eq!(contents.value(2), "e");

        let ns = mixed_data
            .column_by_name("n")
            .expect("n column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32Array");
        assert!(ns.is_null(0));
        assert_eq!(ns.value(1), 20);
        assert_eq!(ns.value(2), 40);

        let vectors = mixed_data
            .column_by_name("content_embedding")
            .expect("content_embedding column")
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("FixedSizeListArray");
        assert!(vectors.is_null(0), "DELETE row must carry a null embedding");
        let v1 = vectors.value(1);
        let v1 = v1.as_any().downcast_ref::<Float32Array>().expect("f32");
        assert_eq!(v1.values(), &[3.0, 1.0]);
        let v2 = vectors.value(2);
        let v2 = v2.as_any().downcast_ref::<Float32Array>().expect("f32");
        assert_eq!(v2.values(), &[1.0, 1.0]);

        // Standalone TRUNCATE and DELETE batches emit matching schemas with null embeddings and
        // make no embedding calls, so coalescing adjacent batches succeeds.
        let trunc = cdc_envelope_with_nullable_data(&[("t", None, None, None)]);
        let trunc_out =
            EmbeddingConnector::embed_change_envelope(Ok(trunc), Arc::clone(&embedding_table))
                .await
                .expect("standalone TRUNCATE must succeed");
        let del = cdc_envelope_with_nullable_data(&[("d", Some(3), None, None)]);
        let del_out =
            EmbeddingConnector::embed_change_envelope(Ok(del), Arc::clone(&embedding_table))
                .await
                .expect("standalone DELETE must succeed");
        assert_eq!(
            embedder.seen.lock().len(),
            2,
            "standalone control rows must not call the embedding model"
        );

        let all_upsert = cdc_envelope_with_nullable_data(&[("c", Some(5), Some("ok"), Some(50))]);
        let upsert_out =
            EmbeddingConnector::embed_change_envelope(Ok(all_upsert), Arc::clone(&embedding_table))
                .await
                .expect("all-upsert batch must succeed");

        let trunc_data = trunc_out.change_batch().expect("trunc batch").data_batch();
        let del_data = del_out.change_batch().expect("del batch").data_batch();
        let upsert_data = upsert_out
            .change_batch()
            .expect("upsert batch")
            .data_batch();
        let schema = mixed_data.schema();
        let concatenated = arrow::compute::concat_batches(
            &schema,
            &[trunc_data, mixed_data, del_data, upsert_data],
        )
        .expect("control, mixed, and upsert batches must share one concatenable schema");
        assert_eq!(concatenated.num_rows(), 6);
    }

    #[tokio::test]
    async fn embed_change_envelope_returns_arrow_error_when_upsert_embedding_fails() {
        let embedding_table = non_nullable_embedding_table(
            Arc::new(FailingEmbed) as Arc<dyn llms::embeddings::Embed>
        );
        let envelope = cdc_envelope_with_nullable_data(&[("u", Some(2), Some("fail"), Some(20))]);

        let result = EmbeddingConnector::embed_change_envelope(Ok(envelope), embedding_table).await;
        match result {
            Err(StreamError::Arrow(msg)) => {
                assert!(
                    msg.contains("refused 401"),
                    "expected upstream failure message, got: {msg}"
                );
            }
            Ok(_) => panic!("expected Arrow error when embedding fails, got Ok"),
            Err(other) => panic!("expected StreamError::Arrow, got {other:?}"),
        }
    }
}
