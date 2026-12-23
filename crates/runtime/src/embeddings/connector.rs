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
use crate::changes::{Indexes, index_change_envelope, scatter_upserts, take_rows, unapplied};
use crate::component::ComponentInitialization;
use crate::component::dataset::DatasetSpec;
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
use crate::status::{ComponentStatus, RuntimeStatus};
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
    status: Arc<RuntimeStatus>,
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
        status: Arc<RuntimeStatus>,
    ) -> Self {
        Self {
            inner_connector,
            embedding_models,
            secrets,
            status,
        }
    }

    /// Explains why an embedding model that `dataset` uses is not loaded, when the Spicepod
    /// configures that model.
    async fn configured_model_not_loaded(&self, dataset: &DatasetSpec) -> Option<String> {
        let loaded = self.embedding_models.read().await;
        dataset
            .embeddings
            .iter()
            .map(|e| &e.model)
            .chain(
                dataset
                    .columns
                    .iter()
                    .flat_map(|c| c.embeddings.iter().map(|e| &e.model)),
            )
            .filter(|model| !loaded.contains_key(*model))
            .find(|model| {
                self.status
                    .get_embedding_status(model)
                    .is_some_and(|s| !matches!(s, ComponentStatus::Disabled))
            })
            .map(|model| {
                self.status
                    .unavailable_embedding_reason(model)
                    .unwrap_or_else(|| format!("Embedding model '{model}' is not loaded yet."))
            })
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

        // A retriable error: the model may still be loading or retrying. A model whose load
        // ended on a configuration error loads again only with the Spicepod change that fixes
        // it, which reloads this dataset too.
        if let Some(reason) = self.configured_model_not_loaded(dataset).await {
            return Err(DataConnectorError::UnableToGetReadProvider {
                dataconnector: dataset.source().to_string(),
                connector_component: dataset.into(),
                source: reason.into(),
            });
        }

        // If the dataset is enabled for a vector engine, use this instead of JIT.
        if let Some(vector_engine) = &dataset.vectors
            && vector_engine.enabled
        {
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
        let redelivered = envelope.redelivered_when_dropped();

        // Materializes a deferred batch here, on the embedding wrapper's task —
        // this wrapper sits between a (possibly multiplexed) source and the
        // accelerator, so it must build the deferred rows before augmenting them.
        // Offload the synchronous build so a large burst can't stall this worker.
        let (change_committer, batch, is_dataset_ready, history_unavailable, snapshot_rows) =
            envelope
                .into_parts_offloaded()
                .await
                .map_err(|e| unapplied(redelivered, e.to_string()))?;
        let changes = batch
            .index_change_set()
            .map_err(|e| unapplied(redelivered, e.to_string()))?;
        let rows = changes.upsert_rows();
        let data = batch.data_batch();
        let embedded = if rows.is_empty() {
            // Control rows carry no values to embed, but need the same columns
            // as upserts when the accelerator coalesces adjacent changes.
            RecordBatch::new_empty(embedding_table.schema())
        } else if rows.len() == data.num_rows() {
            Self::embed_rows(&data, &embedding_table, redelivered).await?
        } else {
            let input =
                take_rows(&data, rows).map_err(|e| unapplied(redelivered, e.to_string()))?;
            Self::embed_rows(&input, &embedding_table, redelivered).await?
        };
        let augmented = scatter_upserts(&data, &[embedded], rows)
            .map_err(|e| unapplied(redelivered, e.to_string()))?;
        let batch = replace_change_batch_data(&augmented, &batch)
            .map_err(|e| unapplied(redelivered, e.to_string()))?;

        // `from_parts` rather than `new`, so every envelope flag survives this
        // wrapper — see the same forwarding in `crate::changes`.
        Ok(ChangeEnvelope::from_parts(
            change_committer,
            batch,
            is_dataset_ready,
            history_unavailable,
            snapshot_rows,
        ))
    }

    async fn embed_rows(
        input: &RecordBatch,
        embedding_table: &EmbeddingTable,
        redelivered: bool,
    ) -> Result<RecordBatch, StreamError> {
        let embeddings = compute_additional_embedding_columns(
            input,
            &embedding_table.embedded_columns,
            Arc::clone(&embedding_table.embedding_models),
        )
        .await
        .map_err(|e| {
            tracing::debug!("Error when getting embedding columns: {e:?}");
            unapplied(redelivered, e.to_string())
        })?;

        for (column_name, embeddings) in &embeddings {
            tracing::trace!(
                "Embedding column computed: {column_name}, embeddings: {:?}",
                embeddings.len()
            );
        }

        construct_record_batch(input, &embedding_table.schema(), &embeddings)
            .map_err(|e| unapplied(redelivered, e.to_string()))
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

    async fn retyped_columns(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Vec<arrow_tools::type_mapping::RetypedColumn>> {
        self.inner_connector.retyped_columns(context, dataset).await
    }

    async fn object_store_scope(
        &self,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Option<data_connector_api::ObjectStoreScope>> {
        self.inner_connector.object_store_scope(dataset).await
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

    fn user_token_client_id(&self) -> Option<&str> {
        self.inner_connector.user_token_client_id()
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
            .await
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

    fn supports_partitioned_changes(&self) -> bool {
        self.inner_connector.supports_partitioned_changes()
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
            RuntimeStatus::new(),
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

    /// A dataset whose embedding model the Spicepod configures but has not loaded fails with an
    /// error that its load retries, and that names the model's cause, so the dataset loads once
    /// the model does. A model the Spicepod does not configure fails the dataset for good.
    #[cfg(feature = "models")]
    #[tokio::test]
    async fn a_dataset_retries_while_its_configured_embedding_model_is_not_loaded() {
        let spicepod_dataset: spicepod::component::dataset::Dataset =
            serde_json::from_value(serde_json::json!({
                "from": "test",
                "name": "test",
                "columns": [{"name": "content", "embeddings": [{"from": "e"}]}],
            }))
            .expect("a valid dataset");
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
        let status = RuntimeStatus::new();
        let connector = EmbeddingConnector::new(
            Arc::new(StreamingSource::default()) as Arc<dyn DataConnector>,
            Arc::new(RwLock::new(EmbeddingModelStore::default())),
            Arc::new(RwLock::new(Secrets::default())),
            Arc::clone(&status),
        );
        let wrap_error = async || {
            connector
                .wrap_table(&context, memtable(), &dataset)
                .await
                .expect_err("the model is not loaded")
        };

        assert!(!wrap_error().await.is_retriable());

        status.update_embedding(
            "e",
            ComponentStatus::error_with_message("You exceeded your current quota."),
        );
        let err = wrap_error().await;
        assert!(err.is_retriable(), "{err}");
        assert!(
            err.to_string().contains("You exceeded your current quota."),
            "the error must name the model's cause: {err}"
        );

        status.update_embedding("e", ComponentStatus::Disabled);
        assert!(!wrap_error().await.is_retriable());
    }
}
