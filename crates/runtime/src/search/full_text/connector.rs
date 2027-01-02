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
use crate::dataconnector::ConnectorContext;
use async_trait::async_trait;
use data_components::cdc::{AccelerationContents, ChangesStream};
use datafusion::datasource::TableProvider;
use std::any::Any;
use std::sync::Arc;

use crate::changes::{Indexes, index_change_envelope};
use crate::component::dataset::DatasetSpec;
use crate::component::{ComponentInitialization, dataset::acceleration::RefreshMode};
use crate::dataconnector::{DataConnector, DataConnectorError, DataConnectorResult};
use crate::federated::FederatedTable;
use crate::search::full_text::table::{
    add_full_text_search_to_table, dataset_attaches_stream, dataset_index_lifetime,
};
use data_connector_api::accelerated::{AcceleratorSetup, RegisteredAcceleratedTable};
use data_connector_api::federated::FederatedTableProvider;
use futures::StreamExt;
use runtime_metrics::component::MetricsProvider;
use spice_table::LayerWalk;

/// A [`DataConnector`] middleware that, for [`Dataset`]s needing full text search capabilies, creates a [`IndexLayer`] using the underlying [`TableProvider`]s and a [`FullTextDatabaseIndex`](search::generation::text_search::index::FullTextDatabaseIndex). If no full text search capabilities are needed it is not unnecessarily nested.
#[derive(Debug)]
pub struct FullTextConnector {
    inner_connector: Arc<dyn DataConnector>,
    /// `runtime.params.cayenne_vnext`; see [`dataset_index_lifetime`].
    object_native: bool,
}

impl FullTextConnector {
    /// The connector whose tables this one indexes.
    pub(crate) fn source(&self) -> &Arc<dyn DataConnector> {
        &self.inner_connector
    }

    pub fn new(inner_connector: Arc<dyn DataConnector>, object_native: bool) -> Self {
        Self {
            inner_connector,
            object_native,
        }
    }

    /// The pieces a change/append stream needs from an indexed table: the indexes
    /// to maintain, and the federated table *below* the index layer that the
    /// inner connector should stream from.
    ///
    /// Split out from the streaming itself because `changes_stream` is `async`
    /// while `append_stream` is not; both peel the same layer.
    #[expect(clippy::needless_pass_by_value)]
    fn indexed_stream_inputs(
        federated_table: Arc<dyn FederatedTableProvider>,
    ) -> Option<(Arc<Indexes>, Arc<dyn FederatedTableProvider>)> {
        let table_provider = federated_table.try_table_provider_sync()?;
        let indexed_table = spice_table::nodes(table_provider.as_ref(), LayerWalk::Index)
            .find(|node| !node.indexes().is_empty())?;

        // This will process all `Index`s, including vector indexes if provided (i.e. from `EmbeddingConnector`).
        // This is required so that the index layer can be peeled in both cases —
        // whether or not there is an `EmbeddingConnector` underneath.
        let all_indexes = indexed_table.indexes().to_vec();
        let below = Arc::new(FederatedTable::Immediate(Arc::clone(indexed_table.below())));
        Some((Indexes::new(all_indexes), below))
    }

    /// Maintains `indexes` from every envelope the source stream emits.
    fn maintaining(stream: ChangesStream, indexes: Arc<Indexes>) -> ChangesStream {
        stream
            .then(move |item| index_change_envelope(item, Arc::clone(&indexes)))
            .boxed()
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl DataConnector for FullTextConnector {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> DataConnectorResult<Arc<dyn TableProvider>> {
        let inner = self.inner_connector.read_provider(context, dataset).await?;
        add_full_text_search_to_table(
            &inner,
            &dataset.columns,
            &dataset.name,
            dataset_attaches_stream(&self.inner_connector, dataset),
            dataset_index_lifetime(&self.inner_connector, dataset, self.object_native),
        )
        .map(|idx| idx as Arc<dyn TableProvider>)
        .map_err(|e| full_text_setup_error(dataset, e))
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
            Some(Ok(inner)) => Some(
                add_full_text_search_to_table(
                    &inner,
                    &dataset.columns,
                    &dataset.name,
                    dataset_attaches_stream(&self.inner_connector, dataset),
                    dataset_index_lifetime(&self.inner_connector, dataset, self.object_native),
                )
                .map(|idx| idx as Arc<dyn TableProvider>)
                .map_err(|e| full_text_setup_error(dataset, e)),
            ),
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

    fn resolve_refresh_mode(&self, refresh_mode: Option<RefreshMode>) -> RefreshMode {
        self.inner_connector.resolve_refresh_mode(refresh_mode)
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
        let (indexes, below) = Self::indexed_stream_inputs(federated_table)?;
        let stream = self
            .inner_connector
            .changes_stream(context, below, dataset, acceleration)
            .await?;
        Some(Self::maintaining(stream, indexes))
    }

    fn supports_append_stream(&self) -> bool {
        self.inner_connector.supports_append_stream()
    }

    fn append_stream(
        &self,
        federated_table: Arc<dyn FederatedTableProvider>,
    ) -> Option<ChangesStream> {
        let (indexes, below) = Self::indexed_stream_inputs(federated_table)?;
        let stream = self.inner_connector.append_stream(below)?;
        Some(Self::maintaining(stream, indexes))
    }

    fn initialization_for_dataset(
        &self,
        dataset: &DatasetSpec,
    ) -> crate::component::ComponentInitialization {
        self.inner_connector.initialization_for_dataset(dataset)
    }
}

/// The error for a failure to add full-text search to `dataset`'s table.
///
/// Only a configuration that no retry changes is `InvalidConfiguration`, which the loader
/// stops retrying and reports as the spicepod's to fix. A failure of the index's storage, such
/// as a directory it cannot open or lock, clears once the directory is fixed, so the dataset
/// is retried rather than refused.
fn full_text_setup_error(
    dataset: &DatasetSpec,
    error: Box<dyn std::error::Error + Send + Sync>,
) -> DataConnectorError {
    let configuration = error
        .downcast_ref::<search::generation::text_search::Error>()
        .is_some_and(search::generation::text_search::Error::is_configuration_error);
    if configuration {
        DataConnectorError::InvalidConfiguration {
            dataconnector: dataset.source().to_string(),
            message: error.to_string(),
            connector_component: dataset.into(),
            source: error,
        }
    } else {
        DataConnectorError::UnableToGetReadProvider {
            dataconnector: dataset.source().to_string(),
            connector_component: dataset.into(),
            source: error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A key the index cannot use is the spicepod's to fix, so no retry is spent on it; an
    /// index directory that cannot be opened can be fixed on disk, so the dataset is retried.
    #[test]
    fn only_a_key_the_index_cannot_use_is_a_configuration_error() {
        let dataset = DatasetSpec::new("otlp:logs", datafusion::common::TableReference::bare("l"));
        let refused = full_text_setup_error(
            &dataset,
            Box::new(search::generation::text_search::Error::NoPrimaryKey),
        );
        assert!(!refused.is_retriable(), "{refused}");
        assert_eq!(
            refused.to_string(),
            "Cannot setup the dataset l (otlp) with an invalid configuration. Full text search requires a primary key, and the table did not have one."
        );

        let unopened = full_text_setup_error(
            &dataset,
            Box::new(
                search::generation::text_search::Error::InvalidIndexingError {
                    source: Box::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
                    context: "Failed to open the directory".to_string(),
                },
            ),
        );
        assert!(unopened.is_retriable(), "{unopened}");
        let stale = full_text_setup_error(
            &dataset,
            Box::new(
                search::generation::text_search::Error::PersistedIndexMissingColumns {
                    path: "/data/fts".to_string(),
                    columns: vec!["body".to_string()],
                },
            ),
        );
        assert!(stale.is_retriable(), "{stale}");
        let directory = full_text_setup_error(
            &dataset,
            Box::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        );
        assert!(directory.is_retriable(), "{directory}");
    }
    use arrow::array::record_batch;
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::MemTable;
    use futures::TryStreamExt;
    use search::generation::text_search::index::FullTextDatabaseIndex;
    use search::index::SearchIndex;
    use search::index::compound::{CompoundReadMode, CompoundSearchIndex};
    use spice_table::{Index, WriteWindow};

    fn test_table() -> Arc<dyn TableProvider> {
        let batch = record_batch!(("id", Int32, [1]), ("content", Utf8, ["seed"]))
            .expect("failed to create test batch");
        Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch]])
                .expect("failed to create test table"),
        )
    }

    fn full_text_tier(stream_attached: bool) -> FullTextDatabaseIndex {
        FullTextDatabaseIndex::try_new(
            test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            stream_attached,
        )
        .expect("failed to create FullTextDatabaseIndex")
    }

    /// Regression test for #12061: the warm/external full-text tier registers a
    /// `CompoundSearchIndex` in place of its tiers, so a caller reaching the tantivy tier
    /// through the compound must have told it at construction whether a CDC/append stream
    /// will attach — a tier built with `stream_attached = false` keeps deferring commits and a
    /// failed refresh discards change-stream documents for good.
    #[tokio::test]
    async fn stream_attached_warm_tier_does_not_defer_an_append_window_through_compound() {
        let warm = full_text_tier(true);
        let compound = CompoundSearchIndex::try_new(
            Arc::new(warm.clone()) as Arc<dyn SearchIndex>,
            Arc::new(full_text_tier(false)) as Arc<dyn SearchIndex>,
            CompoundReadMode::PrimaryOnly,
        )
        .expect("two full-text tiers over the same table are compatible");

        // A sink-driven refresh opens a write window on both tiers.
        compound
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");

        // A change-stream document arrives while that window is open.
        compound
            .compute_index(vec![
                record_batch!(("id", Int32, [2]), ("content", Utf8, ["apple banana"]))
                    .expect("failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");

        // The refresh then fails, discarding whatever the window staged.
        compound
            .on_write_failed()
            .await
            .expect("on_write_failed failed");

        warm.reader
            .reload()
            .expect("failed to reload the warm tier's reader");
        let search_index = warm
            .full_text_search_field_index("content")
            .expect("failed to create FullTextSearchFieldIndex");
        let rb = search_index
            .search("apple".to_string(), vec![], 1000)
            .expect("search failed")
            .try_collect::<Vec<_>>()
            .await
            .expect("failed to collect search results");
        let results = format!("{}", pretty_format_batches(&rb).expect("failed to format"));
        assert!(
            results.contains("apple banana"),
            "a change-stream document written through a compound must be committed, not staged in the failed window, got:\n{results}"
        );
    }
}
