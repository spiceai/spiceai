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
use std::{any::Any, sync::Arc};

use super::DataConnector;
use crate::component::ComponentInitialization;
use crate::component::dataset::DatasetSpec;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{Constraints, project_schema},
    datasource::{TableProvider, TableType},
    logical_expr::Expr,
    physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, empty::EmptyExec},
};

#[derive(Clone)]
pub struct DeferredConnector {
    schema: SchemaRef,
    inner: Arc<dyn DataConnector>,
}

impl DeferredConnector {
    pub fn new(inner: Arc<dyn DataConnector>) -> Self {
        Self {
            inner,
            schema: Arc::new(Schema::new(vec![Field::new(
                "placeholder",
                DataType::Utf8,
                false,
            )])),
        }
    }

    #[must_use]
    pub fn source(&self) -> Arc<dyn DataConnector> {
        Arc::clone(&self.inner)
    }
}

#[deny(clippy::missing_trait_methods)]
#[async_trait]
impl DataConnector for DeferredConnector {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn read_provider(
        &self,
        _context: &dyn ConnectorContext,
        _dataset: &DatasetSpec,
    ) -> super::DataConnectorResult<Arc<dyn TableProvider>> {
        Ok(Arc::new(self.clone()))
    }

    async fn read_write_provider(
        &self,
        _context: &dyn ConnectorContext,
        _dataset: &DatasetSpec,
    ) -> Option<super::DataConnectorResult<Arc<dyn TableProvider>>> {
        None
    }

    async fn retyped_columns(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> super::DataConnectorResult<Vec<arrow_tools::type_mapping::RetypedColumn>> {
        self.inner.retyped_columns(context, dataset).await
    }

    async fn object_store_scope(
        &self,
        dataset: &DatasetSpec,
    ) -> super::DataConnectorResult<Option<data_connector_api::ObjectStoreScope>> {
        self.inner.object_store_scope(dataset).await
    }

    async fn register_object_stores(
        &self,
        dataset: &DatasetSpec,
        runtime_env: &Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) -> super::DataConnectorResult<()> {
        self.inner
            .register_object_stores(dataset, runtime_env)
            .await
    }

    fn resolve_refresh_mode(
        &self,
        refresh_mode: Option<crate::component::dataset::acceleration::RefreshMode>,
    ) -> crate::component::dataset::acceleration::RefreshMode {
        self.inner.resolve_refresh_mode(refresh_mode)
    }

    fn supports_changes_stream(&self) -> bool {
        false
    }

    fn supports_partitioned_changes(&self) -> bool {
        false
    }

    // Unlike the stream capabilities above, this is a static property of the
    // source the deferred dataset will eventually load from, not of the
    // placeholder — so it forwards, matching `resolve_refresh_mode`. Answering
    // `false` here would reject a durable-write-back dataset whose real source
    // is perfectly safe.
    fn supports_durable_write_back_delivery(&self) -> bool {
        self.inner.supports_durable_write_back_delivery()
    }

    async fn write_back_deliverer(
        &self,
        context: &dyn ConnectorContext,
        dataset: &DatasetSpec,
    ) -> Option<
        data_connector_api::DataConnectorResult<Arc<dyn data_connector_api::WriteBackDeliverer>>,
    > {
        self.inner.write_back_deliverer(context, dataset).await
    }

    async fn changes_stream(
        &self,
        _context: &dyn ConnectorContext,
        _federated_table: Arc<dyn data_connector_api::federated::FederatedTableProvider>,
        _dataset: &DatasetSpec,
        _acceleration: data_components::cdc::AccelerationContents,
    ) -> Option<data_components::cdc::ChangesStream> {
        None
    }

    fn supports_append_stream(&self) -> bool {
        false
    }

    fn append_stream(
        &self,
        _federated_table: Arc<dyn data_connector_api::federated::FederatedTableProvider>,
    ) -> Option<data_components::cdc::ChangesStream> {
        None
    }

    async fn metadata_provider(
        &self,
        _dataset: &DatasetSpec,
    ) -> Option<super::DataConnectorResult<Arc<dyn TableProvider>>> {
        None
    }

    async fn on_accelerator_setup(
        &self,
        dataset: &DatasetSpec,
        accelerator: &mut dyn data_connector_api::accelerated::AcceleratorSetup,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.inner.on_accelerator_setup(dataset, accelerator).await
    }

    async fn on_accelerated_table_registration(
        &self,
        dataset: &DatasetSpec,
        accelerated_table: &mut dyn data_connector_api::accelerated::RegisteredAcceleratedTable,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.inner
            .on_accelerated_table_registration(dataset, accelerated_table)
            .await
    }

    fn metrics_provider(&self) -> Option<Arc<dyn runtime_metrics::component::MetricsProvider>> {
        self.inner.metrics_provider()
    }

    fn initialization(&self) -> ComponentInitialization {
        ComponentInitialization::OnTrigger
    }

    fn user_token_client_id(&self) -> Option<&str> {
        self.inner.user_token_client_id()
    }

    fn initialization_for_dataset(&self, _dataset: &DatasetSpec) -> ComponentInitialization {
        ComponentInitialization::OnTrigger
    }
}

#[async_trait]
impl TableProvider for DeferredConnector {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn constraints(&self) -> Option<&Constraints> {
        None
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(EmptyExec::new(project_schema(
            &self.schema,
            projection,
        )?)))
    }
}

impl std::fmt::Debug for DeferredConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DeferredConnector")
    }
}

impl DisplayAs for DeferredConnector {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DeferredConnector")
    }
}
