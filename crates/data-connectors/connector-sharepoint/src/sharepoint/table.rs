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
use std::{fmt, sync::Arc};

use arrow::{array::RecordBatch, datatypes::SchemaRef};
use async_stream::stream;
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::project_schema,
    datasource::{TableProvider, TableType},
    error::{DataFusionError, Result as DataFusionResult},
    execution::{
        SendableRecordBatchStream, TaskContext,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    logical_expr::Expr,
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
};
use document_parse::DocumentParser;
use futures::{Stream, StreamExt};
use graph_rs_sdk::GraphFailure;
use snafu::ResultExt;

use crate::sharepoint::drive_items::{drive_items_to_record_batch, parse_drive_item_page};

use super::{
    client::SharepointClient,
    drive_items::{DRIVE_ITEM_FILE_CONTENT_COLUMN, drive_item_table_schema},
    error::Error,
};

pub struct SharepointTableProvider {
    client: SharepointClient,
    formatter: Option<Arc<dyn DocumentParser>>,
    include_file_content: bool,
}

impl std::fmt::Debug for SharepointTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharepointTableProvider")
            .field("include_file_content", &self.include_file_content)
            .finish_non_exhaustive()
    }
}

impl SharepointTableProvider {
    #[must_use]
    pub fn new(
        client: SharepointClient,
        include_file_content: bool,
        formatter: Option<Arc<dyn DocumentParser>>,
    ) -> Self {
        Self {
            client,
            formatter,
            include_file_content,
        }
    }
}

#[async_trait]
impl TableProvider for SharepointTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::new(drive_item_table_schema(self.include_file_content))
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(SharepointListExec::new(
            self.client.clone(),
            projection,
            &self.schema(),
            limit,
            self.formatter.as_ref(),
        )?))
    }
}

#[derive(Clone)]
struct SharepointListExec {
    client: Arc<SharepointClient>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    projections: Option<Vec<usize>>,
    limit: Option<usize>,
    formatter: Option<Arc<dyn DocumentParser>>,
}

impl SharepointListExec {
    pub fn new(
        client: SharepointClient,
        projections: Option<&[usize]>,
        schema: &SchemaRef,
        limit: Option<usize>,
        formatter: Option<&Arc<dyn DocumentParser>>,
    ) -> DataFusionResult<Self> {
        let projected_schema = project_schema(schema, projections)?;
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&projected_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        Ok(Self {
            client: Arc::new(client),
            schema: projected_schema,
            properties,
            limit,
            projections: projections.map(<[usize]>::to_vec),
            formatter: formatter.cloned(),
        })
    }

    /// Returns the drive items, converted into a stream of [`RecordBatch`]s.
    /// If `include_file_content`, the file content for each drive item is downloaded and included
    /// under the `DRIVE_ITEM_FILE_CONTENT_COLUMN` column, charged to `reservation` until the
    /// page's batch is handed on.
    fn create_record_stream(
        self: Arc<Self>,
        include_file_content: bool,
        reservation: MemoryReservation,
    ) -> DataFusionResult<impl Stream<Item = DataFusionResult<RecordBatch>> + use<>> {
        let mut resp_stream = Arc::clone(&self.client)
            .stream_drive_items(self.limit)
            .map_err(|source| {
                DataFusionError::External(Error::MicrosoftGraphFailure { source }.into())
            })?;

        let client = Arc::clone(&self.client);
        let projection = self.projections.clone();
        let formatter = self.formatter.clone();

        Ok(stream! {
            while let Some(s) = resp_stream.next().await {
                // Anything charged for a page that failed is released before the next one.
                reservation.free();
                let response = match s {
                    Ok(r) => r,
                    Err(e) => {
                        yield Err(DataFusionError::External(Error::MicrosoftGraphFailure { source: Box::new(e) }.into()));
                        continue;
                    }
                };
                let status = response.status();
                let drive_items = match response.into_body() {
                    Ok(body) => parse_drive_item_page(status, body),
                    Err(e) => Err(Error::MicrosoftGraphFailure { source: Box::new(GraphFailure::ErrorMessage(e)) }),
                };
                match drive_items {
                    Ok(drive_items) => {
                        let content = if include_file_content {
                            match client.get_file_content(&drive_items, formatter.clone(), &reservation).await.boxed() {
                                Ok(c) => Some(c),
                                Err(e) => {
                                    yield Err(DataFusionError::External(e));
                                    continue;
                                }
                            }
                        } else {
                            None
                        };
                        let batch = drive_items_to_record_batch(&drive_items, content).and_then(|record_batch| {
                            // Ensure that the record batch is projected to the required columns (since `select` on OData from Microsoft Graph isn't used).
                            match &projection {
                                Some(projection) => record_batch.project(projection),
                                None => Ok(record_batch),
                            }
                        });
                        // The batch is handed on, and an operator that keeps it charges it
                        // itself, as with any other source. Holding this charge too would
                        // count it twice.
                        reservation.free();
                        yield batch.map_err(|e| DataFusionError::ArrowError(Box::new(e), None));
                    },
                    Err(e) => {
                        tracing::debug!("Error fetching drive items. {:#?}", e);
                        yield Err(DataFusionError::External(e.into()));
                    },
                }
            }
        })
    }
}

impl ExecutionPlan for SharepointListExec {
    fn name(&self) -> &'static str {
        "SharepointListExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        // Only retrieve file content if it is in projected schema.

        let sharepoint_exec = Arc::new(self.clone());
        let include_file_content: bool = self
            .schema()
            .index_of(DRIVE_ITEM_FILE_CONTENT_COLUMN)
            .is_ok();
        let stream_adapter = RecordBatchStreamAdapter::new(
            self.schema(),
            sharepoint_exec.create_record_stream(
                include_file_content,
                MemoryConsumer::new("SharePoint file content").register(context.memory_pool()),
            )?,
        );

        Ok(Box::pin(stream_adapter))
    }
}

impl std::fmt::Debug for SharepointListExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "SharepointListExec client={:?}", self.client)
    }
}

impl DisplayAs for SharepointListExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        write!(f, "SharepointListExec client={:?}", self.client)
    }
}
