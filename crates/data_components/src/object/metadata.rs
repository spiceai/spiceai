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

use arrow::{
    array::{
        ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        UInt64Array,
    },
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
    error::ArrowError,
};
use async_stream::stream;
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{Constraint, Constraints, project_schema},
    datasource::{TableProvider, TableType},
    error::{DataFusionError, Result as DataFusionResult},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableProviderFilterPushDown},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
};

use futures::Stream;
use futures::StreamExt;
use object_store::{ObjectMeta, ObjectStore, path::Path};

use super::ObjectStoreContext;
use url::Url;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MetadataColumn {
    Location(Option<Arc<str>>),
    LastModified,
    Size,
}

impl MetadataColumn {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            MetadataColumn::Location(_) => "_location",
            MetadataColumn::LastModified => "_last_modified",
            MetadataColumn::Size => "_size",
        }
    }

    #[must_use]
    pub fn arrow_type(&self) -> DataType {
        match self {
            MetadataColumn::Location(_) => DataType::Utf8,
            MetadataColumn::LastModified => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            MetadataColumn::Size => DataType::UInt64,
        }
    }

    #[must_use]
    pub fn field(&self) -> Field {
        Field::new(self.name(), self.arrow_type(), true)
    }

    #[must_use]
    pub fn value_to_array(&self, meta: &ObjectMeta) -> ArrayRef {
        match self {
            MetadataColumn::Location(prefix) => {
                let prefix = prefix.as_deref().unwrap_or_default();
                Arc::new(StringArray::from(vec![format!(
                    "{prefix}{}",
                    meta.location
                )]))
            }
            MetadataColumn::LastModified => Arc::new(
                TimestampMicrosecondArray::from(vec![meta.last_modified.timestamp_micros()])
                    .with_timezone("UTC"),
            ),
            MetadataColumn::Size => Arc::new(UInt64Array::from(vec![meta.size])),
        }
    }
}

#[derive(Debug)]
pub struct ObjectStoreMetadataTable {
    ctx: ObjectStoreContext,
}

impl ObjectStoreMetadataTable {
    pub fn try_new(
        store: Arc<dyn ObjectStore>,
        url: &Url,
        extension: Option<String>,
    ) -> Result<Arc<Self>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Arc::new(Self {
            ctx: ObjectStoreContext::try_new(store, url, extension)?,
        }))
    }

    #[must_use]
    pub fn constraints(&self) -> Constraints {
        Constraints::new_unverified(vec![
            Constraint::PrimaryKey(vec![0]), // "location"
        ])
    }

    /// Schema of [`ObjectStoreMetadataTable`] defined in relation to [`object_store::ObjectMeta`].
    /// Must match the order and types of the fields in [`to_record_batch`].
    fn table_schema() -> Schema {
        Schema::new(vec![
            Field::new("location", DataType::Utf8, false),
            Field::new(
                "last_modified",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("size", DataType::UInt64, false),
            Field::new("e_tag", DataType::Utf8, true),
            Field::new("version", DataType::Utf8, true),
        ])
    }

    /// Convert a list of [`ObjectMeta`] to a [`RecordBatch`]. Schema is defined in [`Self::table_schema`].
    fn to_record_batch(meta_list: &[ObjectMeta]) -> Result<RecordBatch, ArrowError> {
        let schema = Self::table_schema();

        let location_array = StringArray::from(
            meta_list
                .iter()
                .map(|meta| meta.location.to_string())
                .collect::<Vec<_>>(),
        );
        let last_modified_array = TimestampMillisecondArray::from(
            meta_list
                .iter()
                .map(|meta| meta.last_modified.timestamp_millis())
                .collect::<Vec<_>>(),
        );
        let size_array =
            UInt64Array::from(meta_list.iter().map(|meta| meta.size).collect::<Vec<_>>());
        let e_tag_array = StringArray::from(
            meta_list
                .iter()
                .map(|meta| meta.e_tag.clone())
                .collect::<Vec<_>>(),
        );
        let version_array = StringArray::from(
            meta_list
                .iter()
                .map(|meta| meta.version.clone())
                .collect::<Vec<_>>(),
        );

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(location_array) as ArrayRef,
                Arc::new(last_modified_array) as ArrayRef,
                Arc::new(size_array) as ArrayRef,
                Arc::new(e_tag_array) as ArrayRef,
                Arc::new(version_array) as ArrayRef,
            ],
        )?;

        Ok(batch)
    }
}

#[async_trait]
impl TableProvider for ObjectStoreMetadataTable {
    /// Schema of [`ObjectStoreMetadataTable`] defined in relation to [`object_store::ObjectMeta`].
    /// Must match the order and types of the fields in [`to_record_batch`].
    fn schema(&self) -> SchemaRef {
        Arc::new(Self::table_schema())
    }

    fn constraints(&self) -> Option<&Constraints> {
        // TODO: Implement this.
        // Constraints::new_unverified(vec![
        //     Constraint::PrimaryKey(vec![0]) // "location"
        // ])

        None
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let projected_schema = project_schema(&self.schema(), projection)?;
        Ok(Arc::new(ObjectStoreMetadataExec::new(
            projected_schema,
            projection.map(<[usize]>::to_vec),
            filters,
            limit,
            self.ctx.clone(),
        )))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }
}

pub struct ObjectStoreMetadataExec {
    projected_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    _filters: Vec<Expr>,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,

    ctx: ObjectStoreContext,
}

impl std::fmt::Debug for ObjectStoreMetadataExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{} prefix={:?}", self.name(), self.ctx.prefix.clone())
    }
}

impl DisplayAs for ObjectStoreMetadataExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "{} prefix={}",
            self.name(),
            self.ctx.prefix.clone().unwrap_or_default()
        )
    }
}

impl ExecutionPlan for ObjectStoreMetadataExec {
    fn name(&self) -> &'static str {
        "ObjectStoreMetadataExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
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
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            to_sendable_stream(self.ctx.clone(), self.projection.clone(), self.limit), // TODO get prefix from filters
        )))
    }
}

impl ObjectStoreMetadataExec {
    pub(crate) fn new(
        projected_schema: SchemaRef,
        projection: Option<Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
        ctx: ObjectStoreContext,
    ) -> Self {
        Self {
            projected_schema: Arc::clone(&projected_schema),
            projection,
            _filters: filters.to_vec(),
            limit,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            ctx,
        }
    }
}

fn to_sendable_stream(
    ctx: ObjectStoreContext,
    projection: Option<Vec<usize>>,
    limit: Option<usize>,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> + 'static {
    stream! {
        let mut object_stream = ctx.store.list(ctx.prefix.clone().map(Path::from).as_ref());
        let mut count = 0;

        while let Some(item) = object_stream.next().await {
            match item {
                Ok(object_meta) => {

                    if !ctx.in_scan(&object_meta) {
                    continue;
                    }
                    let batch = ObjectStoreMetadataTable::to_record_batch(&[object_meta]).and_then(
                        |batch| match &projection {
                            Some(columns) => batch.project(columns),
                            None => Ok(batch),
                        },
                    );
                    match batch {
                        Ok(batch) => {
                            let n = batch.num_rows();
                            yield Ok(batch);
                            count += n;
                        },
                        Err(e) => yield Err(DataFusionError::Execution(format!("{e}"))),
                    }
                },
                Err(e) => yield Err(DataFusionError::Execution(format!("{e}"))),
            }

            // Early exit on LIMIT clause
            if let Some(limit) = limit && count >= limit {
                    break;
                }
        }
    }
}
