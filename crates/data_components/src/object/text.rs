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

use arrow::{
    array::{ArrayRef, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
    error::ArrowError,
};
use arrow_array::{TimestampMicrosecondArray, UInt64Array};
use async_stream::stream;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::{
    catalog::Session,
    common::{Constraint, Constraints, Statistics, project_schema, stats::Precision},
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
use document_parse::DocumentParser;
use futures::Stream;
use futures::StreamExt;
use object_store::{GetResult, ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use snafu::ResultExt;
use std::{fmt, sync::Arc};

use crate::{
    file_schema_drift::{is_acceleration_refresh, is_appending_acceleration_refresh},
    object::filter::filter_object_meta,
};

use super::{ObjectStoreContext, metadata::MetadataColumn};
use url::Url;

pub struct ObjectStoreTextTable {
    ctx: ObjectStoreContext,

    /// For document tables, provide an optional formatter
    document_formatter: Option<Arc<dyn DocumentParser>>,

    metadata_columns: Vec<MetadataColumn>,
    constraints: Constraints,

    /// The path of the dataset's `from`, for errors. The rest of the URL can hold credentials.
    source_path: String,
}

impl std::fmt::Debug for ObjectStoreTextTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreTextTable")
            .field("ctx", &self.ctx)
            .finish_non_exhaustive()
    }
}

impl ObjectStoreTextTable {
    pub fn try_new(
        store: Arc<dyn ObjectStore>,
        url: &Url,
        extension: Option<String>,
        document_formatter: Option<Arc<dyn DocumentParser>>,
        metadata_columns: Option<Vec<MetadataColumn>>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Self {
            ctx: ObjectStoreContext::try_new(store, url, extension)?,
            document_formatter,
            metadata_columns: metadata_columns.unwrap_or_default(),

            constraints: Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]),
            source_path: url.path().to_string(),
        })
    }

    #[must_use]
    pub fn base_table_schema() -> Schema {
        // Order is important. [`ObjectStoreTextTable`].constraints expects `location` first.
        Schema::new(vec![
            Field::new("location", DataType::Utf8, false),
            Field::new("content", DataType::Utf8, false),
        ])
    }

    async fn get_content_value(
        raw: &Bytes,
        formatter: Option<&Arc<dyn DocumentParser>>,
        location: &Path,
    ) -> Result<ArrayRef, ArrowError> {
        let utf8 = match formatter {
            Some(f) => f
                .parse(raw)
                .await
                .and_then(|doc| doc.as_flat_utf8())
                .boxed()
                .map_err(|e| format!("Error parsing document {location}: {e}").into()),
            None => std::str::from_utf8(raw).boxed().map(ToString::to_string),
        }
        .map_err(ArrowError::from_external_error)?;

        Ok(Arc::new(StringArray::from(vec![utf8])))
    }

    /// The objects to read, and whether the listing held a file of this dataset at all, which
    /// `filters` can leave out.
    async fn list_and_filter_objects(
        &self,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<(Vec<ObjectMeta>, bool)> {
        let mut object_stream = self
            .ctx
            .store
            .list(self.ctx.prefix.clone().map(Path::from).as_ref())
            .chunks(128);

        let mut all_metas = Vec::new();
        let mut has_file = false;

        while let Some(items) = object_stream.next().await {
            if limit.is_some_and(|l| all_metas.len() >= l) {
                break;
            }

            let metas = items
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| DataFusionError::Execution(format!("{e}")))?;

            has_file |= metas.iter().any(|meta| self.ctx.filename_in_scan(meta));
            let filtered = filter_object_meta(filters, &metas)?
                .into_iter()
                .filter(|meta| self.ctx.filename_in_scan(meta))
                .collect::<Vec<_>>();
            all_metas.extend(filtered);
        }

        Ok((all_metas, has_file))
    }

    async fn to_record_batch(
        meta: &ObjectMeta,
        raw: &Bytes,
        formatter: Option<&Arc<dyn DocumentParser>>,
        schema: SchemaRef,
        metadata_columns: &[MetadataColumn],
    ) -> Result<RecordBatch, ArrowError> {
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let column = match field.name().as_str() {
                "location" => {
                    Ok(Arc::new(StringArray::from(vec![meta.location.to_string()])) as ArrayRef)
                }
                "content" => Self::get_content_value(raw, formatter, &meta.location).await,
                "last_modified" => Ok(Arc::new(
                    TimestampMicrosecondArray::from(vec![meta.last_modified.timestamp_micros()])
                        .with_timezone("UTC"),
                ) as ArrayRef),
                "size" => Ok(Arc::new(UInt64Array::from(vec![meta.size])) as ArrayRef),
                metadata_name => metadata_columns
                    .iter()
                    .find(|column| column.name() == metadata_name)
                    .map(|column| column.value_to_array(meta))
                    .ok_or_else(|| {
                        ArrowError::SchemaError(format!("Unsupported field name: {}", field.name()))
                    }),
            }?;
            columns.push(column);
        }

        RecordBatch::try_new(schema, columns)
    }
}

#[async_trait]
impl TableProvider for ObjectStoreTextTable {
    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.constraints)
    }

    fn schema(&self) -> SchemaRef {
        let mut base_field = Self::base_table_schema()
            .fields()
            .iter()
            .cloned()
            .collect::<Vec<_>>();

        base_field.extend(self.metadata_columns.iter().map(|c| Arc::new(c.field())));

        Arc::new(Schema::new(base_field))
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let (mut object_metas, has_file) = self.list_and_filter_objects(filters, limit).await?;
        // A full refresh would replace the accelerated rows with none. An appending one replaces
        // nothing, and a limit of zero lists nothing.
        if !has_file
            && limit != Some(0)
            && is_acceleration_refresh(state)
            && !is_appending_acceleration_refresh(state)
        {
            return Err(DataFusionError::External(Box::new(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "No data files are yet available at '{}'. The source path is missing or has no matching files.",
                    self.source_path
                ),
            ))));
        }
        if let Some(l) = limit {
            object_metas.truncate(l);
        }

        let projected_schema = project_schema(&self.schema(), projection)?;

        Ok(Arc::new(ObjectStoreTextExec::new(
            projected_schema,
            object_metas,
            self.ctx.clone(),
            self.document_formatter.clone(),
            self.metadata_columns.clone(),
        )))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| {
                // `scan` evaluates pushed filters against object metadata only, which has no
                // `content`. Match by name: the planner passes qualified columns (`tbl.content`).
                if f.column_refs().iter().any(|c| c.name == "content") {
                    TableProviderFilterPushDown::Unsupported
                } else {
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect())
    }
}

pub struct ObjectStoreTextExec {
    projected_schema: SchemaRef,
    object_metas: Arc<Vec<ObjectMeta>>,
    properties: Arc<PlanProperties>,

    ctx: ObjectStoreContext,
    formatter: Option<Arc<dyn DocumentParser>>,
    metadata_columns: Arc<Vec<MetadataColumn>>,
}

impl std::fmt::Debug for ObjectStoreTextExec {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{} prefix={:?}", self.name(), self.ctx.prefix.clone())
    }
}

impl DisplayAs for ObjectStoreTextExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "{} prefix={}",
            self.name(),
            self.ctx.prefix.clone().unwrap_or_default()
        )
    }
}

impl ExecutionPlan for ObjectStoreTextExec {
    fn name(&self) -> &'static str {
        "ObjectStoreTextExec"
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

    fn partition_statistics(
        &self,
        _partition: Option<usize>,
    ) -> Result<Arc<Statistics>, DataFusionError> {
        let size = usize::try_from(
            self.object_metas
                .iter()
                .map(|obj| obj.size)
                .reduce(|a, b| a + b)
                .unwrap_or_default(),
        );

        // Only one partition.
        Ok(Arc::new(
            Statistics::new_unknown(&self.schema())
                .with_num_rows(Precision::Exact(self.object_metas.len()))
                .with_total_byte_size(match size {
                    Ok(s) => Precision::Exact(s),
                    Err(_) => Precision::Absent,
                }),
        ))
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            to_sendable_stream(
                self.ctx.clone(),
                self.formatter.clone(),
                Arc::clone(&self.object_metas),
                self.schema(),
                Arc::clone(&self.metadata_columns),
            ),
        )))
    }
}

impl ObjectStoreTextExec {
    pub(crate) fn new(
        projected_schema: SchemaRef,
        object_metas: Vec<ObjectMeta>,
        ctx: ObjectStoreContext,
        formatter: Option<Arc<dyn DocumentParser>>,
        metadata_columns: Vec<MetadataColumn>,
    ) -> Self {
        Self {
            projected_schema: Arc::clone(&projected_schema),
            object_metas: Arc::new(object_metas),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            ctx,
            formatter,
            metadata_columns: Arc::new(metadata_columns),
        }
    }
}

pub(crate) fn to_sendable_stream(
    ctx: ObjectStoreContext,
    formatter: Option<Arc<dyn DocumentParser>>,
    object_metas: Arc<Vec<ObjectMeta>>,
    schema: SchemaRef,
    metadata_columns: Arc<Vec<MetadataColumn>>,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> + 'static {
    stream! {
        for object_meta in object_metas.iter() {

            // Avoid object-store GET if not in projection
            let bytz = if schema.column_with_name("content").is_some() {
            let result: GetResult = ctx.store.get(&object_meta.location).await.map_err(|e| DataFusionError::Execution(format!("{e}")))?;
              result.bytes().await.map_err(|e| DataFusionError::Execution(format!("{e}")))?
            } else {
                Bytes::new()
            };

            match ObjectStoreTextTable::to_record_batch(object_meta, &bytz, formatter.as_ref(), Arc::clone(&schema), &metadata_columns).await {
                Ok(batch) => {
                    yield Ok(batch);
                },
                Err(e) => yield Err(DataFusionError::Execution(format!("{e}"))),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_schema_drift::{
        mark_acceleration_refresh, mark_appending_acceleration_refresh,
    };
    use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
    use object_store::memory::InMemory;

    /// Only a full refresh of a source without a file is refused.
    #[tokio::test]
    async fn a_full_refresh_of_a_source_without_files_fails() {
        let store = Arc::new(InMemory::new());
        let url = Url::parse("s3://key:CANARY@bucket/notes/").expect("valid url");
        let table = ObjectStoreTextTable::try_new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &url,
            Some(".txt".to_string()),
            None,
            None,
        )
        .expect("a table");

        let query = SessionConfig::new();
        let (mut full, mut append) = (query.clone(), query.clone());
        mark_acceleration_refresh(&mut full);
        mark_appending_acceleration_refresh(&mut append);
        let sessions = [query, append, full].map(SessionContext::new_with_config);
        let other_file = [col("location").eq(lit("notes/other.txt"))];

        // A file with another extension is not one of the dataset's.
        let path = Path::from("notes/n.csv");
        store.put(&path, "x".into()).await.expect("written");
        for (session, refused) in sessions.iter().zip([false, false, true]) {
            for filters in [&[][..], &other_file] {
                let scan = table.scan(&session.state(), None, filters, None).await;
                assert_eq!(scan.is_err(), refused, "{scan:?}");
                if let Err(error) = scan {
                    let error = error.to_string();
                    assert!(
                        error.contains("No data files are yet available at '/notes/'"),
                        "{error}"
                    );
                }
            }
        }

        // An empty file is a row with no text, and a filter that no file matches is no error.
        let path = Path::from("notes/n.txt");
        store.put(&path, "".into()).await.expect("written");
        for session in &sessions {
            for filters in [&[][..], &other_file] {
                table
                    .scan(&session.state(), None, filters, None)
                    .await
                    .expect("the source has a file");
            }
        }

        // A refresh that reads no row lists nothing.
        let session = sessions[2].state();
        table
            .scan(&session, None, &[], Some(0))
            .await
            .expect("no row is wanted");
    }
}
