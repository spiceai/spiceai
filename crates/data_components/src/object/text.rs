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

use arrow::{
    array::{ArrayRef, RecordBatch, StringArray},
    buffer::{Buffer, OffsetBuffer, ScalarBuffer},
    datatypes::{DataType, Field, Schema, SchemaRef},
    error::ArrowError,
};
use arrow_array::{TimestampMicrosecondArray, UInt64Array};
use async_stream::stream;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use dataformat_json::limits::SourceLabel;
use datafusion::{
    catalog::Session,
    common::{Constraint, Constraints, Statistics, project_schema, stats::Precision},
    datasource::{TableProvider, TableType},
    error::{DataFusionError, Result as DataFusionResult},
    execution::{
        SendableRecordBatchStream, TaskContext,
        memory_pool::{MemoryConsumer, MemoryReservation},
    },
    logical_expr::{Expr, TableProviderFilterPushDown},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
};
use document_parse::{Document, DocumentParser, ParseMemory};
use futures::Stream;
use futures::StreamExt;
use object_store::{GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt, path::Path};
use std::{fmt, sync::Arc};

use crate::object::filter::filter_object_meta;

use super::{ObjectStoreContext, metadata::MetadataColumn};
use url::Url;

pub struct ObjectStoreTextTable {
    ctx: ObjectStoreContext,

    /// For document tables, provide an optional formatter
    document_formatter: Option<Arc<dyn DocumentParser>>,

    metadata_columns: Vec<MetadataColumn>,
    constraints: Constraints,

    /// The dataset these files belong to and the connector that reads them, which an
    /// error about a file names and links.
    source: Option<SourceLabel>,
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
            source: None,
        })
    }

    /// Name the dataset these files belong to and the connector that reads them, which an
    /// error about a file names and links.
    #[must_use]
    pub fn with_source(mut self, dataset: impl Into<String>, connector: impl Into<String>) -> Self {
        self.source = Some(SourceLabel {
            dataset: dataset.into(),
            connector: connector.into(),
        });
        self
    }

    #[must_use]
    pub fn base_table_schema() -> Schema {
        // Order is important. [`ObjectStoreTextTable`].constraints expects `location` first.
        Schema::new(vec![
            Field::new("location", DataType::Utf8, false),
            Field::new("content", DataType::Utf8, false),
        ])
    }

    async fn list_and_filter_objects(
        &self,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Vec<ObjectMeta>> {
        let mut object_stream = self
            .ctx
            .store
            .list(self.ctx.prefix.clone().map(Path::from).as_ref())
            .chunks(128);

        let mut all_metas = Vec::new();

        while let Some(items) = object_stream.next().await {
            if limit.is_some_and(|l| all_metas.len() >= l) {
                break;
            }

            let metas = items
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| DataFusionError::Execution(format!("{e}")))?;

            let filtered = filter_object_meta(filters, &metas)?
                .into_iter()
                .filter(|meta| self.ctx.filename_in_scan(meta))
                .collect::<Vec<_>>();
            all_metas.extend(filtered);
        }

        Ok(all_metas)
    }

    /// One row for `meta`, with `content` as its `content` column when the schema has one.
    fn to_record_batch(
        meta: &ObjectMeta,
        mut content: Option<ArrayRef>,
        schema: SchemaRef,
        metadata_columns: &[MetadataColumn],
    ) -> Result<RecordBatch, ArrowError> {
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let column = match field.name().as_str() {
                "location" => {
                    Ok(Arc::new(StringArray::from(vec![meta.location.to_string()])) as ArrayRef)
                }
                "content" => content.take().ok_or_else(|| {
                    ArrowError::SchemaError(format!(
                        "The content of {} was not read for the `content` column",
                        meta.location
                    ))
                }),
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
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let mut object_metas = self.list_and_filter_objects(filters, limit).await?;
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
            self.source.clone(),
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
    source: Option<SourceLabel>,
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
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let kind = file_kind(self.formatter.as_ref());
        let consumer = match &self.source {
            Some(source) => format!("{kind} file for dataset '{}'", source.dataset),
            None => format!("{kind} file"),
        };
        let reservation = MemoryConsumer::new(consumer).register(context.memory_pool());
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            to_sendable_stream(
                self.ctx.clone(),
                self.formatter.clone(),
                Arc::clone(&self.object_metas),
                self.schema(),
                Arc::clone(&self.metadata_columns),
                ContentLimit {
                    reservation,
                    source: self.source.clone(),
                },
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
        source: Option<SourceLabel>,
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
            source,
        }
    }
}

/// What holds a scan's file contents to the query memory pool, and names the dataset
/// when a file is refused.
pub(crate) struct ContentLimit {
    /// Charged for the file being read and the `content` value made from it, until the
    /// row holding the value is handed on.
    reservation: MemoryReservation,
    source: Option<SourceLabel>,
}

/// Charges the memory a document parser is about to allocate to the query memory pool,
/// so a document whose parse the pool cannot hold is refused before that memory is
/// allocated. The charge is released when this is dropped.
pub struct ParseReservation(MemoryReservation);

impl ParseReservation {
    /// Charge parses to `reservation`, which is released when this is dropped.
    #[must_use]
    pub fn new(reservation: MemoryReservation) -> Self {
        Self(reservation)
    }
}

/// The query memory pool's refusal that a [`document_parse::Error::MemoryLimit`] from a
/// parse charged to a [`ParseReservation`] carries.
#[must_use]
pub fn parse_memory_refusal(source: Box<dyn std::error::Error + Send + Sync>) -> DataFusionError {
    match source.downcast::<DataFusionError>() {
        Ok(source) => *source,
        Err(source) => DataFusionError::External(source),
    }
}

impl ParseMemory for ParseReservation {
    fn try_grow(&self, bytes: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.0
            .try_grow(bytes)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }

    fn shrink(&self, bytes: usize) {
        // Never more than this parse charged, which `shrink` would otherwise panic on.
        self.0.shrink(bytes.min(self.0.size()));
    }
}

/// What an error calls a file: a document a parser reads, or plain text.
fn file_kind(formatter: Option<&Arc<dyn DocumentParser>>) -> &'static str {
    if formatter.is_some() {
        "document"
    } else {
        "text"
    }
}

pub(crate) fn to_sendable_stream(
    ctx: ObjectStoreContext,
    formatter: Option<Arc<dyn DocumentParser>>,
    object_metas: Arc<Vec<ObjectMeta>>,
    schema: SchemaRef,
    metadata_columns: Arc<Vec<MetadataColumn>>,
    limit: ContentLimit,
) -> impl Stream<Item = DataFusionResult<RecordBatch>> + 'static {
    stream! {
        let read_content = schema.column_with_name("content").is_some();
        for object_meta in object_metas.iter() {
            // Avoid object-store GET if not in projection
            let content = if read_content {
                Some(read_content_value(&ctx.store, object_meta, formatter.as_ref(), &limit).await?)
            } else {
                None
            };

            let batch = ObjectStoreTextTable::to_record_batch(object_meta, content, Arc::clone(&schema), &metadata_columns)
                .map_err(|e| DataFusionError::Execution(format!("{e}")));
            // The row is handed on, and an operator that keeps it charges it itself, as
            // with any other source. Holding this charge too would count it twice.
            limit.reservation.free();
            yield batch;
        }
    }
}

/// The `content` value of the object `meta` names: its text, or the text `formatter`
/// parses from it. The bytes read, and then the value made from them, are charged to
/// `limit` before they are held, so a file the query memory pool cannot hold fails the
/// query instead of exhausting the process.
async fn read_content_value(
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
    formatter: Option<&Arc<dyn DocumentParser>>,
    limit: &ContentLimit,
) -> DataFusionResult<ArrayRef> {
    let kind = file_kind(formatter);
    let refused = |source: DataFusionError| {
        dataformat_json::limits::refused(
            kind,
            &meta.location,
            limit.source.as_ref(),
            &http_body_limit::Error::MemoryLimit { source },
        )
    };
    let raw = match read_object(store, &meta.location, &limit.reservation).await {
        Ok(raw) => raw,
        Err(ReadObjectError::Store(e)) => return Err(DataFusionError::Execution(format!("{e}"))),
        Err(ReadObjectError::MemoryLimit(source)) => return Err(refused(source)),
    };

    let Some(formatter) = formatter else {
        // The value holds the bytes read without copying them, so their charge is its own.
        std::str::from_utf8(&raw).map_err(|e| {
            DataFusionError::Execution(ArrowError::from_external_error(Box::new(e)).to_string())
        })?;
        return utf8_value(Buffer::from(raw), &meta.location)
            .map_err(|e| DataFusionError::Execution(e.to_string()));
    };

    // What the parser allocates, its reader's included, is charged before it is
    // allocated, and held until the text is taken from the document.
    let parse_memory = Arc::new(ParseReservation::new(limit.reservation.new_empty()));
    let parsed = formatter
        .parse_within(&raw, Arc::clone(&parse_memory) as Arc<dyn ParseMemory>)
        .await
        .and_then(Document::into_flat_utf8);
    let text = match parsed {
        Ok(text) => text,
        Err(document_parse::Error::MemoryLimit { source, .. }) => {
            return Err(refused(parse_memory_refusal(source)));
        }
        Err(e) => {
            let message = format!("Error parsing document {}: {e}", meta.location);
            return Err(DataFusionError::Execution(
                ArrowError::from_external_error(message.into()).to_string(),
            ));
        }
    };
    drop(raw);
    drop(parse_memory);
    // The text replaces the bytes it was parsed from and the parse that made it.
    limit.reservation.try_resize(text.len()).map_err(refused)?;
    utf8_value(Buffer::from_vec(text.into_bytes()), &meta.location)
        .map_err(|e| DataFusionError::Execution(e.to_string()))
}

/// A one-row `Utf8` array whose value is `bytes`, which it holds without copying.
fn utf8_value(bytes: Buffer, location: &Path) -> Result<ArrayRef, ArrowError> {
    let len = i32::try_from(bytes.len()).map_err(|_| {
        ArrowError::InvalidArgumentError(format!(
            "The content of {location} is {} bytes, more than the {} bytes one text value holds",
            bytes.len(),
            i32::MAX
        ))
    })?;
    let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, len]));
    Ok(Arc::new(StringArray::try_new(offsets, bytes, None)?))
}

enum ReadObjectError {
    Store(object_store::Error),
    /// The query memory pool could not hold the object.
    MemoryLimit(DataFusionError),
}

/// Read the whole object at `location`, charging every byte to `reservation` before it is
/// held: the length the store says it will return before the read starts, so a file
/// larger than the pool can hold is refused before any of it is read, and anything a
/// store sends past that length as it arrives.
async fn read_object(
    store: &Arc<dyn ObjectStore>,
    location: &Path,
    reservation: &MemoryReservation,
) -> Result<Bytes, ReadObjectError> {
    let result = store.get(location).await.map_err(ReadObjectError::Store)?;
    let declared =
        usize::try_from(result.range.end.saturating_sub(result.range.start)).unwrap_or(usize::MAX);
    reservation
        .try_grow(declared)
        .map_err(ReadObjectError::MemoryLimit)?;

    // A local file is read in one call to exactly its range.
    if matches!(result.payload, GetResultPayload::File(..)) {
        return result.bytes().await.map_err(ReadObjectError::Store);
    }

    let mut stream = result.into_stream();
    let mut body = BytesMut::with_capacity(declared);
    let mut charged = declared;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(ReadObjectError::Store)?;
        let needed = body.len().saturating_add(chunk.len());
        if needed > body.capacity() {
            // The store sent more than it said it would. Move the body to an allocation
            // that fits, charged before it is made: both are held while it is copied.
            let grown_capacity = needed.max(body.capacity().saturating_mul(2));
            reservation
                .try_grow(grown_capacity)
                .map_err(ReadObjectError::MemoryLimit)?;
            let mut grown = BytesMut::with_capacity(grown_capacity);
            grown.extend_from_slice(&body);
            body = grown;
            reservation.shrink(charged);
            charged = grown_capacity;
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}
