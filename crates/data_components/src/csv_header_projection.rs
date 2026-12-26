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

//! Projects a headered CSV onto the registered schema by column name.
//!
//! `DataFusion`'s [`CsvFormat`] binds a provided schema by position and only uses
//! the header to skip the first row. A file whose columns are reordered then
//! returns another column's values under the registered names. This wrapper
//! reads each file's header and maps those names onto the registered schema so
//! a reorder keeps the values with their header, and a renamed or dropped
//! column is `NULL` instead of another field's values.

use std::fmt::{self, Formatter};
use std::sync::{Arc, OnceLock};

use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow::compute::cast;
use arrow::csv::reader::Format as ArrowCsvFormat;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::config::CsvOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::{FileFormat, FileMeta};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, ExecutionPlan, apply_expression_roots};
use datafusion_datasource::TableSchema;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::file_sink_config::FileSinkConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::metadata::MetadataColumn;
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource_csv::source::{CsvOpener, CsvSource};
use futures::stream::BoxStream;
use futures::{StreamExt, stream};
use object_store::path::Path as ObjectStorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

/// Initial object prefix read when parsing the header. The probe grows from
/// byte 0 until a quote-aware header record is available, the decoded prefix
/// reaches [`MAX_HEADER_BYTES`], or the whole object has been read.
const HEADER_PROBE_BYTES: u64 = 64 * 1024;

/// A header record must end within this many decoded bytes from the start of
/// its file, so a header of `MAX_HEADER_BYTES` bytes or more fails the read.
const MAX_HEADER_BYTES: usize = 1024 * 1024;

/// Raw bytes of one `GET` that schema inference probes for the header. Any
/// supported compression decodes a [`MAX_HEADER_BYTES`] header from fewer (a
/// bzip2 block holds up to 900 kB), so a body that has not settled by then does
/// not decode to a header and fails the read.
const MAX_HELD_HEADER_BYTES: u64 = 4 * 1024 * 1024;

/// [`CsvFormat`] that maps each file's header names onto the registered schema.
#[derive(Debug)]
pub struct HeaderProjectedCsvFormat {
    inner: CsvFormat,
}

impl HeaderProjectedCsvFormat {
    /// Wraps `format` so a headered CSV is read by name. Other formats, and CSV
    /// with `has_header` false, are returned unchanged.
    #[must_use]
    pub fn wrap(format: Arc<dyn FileFormat>) -> Arc<dyn FileFormat> {
        let Some(csv) = format.as_ref().downcast_ref::<CsvFormat>() else {
            return format;
        };
        if !csv.has_header().unwrap_or(true) {
            return format;
        }
        Arc::new(Self {
            inner: CsvFormat::default().with_options(csv.options().clone()),
        })
    }

    #[must_use]
    pub fn options(&self) -> &CsvOptions {
        self.inner.options()
    }
}

#[async_trait]
impl FileFormat for HeaderProjectedCsvFormat {
    fn get_ext(&self) -> String {
        self.inner.get_ext()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String> {
        self.inner.get_ext_with_compression(file_compression_type)
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        self.inner.compression_type()
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef> {
        // `CsvFormat` decodes the header record with no length limit, so every
        // object it reads goes through the bounded probe on that same `GET`.
        let options = self.inner.options();
        let checked = Arc::new(HeaderCheckedStore {
            inner: Arc::clone(store),
            options: options.clone(),
            compression: options.compression.into(),
            refused: OnceLock::new(),
        });
        self.inner
            .infer_schema(
                state,
                &(Arc::clone(&checked) as Arc<dyn ObjectStore>),
                objects,
            )
            .await
            .map_err(|e| match checked.refused.get() {
                Some(message) => DataFusionError::Execution(message.clone()),
                None => e,
            })
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<datafusion::common::Statistics> {
        self.inner
            .infer_stats(state, store, table_schema, object)
            .await
    }

    async fn infer_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Option<LexOrdering>> {
        self.inner
            .infer_ordering(state, store, table_schema, object)
            .await
    }

    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<FileMeta> {
        self.inner
            .infer_stats_and_ordering(state, store, table_schema, object)
            .await
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let has_header = self
            .inner
            .has_header()
            .unwrap_or_else(|| state.config_options().catalog.has_header);
        let newlines_in_values = self
            .inner
            .options()
            .newlines_in_values
            .unwrap_or_else(|| state.config_options().catalog.newlines_in_values);
        let mut options = self.inner.options().clone();
        options.has_header = Some(has_header);
        options.newlines_in_values = Some(newlines_in_values);

        let table_schema = conf.file_source().table_schema().clone();
        let mut source = HeaderProjectedCsvSource::new(table_schema, options);
        if let Some(existing) = conf
            .file_source()
            .as_ref()
            .downcast_ref::<HeaderProjectedCsvSource>()
        {
            source.projection = existing.projection.clone();
            source.batch_size = existing.batch_size;
        }
        let config = FileScanConfigBuilder::from(conf)
            .with_file_compression_type(self.inner.options().compression.into())
            .with_source(Arc::new(source))
            .build();
        Ok(DataSourceExec::from_data_source(config))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<datafusion::physical_expr_common::sort_expr::LexRequirement>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.inner
            .create_writer_physical_plan(input, state, conf, order_requirements)
            .await
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        let mut options = self.inner.options().clone();
        if options.has_header.is_none() {
            options.has_header = Some(true);
        }
        Arc::new(HeaderProjectedCsvSource::new(table_schema, options))
    }
}

/// [`FileSource`] that remaps each file's header onto the registered file schema.
///
/// Cluster encode/decode must reconstruct this type, never a plain [`CsvSource`]:
/// `CsvScan` is positional and would undo header-name binding.
#[derive(Clone)]
pub struct HeaderProjectedCsvSource {
    options: CsvOptions,
    batch_size: Option<usize>,
    table_schema: TableSchema,
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
}

impl HeaderProjectedCsvSource {
    #[must_use]
    pub fn new(table_schema: TableSchema, options: CsvOptions) -> Self {
        Self {
            options,
            batch_size: None,
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    #[must_use]
    pub fn csv_options(&self) -> &CsvOptions {
        &self.options
    }

    #[must_use]
    pub fn has_header(&self) -> bool {
        self.options.has_header.unwrap_or(true)
    }

    #[must_use]
    pub fn newlines_in_values(&self) -> bool {
        self.options.newlines_in_values.unwrap_or(false)
    }

    #[must_use]
    pub fn truncate_rows(&self) -> bool {
        self.options.truncated_rows.unwrap_or(false)
    }
}

impl FileSource for HeaderProjectedCsvSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let opener = HeaderMappedOpener {
            options: self.options.clone(),
            batch_size: self.batch_size.unwrap_or(8192),
            registered_file_schema: Arc::clone(self.table_schema.file_schema()),
            file_indices: self.projection.file_indices.clone(),
            file_compression_type: base_config.file_compression_type,
            object_store,
        };
        ProjectionOpener::try_new(
            self.projection.clone(),
            Arc::new(opener),
            self.table_schema.file_schema(),
        )
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_metadata_cols(
        &self,
        metadata_cols: Vec<MetadataColumn>,
    ) -> Option<Arc<dyn FileSource>> {
        let mut source = self.clone();
        source.table_schema = source.table_schema.with_metadata_cols(metadata_cols);
        source.projection = SplitProjection::unprojected(&source.table_schema);
        Some(Arc::new(source))
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        let mut source = self.clone();
        source.batch_size = Some(batch_size);
        Arc::new(source)
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &'static str {
        "csv"
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    ", has_header={}, header_projection=true",
                    self.has_header()
                )
            }
            DisplayFormatType::TreeRender => Ok(()),
        }
    }

    fn supports_repartitioning(&self) -> bool {
        !self.newlines_in_values()
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        let new_projection = self.projection.source.try_merge(projection)?;
        source.projection =
            SplitProjection::new_with_table_schema(&self.table_schema, &new_projection);
        Ok(Some(Arc::new(source)))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }
}

/// Reads one CSV with the file's header schema, then projects onto the
/// registered file columns `file_indices` selects, by name.
struct HeaderMappedOpener {
    options: CsvOptions,
    batch_size: usize,
    registered_file_schema: SchemaRef,
    file_indices: Vec<usize>,
    file_compression_type: FileCompressionType,
    object_store: Arc<dyn ObjectStore>,
}

impl FileOpener for HeaderMappedOpener {
    fn open(
        &self,
        partitioned_file: datafusion_datasource::PartitionedFile,
    ) -> Result<FileOpenFuture> {
        let options = self.options.clone();
        let batch_size = self.batch_size;
        let registered = Arc::clone(&self.registered_file_schema);
        let file_indices = self.file_indices.clone();
        let compression = self.file_compression_type;
        let store = Arc::clone(&self.object_store);

        if partitioned_file.object_meta.size == 0 {
            return Ok(Box::pin(async move {
                Ok(stream::empty::<Result<RecordBatch>>().boxed())
            }));
        }

        Ok(Box::pin(async move {
            // CsvOpener reads with GetOptions::default() and cannot take an
            // if_match/version without a fork. Pinning the store injects the
            // listed generation on both this header read and that opener
            // get. An ETag pins with If-Match only; version is used only when
            // there is no ETag. Stores that list neither stay unwrapped.
            let store = pin_store_to_listed_generation(store, &partitioned_file.object_meta);
            let header =
                match read_csv_header(&store, &partitioned_file.object_meta, &options, compression)
                    .await?
                {
                    CsvHeader::Names(names) => names,
                    CsvHeader::TooLong => {
                        return Err(header_too_long_error(
                            &partitioned_file.object_meta.location,
                        ));
                    }
                };
            let physical = Arc::new(physical_schema(&header, &registered, &file_indices));
            let target = projected_registered_schema(&registered, &file_indices)?;

            let physical_source = CsvSource::new(physical)
                .with_csv_options(options)
                .with_batch_size(batch_size);
            let Some(physical_source) = physical_source.as_ref().downcast_ref::<CsvSource>() else {
                return Err(DataFusionError::Internal(
                    "header-projected CSV reader did not build a CSV source".to_string(),
                ));
            };
            let opener = CsvOpener::new(Arc::new(physical_source.clone()), compression, store);
            let stream = opener.open(partitioned_file)?.await?;
            Ok(stream
                .map(move |batch| batch.and_then(|b| project_record_batch(&b, &target)))
                .boxed())
        }))
    }
}

/// Wraps `store` so every `get_opts` for `meta.location` is pinned to the
/// listed generation. A replacement mid-scan then fails the second read
/// instead of binding another file's columns.
///
/// When an `ETag` is listed, only `If-Match` is sent. A versioned S3 HEAD
/// fills `ObjectMeta.version` from `x-amz-version-id`; injecting that into
/// GET sends `?versionId=` and requires `s3:GetObjectVersion`. Trunk reads
/// with `GetObject` only. Version is used only when there is no `ETag`.
///
/// Smaller than forking `CsvOpener` (it has no pin hook) and smaller than
/// reading the whole object once to parse the header from the data stream
/// (that would pull compressed objects into memory and change the streaming
/// opener). Stores without a generation are returned unchanged.
#[must_use]
fn pin_store_to_listed_generation(
    store: Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
) -> Arc<dyn ObjectStore> {
    if meta.e_tag.is_none() && meta.version.is_none() {
        return store;
    }
    let (if_match, version) = match &meta.e_tag {
        Some(e_tag) => (Some(e_tag.clone()), None),
        None => (None, meta.version.clone()),
    };
    Arc::new(GenerationPinnedStore {
        inner: store,
        location: meta.location.clone(),
        if_match,
        version,
    })
}

#[derive(Debug)]
struct GenerationPinnedStore {
    inner: Arc<dyn ObjectStore>,
    location: ObjectStorePath,
    if_match: Option<String>,
    version: Option<String>,
}

impl std::fmt::Display for GenerationPinnedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GenerationPinnedStore")
    }
}

#[async_trait]
impl ObjectStore for GenerationPinnedStore {
    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        mut options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if location == &self.location {
            if options.if_match.is_none() {
                options.if_match.clone_from(&self.if_match);
            }
            if options.version.is_none() {
                options.version.clone_from(&self.version);
            }
        }
        self.inner
            .get_opts(location, options)
            .await
            .map_err(pin_precondition_error)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectStorePath>> {
        self.inner.delete_stream(locations)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn pin_precondition_error(err: object_store::Error) -> object_store::Error {
    match err {
        object_store::Error::Precondition { path, source } => object_store::Error::Precondition {
            path: path.clone(),
            source: Box::new(std::io::Error::other(format!(
                "CSV {path} changed during scan; retry: {source}"
            ))),
        },
        other => other,
    }
}

/// The store [`HeaderProjectedCsvFormat::infer_schema`] hands to `CsvFormat`.
/// A whole-object `GET` is held only until the bounded header probe settles on
/// its first bytes, then those bytes and the rest of the body go to the
/// caller, so `CsvFormat` reads exactly the bytes the probe checked. A header
/// longer than [`MAX_HEADER_BYTES`], or a body whose first
/// [`MAX_HELD_HEADER_BYTES`] do not decode to a header, fails the `GET`; the
/// first such error is kept in `refused`.
#[derive(Debug)]
struct HeaderCheckedStore {
    inner: Arc<dyn ObjectStore>,
    options: CsvOptions,
    compression: FileCompressionType,
    refused: OnceLock<String>,
}

impl std::fmt::Display for HeaderCheckedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HeaderCheckedStore")
    }
}

#[async_trait]
impl ObjectStore for HeaderCheckedStore {
    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        // Only a whole-object read starts at the header.
        if options.head || options.range.is_some() {
            return self.inner.get_opts(location, options).await;
        }
        let result = self.inner.get_opts(location, options).await?;
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let mut body = UnrangedPrefix::new(result.into_stream());
        let refusal = match probe_body(&mut body, &self.options, self.compression).await {
            Ok(BodyHeader::TooLong) => header_too_long_message(location),
            Ok(BodyHeader::Undecodable) => header_undecodable_message(location),
            Ok(BodyHeader::Pass) => {
                return Ok(GetResult {
                    payload: GetResultPayload::Stream(body.into_stream()),
                    meta,
                    range,
                    attributes,
                    extensions,
                });
            }
            Err(DataFusionError::ObjectStore(e)) => return Err(*e),
            Err(e) => {
                return Err(object_store::Error::Generic {
                    store: "HeaderCheckedStore",
                    source: Box::new(e),
                });
            }
        };
        // A second refusal in the same inference keeps the first one.
        let _ = self.refused.set(refusal.clone());
        Err(object_store::Error::Generic {
            store: "HeaderCheckedStore",
            source: Box::new(DataFusionError::Execution(refusal)),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectStorePath>> {
        self.inner.delete_stream(locations)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// What the inference probe settles on for one body.
enum BodyHeader {
    /// The header fits, or the body's reader reports what is wrong with it:
    /// the body ended without a decodable header, or the header does not parse.
    Pass,
    TooLong,
    /// The first [`MAX_HELD_HEADER_BYTES`] do not decode to a header record.
    Undecodable,
}

/// Reads `body` only until the bounded header probe settles on its first
/// bytes. Errors are those of reading `body`.
async fn probe_body(
    body: &mut UnrangedPrefix,
    options: &CsvOptions,
    compression: FileCompressionType,
) -> Result<BodyHeader> {
    let mut end = HEADER_PROBE_BYTES;
    loop {
        let (prefix, ended) = body.read_to(end).await?;
        let held = prefix.len() as u64;
        match header_from_prefix(prefix, options, compression, ended).await {
            Ok(Some(CsvHeader::TooLong)) => return Ok(BodyHeader::TooLong),
            Ok(None) if !ended && held >= MAX_HELD_HEADER_BYTES => {
                return Ok(BodyHeader::Undecodable);
            }
            Ok(None) if !ended => end = end.saturating_mul(2),
            Ok(Some(CsvHeader::Names(_)) | None) | Err(_) => return Ok(BodyHeader::Pass),
        }
    }
}

fn physical_schema(header: &[String], registered: &Schema, file_indices: &[usize]) -> Schema {
    Schema::new(
        header
            .iter()
            .map(|name| {
                let projected = file_indices
                    .iter()
                    .any(|&i| registered.field(i).name() == name);
                if projected {
                    registered
                        .field_with_name(name)
                        .ok()
                        .cloned()
                        .unwrap_or_else(|| Field::new(name, DataType::Utf8, true))
                } else {
                    // Unselected columns stay Utf8 so an invalid value in a
                    // column the query does not read cannot fail the scan.
                    Field::new(name, DataType::Utf8, true)
                }
            })
            .collect::<Vec<_>>(),
    )
}

fn projected_registered_schema(registered: &Schema, file_indices: &[usize]) -> Result<SchemaRef> {
    Ok(Arc::new(registered.project(file_indices)?))
}

fn project_record_batch(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let columns: Vec<ArrayRef> = target
        .fields()
        .iter()
        .map(|field| match batch.schema().index_of(field.name()) {
            Ok(idx) => {
                let column = Arc::clone(batch.column(idx));
                if column.data_type() == field.data_type() {
                    Ok(column)
                } else {
                    cast(column.as_ref(), field.data_type()).map_err(DataFusionError::from)
                }
            }
            Err(_) => Ok(new_null_array(field.data_type(), rows)),
        })
        .collect::<Result<Vec<_>>>()?;
    // `count(*)` projects no file columns; the empty schema still needs the
    // file's row count so the aggregate is not zero.
    RecordBatch::try_new_with_options(
        Arc::clone(target),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(DataFusionError::from)
}

/// A file's header names, or [`CsvHeader::TooLong`] when its header record
/// does not end within [`MAX_HEADER_BYTES`] decoded bytes.
enum CsvHeader {
    Names(Vec<String>),
    TooLong,
}

fn header_too_long_message(location: &ObjectStorePath) -> String {
    format!(
        "Failed to read the header of CSV file '{location}': the header record does not end within the first {MAX_HEADER_BYTES} decoded bytes, the header size limit. Check that the file's delimiter, quote, and escape characters match the dataset's parameters."
    )
}

fn header_too_long_error(location: &ObjectStorePath) -> DataFusionError {
    DataFusionError::Execution(header_too_long_message(location))
}

fn header_undecodable_message(location: &ObjectStorePath) -> String {
    format!(
        "Failed to read the header of CSV file '{location}': its first {MAX_HELD_HEADER_BYTES} bytes do not decode to a header record. Check that the file is compressed as its extension or the dataset's compression parameter says."
    )
}

async fn read_csv_header(
    store: &Arc<dyn ObjectStore>,
    meta: &ObjectMeta,
    options: &CsvOptions,
    compression: FileCompressionType,
) -> Result<CsvHeader> {
    // A 64 KiB prefix is enough for an ordinary header, but it is not a
    // complete object: a UTF-8 character or a bzip2 block can straddle that
    // cut. Grow from byte 0 until a quote-aware header record is available,
    // and only then treat a parse error as a malformed file.
    // Listing skips size==0 objects; a truncate between list and open must
    // not issue `get_range(0..0)`, which object_store rejects.
    if meta.size == 0 {
        return Ok(CsvHeader::Names(Vec::new()));
    }
    let mut unranged: Option<UnrangedPrefix> = None;
    let mut end = meta.size.min(HEADER_PROBE_BYTES);
    loop {
        let (prefix, body_ended) = match unranged.as_mut() {
            Some(body) => body.read_to(end).await?,
            None => match store.get_range(&meta.location, 0..end).await {
                Ok(prefix) => (prefix, false),
                // An HTTP server that ignores `Range` answers 200, which
                // object_store reports as `NotSupported`. `CsvOpener` reads
                // such a file with an unranged GET, so read the header from
                // one too, only as far as the probe needs.
                Err(object_store::Error::NotSupported { .. }) => {
                    unranged
                        .insert(UnrangedPrefix::open(store, &meta.location).await?)
                        .read_to(end)
                        .await?
                }
                Err(e) => return Err(DataFusionError::ObjectStore(Box::new(e))),
            },
        };
        let whole_object = body_ended || end >= meta.size;
        match header_from_prefix(prefix, options, compression, whole_object).await? {
            Some(header) => return Ok(header),
            None if whole_object => return Ok(CsvHeader::Names(Vec::new())),
            None => {
                let next = end
                    .saturating_mul(2)
                    .max(end.saturating_add(1))
                    .min(meta.size);
                if next == end {
                    return Ok(CsvHeader::Names(Vec::new()));
                }
                end = next;
            }
        }
    }
}

/// The body of one unranged GET, held only as far as the header probe has
/// asked. Dropping it closes the response without reading the rest.
struct UnrangedPrefix {
    body: BoxStream<'static, object_store::Result<bytes::Bytes>>,
    /// The chunks read so far, kept as received so a replay copies nothing.
    chunks: Vec<bytes::Bytes>,
    held: usize,
    ended: bool,
}

impl UnrangedPrefix {
    async fn open(store: &Arc<dyn ObjectStore>, location: &ObjectStorePath) -> Result<Self> {
        let body = store
            .get_opts(location, GetOptions::default())
            .await
            .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?
            .into_stream();
        Ok(Self::new(body))
    }

    fn new(body: BoxStream<'static, object_store::Result<bytes::Bytes>>) -> Self {
        Self {
            body,
            chunks: Vec::new(),
            held: 0,
            ended: false,
        }
    }

    /// The whole body: the chunks read so far, then the rest of the stream.
    fn into_stream(self) -> BoxStream<'static, object_store::Result<bytes::Bytes>> {
        let held = stream::iter(self.chunks.into_iter().map(Ok));
        if self.ended {
            held.boxed()
        } else {
            held.chain(self.body).boxed()
        }
    }

    /// Returns at least the first `end` bytes, or the whole body when it is
    /// shorter, and whether the body has ended.
    async fn read_to(&mut self, end: u64) -> Result<(bytes::Bytes, bool)> {
        while !self.ended && (self.held as u64) < end {
            match self.body.next().await {
                Some(chunk) => {
                    let chunk = chunk.map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
                    self.held += chunk.len();
                    self.chunks.push(chunk);
                }
                None => self.ended = true,
            }
        }
        Ok((self.held_bytes(), self.ended))
    }

    /// Every byte read so far, without a copy when it arrived as one chunk.
    fn held_bytes(&self) -> bytes::Bytes {
        match self.chunks.as_slice() {
            [only] => only.clone(),
            chunks => bytes::Bytes::from(chunks.concat()),
        }
    }
}

/// The header a prefix settles, or `None` when a longer prefix is needed. A
/// header that does not parse is an error only once its record is complete or
/// the whole object is read, when more bytes cannot change it.
async fn header_from_prefix(
    prefix: bytes::Bytes,
    options: &CsvOptions,
    compression: FileCompressionType,
    whole_object: bool,
) -> Result<Option<CsvHeader>> {
    let Some(decoded) = decode_prefix(prefix, compression, options).await? else {
        return Ok(None);
    };
    // A longer prefix decodes to the same first `MAX_HEADER_BYTES` bytes.
    let at_limit = decoded.len() >= MAX_HEADER_BYTES;
    let header = &decoded[..decoded.len().min(MAX_HEADER_BYTES)];
    if !header_record_complete(
        header,
        options.delimiter,
        options.quote,
        options.escape,
        options.comment,
    ) {
        if at_limit {
            return Ok(Some(CsvHeader::TooLong));
        }
        if !whole_object {
            return Ok(None);
        }
    }
    parse_header_names(header, options).map(|names| Some(CsvHeader::Names(names)))
}

/// Decompresses `prefix`, stopping once the header record is complete or
/// [`MAX_HEADER_BYTES`] bytes are decoded, so the result is at most one
/// decoder chunk past that bound. `None` means the prefix is not a complete
/// compressed stream (grow and retry). An uncompressed prefix is always `Some`.
async fn decode_prefix(
    prefix: bytes::Bytes,
    compression: FileCompressionType,
    options: &CsvOptions,
) -> Result<Option<bytes::Bytes>> {
    if !compression.is_compressed() {
        return Ok(Some(prefix));
    }
    let stream = futures::stream::once(async move { Ok(prefix) }).boxed();
    let Ok(mut decoded) = compression.convert_stream(stream) else {
        return Ok(None);
    };
    let mut acc = Vec::new();
    loop {
        if let Some(Ok(chunk)) = decoded.next().await {
            acc.extend_from_slice(&chunk);
            if acc.len() >= MAX_HEADER_BYTES
                || header_record_complete(
                    &acc,
                    options.delimiter,
                    options.quote,
                    options.escape,
                    options.comment,
                )
            {
                break;
            }
        } else if acc.is_empty() {
            return Ok(None);
        } else {
            break;
        }
    }
    Ok(Some(bytes::Bytes::from(acc)))
}

/// Whether `bytes` contains a quote-aware CSV header record terminator, so a
/// header parse will not see a field split across the prefix cut.
///
/// Leading empty records (and comment records, when `comment` is set) are
/// skipped first. A prefix that is only blank lines would otherwise look
/// complete and a later header that straddles the cut would be parsed as a
/// truncated name list.
fn header_record_complete(
    bytes: &[u8],
    delimiter: u8,
    quote: u8,
    escape: Option<u8>,
    comment: Option<u8>,
) -> bool {
    let mut i = skip_leading_empty_and_comment_records(bytes, comment);
    if i >= bytes.len() {
        return false;
    }
    let mut in_quotes = false;
    let mut at_field_start = true;
    while i < bytes.len() {
        let b = bytes[i];
        if in_quotes {
            // An escape equal to the quote is a doubled quote, handled below,
            // as the CSV reader treats it.
            if let Some(esc) = escape
                && esc != quote
                && b == esc
                && i + 1 < bytes.len()
            {
                i += 2;
                continue;
            }
            if b == quote {
                if i + 1 < bytes.len() && bytes[i + 1] == quote {
                    i += 2;
                    continue;
                }
                in_quotes = false;
            }
        } else if b == quote && at_field_start {
            // A quote only opens a field at the start of that field. A quote
            // mid-field is literal data, not a multiline-field delimiter.
            in_quotes = true;
            at_field_start = false;
        } else if b == delimiter {
            at_field_start = true;
        } else if b == b'\n' || b == b'\r' {
            return true;
        } else {
            at_field_start = false;
        }
        i += 1;
    }
    false
}

fn skip_leading_empty_and_comment_records(bytes: &[u8], comment: Option<u8>) -> usize {
    let mut i = 0;
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        i = 3;
    }
    loop {
        while i < bytes.len() && (bytes[i] == b'\n' || bytes[i] == b'\r') {
            i += 1;
        }
        match comment {
            Some(marker) if i < bytes.len() && bytes[i] == marker => {
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
            }
            _ => return i,
        }
    }
}

fn parse_header_names(bytes: &[u8], options: &CsvOptions) -> Result<Vec<String>> {
    let mut format = ArrowCsvFormat::default()
        .with_header(true)
        .with_delimiter(options.delimiter)
        .with_quote(options.quote)
        .with_truncated_rows(true);
    if let Some(escape) = options.escape {
        format = format.with_escape(escape);
    }
    if let Some(comment) = options.comment {
        format = format.with_comment(comment);
    }
    let (schema, _) = format
        .infer_schema(std::io::Cursor::new(bytes), Some(0))
        .map_err(DataFusionError::from)?;
    Ok(schema
        .fields()
        .iter()
        .map(|field| field.name().trim_start_matches('\u{feff}').to_string())
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int64Array, StringArray};
    use datafusion::datasource::listing::{
        ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
    };
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, PutMultipartOptions,
        PutOptions, PutPayload, PutResult,
    };
    use std::fmt::Write;
    use std::path::Path;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn header_probe_len() -> usize {
        usize::try_from(HEADER_PROBE_BYTES).expect("header probe fits usize")
    }

    fn write_csv(path: &Path, header: &str, rows: &[&str]) {
        let mut text = String::from(header);
        text.push('\n');
        for row in rows {
            text.push_str(row);
            text.push('\n');
        }
        std::fs::write(path, text).expect("write csv");
    }

    fn registered_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("event_id", DataType::Int64, true),
            Field::new("user_id", DataType::Int64, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("amount_cents", DataType::Int64, true),
            Field::new("ts", DataType::Utf8, true),
        ]))
    }

    fn listing_table(
        dir: &Path,
        format: Arc<dyn FileFormat>,
    ) -> Arc<dyn datafusion::datasource::TableProvider> {
        listing_table_with_extension(dir, format, ".csv")
    }

    fn listing_table_with_extension(
        dir: &Path,
        format: Arc<dyn FileFormat>,
        extension: &str,
    ) -> Arc<dyn datafusion::datasource::TableProvider> {
        let url = ListingTableUrl::parse(format!("file://{}/", dir.display())).expect("url");
        let config = ListingTableConfig::new(url)
            .with_listing_options(ListingOptions::new(format).with_file_extension(extension))
            .with_schema(registered_schema());
        Arc::new(ListingTable::try_new(config).expect("listing table"))
    }

    async fn query_sums(
        table: Arc<dyn datafusion::datasource::TableProvider>,
    ) -> Result<(Option<i64>, Option<i64>)> {
        let ctx = SessionContext::new();
        ctx.register_table("base", table)?;
        let batches = ctx
            .sql("SELECT sum(amount_cents), sum(user_id) FROM base")
            .await?
            .collect()
            .await?;
        let batch = &batches[0];
        let amounts = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("amount_cents");
        let users = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("user_id");
        Ok((
            (!amounts.is_null(0)).then(|| amounts.value(0)),
            (!users.is_null(0)).then(|| users.value(0)),
        ))
    }

    fn header_format() -> Arc<dyn FileFormat> {
        HeaderProjectedCsvFormat::wrap(Arc::new(CsvFormat::default().with_has_header(true)))
    }

    fn header_tsv_format() -> Arc<dyn FileFormat> {
        HeaderProjectedCsvFormat::wrap(Arc::new(
            CsvFormat::default()
                .with_has_header(true)
                .with_delimiter(b'\t'),
        ))
    }

    fn write_tsv(path: &Path, header: &str, rows: &[&str]) {
        write_csv(path, header, rows);
    }

    #[tokio::test]
    async fn reordered_csv_columns_follow_header_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_csv(
            &dir.path().join("base.csv"),
            "event_id,user_id,region,amount_cents,ts",
            &["1,10,us,100,t0", "2,20,eu,200,t1"],
        );
        let table = listing_table(dir.path(), header_format());
        let before = query_sums(Arc::clone(&table))
            .await
            .expect("query before reorder");
        assert_eq!(before, (Some(300), Some(30)));

        write_csv(
            &dir.path().join("base.csv"),
            "event_id,amount_cents,region,user_id,ts",
            &["1,100,us,10,t0", "2,200,eu,20,t1"],
        );
        let after = query_sums(table).await.expect("query after reorder");
        assert_eq!(
            after,
            (Some(300), Some(30)),
            "values must follow the header names, not column position"
        );
    }

    #[tokio::test]
    async fn unprojected_invalid_int_does_not_fail_selected_column() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_csv(
            &dir.path().join("base.csv"),
            "event_id,user_id,region,amount_cents,ts",
            &["1,10,us,not-an-int,t0", "2,20,eu,also-not-an-int,t1"],
        );
        let table = listing_table(dir.path(), header_format());
        let ctx = SessionContext::new();
        ctx.register_table("base", table).expect("register");
        let batches = ctx
            .sql("SELECT sum(event_id) FROM base")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("an unselected invalid int must not fail the query");
        let column = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("event_id");
        assert_eq!((!column.is_null(0)).then(|| column.value(0)), Some(3));
    }

    #[tokio::test]
    async fn header_probe_grows_when_a_literal_quote_precedes_a_multiline_field() {
        let dir = tempfile::tempdir().expect("tempdir");
        // `dummy"tag` is an unquoted field with a literal quote. The next field
        // is a quoted multiline value whose closer sits past the 64 KiB cut.
        let mut text = String::from("event_id,user_id,region,dummy\"tag,\"note\n");
        text.push_str(&"x".repeat(65_536));
        text.push_str("\",amount_cents,ts\n1,10,us,x,note,100,t0\n2,20,eu,x,note,200,t1\n");
        let prefix = text.as_bytes().get(..header_probe_len()).expect("prefix");
        assert!(
            !prefix
                .windows(b"amount_cents".len())
                .any(|w| w == b"amount_cents"),
            "the 64 KiB probe must cut before amount_cents"
        );
        assert!(
            !header_record_complete(prefix, b',', b'"', None, None),
            "a quote mid-field must not end the header at the next newline"
        );
        std::fs::write(dir.path().join("base.csv"), text).expect("write csv");
        let sums = query_sums(listing_table(dir.path(), header_format()))
            .await
            .expect("query after growing past a literal-quote multiline header");
        assert_eq!(sums, (Some(300), Some(30)));
    }

    #[tokio::test]
    async fn reordered_tsv_columns_follow_header_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_tsv(
            &dir.path().join("base.tsv"),
            "event_id\tuser_id\tregion\tamount_cents\tts",
            &["1\t10\tus\t100\tt0", "2\t20\teu\t200\tt1"],
        );
        let table = listing_table_with_extension(dir.path(), header_tsv_format(), ".tsv");
        assert_eq!(
            query_sums(Arc::clone(&table))
                .await
                .expect("query before tsv reorder"),
            (Some(300), Some(30))
        );

        write_tsv(
            &dir.path().join("base.tsv"),
            "event_id\tamount_cents\tregion\tuser_id\tts",
            &["1\t100\tus\t10\tt0", "2\t200\teu\t20\tt1"],
        );
        assert_eq!(
            query_sums(table).await.expect("query after tsv reorder"),
            (Some(300), Some(30)),
            "TSV is the same headered delimiter format as CSV"
        );
    }

    #[tokio::test]
    async fn extra_leading_column_does_not_shift_registered_values() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_csv(
            &dir.path().join("base.csv"),
            "note,event_id,user_id,region,amount_cents,ts",
            &["x,1,10,us,100,t0", "y,2,20,eu,200,t1"],
        );
        let table = listing_table(dir.path(), header_format());
        let sums = query_sums(table)
            .await
            .expect("query with an extra leading column");
        assert_eq!(sums, (Some(300), Some(30)));
    }

    #[tokio::test]
    async fn renamed_header_returns_null_for_the_missing_column() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_csv(
            &dir.path().join("base.csv"),
            "event_id,user_id,region,amt,ts",
            &["1,10,us,100,t0", "2,20,eu,200,t1"],
        );
        let table = listing_table(dir.path(), header_format());
        let (amount, user) = query_sums(table)
            .await
            .expect("a federated read still answers");
        assert_eq!(amount, None, "amount_cents is gone from the header");
        assert_eq!(user, Some(30), "present columns stay bound by name");
    }

    #[tokio::test]
    async fn zero_byte_csv_is_an_empty_scan() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("base.csv"), []).expect("write empty");
        let table = listing_table(dir.path(), header_format());
        let sums = query_sums(table)
            .await
            .expect("a zero-byte file must not fail get_range(0..0)");
        assert_eq!(sums, (None, None));
    }

    #[tokio::test]
    async fn csv_without_a_header_is_not_wrapped() {
        let format =
            HeaderProjectedCsvFormat::wrap(Arc::new(CsvFormat::default().with_has_header(false)));
        assert!(
            format.as_ref().downcast_ref::<CsvFormat>().is_some(),
            "positional CSV must keep DataFusion's reader"
        );
        assert!(
            format
                .as_ref()
                .downcast_ref::<HeaderProjectedCsvFormat>()
                .is_none()
        );
    }

    #[test]
    fn project_record_batch_fills_missing_columns_with_null() {
        let physical = Arc::new(Schema::new(vec![
            Field::new("user_id", DataType::Int64, true),
            Field::new("amount_cents", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&physical),
            vec![
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int64Array::from(vec![100, 200])),
            ],
        )
        .expect("batch");
        let target = Arc::new(Schema::new(vec![
            Field::new("amount_cents", DataType::Int64, true),
            Field::new("missing", DataType::Utf8, true),
            Field::new("user_id", DataType::Int64, true),
        ]));
        let projected = project_record_batch(&batch, &target).expect("project");
        let amounts = projected
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("amount");
        assert_eq!(amounts.values(), &[100, 200]);
        let missing = projected
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("missing");
        assert!(missing.is_null(0) && missing.is_null(1));
        let users = projected
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("user");
        assert_eq!(users.values(), &[10, 20]);
    }

    #[test]
    fn project_record_batch_keeps_row_count_when_no_file_column_is_projected() {
        let physical = Arc::new(Schema::new(vec![Field::new(
            "user_id",
            DataType::Int64,
            true,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&physical),
            vec![Arc::new(Int64Array::from(vec![10, 20]))],
        )
        .expect("batch");
        let target = Arc::new(Schema::empty());
        let projected = project_record_batch(&batch, &target).expect("project");
        assert_eq!(projected.num_rows(), 2);
        assert_eq!(projected.num_columns(), 0);
    }

    #[test]
    fn parse_header_names_strips_bom_and_quoted_commas() {
        let options = CsvOptions {
            delimiter: b',',
            quote: b'"',
            ..CsvOptions::default()
        };
        let names = parse_header_names(
            "\u{feff}event_id,\"city, state\",amount_cents\n1,\"a, b\",2\n".as_bytes(),
            &options,
        )
        .expect("header");
        assert_eq!(
            names,
            vec![
                "event_id".to_string(),
                "city, state".to_string(),
                "amount_cents".to_string()
            ]
        );
    }

    #[test]
    fn header_record_complete_is_quote_aware() {
        assert!(!header_record_complete(b"a,b", b',', b'"', None, None));
        assert!(header_record_complete(
            b"a,b\n1,2\n",
            b',',
            b'"',
            None,
            None
        ));
        assert!(!header_record_complete(
            b"\"a\nb\",c",
            b',',
            b'"',
            None,
            None
        ));
        assert!(header_record_complete(
            b"\"a\nb\",c\n",
            b',',
            b'"',
            None,
            None
        ));
        assert!(header_record_complete(
            b"\"a\"\"b\",c\n",
            b',',
            b'"',
            None,
            None
        ));
        assert!(!header_record_complete(b"\n\n", b',', b'"', None, None));
        assert!(!header_record_complete(
            b"\n\nid,amo",
            b',',
            b'"',
            None,
            None
        ));
        assert!(header_record_complete(
            b"\n\nid,amount\n",
            b',',
            b'"',
            None,
            None
        ));
        assert!(!header_record_complete(
            b"# note\nid,amo",
            b',',
            b'"',
            None,
            Some(b'#')
        ));
        assert!(header_record_complete(
            b"# note\nid,amount\n",
            b',',
            b'"',
            None,
            Some(b'#')
        ));
        // A quote mid-field is literal. The newline after `multi` is inside the
        // following quoted field, so the prefix is not a finished header.
        let literal_quote_prefix = b"event_id,dummy\"tag,\"multi\nxxxx";
        let literal_quote_full = b"event_id,dummy\"tag,\"multi\nxxxx\",amount_cents\n";
        assert!(!header_record_complete(
            literal_quote_prefix,
            b',',
            b'"',
            None,
            None
        ));
        assert!(header_record_complete(
            literal_quote_full,
            b',',
            b'"',
            None,
            None
        ));
    }

    #[tokio::test]
    async fn header_probe_grows_when_a_utf8_character_straddles_the_prefix() {
        let dir = tempfile::tempdir().expect("tempdir");
        // 65_533 ASCII bytes + ',' + a 3-byte '€' puts the character across
        // the 64 KiB probe. The header record is only complete after the grow.
        let header = format!(
            "{}{}",
            "n".repeat(65_533),
            ",€,event_id,user_id,region,amount_cents,ts"
        );
        let prefix = header.as_bytes().get(..header_probe_len()).expect("prefix");
        assert!(
            std::str::from_utf8(prefix).is_err(),
            "the 64 KiB probe must split the euro sign"
        );
        assert!(!header_record_complete(prefix, b',', b'"', None, None));
        write_csv(
            &dir.path().join("base.csv"),
            &header,
            &["x,y,1,10,us,100,t0", "x,y,2,20,eu,200,t1"],
        );
        let sums = query_sums(listing_table(dir.path(), header_format()))
            .await
            .expect("query after growing the header probe");
        assert_eq!(sums, (Some(300), Some(30)));
    }

    async fn compress(compression: FileCompressionType, plain: &[u8]) -> Vec<u8> {
        if !compression.is_compressed() {
            return plain.to_vec();
        }
        let owned = bytes::Bytes::copy_from_slice(plain);
        let stream = futures::stream::once(async move { Ok(owned) }).boxed();
        let mut encoded = compression
            .convert_to_compress_stream(stream)
            .expect("encoder");
        let mut acc = Vec::new();
        while let Some(chunk) = encoded.next().await {
            acc.extend_from_slice(&chunk.expect("compress"));
        }
        acc
    }

    #[tokio::test]
    async fn header_probe_grows_when_bzip2_prefix_does_not_decompress() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut csv = String::from("event_id,user_id,region,amount_cents,ts\n");
        let mut rng = 0x1234_5678_u64;
        for i in 0..5_000 {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            writeln!(
                csv,
                "{i},10,us,100,{:016x}{:016x}",
                rng,
                rng.wrapping_add(1)
            )
            .expect("write row");
        }
        let compressed = compress(FileCompressionType::BZIP2, csv.as_bytes()).await;
        assert!(
            compressed.len() as u64 > HEADER_PROBE_BYTES,
            "the compressed file must be larger than the first probe"
        );
        let prefix = bytes::Bytes::copy_from_slice(&compressed[..header_probe_len()]);
        let options = CsvOptions::default();
        let decoded = decode_prefix(prefix, FileCompressionType::BZIP2, &options)
            .await
            .expect("incomplete prefix is not an error");
        assert!(
            decoded
                .as_ref()
                .is_none_or(|bytes| !header_record_complete(bytes, b',', b'"', None, None)),
            "a 64 KiB bzip2 prefix must not be treated as a complete header"
        );

        std::fs::write(dir.path().join("base.csv.bz2"), compressed).expect("write bz2");
        let format = HeaderProjectedCsvFormat::wrap(Arc::new(
            CsvFormat::default()
                .with_has_header(true)
                .with_file_compression_type(FileCompressionType::BZIP2),
        ));
        let sums = query_sums(listing_table_with_extension(dir.path(), format, ".csv.bz2"))
            .await
            .expect("query after growing the compressed header probe");
        assert_eq!(sums, (Some(500_000), Some(50_000)));
    }

    #[tokio::test]
    async fn header_probe_grows_when_leading_blank_lines_push_the_header_across_the_prefix() {
        let dir = tempfile::tempdir().expect("tempdir");
        // 65_530 leading newlines put the real header across the 64 KiB cut.
        // Treating the first blank line as a terminator would parse a truncated
        // name list (`event_`) instead of growing.
        let mut text = "\n".repeat(65_530);
        text.push_str("event_id,user_id,region,amount_cents,ts\n");
        text.push_str("1,10,us,100,t0\n2,20,eu,200,t1\n");
        let prefix = text.as_bytes().get(..header_probe_len()).expect("prefix");
        assert!(
            !prefix
                .windows(b"amount_cents".len())
                .any(|w| w == b"amount_cents"),
            "the 64 KiB probe must cut through the header name"
        );
        assert!(
            !header_record_complete(prefix, b',', b'"', None, None),
            "leading blank lines are not a complete header"
        );
        std::fs::write(dir.path().join("base.csv"), text).expect("write csv");
        let sums = query_sums(listing_table(dir.path(), header_format()))
            .await
            .expect("query after growing past leading blank records");
        assert_eq!(sums, (Some(300), Some(30)));
    }

    /// Serves the original object until the first ranged body `GET`, then
    /// replaces it. Listing `HEAD`/`list` must not count: those are not the
    /// header read. The header probe is `get_range`; `CsvOpener` is an
    /// unranged `get_opts`.
    #[derive(Debug)]
    struct ReplaceAfterFirstRangeRead {
        inner: InMemory,
        replacement: bytes::Bytes,
        replaced: AtomicBool,
    }

    impl ReplaceAfterFirstRangeRead {
        fn new(replacement: &str) -> Self {
            Self {
                inner: InMemory::new(),
                replacement: bytes::Bytes::copy_from_slice(replacement.as_bytes()),
                replaced: AtomicBool::new(false),
            }
        }
    }

    impl std::fmt::Display for ReplaceAfterFirstRangeRead {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ReplaceAfterFirstRangeRead")
        }
    }

    #[async_trait]
    impl ObjectStore for ReplaceAfterFirstRangeRead {
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let is_range_body = !options.head && options.range.is_some();
            let result = self.inner.get_opts(location, options).await?;
            if is_range_body && !self.replaced.swap(true, Ordering::SeqCst) {
                self.inner
                    .put(location, self.replacement.clone().into())
                    .await?;
            }
            Ok(result)
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn replacing_the_object_between_header_and_data_reads_fails_the_scan() {
        const ORIGINAL: &str =
            "event_id,user_id,region,amount_cents,ts\n1,10,us,100,t0\n2,20,eu,200,t1\n";
        const REORDERED: &str =
            "event_id,amount_cents,region,user_id,ts\n1,100,us,10,t0\n2,200,eu,20,t1\n";

        let store = Arc::new(ReplaceAfterFirstRangeRead::new(REORDERED));
        let location = ObjectPath::from("base.csv");
        store
            .put(&location, ORIGINAL.as_bytes().to_vec().into())
            .await
            .expect("store the original csv");
        let listed = store.head(&location).await.expect("head original");
        assert!(
            listed.e_tag.is_some(),
            "InMemory must report an ETag so the scan has something to pin"
        );

        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_collect_statistics(false));
        let url = ObjectStoreUrl::parse("memory://csv-pin").expect("store url");
        ctx.runtime_env()
            .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let table_url = ListingTableUrl::parse("memory://csv-pin/base.csv").expect("listing url");
        let config = ListingTableConfig::new(table_url)
            .with_listing_options(ListingOptions::new(header_format()).with_file_extension(".csv"))
            .with_schema(registered_schema());
        ctx.register_table(
            "base",
            Arc::new(ListingTable::try_new(config).expect("listing table")),
        )
        .expect("register");

        let message = ctx
            .sql("SELECT sum(amount_cents), sum(user_id) FROM base")
            .await
            .expect("plan")
            .collect()
            .await
            .expect_err(
                "replacing the object between the header read and the data read must not bind the new header",
            )
            .to_string();
        assert!(
            message.to_ascii_lowercase().contains("precondition"),
            "expected a generation precondition, not swapped columns: {message}"
        );
        assert!(
            message.contains("changed during scan"),
            "precondition must name the CSV and tell the user to retry: {message}"
        );
    }

    /// Records the `GetOptions` the pin wrapper forwards so the S3 `If-Match`
    /// contract can be asserted without a versioned bucket.
    #[derive(Debug)]
    struct CaptureGetOptions {
        inner: InMemory,
        calls: Mutex<Vec<(ObjectPath, GetOptions)>>,
    }

    impl CaptureGetOptions {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn last_options(&self) -> GetOptions {
            self.calls
                .lock()
                .expect("capture mutex")
                .last()
                .map(|(_, options)| options.clone())
                .expect("get_opts must have been called")
        }

        /// The range of each body `GET` of `location`, in order; `None` is a
        /// whole-object read.
        fn body_reads(&self, location: &ObjectPath) -> Vec<Option<object_store::GetRange>> {
            self.calls
                .lock()
                .expect("capture mutex")
                .iter()
                .filter(|(path, options)| path == location && !options.head)
                .map(|(_, options)| options.range.clone())
                .collect()
        }
    }

    impl std::fmt::Display for CaptureGetOptions {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CaptureGetOptions")
        }
    }

    #[async_trait]
    impl ObjectStore for CaptureGetOptions {
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.calls
                .lock()
                .expect("capture mutex")
                .push((location.clone(), options.clone()));
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn pin_with_etag_does_not_send_version() {
        let inner = Arc::new(CaptureGetOptions::new());
        let location = ObjectPath::from("base.csv");
        inner
            .put(&location, b"id,n\n1,2\n".to_vec().into())
            .await
            .expect("store csv");
        let listed = inner.head(&location).await.expect("head");
        assert!(listed.e_tag.is_some(), "InMemory must report an ETag");
        let meta = ObjectMeta {
            version: Some("s3-version-id".to_string()),
            ..listed
        };
        let pinned =
            pin_store_to_listed_generation(Arc::clone(&inner) as Arc<dyn ObjectStore>, &meta);
        pinned.get(&location).await.expect("pinned get");
        let options = inner.last_options();
        assert_eq!(options.if_match, meta.e_tag, "ETag pins with If-Match");
        assert_eq!(
            options.version, None,
            "If-Match-only when an ETag is listed; version would require s3:GetObjectVersion"
        );
    }

    #[tokio::test]
    async fn pin_without_etag_sends_version() {
        let inner = Arc::new(CaptureGetOptions::new());
        let location = ObjectPath::from("base.csv");
        inner
            .put(&location, b"id,n\n1,2\n".to_vec().into())
            .await
            .expect("store csv");
        let listed = inner.head(&location).await.expect("head");
        let meta = ObjectMeta {
            e_tag: None,
            version: Some("ver-1".to_string()),
            ..listed
        };
        let pinned =
            pin_store_to_listed_generation(Arc::clone(&inner) as Arc<dyn ObjectStore>, &meta);
        pinned.get(&location).await.expect("pinned get");
        let options = inner.last_options();
        assert_eq!(options.if_match, None);
        assert_eq!(options.version.as_deref(), Some("ver-1"));
    }

    /// Refuses every ranged `GET` the way `object_store`'s HTTP client does when
    /// the server ignores `Range` and answers 200: `NotSupported`.
    #[derive(Debug)]
    struct RangeNotSupported {
        inner: InMemory,
        refused_ranges: AtomicUsize,
    }

    impl RangeNotSupported {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                refused_ranges: AtomicUsize::new(0),
            }
        }
    }

    impl std::fmt::Display for RangeNotSupported {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RangeNotSupported")
        }
    }

    #[async_trait]
    impl ObjectStore for RangeNotSupported {
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if !options.head && options.range.is_some() {
                self.refused_ranges.fetch_add(1, Ordering::SeqCst);
                return Err(object_store::Error::NotSupported {
                    source: format!("Range request not supported by {location}").into(),
                });
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn header_is_read_unranged_when_the_store_refuses_range_requests() {
        // Leading blank lines push the reordered header across the 64 KiB cut,
        // so the unranged read has to grow past the first probe as well.
        let mut text = "\n".repeat(65_530);
        text.push_str("event_id,amount_cents,region,user_id,ts\n");
        text.push_str("1,100,us,10,t0\n2,200,eu,20,t1\n");
        let prefix = text.as_bytes().get(..header_probe_len()).expect("prefix");
        assert!(
            !prefix
                .windows(b"amount_cents".len())
                .any(|w| w == b"amount_cents"),
            "the 64 KiB probe must cut through the header"
        );

        let store = Arc::new(RangeNotSupported::new());
        let location = ObjectPath::from("base.csv");
        store
            .put(&location, text.into_bytes().into())
            .await
            .expect("store csv");

        let ctx =
            SessionContext::new_with_config(SessionConfig::new().with_collect_statistics(false));
        let url = ObjectStoreUrl::parse("memory://csv-no-range").expect("store url");
        ctx.runtime_env()
            .register_object_store(url.as_ref(), Arc::clone(&store) as Arc<dyn ObjectStore>);
        let table_url =
            ListingTableUrl::parse("memory://csv-no-range/base.csv").expect("listing url");
        let config = ListingTableConfig::new(table_url)
            .with_listing_options(ListingOptions::new(header_format()).with_file_extension(".csv"))
            .with_schema(registered_schema());
        ctx.register_table(
            "base",
            Arc::new(ListingTable::try_new(config).expect("listing table")),
        )
        .expect("register");

        let batches = ctx
            .sql("SELECT sum(amount_cents), sum(user_id) FROM base")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("a store without range support must still read the header");
        let amounts = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("amount_cents");
        let users = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("user_id");
        assert_eq!(
            (
                (!amounts.is_null(0)).then(|| amounts.value(0)),
                (!users.is_null(0)).then(|| users.value(0)),
            ),
            (Some(300), Some(30)),
            "values must follow the header names read without a range request"
        );
        assert_eq!(
            store.refused_ranges.load(Ordering::SeqCst),
            1,
            "only the first header probe tries a range; the rest of the probe reads the unranged body"
        );
    }

    const REGISTERED_HEADER: [&str; 5] = ["event_id", "user_id", "region", "amount_cents", "ts"];

    /// A CSV whose header record is `len` bytes before its `\n`: one long name,
    /// then the registered columns.
    fn csv_with_header_len(len: usize) -> String {
        let registered = format!(",{}", REGISTERED_HEADER.join(","));
        let mut text = "n".repeat(len - registered.len());
        text.push_str(&registered);
        text.push_str("\nx,1,10,us,100,t0\nx,2,20,eu,200,t1\n");
        text
    }

    async fn stored(name: &str, body: Vec<u8>) -> (Arc<CaptureGetOptions>, ObjectMeta) {
        let store = Arc::new(CaptureGetOptions::new());
        let location = ObjectPath::from(name);
        store.put(&location, body.into()).await.expect("store csv");
        let meta = store.head(&location).await.expect("head");
        (store, meta)
    }

    #[tokio::test]
    async fn header_probe_refuses_a_header_record_longer_than_the_limit() {
        let options = CsvOptions::default();
        for compression in [FileCompressionType::UNCOMPRESSED, FileCompressionType::GZIP] {
            for (len, fits) in [(MAX_HEADER_BYTES - 1, true), (MAX_HEADER_BYTES, false)] {
                let body = compress(compression, csv_with_header_len(len).as_bytes()).await;
                let (store, meta) = stored("base.csv", body).await;
                let store = store as Arc<dyn ObjectStore>;
                let header = read_csv_header(&store, &meta, &options, compression)
                    .await
                    .expect("probe");
                match (fits, header) {
                    (true, CsvHeader::Names(names)) => {
                        assert_eq!(names.len(), 6, "{compression:?}");
                        assert_eq!(names[1..], REGISTERED_HEADER, "{compression:?}");
                    }
                    (false, CsvHeader::TooLong) => {}
                    (true, CsvHeader::TooLong) => {
                        panic!("{compression:?}: a {len}-byte header record fits the limit")
                    }
                    (false, CsvHeader::Names(_)) => {
                        panic!("{compression:?}: a {len}-byte header record must be refused")
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn refusing_a_long_header_stops_reading_and_decoding_at_the_limit() {
        // `FileCompressionType::convert_stream` decodes through a
        // `ReaderStream`, which yields chunks of at most 4 KiB.
        const DECODER_CHUNK: usize = 4096;
        let plain = csv_with_header_len(MAX_HEADER_BYTES + 4 * DECODER_CHUNK);
        let options = CsvOptions::default();

        let (store, meta) = stored("base.csv", plain.clone().into_bytes()).await;
        let header = read_csv_header(
            &(Arc::clone(&store) as Arc<dyn ObjectStore>),
            &meta,
            &options,
            FileCompressionType::UNCOMPRESSED,
        )
        .await
        .expect("probe");
        assert!(matches!(header, CsvHeader::TooLong));
        assert_eq!(
            store.last_options().range,
            Some(object_store::GetRange::Bounded(0..MAX_HEADER_BYTES as u64)),
            "an uncompressed probe reads no further than the limit"
        );

        let compressed = compress(FileCompressionType::GZIP, plain.as_bytes()).await;
        let decoded = decode_prefix(
            bytes::Bytes::from(compressed),
            FileCompressionType::GZIP,
            &options,
        )
        .await
        .expect("decode")
        .expect("gzip decodes");
        assert!(
            (MAX_HEADER_BYTES..MAX_HEADER_BYTES + DECODER_CHUNK).contains(&decoded.len()),
            "decoding stops within one chunk past the limit, not at the end of the header: {}",
            decoded.len()
        );
    }

    #[tokio::test]
    async fn infer_schema_refuses_a_long_header_on_the_get_csv_format_reads() {
        let ctx = SessionContext::new();
        for compression in [FileCompressionType::UNCOMPRESSED, FileCompressionType::GZIP] {
            let format = HeaderProjectedCsvFormat::wrap(Arc::new(
                CsvFormat::default()
                    .with_has_header(true)
                    .with_file_compression_type(compression),
            ));
            for (len, fits) in [(MAX_HEADER_BYTES - 1, true), (MAX_HEADER_BYTES, false)] {
                let body = compress(compression, csv_with_header_len(len).as_bytes()).await;
                let (store, meta) = stored("data/base.csv", body).await;
                let result = format
                    .infer_schema(
                        &ctx.state(),
                        &(Arc::clone(&store) as Arc<dyn ObjectStore>),
                        std::slice::from_ref(&meta),
                    )
                    .await;
                if fits {
                    let schema = result.expect("a header within the limit infers");
                    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
                    assert_eq!(names[1..], REGISTERED_HEADER, "{compression:?}");
                    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
                } else {
                    let message = result
                        .expect_err("a header longer than the limit must be refused")
                        .to_string();
                    assert_eq!(
                        message,
                        format!(
                            "Execution error: Failed to read the header of CSV file 'data/base.csv': the header record does not end within the first {MAX_HEADER_BYTES} decoded bytes, the header size limit. Check that the file's delimiter, quote, and escape characters match the dataset's parameters."
                        ),
                        "{compression:?}"
                    );
                }
                assert_eq!(
                    store.body_reads(&meta.location),
                    [None],
                    "{compression:?}: the header is checked on the one read `CsvFormat` makes"
                );
            }
        }
    }

    #[tokio::test]
    async fn infer_schema_reads_the_objects_csv_format_reads_once_each() {
        let store = Arc::new(CaptureGetOptions::new());
        let mut objects = Vec::new();
        for name in ["a.csv", "b.csv", "c.csv"] {
            let location = ObjectPath::from(name);
            store
                .put(&location, csv_with_header_len(64).into_bytes().into())
                .await
                .expect("store csv");
            objects.push(store.head(&location).await.expect("head"));
        }
        let ctx = SessionContext::new();
        // Two rows per file: a two-record budget stops after the first file.
        for (max_records, read) in [(2, [1, 0, 0]), (1000, [1, 1, 1])] {
            let before: Vec<usize> = objects
                .iter()
                .map(|object| store.body_reads(&object.location).len())
                .collect();
            HeaderProjectedCsvFormat::wrap(Arc::new(
                CsvFormat::default()
                    .with_has_header(true)
                    .with_schema_infer_max_rec(max_records),
            ))
            .infer_schema(
                &ctx.state(),
                &(Arc::clone(&store) as Arc<dyn ObjectStore>),
                &objects,
            )
            .await
            .expect("infer");
            for ((object, before), read) in objects.iter().zip(before).zip(read) {
                let reads = store.body_reads(&object.location);
                assert_eq!(
                    reads.len() - before,
                    read,
                    "{} with a {max_records}-record budget",
                    object.location
                );
                assert!(reads.iter().all(Option::is_none), "{reads:?}");
            }
        }
    }

    /// Serves each whole-object `GET` of an [`InMemory`] object in `chunk`-byte
    /// pieces, as a network body arrives, and counts the bytes its reader pulls.
    #[derive(Debug)]
    struct ChunkedBody {
        inner: InMemory,
        chunk: usize,
        pulled: Arc<AtomicUsize>,
    }

    impl ChunkedBody {
        async fn with(body: Vec<u8>, chunk: usize) -> (Arc<Self>, ObjectPath) {
            let store = Arc::new(Self {
                inner: InMemory::new(),
                chunk,
                pulled: Arc::new(AtomicUsize::new(0)),
            });
            let location = ObjectPath::from("base.csv");
            store.put(&location, body.into()).await.expect("store csv");
            (store, location)
        }

        fn checked(store: &Arc<Self>, compression: FileCompressionType) -> HeaderCheckedStore {
            HeaderCheckedStore {
                inner: Arc::clone(store) as Arc<dyn ObjectStore>,
                options: CsvOptions::default(),
                compression,
                refused: OnceLock::new(),
            }
        }
    }

    impl std::fmt::Display for ChunkedBody {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ChunkedBody")
        }
    }

    #[async_trait]
    impl ObjectStore for ChunkedBody {
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                return self.inner.get_opts(location, options).await;
            }
            let result = self.inner.get_opts(location, options).await?;
            let meta = result.meta.clone();
            let range = result.range.clone();
            let attributes = result.attributes.clone();
            let extensions = result.extensions.clone();
            let body = result.bytes().await?;
            let pieces: Vec<bytes::Bytes> = body
                .chunks(self.chunk)
                .map(bytes::Bytes::copy_from_slice)
                .collect();
            let pulled = Arc::clone(&self.pulled);
            let stream = futures::stream::iter(pieces)
                .map(move |piece| {
                    pulled.fetch_add(piece.len(), Ordering::SeqCst);
                    Ok(piece)
                })
                .boxed();
            Ok(GetResult {
                payload: object_store::GetResultPayload::Stream(stream),
                meta,
                range,
                attributes,
                extensions,
            })
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn header_checked_store_replays_the_whole_body_after_the_header() {
        // Uncompressed, a 200 KiB header record makes the probe read past its
        // first 64 KiB. Random rows keep the gzip body longer than that too, so
        // both replays chain the unread rest of the body.
        let mut plain = csv_with_header_len(200 * 1024);
        let mut rng = 0x1234_5678_u64;
        while plain.len() < 600 * 1024 {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            writeln!(plain, "x,3,30,ap,300,{rng:016x}").expect("write row");
        }
        for compression in [FileCompressionType::UNCOMPRESSED, FileCompressionType::GZIP] {
            let body = compress(compression, plain.as_bytes()).await;
            assert!(
                body.len() as u64 > 2 * HEADER_PROBE_BYTES,
                "{compression:?}"
            );
            let (store, location) = ChunkedBody::with(body.clone(), 8 * 1024).await;
            let checked = ChunkedBody::checked(&store, compression);
            let replayed = checked
                .get(&location)
                .await
                .expect("a header within the limit is served")
                .bytes()
                .await
                .expect("body");
            assert!(
                replayed == body,
                "{compression:?}: the body must be replayed whole"
            );
            assert!(checked.refused.get().is_none());
        }
    }

    #[tokio::test]
    async fn header_checked_store_stops_pulling_a_long_header_at_the_limit() {
        const CHUNK: usize = 8 * 1024;
        let (store, location) = ChunkedBody::with(
            csv_with_header_len(MAX_HEADER_BYTES + 4 * CHUNK).into_bytes(),
            CHUNK,
        )
        .await;
        let checked = ChunkedBody::checked(&store, FileCompressionType::UNCOMPRESSED);
        checked
            .get(&location)
            .await
            .expect_err("a header longer than the limit fails the read");
        assert_eq!(
            checked.refused.get(),
            Some(&header_too_long_message(&location))
        );
        let pulled = store.pulled.load(Ordering::SeqCst);
        assert!(
            pulled < MAX_HEADER_BYTES + CHUNK,
            "the probe stops within one chunk past the limit: {pulled}"
        );
    }

    #[tokio::test]
    async fn header_checked_store_refuses_a_body_that_does_not_decode() {
        const CHUNK: usize = 64 * 1024;
        let held = usize::try_from(MAX_HELD_HEADER_BYTES).expect("fits usize");
        // Plain text read as gzip, a little longer than the probe holds.
        let mut plain = csv_with_header_len(64);
        while plain.len() < held + 2 * CHUNK {
            plain.push_str("x,3,30,ap,300,t2\n");
        }
        let (store, location) = ChunkedBody::with(plain.into_bytes(), CHUNK).await;
        let checked = ChunkedBody::checked(&store, FileCompressionType::GZIP);
        checked
            .get(&location)
            .await
            .expect_err("a body that does not decode fails the read");
        assert_eq!(
            checked.refused.get(),
            Some(&header_undecodable_message(&location))
        );
        let pulled = store.pulled.load(Ordering::SeqCst);
        assert!(
            pulled < held + CHUNK,
            "the probe stops within one chunk past what it holds: {pulled}"
        );
    }

    #[tokio::test]
    async fn a_complete_header_that_does_not_parse_is_left_to_csv_format() {
        const CHUNK: usize = 8 * 1024;
        // A Latin-1 header: a complete record that is not UTF-8.
        let mut plain = b"caf\xe9,amount_cents\n".to_vec();
        while plain.len() < 4 * usize::try_from(HEADER_PROBE_BYTES).expect("fits usize") {
            plain.extend_from_slice(b"x,1\n");
        }
        let (store, location) = ChunkedBody::with(plain, CHUNK).await;
        let checked = ChunkedBody::checked(&store, FileCompressionType::UNCOMPRESSED);
        checked
            .get(&location)
            .await
            .expect("the body goes to its reader, which reports the header");
        let pulled = store.pulled.load(Ordering::SeqCst) as u64;
        assert!(
            pulled < HEADER_PROBE_BYTES + CHUNK as u64,
            "the probe settles on the first prefix that holds the record: {pulled}"
        );

        let meta = store.head(&location).await.expect("head");
        let message = header_format()
            .infer_schema(
                &SessionContext::new().state(),
                &(Arc::clone(&store) as Arc<dyn ObjectStore>),
                std::slice::from_ref(&meta),
            )
            .await
            .expect_err("a header that is not UTF-8 fails inference")
            .to_string();
        assert!(message.contains("UTF-8"), "{message}");
    }

    #[tokio::test]
    async fn a_body_that_arrives_as_one_chunk_is_probed_and_replayed_without_a_copy() {
        // Some stores (SFTP, NFS, SMB) return a whole object as one chunk.
        let chunk = bytes::Bytes::from(csv_with_header_len(64).repeat(128 * 1024));
        assert!(chunk.len() as u64 > 2 * MAX_HELD_HEADER_BYTES);
        let mut body = UnrangedPrefix::new(futures::stream::iter([Ok(chunk.clone())]).boxed());
        let (prefix, ended) = body.read_to(HEADER_PROBE_BYTES).await.expect("read");
        assert!(!ended, "the body has not been read to its end");
        assert_eq!(prefix.len(), chunk.len());
        assert_eq!(
            prefix.as_ptr(),
            chunk.as_ptr(),
            "the prefix is the chunk itself, not a copy"
        );
        let replayed: Vec<bytes::Bytes> = body.into_stream().try_collect().await.expect("replay");
        assert_eq!(replayed.len(), 1);
        assert_eq!(
            replayed[0].as_ptr(),
            chunk.as_ptr(),
            "the replay is the same chunk"
        );
        assert_eq!(replayed[0].len(), chunk.len());
    }

    #[tokio::test]
    async fn a_quoted_header_whose_escape_is_the_quote_is_read() {
        assert!(header_record_complete(
            b"\"event_id\",\"user_id\"\n1,10\n",
            b',',
            b'"',
            Some(b'"'),
            None
        ));
        // Larger than the limit, so a header end the probe misses would be refused.
        let quoted: Vec<String> = REGISTERED_HEADER
            .iter()
            .map(|n| format!("\"{n}\""))
            .collect();
        let mut csv = format!("\"say \"\"hi\"\"\",{}\n", quoted.join(","));
        while csv.len() <= MAX_HEADER_BYTES {
            csv.push_str("x,1,10,us,100,t0\n");
        }
        let options = CsvOptions {
            escape: Some(b'"'),
            ..CsvOptions::default()
        };
        let (store, meta) = stored("base.csv", csv.into_bytes()).await;
        let header = read_csv_header(
            &(store as Arc<dyn ObjectStore>),
            &meta,
            &options,
            FileCompressionType::UNCOMPRESSED,
        )
        .await
        .expect("probe");
        let CsvHeader::Names(names) = header else {
            panic!("a short quoted header must not be refused");
        };
        assert_eq!(names[0], "say \"hi\"");
        assert_eq!(names[1..], REGISTERED_HEADER);
    }

    const WIDE_COLUMNS: usize = 2_000;
    const WIDE_ROWS: usize = 3;

    /// 2,000 header names; the second one spans two lines.
    fn wide_names() -> Vec<String> {
        (0..WIDE_COLUMNS)
            .map(|i| match i {
                1 => "notes\nfree text".to_string(),
                _ => format!("measurement_{i:04}"),
            })
            .collect()
    }

    /// A gzip CSV with `names` as its header, quoting the names `quote` selects,
    /// and `WIDE_ROWS` rows whose values are `row * WIDE_COLUMNS + column`.
    async fn wide_gzip_csv(names: &[String], quote: impl Fn(&str) -> bool) -> Vec<u8> {
        let mut csv = names
            .iter()
            .map(|name| {
                if quote(name) {
                    format!("\"{name}\"")
                } else {
                    name.clone()
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        csv.push('\n');
        for row in 0..WIDE_ROWS {
            let values: Vec<String> = (0..WIDE_COLUMNS)
                .map(|c| (row * WIDE_COLUMNS + c).to_string())
                .collect();
            csv.push_str(&values.join(","));
            csv.push('\n');
        }
        compress(FileCompressionType::GZIP, csv.as_bytes()).await
    }

    fn gzip_csv_format() -> Arc<dyn FileFormat> {
        HeaderProjectedCsvFormat::wrap(Arc::new(
            CsvFormat::default()
                .with_has_header(true)
                .with_file_compression_type(FileCompressionType::GZIP),
        ))
    }

    #[tokio::test]
    async fn wide_gzip_header_with_a_multiline_quoted_name_is_probed_and_read() {
        let names = wide_names();
        let body = wide_gzip_csv(&names, |_| true).await;

        let (store, meta) = stored("wide.csv.gz", body.clone()).await;
        let header = read_csv_header(
            &(store as Arc<dyn ObjectStore>),
            &meta,
            &CsvOptions::default(),
            FileCompressionType::GZIP,
        )
        .await
        .expect("probe");
        let CsvHeader::Names(probed) = header else {
            panic!("a 2,000-column header fits the limit");
        };
        assert_eq!(probed, names);

        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("wide.csv.gz"), body).expect("write gzip csv");
        let url = ListingTableUrl::parse(format!("file://{}/", dir.path().display())).expect("url");
        let schema = Arc::new(Schema::new(
            names
                .iter()
                .map(|name| Field::new(name, DataType::Int64, true))
                .collect::<Vec<_>>(),
        ));
        let config = ListingTableConfig::new(url)
            .with_listing_options(
                ListingOptions::new(gzip_csv_format()).with_file_extension(".csv.gz"),
            )
            .with_schema(schema);
        let ctx = SessionContext::new();
        ctx.register_table(
            "wide",
            Arc::new(ListingTable::try_new(config).expect("listing table")),
        )
        .expect("register");
        let batches = ctx
            .sql("SELECT * FROM wide")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("scan");
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).expect("concat");
        assert_eq!(batch.num_rows(), WIDE_ROWS);
        for column in [0, 1, WIDE_COLUMNS - 1] {
            let values = batch
                .column(column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64 column");
            let expected: Vec<i64> = (0..WIDE_ROWS)
                .map(|row| i64::try_from(row * WIDE_COLUMNS + column).expect("fits i64"))
                .collect();
            assert_eq!(
                values.values().to_vec(),
                expected,
                "column {}",
                names[column]
            );
        }
    }

    #[tokio::test]
    async fn infer_schema_reads_a_wide_gzip_header() {
        let names = wide_names();
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("wide.csv.gz"),
            wide_gzip_csv(&names, |name| name.contains('\n')).await,
        )
        .expect("write gzip csv");
        let url = ListingTableUrl::parse(format!("file://{}/", dir.path().display())).expect("url");
        let schema = ListingOptions::new(gzip_csv_format())
            .with_file_extension(".csv.gz")
            .infer_schema(&SessionContext::new().state(), &url)
            .await
            .expect("a 2,000-column header infers");
        let inferred: Vec<_> = schema.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(inferred, names);
        assert!(
            schema
                .fields()
                .iter()
                .all(|field| field.data_type() == &DataType::Int64)
        );
    }
}
