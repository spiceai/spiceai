// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Execution plan for reading JSON files

use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use crate::file_format::{Format, SpiceJsonDecoder};
use crate::{
    ArrayToNdjson, JsonPointerReader, SodaReader, body_opens_a_json_array, is_soda_response,
    nest_struct_schema,
};
use crate::{extract_flattened_from_nested, project_nested_schema};

use datafusion::common::exec_datafusion_err;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::{PhysicalExpr, apply_expression_roots};

use datafusion_datasource::decoder::{DecoderDeserializer, deserialize_stream};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{FileRange, PartitionedFile, TableSchema};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::json::ReaderBuilder;
use bytes::Bytes;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_physical_expr::projection::ProjectionExprs;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt, TryStreamExt};
use http_body_limit::Expansion;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, GetResultPayload, ObjectStore};

/// A [`FileOpener`] that opens a JSON file and yields a [`FileOpenFuture`]
pub struct SpiceJsonOpener {
    batch_size: usize,
    base_flattened_schema: SchemaRef,
    projected_schema: SchemaRef,
    file_compression_type: FileCompressionType,
    object_store: Arc<dyn ObjectStore>,
    format: Format,
    json_pointer: Option<String>,
    unnest_struct: Option<String>,
    soda_metadata: bool,
    source: Option<crate::limits::SourceLabel>,
    memory_pool: Option<Arc<dyn MemoryPool>>,
}

/// `SpiceJsonSource` holds the extra configuration that is necessary for [`SpiceJsonOpener`]
#[derive(Clone)]
pub struct SpiceJsonSource {
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    format: Format,
    json_pointer: Option<String>,
    unnest_struct: Option<String>,
    soda_metadata: bool,
    source: Option<crate::limits::SourceLabel>,
    /// The query memory pool a file that must be parsed whole is held under, set when
    /// [`SpiceJsonFormat`](crate::SpiceJsonFormat) plans the scan.
    memory_pool: Option<Arc<dyn MemoryPool>>,
    table_schema: TableSchema,
    projection: SplitProjection,
}

impl SpiceJsonSource {
    /// Initialize a [`SpiceJsonSource`] with the given `table_schema`.
    #[must_use]
    pub fn new(table_schema: TableSchema) -> Self {
        let projection = SplitProjection::unprojected(&table_schema);
        Self {
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
            format: Format::Jsonl,
            json_pointer: None,
            unnest_struct: None,
            soda_metadata: false,
            source: None,
            memory_pool: None,
            table_schema,
            projection,
        }
    }

    /// The dataset and connector a refused file names and links.
    #[must_use]
    pub fn with_source(mut self, source: Option<crate::limits::SourceLabel>) -> Self {
        self.source = source;
        self
    }

    /// The query memory pool a JSON document that must be parsed whole, such as one read
    /// through `json_pointer` or a SODA response, is charged to while the scan holds it.
    /// A scan that must hold a document without one fails.
    #[must_use]
    pub fn with_memory_pool(mut self, memory_pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = Some(memory_pool);
        self
    }

    #[must_use]
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = format;
        self
    }

    #[must_use]
    pub fn with_json_pointer(mut self, json_pointer: Option<String>) -> Self {
        self.json_pointer = json_pointer;
        self
    }

    #[must_use]
    pub fn with_unnest_struct(mut self, unnest_struct: Option<String>) -> Self {
        self.unnest_struct = unnest_struct;
        self
    }

    #[must_use]
    pub fn with_soda_metadata(mut self, enabled: bool) -> Self {
        self.soda_metadata = enabled;
        self
    }

    #[must_use]
    pub fn with_table_schema(mut self, table_schema: TableSchema) -> Self {
        self.projection = SplitProjection::unprojected(&table_schema);
        self.table_schema = table_schema;
        self
    }
}

impl FileSource for SpiceJsonSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let file_schema = self.table_schema.file_schema();
        let projected_schema = Arc::new(file_schema.project(&self.projection.file_indices)?);

        let opener: Arc<dyn FileOpener> = Arc::new(SpiceJsonOpener {
            batch_size: self.batch_size.or(base_config.batch_size).unwrap_or(8192),
            base_flattened_schema: Arc::clone(file_schema),
            projected_schema,
            file_compression_type: base_config.file_compression_type,
            object_store,
            format: self.format,
            json_pointer: self.json_pointer.clone(),
            unnest_struct: self.unnest_struct.clone(),
            soda_metadata: self.soda_metadata,
            source: self.source.clone(),
            memory_pool: self.memory_pool.clone(),
        });

        ProjectionOpener::try_new(self.projection.clone(), opener, file_schema)
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        let mut conf = self.clone();
        conf.batch_size = Some(batch_size);
        Arc::new(conf)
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

    fn with_metadata_cols(
        &self,
        metadata_cols: Vec<datafusion_datasource::metadata::MetadataColumn>,
    ) -> Option<Arc<dyn FileSource>> {
        let mut source = self.clone();
        source.table_schema = source.table_schema.with_metadata_cols(metadata_cols);
        source.projection = SplitProjection::unprojected(&source.table_schema);
        Some(Arc::new(source))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &'static str {
        "json"
    }
}

impl FileOpener for SpiceJsonOpener {
    /// Open a partitioned JSON file.
    ///
    /// Supports multiple JSON formats (JSONL, Array, Auto-detect) and optional
    /// `json_pointer` extraction from JSON objects.
    ///
    /// If `unnest_struct` is set, the struct is unnested with the given separator.
    ///
    /// If `partitioned_file.range` is `None`, the entire file is opened.
    /// Else `partitioned_file.range` is `Some(FileRange{start, end})`, which corresponds to the byte range [start, end) within the file.
    ///
    /// Note: `start` or `end` might be in the middle of some lines. In such cases, the following rules
    /// are applied to determine which lines to read:
    /// 1. The first line of the partition is the line in which the index of the first character >= `start`.
    /// 2. The last line of the partition is the line in which the byte at position `end - 1` resides.
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let store = Arc::clone(&self.object_store);
        let base_flattened_schema = Arc::clone(&self.base_flattened_schema);
        let original_nested_schema = self
            .unnest_struct
            .as_ref()
            .map(|separator| nest_struct_schema(&base_flattened_schema, separator));
        let projected_flattened_schema = Arc::clone(&self.projected_schema);
        let projected_nested_schema = original_nested_schema.map(|schema| {
            if let Some(separator) = &self.unnest_struct {
                Arc::new(project_nested_schema(
                    &projected_flattened_schema,
                    &schema,
                    separator,
                ))
            } else {
                Arc::clone(&projected_flattened_schema)
            }
        });
        let projected_schema =
            projected_nested_schema.unwrap_or(Arc::clone(&projected_flattened_schema));
        let batch_size = self.batch_size;
        let file_compression_type = self.file_compression_type;
        let format = self.format;
        let json_pointer = self.json_pointer.clone();
        let unnest_struct_separator = self.unnest_struct.clone();
        let soda_metadata = self.soda_metadata;
        let source = self.source.clone();
        let memory_pool = self.memory_pool.clone();
        let file_range = partitioned_file.range.clone();

        tracing::trace!(
            "FileOpener::open called for file: file_path={}, file_size={}, range={:?}, thread_id={:?}",
            partitioned_file.object_meta.location.as_ref(),
            partitioned_file.object_meta.size,
            partitioned_file.range,
            std::thread::current().id()
        );

        Ok(Box::pin(async move {
            let calculated_range = calculate_range(&partitioned_file, &store, None).await?;

            let range = match calculated_range {
                RangeCalculation::Range(None) => None,
                RangeCalculation::Range(Some(range)) => Some(range.into()),
                RangeCalculation::TerminateEarly => {
                    return Ok(futures::stream::poll_fn(move |_| Poll::Ready(None)).boxed());
                }
            };

            let options = GetOptions {
                range,
                ..Default::default()
            };

            let result = store
                .get_opts(&partitioned_file.object_meta.location, options)
                .await?;

            let body = BodyScan {
                projected_schema,
                projected_flattened_schema,
                batch_size,
                format,
                json_pointer,
                unnest_struct_separator,
                soda_metadata,
                source,
                location: partitioned_file.object_meta.location.clone(),
                memory_pool,
            };

            match result.payload {
                #[cfg(not(target_arch = "wasm32"))]
                GetResultPayload::File(mut file, _) => {
                    if file_range.is_some() {
                        file.seek(SeekFrom::Start(result.range.start as _))?;
                    }
                    let start = result.range.start;
                    let limit = result.range.end - result.range.start;
                    // A compressed file is refused as a compression bomb once it expands
                    // past what real data in its codec compresses to.
                    let decode = |file: std::fs::File| {
                        if file_range.is_none() {
                            crate::limits::checked_decoder(file_compression_type, file)
                        } else {
                            crate::limits::checked_decoder(
                                file_compression_type,
                                file.take(limit as u64),
                            )
                        }
                    };
                    // A second handle on the file, to read it again from `start` after
                    // deciding whether an `auto` file is a SODA response.
                    let reread = if format == Format::Auto && body.json_pointer.is_none() {
                        Some(file.try_clone()?)
                    } else {
                        None
                    };
                    let (decoded, mut expansion) = decode(file)?;
                    let mut reader = BufReader::new(decoded);

                    // Records stream from the file; only a document that must be parsed
                    // whole is read into memory, under the query memory pool. With a
                    // `json_pointer`, whether the extracted value is an array is decided
                    // after extraction.
                    let mut opens_array = match format {
                        Format::Auto | Format::Json if body.json_pointer.is_none() => Some(
                            body_opens_a_json_array(&mut reader)
                                .map_err(|e| body.locate(DataFusionError::from(e)))?,
                        ),
                        _ => None,
                    };
                    // A SODA response is told apart from records only by its shape, which
                    // is decided by reading the file's first JSON value; the file is then
                    // read again from its start.
                    let is_soda = match (format, reread) {
                        (Format::Soda, _) => true,
                        (Format::Auto, Some(mut reread)) if opens_array == Some(false) => {
                            let is_soda = body.is_soda_file(reader, expansion.as_ref())?;
                            reread.seek(SeekFrom::Start(start as _))?;
                            let (decoded, again) = decode(reread)?;
                            expansion = again;
                            reader = BufReader::new(decoded);
                            opens_array = Some(
                                body_opens_a_json_array(&mut reader)
                                    .map_err(|e| body.locate(DataFusionError::from(e)))?,
                            );
                            is_soda
                        }
                        _ => false,
                    };
                    if body.json_pointer.is_some() || is_soda {
                        let reservation = body.reservation()?;
                        let raw = http_body_limit::read_to_end(
                            reader,
                            http_body_limit::Limit::Reserve(&reservation),
                        )
                        .map_err(|e| body.read_error(e))?;
                        return body.document(raw, reservation);
                    }

                    // The bytes the decoder holds, read since the last batch it emitted,
                    // are charged to the query memory pool, so one record or batch the
                    // pool cannot hold fails the query instead of exhausting the process.
                    let budget = RecordBudget::new(body.reservation()?);
                    let charged = ChargedReader::new(reader, Arc::clone(&budget));
                    let is_array = format == Format::Array || opens_array == Some(true);
                    let batches = body.records(charged, is_array)?;
                    // The record reader reports a failed read as text; the checks still
                    // know whether the file was refused.
                    Ok(batches
                        .map(move |batch| match batch {
                            Ok(batch) => {
                                budget.batch_emitted();
                                Ok(batch)
                            }
                            Err(error) => {
                                Err(body.refusal(expansion.as_ref(), Some(&*budget), error))
                            }
                        })
                        .boxed())
                }
                GetResultPayload::Stream(s) => {
                    // SODA and json_pointer require buffering the full response
                    // because they must parse the entire JSON document.
                    // Auto needs buffering to peek the first byte then decode.
                    // Object needs buffering because the single JSON value may span multiple chunks.
                    if body.json_pointer.is_some()
                        || matches!(
                            format,
                            Format::Auto | Format::Json | Format::Soda | Format::Object
                        )
                    {
                        let s = s.map_err(DataFusionError::from);
                        let decompressed = crate::limits::decoded_stream(
                            file_compression_type,
                            s.boxed(),
                            "JSON",
                            &body.location,
                            body.source.as_ref(),
                        )?;
                        let reservation = body.reservation()?;
                        let raw = body.collect(decompressed, &reservation).await?;
                        body.document(raw, reservation)
                    } else {
                        // JSONL and Array stream without buffering
                        let s = s.map_err(DataFusionError::from);

                        let decoder = ReaderBuilder::new(Arc::clone(&body.projected_schema))
                            .with_batch_size(batch_size)
                            .build_decoder()?;
                        let input = crate::limits::decoded_stream(
                            file_compression_type,
                            s.boxed(),
                            "JSON",
                            &body.location,
                            body.source.as_ref(),
                        )?
                        .fuse();

                        Ok(deserialize_stream(
                            input,
                            DecoderDeserializer::new(SpiceJsonDecoder::new(
                                decoder,
                                matches!(format, Format::Array),
                                body.unnest_struct_separator,
                                body.projected_flattened_schema,
                            )),
                        )
                        .map(|b| b.map_err(DataFusionError::from))
                        .boxed())
                    }
                }
            }
        }))
    }
}

/// A stream of the record batches read from one file.
type Batches = BoxStream<'static, Result<RecordBatch>>;

/// How one file's decoded body is read into record batches.
struct BodyScan {
    projected_schema: SchemaRef,
    projected_flattened_schema: SchemaRef,
    batch_size: usize,
    format: Format,
    json_pointer: Option<String>,
    unnest_struct_separator: Option<String>,
    soda_metadata: bool,
    source: Option<crate::limits::SourceLabel>,
    location: Path,
    memory_pool: Option<Arc<dyn MemoryPool>>,
}

impl BodyScan {
    /// A reservation on the query memory pool for a document this file's scan must hold
    /// whole.
    fn reservation(&self) -> Result<MemoryReservation> {
        let Some(pool) = &self.memory_pool else {
            return Err(DataFusionError::Internal(format!(
                "The JSON scan of '{}' was planned without a query memory pool to hold the \
                 file in",
                self.location
            )));
        };
        Ok(MemoryConsumer::new(format!("JSON scan of '{}'", self.location)).register(pool))
    }

    /// `error`, or the error naming this file when a check refused it.
    fn locate(&self, error: DataFusionError) -> DataFusionError {
        crate::limits::locate_refusal("JSON", &self.location, self.source.as_ref(), error)
    }

    /// The error for a whole-document read of this file that failed or was refused.
    fn read_error(&self, error: http_body_limit::Error) -> DataFusionError {
        match error {
            http_body_limit::Error::Io { source } => self.locate(DataFusionError::IoError(source)),
            refused => {
                crate::limits::refused("JSON", &self.location, self.source.as_ref(), &refused)
            }
        }
    }

    /// The error for a document of this file that the query memory pool cannot hold.
    fn memory_refusal(&self, error: DataFusionError) -> DataFusionError {
        self.read_error(http_body_limit::Error::MemoryLimit { source: error })
    }

    /// Reads `stream` whole, charging every chunk to `reservation` before it is held. On
    /// success the reservation holds exactly the returned bytes.
    async fn collect(
        &self,
        mut stream: BoxStream<'static, Result<Bytes>>,
        reservation: &MemoryReservation,
    ) -> Result<Vec<u8>> {
        let mut chunks = Vec::new();
        let mut total = 0usize;
        while let Some(chunk) = stream.try_next().await? {
            reservation
                .try_grow(chunk.len())
                .map_err(|e| self.memory_refusal(e))?;
            total += chunk.len();
            chunks.push(chunk);
        }
        // The join holds the data twice until the chunks are released.
        reservation
            .try_grow(total)
            .map_err(|e| self.memory_refusal(e))?;
        let mut joined = Vec::with_capacity(total);
        for chunk in &chunks {
            joined.extend_from_slice(chunk);
        }
        drop(chunks);
        reservation.shrink(total);
        Ok(joined)
    }

    /// Releases the charge on `reservation` for `raw`, once what was built from it holds
    /// its own charge.
    fn release(reservation: &MemoryReservation, raw: Vec<u8>) {
        let raw_bytes = raw.len();
        drop(raw);
        reservation.shrink(raw_bytes.min(reservation.size()));
    }

    /// The error for this file's scan failing with `error`: the refusal, when the
    /// compression check (`expansion`) or the query memory pool (`budget`) refused the
    /// file, or else `error` naming the file when a check refused it.
    fn refusal(
        &self,
        expansion: Option<&Expansion>,
        budget: Option<&RecordBudget>,
        error: DataFusionError,
    ) -> DataFusionError {
        let refusal = expansion
            .and_then(Expansion::refused)
            .or_else(|| budget.and_then(RecordBudget::refusal));
        match refusal {
            Some(refusal) => {
                crate::limits::refused("JSON", &self.location, self.source.as_ref(), &refusal)
            }
            None => self.locate(error),
        }
    }

    /// The error for a document of this file that could not be converted to records.
    fn convert_error(&self, error: std::io::Error) -> DataFusionError {
        self.locate(DataFusionError::IoError(error))
    }

    /// Whether the `auto` file `reader` reads, past any byte order mark and leading
    /// whitespace, is a SODA response. Only its first JSON value is read, and the bytes
    /// read are charged to the query memory pool while deciding.
    fn is_soda_file<R: BufRead + Send>(
        &self,
        reader: R,
        expansion: Option<&Expansion>,
    ) -> Result<bool> {
        let budget = RecordBudget::new(self.reservation()?);
        let charged = ChargedReader::new(reader, Arc::clone(&budget));
        crate::is_soda_reader(charged).map_err(|error| {
            self.refusal(expansion, Some(&*budget), DataFusionError::IoError(error))
        })
    }

    /// Whether `reader`, positioned at the start of the records, holds a JSON array.
    fn opens_array<R: BufRead>(&self, reader: &mut R) -> Result<bool> {
        match self.format {
            Format::Array => Ok(true),
            Format::Jsonl | Format::Object | Format::Soda => Ok(false),
            Format::Auto | Format::Json => body_opens_a_json_array(reader).map_err(Into::into),
        }
    }

    /// The batches of a document read whole into `raw`, which `reservation` holds the
    /// charge for. The batches keep the charge until they are dropped.
    fn document(&self, raw: Vec<u8>, reservation: MemoryReservation) -> Result<Batches> {
        // Check SODA on raw data before json_pointer extraction.
        let is_soda =
            self.format == Format::Soda || (self.format == Format::Auto && is_soda_response(&raw));

        if is_soda && self.json_pointer.is_some() {
            return Err(DataFusionError::Configuration(
                "'json_pointer' cannot be used with SODA format data. \
                 SODA responses contain their own schema in 'meta.view.columns' \
                 and data is extracted automatically. \
                 Remove 'json_pointer' or set 'file_format: json' to treat the file as regular JSON."
                    .to_string(),
            ));
        }

        // SODA format: convert to NDJSON via SodaReader
        if is_soda {
            let soda =
                SodaReader::from_slice_reserved(&raw, self.soda_metadata, Some(&reservation))
                    .map_err(|e| self.convert_error(e))?;
            Self::release(&reservation, raw);
            return Ok(held(
                self.records(BufReader::new(soda), false)?,
                reservation,
            ));
        }

        // Not SODA — apply json_pointer if configured
        if let Some(path) = &self.json_pointer {
            let pointed = JsonPointerReader::from_slice_reserved(&raw, path, Some(&reservation))
                .map_err(|e| self.convert_error(e))?;
            Self::release(&reservation, raw);
            let mut reader = BufReader::new(pointed);
            let is_array = self.opens_array(&mut reader)?;
            return Ok(held(self.records(reader, is_array)?, reservation));
        }

        let mut reader = BufReader::new(std::io::Cursor::new(raw));
        let is_array = self.opens_array(&mut reader)?;
        Ok(held(self.records(reader, is_array)?, reservation))
    }

    /// The batches of the records `reader` holds: an array's elements when `is_array`,
    /// else newline-delimited or concatenated values.
    fn records<R: BufRead + Send + 'static>(&self, reader: R, is_array: bool) -> Result<Batches> {
        let builder =
            ReaderBuilder::new(Arc::clone(&self.projected_schema)).with_batch_size(self.batch_size);
        let stream = if is_array {
            let adapter = ArrayToNdjson::try_new(reader)?;
            futures::stream::iter(builder.build(adapter)?).boxed()
        } else {
            futures::stream::iter(builder.build(reader)?).boxed()
        };

        let separator = self.unnest_struct_separator.clone();
        let projected_flattened_schema = Arc::clone(&self.projected_flattened_schema);
        Ok(stream
            .map(move |batch| {
                let batch = batch.map_err(DataFusionError::from)?;
                Ok(match &separator {
                    Some(separator) => extract_flattened_from_nested(
                        &batch,
                        &projected_flattened_schema,
                        separator,
                    )
                    .unwrap_or(batch),
                    None => batch,
                })
            })
            .boxed())
    }
}

/// `batches`, holding `reservation` until they are dropped.
fn held(batches: Batches, reservation: MemoryReservation) -> Batches {
    HeldBatches {
        batches,
        _reservation: reservation,
    }
    .boxed()
}

/// Batches read from a document held in memory, which keep the document's charge on the
/// query memory pool for as long as they can still read it.
struct HeldBatches {
    batches: Batches,
    _reservation: MemoryReservation,
}

impl Stream for HeldBatches {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.batches.poll_next_unpin(cx)
    }
}

/// What a local file's records hold in the query memory pool while they are decoded:
/// the bytes read from the file since the decoder last emitted a batch, which it holds
/// until it emits the batch they make, and the bytes read ahead into the read buffer.
struct RecordBudget {
    reservation: MemoryReservation,
    /// The bytes consumed from the read buffer since the last batch was emitted.
    consumed: AtomicUsize,
    /// What the pool said when it refused to hold more, for the error the scan returns.
    refused: OnceLock<String>,
}

impl RecordBudget {
    fn new(reservation: MemoryReservation) -> Arc<Self> {
        Arc::new(Self {
            reservation,
            consumed: AtomicUsize::new(0),
            refused: OnceLock::new(),
        })
    }

    /// Charges `bytes` read into the read buffer, failing the read when the pool cannot
    /// hold them.
    fn grow(&self, bytes: usize) -> std::io::Result<()> {
        self.reservation.try_grow(bytes).map_err(|source| {
            // Only the first refusal is kept; a later one says the same.
            let _ = self.refused.set(source.to_string());
            http_body_limit::into_io(http_body_limit::Error::MemoryLimit { source })
        })
    }

    /// Releases the bytes the batch just emitted was decoded from.
    fn batch_emitted(&self) {
        let consumed = self.consumed.swap(0, Ordering::Relaxed);
        self.reservation
            .shrink(consumed.min(self.reservation.size()));
    }

    /// The refusal, when the pool refused to hold the bytes a read needed.
    fn refusal(&self) -> Option<http_body_limit::Error> {
        self.refused
            .get()
            .map(|text| http_body_limit::Error::MemoryLimit {
                source: DataFusionError::ResourcesExhausted(text.clone()),
            })
    }
}

/// A reader of `inner` that charges each byte to a [`RecordBudget`] once it is read into
/// the read buffer, before a decoder sees it.
struct ChargedReader<R> {
    inner: R,
    budget: Arc<RecordBudget>,
    /// The bytes of `inner`'s read buffer already charged and not yet consumed.
    exposed: usize,
}

impl<R> ChargedReader<R> {
    fn new(inner: R, budget: Arc<RecordBudget>) -> Self {
        Self {
            inner,
            budget,
            exposed: 0,
        }
    }
}

impl<R: BufRead> BufRead for ChargedReader<R> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        let buf = self.inner.fill_buf()?;
        if buf.len() > self.exposed {
            self.budget.grow(buf.len() - self.exposed)?;
            self.exposed = buf.len();
        }
        Ok(buf)
    }

    fn consume(&mut self, amount: usize) {
        self.inner.consume(amount);
        let amount = amount.min(self.exposed);
        self.exposed -= amount;
        self.budget.consumed.fetch_add(amount, Ordering::Relaxed);
    }
}

impl<R: BufRead> Read for ChargedReader<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let available = self.fill_buf()?;
        let n = available.len().min(out.len());
        out[..n].copy_from_slice(&available[..n]);
        self.consume(n);
        Ok(n)
    }
}

/// The result of [`calculate_range`]: either the byte range to read, or a signal that the
/// partition holds no complete line and the opener should return an empty stream.
enum RangeCalculation {
    Range(Option<Range<u64>>),
    TerminateEarly,
}

/// Aligns a [`PartitionedFile`]'s byte range to line boundaries, so a file split across
/// partitions is read as whole lines rather than truncated ones.
///
/// Vendored from `datafusion_datasource::calculate_range` (`DataFusion` 54), which `DataFusion`
/// 55 replaced with `AlignedBoundaryStream`. That type streams the aligned bytes instead of
/// returning the range, and this opener needs the range up front: it reads the local-file
/// payload with `seek` + `take` and buffers it for SODA and `json_pointer` handling.
async fn calculate_range(
    file: &PartitionedFile,
    store: &Arc<dyn ObjectStore>,
    terminator: Option<u8>,
) -> Result<RangeCalculation> {
    let location = &file.object_meta.location;
    let file_size = file.object_meta.size;
    let newline = terminator.unwrap_or(b'\n');

    match file.range {
        None => Ok(RangeCalculation::Range(None)),
        Some(FileRange { start, end }) => {
            let start: u64 = start.try_into().map_err(|_| {
                exec_datafusion_err!("Expect start range to fit in u64, got {start}")
            })?;
            let end: u64 = end
                .try_into()
                .map_err(|_| exec_datafusion_err!("Expect end range to fit in u64, got {end}"))?;

            let start_delta = if start == 0 {
                0
            } else {
                find_first_newline(store, location, start - 1, file_size, newline).await?
            };

            if start + start_delta > end {
                return Ok(RangeCalculation::TerminateEarly);
            }

            let end_delta = if end == file_size {
                0
            } else {
                find_first_newline(store, location, end - 1, file_size, newline).await?
            };

            let range = start + start_delta..end + end_delta;

            if range.start >= range.end {
                return Ok(RangeCalculation::TerminateEarly);
            }

            Ok(RangeCalculation::Range(Some(range)))
        }
    }
}

/// Returns the position of the first `newline` byte in `start..end` of the object at
/// `location`, relative to `start`, or the number of bytes scanned when there is none.
async fn find_first_newline(
    object_store: &Arc<dyn ObjectStore>,
    location: &Path,
    start: u64,
    end: u64,
    newline: u8,
) -> Result<u64> {
    let options = GetOptions {
        range: Some(GetRange::Bounded(start..end)),
        ..Default::default()
    };

    let result = object_store.get_opts(location, options).await?;
    let mut result_stream = result.into_stream();

    let mut index = 0;

    while let Some(chunk) = result_stream.next().await.transpose()? {
        if let Some(position) = chunk.iter().position(|&byte| byte == newline) {
            return Ok(index + position as u64);
        }

        index += chunk.len() as u64;
    }

    Ok(index)
}
