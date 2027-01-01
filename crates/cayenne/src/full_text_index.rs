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

//! Metastore placement and lifecycle of Cayenne full-text index runs.
//!
//! The publication contract is to upload the run first, then add its
//! [`IndexRunRecord`] in the transaction that publishes the covered data files.
//! Readers use the data snapshot and its deletion vectors to decide which
//! postings are visible. When compaction replaces some covered files, the run
//! can still serve its other files. Reclamation waits until no retained snapshot
//! can read any covered file. Reclamation therefore uses run coverage and the
//! retained snapshots, including for objects under `_fts_index/`. Uploaded
//! objects with unresolved publication outcomes must survive orphan collection.
//! Inline and memory-tier rows get persisted runs when a checkpoint writes
//! their Vortex files.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use tantivy::tokenizer::{TextAnalyzer, TokenStream};

use crate::provider::uncommitted_files::UncommittedFiles;
pub use cayenne_text_search::analyzer::Analyzer;
use cayenne_text_search::query::{RunHeaderCache, TextSearchConfig};
use cayenne_text_search::{EncodedRun, FileBuilder, FullTextColumn};
use object_store::path::Path;

use crate::metadata::IndexRunRecord;

type EmitToken<'a> = dyn FnMut(&str, u64) -> Result<(), String> + 'a;
type AnalyzeTerms = dyn Fn(&str, &mut EmitToken<'_>) -> Result<(), String> + Send + Sync;

/// Full-text indexing for one physical column, supplied by the table's caller.
pub struct FullTextWrite {
    column: String,
    analyzer_id: String,
    local_analyzer: Option<Analyzer>,
    analyze: Arc<AnalyzeTerms>,
    search: NativeTextSearchConfig,
}

/// A nonzero `usize` known at compile time.
const fn nonzero(value: usize) -> NonZeroUsize {
    match NonZeroUsize::new(value) {
        Some(value) => value,
        None => panic!("value must be nonzero"),
    }
}

/// Full-text index state shared by every table on one [`CayenneContext`](crate::CayenneContext).
#[derive(Debug)]
pub(crate) struct FullTextIndexState {
    run_headers: RunHeaderCache,
}

impl FullTextIndexState {
    pub(crate) fn new(config: FullTextIndexConfig) -> Self {
        Self {
            run_headers: RunHeaderCache::with_budgets(
                config.run_index_cache_bytes,
                config.dictionary_block_cache_bytes,
            ),
        }
    }

    /// Decoded run indexes and dictionary blocks kept between native searches.
    pub(crate) fn run_headers(&self) -> &RunHeaderCache {
        &self.run_headers
    }
}

const DEFAULT_RUN_INDEX_CACHE_BYTES: NonZeroU64 = match NonZeroU64::new(256 << 20) {
    Some(bytes) => bytes,
    None => panic!("the default run index cache size is nonzero"),
};

const DEFAULT_DICTIONARY_BLOCK_CACHE_BYTES: NonZeroU64 = match NonZeroU64::new(768 << 20) {
    Some(bytes) => bytes,
    None => panic!("the default dictionary block cache size is nonzero"),
};

/// Sizes of the full-text index state that a [`CayenneContext`](crate::CayenneContext) holds.
/// Each size is of the decoded data in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullTextIndexConfig {
    /// Bytes of decoded run indexes (files and dictionary index) kept between searches.
    pub run_index_cache_bytes: NonZeroU64,
    /// Bytes of decoded dictionary blocks kept between searches.
    pub dictionary_block_cache_bytes: NonZeroU64,
}

impl Default for FullTextIndexConfig {
    fn default() -> Self {
        Self {
            run_index_cache_bytes: DEFAULT_RUN_INDEX_CACHE_BYTES,
            dictionary_block_cache_bytes: DEFAULT_DICTIONARY_BLOCK_CACHE_BYTES,
        }
    }
}

/// Tuning for the native full-text index: how runs upload, and how `text_search` and
/// `text_match` read them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeTextSearchConfig {
    /// Tuning passed to the run reader.
    pub text_search: TextSearchConfig,
    /// Data files read at the same time, each on its own task, when matching rows are
    /// filtered and read back.
    pub hydrate_concurrency: NonZeroUsize,
    /// Rows per output batch when no data file is read.
    pub output_batch_rows: NonZeroUsize,
    /// Data files whose column statistics a `text_match` loads at the same time, to skip
    /// files whose statistics fail the query's filters.
    pub file_statistics_concurrency: NonZeroUsize,
    /// When and how a run uploads in parts.
    pub multipart: MultipartUpload,
    /// Data-file rows per run that a publication stages. Bounds the memory one run takes to
    /// encode, and lets the runs of a large write encode in parallel. A file is never split.
    pub run_target_rows: NonZeroUsize,
    /// Runs a publication encodes and uploads at the same time, at most the available
    /// parallelism.
    pub run_max_parallel: NonZeroUsize,
}

impl Default for NativeTextSearchConfig {
    fn default() -> Self {
        Self {
            text_search: TextSearchConfig::default(),
            hydrate_concurrency: nonzero(8),
            output_batch_rows: nonzero(8192),
            file_statistics_concurrency: nonzero(16),
            multipart: MultipartUpload::default(),
            run_target_rows: nonzero(1_000_000),
            run_max_parallel: nonzero(8),
        }
    }
}

/// Multipart upload sizes for index runs. A part is never larger than the threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultipartUpload {
    threshold_bytes: NonZeroUsize,
    part_bytes: NonZeroUsize,
}

/// A multipart part size that is larger than its threshold.
#[derive(Debug, snafu::Snafu)]
#[snafu(display(
    "Multipart part size {part_bytes} bytes is larger than the multipart threshold {threshold_bytes} bytes"
))]
pub struct PartLargerThanThreshold {
    part_bytes: usize,
    threshold_bytes: usize,
}

impl MultipartUpload {
    /// Runs larger than `threshold_bytes` upload in parts of `part_bytes`.
    ///
    /// # Errors
    /// Returns an error if `part_bytes` is larger than `threshold_bytes`.
    pub fn new(
        threshold_bytes: NonZeroUsize,
        part_bytes: NonZeroUsize,
    ) -> Result<Self, PartLargerThanThreshold> {
        if part_bytes > threshold_bytes {
            return Err(PartLargerThanThreshold {
                part_bytes: part_bytes.get(),
                threshold_bytes: threshold_bytes.get(),
            });
        }
        Ok(Self {
            threshold_bytes,
            part_bytes,
        })
    }

    /// Runs larger than this upload in parts.
    #[must_use]
    pub fn threshold_bytes(self) -> NonZeroUsize {
        self.threshold_bytes
    }

    /// Part size of a multipart run upload.
    #[must_use]
    pub fn part_bytes(self) -> NonZeroUsize {
        self.part_bytes
    }
}

impl Default for MultipartUpload {
    fn default() -> Self {
        Self {
            threshold_bytes: nonzero(64 << 20),
            part_bytes: nonzero(32 << 20),
        }
    }
}

const STANDARD_ANALYZER_ID: &str = "tantivy-simple-lowercase-v1";

impl FullTextWrite {
    /// Index text with the shared default analyzer.
    #[must_use]
    pub fn for_local_search(column: String) -> Self {
        Self::for_local_search_with_analyzer(column, Analyzer::default())
    }

    /// Index text with a built-in analyzer and store its identity with the runs.
    #[must_use]
    pub fn for_local_search_with_analyzer(column: String, analyzer: Analyzer) -> Self {
        thread_local! {
            // Keep each analyzer's token buffers on the thread that indexes the rows.
            static ENGLISH: RefCell<TextAnalyzer> = RefCell::new(Analyzer::English.build());
            static STANDARD: RefCell<TextAnalyzer> = RefCell::new(Analyzer::Standard.build());
            static ASCII: RefCell<TextAnalyzer> = RefCell::new(Analyzer::Ascii.build());
        }
        let local = match analyzer {
            Analyzer::English => &ENGLISH,
            Analyzer::Standard => &STANDARD,
            Analyzer::Ascii => &ASCII,
        };
        // Standard must keep its stored identity so existing runs still match.
        let analyzer_id = if analyzer == Analyzer::Standard {
            STANDARD_ANALYZER_ID
        } else {
            analyzer.name()
        };
        let mut config = Self::new(column, analyzer_id.to_owned(), move |text, emit| {
            local.with_borrow_mut(|analyzer| {
                let mut tokens = analyzer.token_stream(text);
                while tokens.advance() {
                    let token = tokens.token();
                    emit(&token.text, token.position as u64)?;
                }
                Ok(())
            })
        });
        config.local_analyzer = Some(analyzer);
        config
    }

    /// Describe the indexed column and the analyzer used for every row.
    ///
    /// An analyzer emits each normalized term and its row-relative position.
    /// It must stop and propagate an error from the emitter.
    pub fn new(
        column: String,
        analyzer_id: String,
        analyze: impl Fn(&str, &mut EmitToken<'_>) -> Result<(), String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            column,
            local_analyzer: (analyzer_id == STANDARD_ANALYZER_ID).then_some(Analyzer::Standard),
            analyzer_id,
            analyze: Arc::new(analyze),
            search: NativeTextSearchConfig::default(),
        }
    }

    /// Replace the default tuning of index uploads and native searches.
    #[must_use]
    pub fn with_search_config(mut self, search: NativeTextSearchConfig) -> Self {
        self.search = search;
        self
    }

    pub(crate) fn search_config(&self) -> NativeTextSearchConfig {
        self.search
    }

    pub(crate) fn local_analyzer(&self) -> Option<Analyzer> {
        self.local_analyzer
    }

    pub(crate) fn validate(
        &self,
        schema: &arrow_schema::Schema,
    ) -> crate::catalog::CatalogResult<()> {
        if self.analyzer_id.is_empty()
            || !schema.field_with_name(&self.column).is_ok_and(|field| {
                matches!(
                    field.data_type(),
                    arrow_schema::DataType::Utf8
                        | arrow_schema::DataType::LargeUtf8
                        | arrow_schema::DataType::Utf8View
                )
            })
        {
            return Err(crate::CatalogError::InvalidOperationNoSource {
                message: format!(
                    "Full-text indexing requires a UTF-8 column '{}' and an analyzer identity",
                    self.column
                ),
            });
        }
        Ok(())
    }

    pub(crate) fn column(&self) -> FullTextColumn<'_> {
        FullTextColumn {
            name: &self.column,
            analyzer: &self.analyzer_id,
        }
    }

    /// `early` is where a large file's run goes as soon as the file is staged, when its
    /// final key is its name; `None` keeps every file's rows until the publication.
    pub(crate) fn observer(
        self: &Arc<Self>,
        snapshot: String,
        files: Arc<UncommittedFiles>,
        pool: &Arc<dyn MemoryPool>,
        early: Option<EarlyRuns>,
    ) -> Arc<WriteObserver> {
        Arc::new(WriteObserver {
            config: Arc::clone(self),
            snapshot,
            files,
            pool: Arc::clone(pool),
            pending: Mutex::default(),
            staged: Mutex::default(),
            early,
        })
    }
}

pub(crate) fn validate_storage(
    catalog: &dyn crate::MetadataCatalog,
    path: &str,
    has_store: bool,
    memory_mode: bool,
) -> crate::catalog::CatalogResult<()> {
    if !has_store
        || !crate::metastore_layout::is_object_native_data_path(path)
        || memory_mode
        || !catalog
            .as_any()
            .is::<crate::metastore::object_native::ObjectNativeCatalog>()
    {
        return Err(crate::CatalogError::InvalidOperationNoSource {
            message: "Full-text run writing requires object-native file storage".to_owned(),
        });
    }
    Ok(())
}

/// Why written files got no full-text run. Kept apart from other failures, a refused
/// reservation still reads as running out of memory where the write or compaction reports it.
#[derive(Debug, Clone)]
pub(crate) enum FullTextError {
    /// The memory pool refused a reservation.
    OutOfMemory(String),
    Failed(String),
}

impl FullTextError {
    /// The error of a reservation the memory pool did not grant.
    fn from_reservation(error: &DataFusionError) -> Self {
        match error.find_root() {
            DataFusionError::ResourcesExhausted(message) => Self::OutOfMemory(message.clone()),
            error => Self::Failed(error.to_string()),
        }
    }

    /// The same failure with `context` before its message.
    fn context(self, context: &str) -> Self {
        match self {
            Self::OutOfMemory(message) => Self::OutOfMemory(format!("{context}: {message}")),
            Self::Failed(message) => Self::Failed(format!("{context}: {message}")),
        }
    }

    /// The failure as an error of the table named `table`.
    pub(crate) fn into_table_error(self, table: &str) -> crate::provider::Error {
        match self {
            Self::OutOfMemory(message) => crate::provider::Error::DataFusion {
                source: DataFusionError::ResourcesExhausted(format!(
                    "Index the text of table '{table}': {message}"
                )),
            },
            Self::Failed(message) => crate::provider::Error::Internal {
                table: table.to_owned(),
                message,
            },
        }
    }
}

impl From<String> for FullTextError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

pub(crate) type Observed = Result<Arc<ObservedFile>, FullTextError>;

/// One file being written: its analysis so far, or the error that stopped it.
type PendingSlot = Arc<Mutex<Result<PendingFile, FullTextError>>>;

/// A file being written: its rows so far, analyzed as they are written. No raw column
/// values are kept until the publication encodes its runs.
struct PendingFile {
    builder: FileBuilder,
    memory: MemoryReservation,
}

impl PendingFile {
    fn new(pool: &Arc<dyn MemoryPool>) -> Self {
        Self {
            builder: FileBuilder::default(),
            memory: MemoryConsumer::new("CayenneFullTextWrite").register(pool),
        }
    }

    /// Analyze `column`'s rows into the builder, and size the reservation to the builder.
    fn analyze(&mut self, config: &FullTextWrite, column: &ArrayRef) -> Result<(), FullTextError> {
        for row in 0..column.len() {
            let text = string_at(column, row)?;
            if !text.is_empty() {
                let builder = &mut self.builder;
                (config.analyze)(text, &mut |term, position| {
                    builder
                        .add_token(term, position)
                        .map_err(|error| error.to_string())
                })?;
            }
            self.builder
                .end_row(text.len() as u64)
                .map_err(|error| error.to_string())?;
        }
        self.memory
            .try_resize(self.builder.approx_bytes())
            .map_err(|error| FullTextError::from_reservation(&error))
    }
}

/// Where a write uploads a large file's run as soon as the file is staged, so a large write
/// holds the analyzed rows of only the files being written and encoded, not of every file
/// until it publishes. Only for files whose final key is their name (a flat table), so the
/// run names the file as the publication would.
#[derive(Clone)]
pub(crate) struct EarlyRuns {
    pub(crate) store: Arc<dyn object_store::ObjectStore>,
    /// The table's directory: runs go under it, as the publication puts them.
    pub(crate) prefix: Path,
    pub(crate) table_id: String,
    pub(crate) runtime: tokio::runtime::Handle,
}

/// The outcome of a file's early run upload. It can be awaited more than once, so a retried
/// publication gets the same record without uploading again.
pub(crate) type RunUpload = Shared<BoxFuture<'static, Result<IndexRunRecord, FullTextError>>>;

/// A written file, as the publication finds it.
pub(crate) struct ObservedFile {
    rows: u64,
    content: ObservedContent,
}

/// What the publication encodes or awaits for a written file.
pub(crate) enum ObservedContent {
    /// The analyzed rows, for the publication to put in a run with other small files. They
    /// are only read, so a retried publication encodes them again.
    Rows {
        builder: FileBuilder,
        _memory: MemoryReservation,
    },
    /// The file's own run, encoded and uploaded under the file's name (see [`EarlyRuns`]).
    /// The analyzed rows are dropped once encoded.
    Run {
        key: String,
        upload: RunUpload,
        abort: tokio::task::AbortHandle,
    },
}

impl Drop for ObservedFile {
    fn drop(&mut self) {
        // A write that does not publish leaves its early runs unnamed: stop any still running.
        if let ObservedContent::Run { abort, .. } = &self.content {
            abort.abort();
        }
    }
}

impl fmt::Debug for ObservedFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObservedFile")
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl ObservedFile {
    /// Physical rows captured for the file.
    pub(crate) fn row_count(&self) -> usize {
        usize::try_from(self.rows).unwrap_or(usize::MAX)
    }

    pub(crate) fn content(&self) -> &ObservedContent {
        &self.content
    }
}

pub(crate) struct WriteObserver {
    config: Arc<FullTextWrite>,
    snapshot: String,
    files: Arc<UncommittedFiles>,
    pool: Arc<dyn MemoryPool>,
    /// Files being written. Each has its own lock, so files written in parallel are analyzed
    /// in parallel.
    pending: Mutex<HashMap<String, PendingSlot>>,
    /// Files staged and not yet reported written, with what was captured for them.
    staged: Mutex<HashMap<String, Observed>>,
    early: Option<EarlyRuns>,
}

impl fmt::Debug for WriteObserver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FullTextWriteObserver")
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

impl vortex_datafusion::VortexWriteObserver for WriteObserver {
    fn batch_written(&self, path: &Path, first: u64, batch: &RecordBatch) {
        let Some(name) = path.filename() else {
            return;
        };
        let entry = Arc::clone(
            self.pending
                .lock()
                .entry(name.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(Ok(PendingFile::new(&self.pool))))),
        );
        let mut capture = entry.lock();
        let Ok(file) = capture.as_mut() else {
            return;
        };
        if file.builder.row_count() != first {
            *capture = Err(format!("Invalid physical row offset for '{name}'").into());
            return;
        }
        let Some(column) = batch.column_by_name(&self.config.column) else {
            *capture = Err(format!(
                "Missing full-text column '{}' in '{name}'",
                self.config.column
            )
            .into());
            return;
        };
        if let Err(error) = file.analyze(&self.config, column) {
            *capture = Err(error.context(&format!("Analyze full-text rows of '{name}'")));
        }
    }

    fn file_written(
        &self,
        path: &Path,
        _size: u64,
        footer: &vortex::file::Footer,
        _partition: Option<&[datafusion::scalar::ScalarValue]>,
        _digest: Option<u128>,
        _e_tag: Option<&str>,
    ) {
        let Some(name) = path.filename() else {
            return;
        };
        let staged = self.staged.lock().remove(name);
        let captured = match staged {
            Some(captured) => captured,
            None => self.observe(name, footer),
        };
        self.files.note_full_text(&self.snapshot, name, captured);
    }

    /// Finish the file's rows as soon as it is staged, so a large write starts its early
    /// runs (and frees their rows) file by file, not when the write returns.
    fn file_staged(&self, path: &Path, footer: &vortex::file::Footer) {
        let Some(name) = path.filename() else {
            return;
        };
        let captured = self.observe(name, footer);
        self.staged.lock().insert(name.to_owned(), captured);
    }
}

impl WriteObserver {
    /// The rows captured for the closed file `name`, checked against its footer. A file with
    /// at least `run_target_rows` rows starts its early run when the write has
    /// [`EarlyRuns`]: the publication would put it in a run alone, or with a few small files.
    fn observe(&self, name: &str, footer: &vortex::file::Footer) -> Observed {
        let entry = self.pending.lock().remove(name);
        let captured = match entry {
            Some(entry) => std::mem::replace(&mut *entry.lock(), Err(String::new().into())),
            None => Ok(PendingFile::new(&self.pool)),
        };
        let file = captured?;
        let rows = file.builder.row_count();
        if rows != footer.row_count() {
            return Err(format!(
                "Captured {rows} full-text rows for '{name}', expected {}",
                footer.row_count()
            )
            .into());
        }
        let min_rows = self.config.search.run_target_rows.get() as u64;
        let content = match &self.early {
            Some(early) if rows >= min_rows => early.spawn(&self.config, name, file, &self.pool),
            _ => ObservedContent::Rows {
                builder: file.builder,
                _memory: file.memory,
            },
        };
        Ok(Arc::new(ObservedFile { rows, content }))
    }
}

impl EarlyRuns {
    /// Encode (on rayon) and upload `file`'s run under its final key `name`. The task holds
    /// the file's analyzed rows and their reservation only until they are encoded.
    fn spawn(
        &self,
        config: &Arc<FullTextWrite>,
        name: &str,
        file: PendingFile,
        pool: &Arc<dyn MemoryPool>,
    ) -> ObservedContent {
        let early = self.clone();
        let config = Arc::clone(config);
        let pool = Arc::clone(pool);
        let key = name.to_owned();
        let name = key.clone();
        let task = self.runtime.spawn(async move {
            let (send, receive) = tokio::sync::oneshot::channel();
            rayon::spawn(move || {
                let PendingFile { builder, memory } = file;
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    encode_builders([(name.as_str(), &builder)], &pool)
                }))
                .unwrap_or_else(|_| {
                    Err("Full-text index encoding task panicked".to_owned().into())
                });
                drop(builder);
                drop(memory);
                let _ = send.send(result);
            });
            let (run, run_memory) = receive.await.map_err(|error| {
                format!("Full-text index encoding task did not finish: {error}")
            })??;
            let record = index_run_record(&early.table_id, &config.column(), &run);
            let path = object_path(&early.prefix, &record);
            upload(&early.store, &path, run.bytes, config.search.multipart)
                .await
                .map_err(|error| format!("Failed to write a full-text run: {error}"))?;
            drop(run_memory);
            Ok::<_, FullTextError>(record)
        });
        let abort = task.abort_handle();
        let upload: BoxFuture<'static, Result<IndexRunRecord, FullTextError>> =
            Box::pin(async move {
                task.await
                    .map_err(|error| format!("Full-text index run task did not finish: {error}"))?
            });
        ObservedContent::Run {
            key,
            upload: upload.shared(),
            abort,
        }
    }
}

/// Encode the analyzed rows of `files`, under their final keys, into one run. Every file must
/// still hold its rows ([`ObservedContent::Rows`]). The rows are only read, so a retried
/// publication can encode them again.
pub(crate) fn encode_observed(
    files: &[(String, Arc<ObservedFile>)],
    memory: MemoryReservation,
) -> Result<(EncodedRun, MemoryReservation), FullTextError> {
    let builders = observed_builders(files)?;
    let run = cayenne_text_search::encode_files(builders).map_err(|error| error.to_string())?;
    Ok((run, memory))
}

fn observed_builders(
    files: &[(String, Arc<ObservedFile>)],
) -> Result<Vec<(&str, &FileBuilder)>, FullTextError> {
    files
        .iter()
        .map(|(name, file)| match &file.content {
            ObservedContent::Rows { builder, .. } => Ok((name.as_str(), builder)),
            ObservedContent::Run { .. } => Err(format!(
                "Full-text rows of '{name}' are in their own run already"
            )),
        })
        .collect::<Result<Vec<_>, String>>()
        .map_err(Into::into)
}

/// Reserve the encoded form of a group while its analyzed rows still occupy the pool.
/// The reservation moves through encoding and is released only after upload.
pub(crate) fn reserve_observed(
    files: &[(String, Arc<ObservedFile>)],
    pool: &Arc<dyn MemoryPool>,
) -> Result<MemoryReservation, FullTextError> {
    let builders = observed_builders(files)?;
    let bytes = estimated_run_bytes(builders.iter().map(|(_, builder)| *builder))?;
    let memory = MemoryConsumer::new("CayenneFullTextRun").register(pool);
    memory
        .try_grow(bytes)
        .map_err(|error| FullTextError::from_reservation(&error))?;
    Ok(memory)
}

fn estimated_run_bytes<'a>(
    builders: impl IntoIterator<Item = &'a FileBuilder>,
) -> Result<usize, FullTextError> {
    builders.into_iter().try_fold(0_usize, |bytes, builder| {
        bytes.checked_add(builder.approx_bytes()).ok_or_else(|| {
            FullTextError::OutOfMemory(
                "Full-text run memory estimate exceeds addressable memory".to_owned(),
            )
        })
    })
}

/// Encode analyzed rows, each under its file's final key, into one run.
fn encode_builders<'a>(
    files: impl IntoIterator<Item = (&'a str, &'a FileBuilder)> + Clone,
    pool: &Arc<dyn MemoryPool>,
) -> Result<(EncodedRun, MemoryReservation), FullTextError> {
    let memory = MemoryConsumer::new("CayenneFullTextRun").register(pool);
    // The encoded run is about the size of its builders.
    memory
        .try_grow(estimated_run_bytes(
            files.clone().into_iter().map(|(_, builder)| builder),
        )?)
        .map_err(|error| FullTextError::from_reservation(&error))?;
    let run = cayenne_text_search::encode_files(files).map_err(|error| error.to_string())?;
    Ok((run, memory))
}

fn string_at(array: &ArrayRef, row: usize) -> Result<&str, String> {
    if array.is_null(row) {
        return Ok("");
    }
    let array = array.as_any();
    if let Some(values) = array.downcast_ref::<StringViewArray>() {
        return Ok(values.value(row));
    }
    if let Some(values) = array.downcast_ref::<StringArray>() {
        return Ok(values.value(row));
    }
    if let Some(values) = array.downcast_ref::<LargeStringArray>() {
        return Ok(values.value(row));
    }
    Err("Full-text index requires a UTF-8 column".to_owned())
}

pub(crate) async fn upload(
    store: &Arc<dyn object_store::ObjectStore>,
    path: &Path,
    bytes: Vec<u8>,
    multipart: MultipartUpload,
) -> object_store::Result<()> {
    use object_store::{ObjectStoreExt, PutMode, PutOptions, WriteMultipart};

    let bytes = bytes::Bytes::from(bytes);
    if bytes.len() > multipart.threshold_bytes().get() {
        // A run's name is the hash of its bytes, so writing over an existing object writes
        // the same bytes: a large run needs no create-only condition, which multipart
        // uploads do not support.
        let mut upload = WriteMultipart::new_with_chunk_size(
            store.put_multipart(path).await?,
            multipart.part_bytes().get(),
        );
        upload.put(bytes);
        upload.finish().await?;
        return Ok(());
    }
    match store
        .put_opts(
            path,
            bytes.clone().into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. })
            if store.get(path).await?.bytes().await? == bytes =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

/// Create the metastore record for an uploaded full-text run.
#[must_use]
pub fn index_run_record(
    table_id: &str,
    column: &FullTextColumn<'_>,
    run: &EncodedRun,
) -> IndexRunRecord {
    IndexRunRecord {
        table_id: table_id.to_owned(),
        index_key: column.index_key(),
        run_name: run.run_name(),
        row_count: run.row_count,
        size_bytes: run.bytes.len() as u64,
    }
}

/// Object-store path of a full-text run under a table's storage root.
#[must_use]
pub fn object_path(table_root: &Path, record: &IndexRunRecord) -> Path {
    cayenne_text_search::object_path(table_root, &record.index_key, &record.run_name)
}

/// Whether a metastore row belongs to the reserved full-text index namespace.
pub(crate) fn owns_index_key(key: &str) -> bool {
    key.starts_with("fts-")
}

#[cfg(test)]
mod tests {
    use cayenne_text_search::{IndexedFile, IndexedRow, encode_run};

    use super::*;

    #[test]
    fn multipart_part_cannot_exceed_threshold() {
        let default = MultipartUpload::default();
        assert!(default.part_bytes() <= default.threshold_bytes());
        assert_eq!(
            MultipartUpload::new(nonzero(10), nonzero(10)).ok(),
            Some(MultipartUpload {
                threshold_bytes: nonzero(10),
                part_bytes: nonzero(10),
            })
        );
        assert!(matches!(
            MultipartUpload::new(nonzero(10), nonzero(11)),
            Err(PartLargerThanThreshold {
                part_bytes: 11,
                threshold_bytes: 10,
            })
        ));
    }

    #[test]
    fn metastore_record_names_the_encoded_run() {
        let column = FullTextColumn {
            name: "body",
            analyzer: "example-analyzer-v1",
        };
        let run = encode_run(&[IndexedFile {
            name: "a.vortex",
            rows: &[IndexedRow {
                byte_len: 0,
                tokens: &[],
            }],
        }])
        .expect("encode one null physical row");
        let key = column.index_key();
        let run_name = run.run_name();
        let record = index_run_record("table-id", &column, &run);
        assert_eq!(
            record,
            IndexRunRecord {
                table_id: "table-id".to_owned(),
                index_key: key.clone(),
                run_name: run_name.clone(),
                row_count: 1,
                size_bytes: u64::try_from(run.bytes.len()).expect("a run's length fits in u64"),
            }
        );
        assert_eq!(
            object_path(&Path::from("table-id"), &record).as_ref(),
            format!("table-id/_fts_index/{key}/{run_name}"),
        );
    }

    fn analyzed(config: &FullTextWrite, pool: &Arc<dyn MemoryPool>, rows: &[&str]) -> PendingFile {
        let mut file = PendingFile::new(pool);
        let column: ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
        file.analyze(config, &column).expect("analyze rows");
        file
    }

    /// A file's early run is the run the publication builds for that file alone, uploaded
    /// where the publication puts it, and it releases the file's memory.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_early_run_is_the_publication_run_of_its_file() {
        use object_store::ObjectStoreExt as _;

        let config = Arc::new(FullTextWrite::for_local_search("body".to_owned()));
        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let rows = ["red fox", "", "blue fox jumps"];
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let early = EarlyRuns {
            store: Arc::clone(&store),
            prefix: Path::from("table-id"),
            table_id: "table-id".to_owned(),
            runtime: tokio::runtime::Handle::current(),
        };
        let ObservedContent::Run { key, upload, .. } = early.spawn(
            &config,
            "w_1.vortex",
            analyzed(&config, &pool, &rows),
            &pool,
        ) else {
            panic!("an early run");
        };
        assert_eq!(key, "w_1.vortex");
        let record = upload.clone().await.expect("early run uploads");
        // A retried publication awaits the same upload again.
        assert_eq!(upload.await.expect("the same upload"), record);

        let file = analyzed(&config, &pool, &rows);
        let (run, run_memory) =
            encode_builders([("w_1.vortex", &file.builder)], &pool).expect("encode the run");
        assert_eq!(record, index_run_record("table-id", &config.column(), &run));
        let uploaded = store
            .get(&object_path(&Path::from("table-id"), &record))
            .await
            .expect("early run is uploaded")
            .bytes()
            .await
            .expect("read early run");
        assert_eq!(uploaded.as_ref(), run.bytes.as_slice());
        // The early task released the file's reservation and its run's.
        drop(run_memory);
        drop(file);
        assert_eq!(pool.reserved(), 0);
    }

    /// Each run fits beside the analyzed files, while two run reservations do not.
    /// The uploaded runs must still cover the files in their original order.
    #[tokio::test(flavor = "multi_thread")]
    async fn grouped_runs_wait_for_memory_held_by_another_upload() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use object_store::ObjectStoreExt as _;

        let config = Arc::new(FullTextWrite::for_local_search("body".to_owned()));
        let rows: Vec<String> = (0..64).map(|row| format!("word{row:03}")).collect();
        let text: Vec<&str> = rows.iter().map(String::as_str).collect();
        let sizing_pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let run_bytes = analyzed(&config, &sizing_pool, &text)
            .builder
            .approx_bytes();
        let pool_bytes = run_bytes * 4 + run_bytes / 2;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_bytes));
        let groups: Vec<_> = (0..3)
            .map(|index| {
                let PendingFile { builder, memory } = analyzed(&config, &pool, &text);
                vec![(
                    format!("file{index}.vortex"),
                    Arc::new(ObservedFile {
                        rows: 64,
                        content: ObservedContent::Rows {
                            builder,
                            _memory: memory,
                        },
                    }),
                )]
            })
            .collect();
        let held: Vec<_> = groups
            .iter()
            .flat_map(|group| group.iter().map(|(_, observed)| Arc::clone(observed)))
            .collect();
        assert_eq!(
            pool.reserved(),
            run_bytes * 3,
            "all three analyzed files hold their reservations"
        );

        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let read_store = Arc::clone(&store);
        let upload_pool = Arc::clone(&pool);
        let root = Path::from("docs");
        let read_root = root.clone();
        let results = crate::provider::table::admit_full_text_groups(
            groups,
            &pool,
            3,
            "docs",
            move |group, memory| {
                let store = Arc::clone(&store);
                let config = Arc::clone(&config);
                let pool = Arc::clone(&upload_pool);
                let root = root.clone();
                async move {
                    tokio::task::yield_now().await;
                    let files: Vec<_> = group
                        .iter()
                        .map(|(name, observed)| (name.clone(), observed.rows))
                        .collect();
                    let (run, run_memory) =
                        tokio::task::spawn_blocking(move || encode_observed(&group, memory))
                            .await
                            .map_err(|error| crate::provider::Error::Internal {
                                table: "docs".to_owned(),
                                message: format!("Full-text run encoding did not finish: {error}"),
                            })?
                            .map_err(|error| error.into_table_error("docs"))?;
                    let record = index_run_record("docs", &config.column(), &run);
                    upload(
                        &store,
                        &object_path(&root, &record),
                        run.bytes,
                        config.search_config().multipart,
                    )
                    .await
                    .map_err(|source| crate::provider::Error::ObjectStore {
                        operation: "write a full-text run",
                        table: "docs".to_owned(),
                        source,
                    })?;
                    assert_eq!(
                        pool.reserved(),
                        run_bytes * 4,
                        "the encoded run stays reserved through its upload"
                    );
                    drop(run_memory);
                    Ok::<_, crate::provider::Error>((record, files))
                }
            },
        )
        .await
        .expect("all three runs fit when admitted in turn");

        assert_eq!(results.len(), 3);
        for (index, (record, files)) in results.into_iter().enumerate() {
            assert_eq!(files, vec![(format!("file{index}.vortex"), 64)]);
            assert_eq!(record.row_count, 64);
            let bytes = read_store
                .get(&object_path(&read_root, &record))
                .await
                .expect("read the uploaded run")
                .bytes()
                .await
                .expect("read the run bytes");
            assert_eq!(
                record.size_bytes,
                u64::try_from(bytes.len()).expect("run size fits in u64")
            );
        }
        assert_eq!(
            pool.reserved(),
            run_bytes * 3,
            "publication still holds the analyzed files"
        );
        drop(held);
        assert_eq!(pool.reserved(), 0, "uploads release every reservation");
    }
}
