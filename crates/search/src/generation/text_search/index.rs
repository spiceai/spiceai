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

use std::cmp::min;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    any::Any,
    collections::{HashMap, HashSet},
    sync::Arc,
};

use arrow::{
    array::{ArrayRef, BooleanArray, RecordBatch},
    compute::filter_record_batch,
    datatypes::DataType,
    error::ArrowError,
    row::{RowConverter, SortField},
};
use arrow_schema::Field;
use async_trait::async_trait;
pub use cayenne_text_search::analyzer::Analyzer;
use datafusion::datasource::{DefaultTableSource, TableProvider};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use snafu::{ResultExt, ensure};
use spice_table::{Index, WriteWindow};
use tantivy::merge_policy::LogMergePolicy;
use tantivy::query::{ConstScorer, EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::schema::{
    DocParsingError, FieldEntry, IndexRecordOption, NumericOptions, Schema, SchemaBuilder,
    TextFieldIndexing, TextOptions, Type,
};
use tantivy::{DocId, DocSet, Score, SegmentReader, TERMINATED, TantivyDocument, TantivyError};
use tantivy_datafusion_filter::{
    array_to_terms, is_tokenized, set_document_values, text_tokenizer,
};
use tokio::sync::Mutex;

use crate::aggregation::write_to_json_string;
use crate::generation::text_search::query::FullTextSearchQuery;
use crate::generation::text_search::util::{with_json_subset_column, without_columns};
use crate::generation::text_search::{
    FailedToInsertDataIntoIndexSnafu, FullTextSearchFieldIndex, IndexCreationSnafu,
    InvalidIndexingSnafu, PersistedIndexColumnChangedSnafu, PersistedIndexMissingColumnsSnafu,
    TextSearchIndexingSnafu,
};
use crate::generation::util::get_primary_keys;
use crate::index::SearchIndex;

/// The heap budget for the [`tantivy::IndexWriter`] (150 MiB).
/// A larger budget reduces the number of segment flushes and subsequent merges,
/// significantly improving bulk-indexing throughput.
pub static MEMORY_BUDGET_FOR_INDEX_WRITER: usize = 150 * 1024 * 1024;
pub static INDEX_UNIQUE_FIELD_NAME: &str = "__spice.unique_field";

/// Whether primary-key deletion needs the derived `INDEX_UNIQUE_FIELD_NAME` addressing field
/// rather than an exact-match term on the primary key column(s) directly.
///
/// This is true whenever a primary key column's own tantivy field is tokenized: a single
/// primary key column that also appears in `search_fields` is indexed as `TEXT`, not `STRING`
/// (see `create_tantivy_schema`), so a delete term built from its raw, untokenized value would
/// never match the tokenized postings actually written for it.
fn needs_unique_field(primary_key: &[String], search_fields: &[String]) -> bool {
    primary_key.len() > 1 || primary_key.iter().any(|p| search_fields.contains(p))
}

/// Whether `field` is a fast integer that `create_tantivy_schema` added as a stored column rather
/// than as a primary key. Reads the field order of the schema the index was created with, because
/// the configured primary key can change while the index directory is kept.
pub(super) fn is_fast_metadata_integer(schema: &Schema, field: tantivy::schema::Field) -> bool {
    let entry = schema.get_field_entry(field);
    matches!(entry.field_type().value_type(), Type::I64 | Type::U64)
        && entry.is_stored()
        && entry.is_indexed()
        && entry.is_fast()
        && schema
            .fields()
            .take_while(|(other, _)| *other != field)
            .any(|(_, other)| is_tokenized(other.field_type()))
}

/// A [`TextOptions`] for the default English analyzer.
/// The `text_match` in-memory fallback uses these default options.
pub(crate) fn tokenized_text_options() -> TextOptions {
    text_options(Analyzer::default())
}

pub(crate) fn text_options(analyzer: Analyzer) -> TextOptions {
    let tokenizer = match analyzer {
        Analyzer::English => "en_stem",
        Analyzer::Standard | Analyzer::Ascii => analyzer.name(),
    };
    TextOptions::default().set_indexing_options(
        TextFieldIndexing::default()
            .set_index_option(IndexRecordOption::WithFreqsAndPositions)
            .set_tokenizer(tokenizer),
    )
}

/// Registers, on `index`, each analyzer its schema names that Tantivy does not provide.
/// Every [`tantivy::Index`] over such a schema needs them, however it was opened: a field
/// whose tokenizer is not registered can be neither written nor queried.
pub(crate) fn register_analyzers(index: &tantivy::Index) {
    for (_, field) in index.schema().fields() {
        let analyzer = text_tokenizer(field.field_type()).and_then(Analyzer::from_name);
        if let Some(analyzer @ (Analyzer::Standard | Analyzer::Ascii)) = analyzer
            && index.tokenizers().get(analyzer.name()).is_none()
        {
            index
                .tokenizers()
                .register(analyzer.name(), analyzer.build());
        }
    }
}

/// Checks the schema a persisted index was created with against the one the current
/// configuration asks for.
///
/// [`tantivy::Index::open_in_dir`] loads the schema recorded in the index directory and the
/// schema built from the current configuration is discarded, so a configuration change would
/// otherwise take effect nowhere and say nothing: [`TantivyDocument::from_json_object`] drops
/// every column the persisted schema does not declare, and the query parser and the
/// primary-key delete terms are both built from the persisted schema.
///
/// A difference that breaks addressing or filtering — a column the index does not have, a
/// changed value type, an indexed/not-indexed flip, or a tokenized/untokenized flip — is an
/// error naming the directory to delete, because searches and deletes over that column cannot
/// work at all. A difference that only changes text analysis (a different tokenizer, e.g. an
/// index predating a change to the tokenizer the runtime configures) still answers queries
/// consistently with what was indexed, so it warns and continues rather than refusing to load
/// a working index. An explicit analyzer override requires a matching persisted tokenizer.
///
/// A column the persisted schema has and the configuration no longer asks for is left alone:
/// nothing queries it.
fn ensure_persisted_schema_matches(
    path: &Path,
    persisted: &Schema,
    configured: &Schema,
    analyzers: &BTreeMap<String, Analyzer>,
) -> Result<(), super::Error> {
    let path = path.display().to_string();

    let mut missing = Vec::new();
    let mut shared = Vec::new();
    for (_, configured_entry) in configured.fields() {
        match persisted.get_field(configured_entry.name()) {
            Ok(field) => shared.push((persisted.get_field_entry(field), configured_entry)),
            Err(_) => missing.push(configured_entry.name().to_string()),
        }
    }
    ensure!(
        missing.is_empty(),
        PersistedIndexMissingColumnsSnafu {
            path: &path,
            columns: missing,
        }
    );

    for (persisted_entry, configured_entry) in shared {
        ensure!(
            addressing_shape(persisted_entry) == addressing_shape(configured_entry),
            PersistedIndexColumnChangedSnafu {
                path: &path,
                column: configured_entry.name(),
                persisted: describe_indexing(persisted_entry),
                configured: describe_indexing(configured_entry),
            }
        );

        let persisted_tokenizer = text_tokenizer(persisted_entry.field_type());
        let configured_tokenizer = text_tokenizer(configured_entry.field_type());
        if persisted_tokenizer != configured_tokenizer {
            ensure!(
                !analyzers.contains_key(configured_entry.name()),
                PersistedIndexColumnChangedSnafu {
                    path: &path,
                    column: configured_entry.name(),
                    persisted: format!("analyzed with '{}'", persisted_tokenizer.unwrap_or("none")),
                    configured: format!(
                        "analyzed with '{}'",
                        configured_tokenizer.unwrap_or("none")
                    ),
                }
            );
            tracing::warn!(
                "The full text search index at '{path}' indexes column '{}' with the '{}' tokenizer, but '{}' is now configured. Queries stay consistent with what the index holds; delete '{path}' so the index is rebuilt with the configured tokenizer.",
                configured_entry.name(),
                persisted_tokenizer.unwrap_or("none"),
                configured_tokenizer.unwrap_or("none"),
            );
        }
    }

    Ok(())
}

/// The properties a persisted field must share with the configured one for term addressing and
/// filtering to behave as configured. Text analysis (the tokenizer) is deliberately excluded —
/// see [`ensure_persisted_schema_matches`].
fn addressing_shape(entry: &FieldEntry) -> (Type, bool, bool) {
    let field_type = entry.field_type();
    (
        field_type.value_type(),
        field_type.is_indexed(),
        is_tokenized(field_type),
    )
}

/// Describes how a field is indexed, for the error naming a column whose indexing changed.
fn describe_indexing(entry: &FieldEntry) -> String {
    let field_type = entry.field_type();
    let indexing = if !field_type.is_indexed() {
        "not indexed"
    } else if text_tokenizer(field_type).is_none() {
        "indexed"
    } else if is_tokenized(field_type) {
        "tokenized"
    } else {
        "untokenized"
    };
    format!("{:?} ({indexing})", field_type.value_type()).to_lowercase()
}

/// The fraction of a tantivy segment's documents that may be superseded/deleted, but
/// still physically present, before the segment is rewritten by a merge.
///
/// Tantivy BM25 collection size statistics includes these superseded documents. A merge
/// is the only mechanism to expunge documents. The default, [`LogMergePolicy`], does
/// not merge on deletions, only when the ratio of deleted to collected documents is above a threshold.
///
/// [`MAX_SUPERSEDED_DOCS_RATIO_PER_SEGMENT`] is the ratio to use in [`LogMergePolicy`]/
const MAX_SUPERSEDED_DOCS_RATIO_PER_SEGMENT: f32 = 0.25;

/// The merge policy for the index writer, which differs from tantivy's default only in
/// capping superseded documents per segment — see
/// [`MAX_SUPERSEDED_DOCS_RATIO_PER_SEGMENT`].
fn index_merge_policy() -> LogMergePolicy {
    let mut policy = LogMergePolicy::default();
    policy.set_del_docs_ratio_before_merge(MAX_SUPERSEDED_DOCS_RATIO_PER_SEGMENT);
    policy
}

/// Perform a [`tantivy::IndexWriter::rollback`] and preserve the [`MergePolicy`] from `index_merge_policy`.
///
/// [`tantivy::IndexWriter::rollback`] overwrites any custom [`MergePolicy`] with the default.
fn rollback_writer(writer: &mut tantivy::IndexWriter) -> Result<(), TantivyError> {
    writer.rollback()?;
    writer.set_merge_policy(Box::new(index_merge_policy()));
    Ok(())
}

/// Matches every document with no value in its field: the documents of rows whose single-column
/// key is NULL. A NULL key has no term, so [`tantivy::IndexWriter::delete_term`] cannot address
/// these documents. This query reads the field's norm, the count of values indexed in the field
/// for each document, which is zero for no value, and confirms each document with a zero norm
/// in the document store: a key longer than tantivy's maximum token length is stored but not
/// indexed, so its norm is zero too. Every key field records norms (`STRING` and `INDEXED` both
/// do); for a segment that does not, every document is read from the store. A write window
/// issues the query once, at its commit, and a write outside a window once per batch that
/// holds such a row.
#[derive(Clone, Debug)]
struct DocumentsWithoutKey {
    key_field: tantivy::schema::Field,
}

impl DocumentsWithoutKey {
    /// The documents of `reader`'s segment with no value in the key field, in ascending order.
    fn matching(&self, reader: &SegmentReader) -> Result<Vec<DocId>, TantivyError> {
        // A document already deleted needs no second delete.
        let alive = |doc: DocId| {
            reader
                .alive_bitset()
                .is_none_or(|alive| alive.is_alive(doc))
        };
        let candidates: Vec<DocId> = if reader
            .schema()
            .get_field_entry(self.key_field)
            .has_fieldnorms()
        {
            let norms = reader.get_fieldnorms_reader(self.key_field)?;
            (0..reader.max_doc())
                .filter(|&doc| norms.fieldnorm_id(doc) == 0 && alive(doc))
                .collect()
        } else {
            (0..reader.max_doc()).filter(|&doc| alive(doc)).collect()
        };
        if candidates.is_empty() {
            return Ok(candidates);
        }
        let store = reader.get_store_reader(1)?;
        let mut docs = Vec::with_capacity(candidates.len());
        for doc in candidates {
            if store
                .get::<TantivyDocument>(doc)?
                .get_first(self.key_field)
                .is_none()
            {
                docs.push(doc);
            }
        }
        Ok(docs)
    }
}

impl Query for DocumentsWithoutKey {
    fn weight(&self, _: EnableScoring<'_>) -> Result<Box<dyn Weight>, TantivyError> {
        Ok(Box::new(self.clone()))
    }
}

impl Weight for DocumentsWithoutKey {
    fn scorer(
        &self,
        reader: &SegmentReader,
        boost: Score,
    ) -> Result<Box<dyn Scorer>, TantivyError> {
        Ok(Box::new(ConstScorer::new(
            AscendingDocs {
                docs: self.matching(reader)?,
                cursor: 0,
            },
            boost,
        )))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> Result<Explanation, TantivyError> {
        if self.matching(reader)?.binary_search(&doc).is_ok() {
            Ok(Explanation::new("no value in the key field", 1.0))
        } else {
            Err(TantivyError::InvalidArgument(format!(
                "document {doc} has a value in the key field"
            )))
        }
    }
}

/// Document ids in ascending order, as a [`DocSet`].
struct AscendingDocs {
    docs: Vec<DocId>,
    cursor: usize,
}

impl DocSet for AscendingDocs {
    fn advance(&mut self) -> DocId {
        self.cursor = (self.cursor + 1).min(self.docs.len());
        self.doc()
    }

    fn doc(&self) -> DocId {
        self.docs.get(self.cursor).copied().unwrap_or(TERMINATED)
    }

    fn size_hint(&self) -> u32 {
        u32::try_from(self.docs.len()).unwrap_or(u32::MAX)
    }
}

/// The document of the last row with a NULL single-column key written in an open write window,
/// with the key field it leaves unset. See [`FullTextDatabaseIndex::pending_null_key_doc`].
type PendingNullKeyDoc = Option<(tantivy::schema::Field, TantivyDocument)>;

/// `batches` with only the last row for each primary key, in order: the row an upsert or a
/// CDC change keeps, and the rule the index already follows across writes. A tantivy delete
/// removes only the documents added before it, so two rows for one key in one write would
/// both stay searchable. Batches without every key column are returned unchanged.
fn last_row_per_key(
    batches: &[RecordBatch],
    primary_key: &[String],
) -> Result<Vec<RecordBatch>, ArrowError> {
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let Some(first) = batches.first() else {
        return Ok(Vec::new());
    };
    let key_columns = |batch: &RecordBatch| {
        primary_key
            .iter()
            .map(|name| batch.column_by_name(name).map(Arc::clone))
            .collect::<Option<Vec<ArrayRef>>>()
    };
    let Some(first_keys) = key_columns(first) else {
        return Ok(batches.to_vec());
    };
    if total < 2 || primary_key.is_empty() {
        return Ok(batches.to_vec());
    }
    let converter = RowConverter::new(
        first_keys
            .iter()
            .map(|column| SortField::new(column.data_type().clone()))
            .collect(),
    )?;
    let mut rows = converter.empty_rows(total, 0);
    for batch in batches {
        let Some(keys) = key_columns(batch) else {
            return Ok(batches.to_vec());
        };
        converter.append(&mut rows, &keys)?;
    }

    let mut keep = vec![true; total];
    let mut last_occurrence = HashMap::with_capacity(total);
    for row in 0..total {
        if let Some(earlier) = last_occurrence.insert(rows.row(row), row) {
            keep[earlier] = false;
        }
    }
    if keep.iter().all(|&kept| kept) {
        return Ok(batches.to_vec());
    }

    let mut offset = 0;
    batches
        .iter()
        .map(|batch| {
            let mask = BooleanArray::from(keep[offset..offset + batch.num_rows()].to_vec());
            offset += batch.num_rows();
            filter_record_batch(batch, &mask)
        })
        .collect()
}

#[cfg(test)]
thread_local! {
    /// Set by a test to have the next publication thread refused, as the operating
    /// system refuses one at its thread limit.
    static PUBLISH_THREAD_REFUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn start_publish_thread(hold: impl FnOnce() + Send + 'static) -> std::io::Result<()> {
    #[cfg(test)]
    if PUBLISH_THREAD_REFUSED.with(std::cell::Cell::get) {
        return Err(std::io::Error::other("refused by the test"));
    }
    std::thread::Builder::new()
        .name("full-text-publish".to_string())
        .spawn(hold)
        .map(drop)
}

/// The error of a write whose entries the index could not prepare because the thread
/// that holds them until the table commits could not be started.
fn publish_thread_not_started(source: &std::io::Error) -> DataFusionError {
    DataFusionError::Execution(format!(
        "The full-text index could not start the thread that prepares the write's entries: {source}"
    ))
}

/// Prepares the open window's commit and holds it until the table decides.
///
/// Answers on `prepared` once the commit is prepared, then waits: a message on `decision`
/// commits it and reloads the reader, answering on `published`; a dropped sender means the
/// table did not commit the write, so the window is rolled back. Runs on one thread for the
/// whole wait, because the prepared commit borrows the writer.
fn hold_window_commit(
    writer: &Mutex<tantivy::IndexWriter>,
    pending_null_key_doc: &parking_lot::Mutex<PendingNullKeyDoc>,
    reader: &tantivy::IndexReader,
    prepared: tokio::sync::oneshot::Sender<Result<(), super::Error>>,
    decision: tokio::sync::oneshot::Receiver<()>,
    published: tokio::sync::oneshot::Sender<Result<(), super::Error>>,
) {
    let mut index_writer = writer.blocking_lock();

    // The window's last document for a NULL key replaces the one committed before.
    let pending = pending_null_key_doc.lock().take();
    let staged = (|| {
        if let Some((key_field, doc)) = pending {
            index_writer.delete_query(Box::new(DocumentsWithoutKey { key_field }))?;
            index_writer.add_document(doc)?;
        }
        Ok::<(), TantivyError>(())
    })();
    if let Err(error) = staged.context(FailedToInsertDataIntoIndexSnafu) {
        // The write fails before the table commits it, and `on_write_failed` rolls the window
        // back.
        let _ = prepared.send(Err(error));
        return;
    }

    let commit = match index_writer.prepare_commit() {
        Ok(commit) => commit,
        Err(source) => {
            let _ = prepared.send(Err(source).context(FailedToInsertDataIntoIndexSnafu));
            return;
        }
    };
    // A failed send or a dropped decision both mean nobody will publish this commit: the
    // caller stopped waiting, or the table did not commit the write.
    if prepared.send(Ok(())).is_err() || decision.blocking_recv().is_err() {
        drop(commit);
        if let Err(rb_err) = rollback_writer(&mut index_writer) {
            tracing::error!("Failed to rollback full-text index writer: {rb_err}");
        }
        return;
    }

    let outcome = match commit.commit().context(FailedToInsertDataIntoIndexSnafu) {
        Ok(_) => reader.reload().boxed().context(InvalidIndexingSnafu {
            context: "Full-text index committed, but failed to reload the reader to the latest revision. Queries will be served from the previous revision until the next update.".to_string(),
        }),
        Err(error) => {
            tracing::warn!("Rolling back full-text index writer after failed commit: {error}");
            if let Err(rb_err) = rollback_writer(&mut index_writer) {
                tracing::error!("Failed to rollback full-text index writer: {rb_err}");
            }
            Err(error)
        }
    };
    let _ = published.send(outcome);
}

/// A write window's commit, prepared and held by [`hold_window_commit`] until the table
/// publishes it. Dropping it rolls the window back.
struct PreparedWindowCommit {
    decision: tokio::sync::oneshot::Sender<()>,
    published: tokio::sync::oneshot::Receiver<Result<(), super::Error>>,
    failure: Arc<parking_lot::Mutex<Option<String>>>,
}

#[async_trait]
impl spice_table::PreparedPublication for PreparedWindowCommit {
    fn name(&self) -> &'static str {
        "full_text"
    }

    async fn publish(self: Box<Self>) -> Result<(), spice_table::data_publication_api::BoxError> {
        let Self {
            decision,
            published,
            failure,
        } = *self;
        let outcome = if decision.send(()).is_err() {
            Err(
                "the full-text index stopped holding the entries before the table published them"
                    .to_string(),
            )
        } else {
            match published.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(error.to_string()),
                Err(_) => {
                    Err("the full-text index stopped before it published the entries".to_string())
                }
            }
        };
        outcome.map_err(|cause| {
            failure.lock().get_or_insert_with(|| cause.clone());
            cause.into()
        })
    }
}

#[derive(Clone)]
pub struct FullTextDatabaseIndex {
    pub search_fields: Vec<String>,
    pub primary_key: Vec<String>,
    pub base_table: Arc<dyn TableProvider>,

    pub writer: Arc<Mutex<tantivy::IndexWriter>>,
    pub reader: tantivy::IndexReader,

    /// When `true`, `update_index` stages documents into the tantivy writer
    /// without committing, so a sink-driven full refresh or append commits
    /// **once** for the whole write window, in `on_write_complete`.
    /// `on_write_start` sets it; `on_write_complete`/`on_write_failed` clear it.
    defer_commit: Arc<AtomicBool>,

    /// True when this index is also fed by a change-data-capture or append stream, which
    /// drives `compute_index` outside the sink write lifecycle. Fixed at construction
    /// (see `try_new`'s `stream_attached` parameter) and shared via `Arc` with every handle
    /// `with_new_base` derives from this index, since they all drive the same writer.
    ///
    /// A single [`tantivy::IndexWriter`] stages every pending operation together,
    /// so a commit cannot be scoped to one caller's documents: committing inside a
    /// deferred window would publish a partially-written refresh, and rolling the
    /// window back would discard the stream's documents staged alongside it. A
    /// stream-attached index therefore defers only the windows its stream cannot write
    /// during (see `on_write_start`).
    stream_attached: Arc<AtomicBool>,

    /// The document of the last row with a NULL single-column key that an open write window
    /// wrote, held back until `on_write_complete`. Such a document can only be deleted with
    /// [`DocumentsWithoutKey`], which reads every document's norm, so a window deletes the
    /// earlier ones and adds this one once, at its commit, rather than once per batch. Read and
    /// written only while holding [`Self::writer`]'s lock (lock order: `writer`, then this), and
    /// shared with every handle `with_new_base` derives.
    pending_null_key_doc: Arc<parking_lot::Mutex<PendingNullKeyDoc>>,

    /// Why the open window's entries could not be published with the table's rows, when the
    /// table's flip asked ([`Index::prepare_publish`]) and the commit failed there. The table
    /// cannot fail a write it has committed, so `on_write_complete` reports it. Shared with
    /// every handle `with_new_base` derives.
    window_publish_failure: Arc<parking_lot::Mutex<Option<String>>>,
}

impl std::fmt::Debug for FullTextDatabaseIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FullTextDatabaseIndex")
            .field("base_table", &self.base_table)
            .field("search_fields", &self.search_fields)
            .field("primary_key", &self.primary_key)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Index for FullTextDatabaseIndex {
    async fn prepare_publish(
        &self,
    ) -> Result<Option<Box<dyn spice_table::PreparedPublication>>, DataFusionError> {
        // Outside a window every entry commits as it is written, and a stream-attached index's
        // `Append` window never defers: either way nothing is held back for the table.
        if !self.defer_commit.load(Ordering::Acquire) {
            return Ok(None);
        }
        let (prepared_tx, prepared_rx) = tokio::sync::oneshot::channel();
        let (decision_tx, decision_rx) = tokio::sync::oneshot::channel();
        let (published_tx, published_rx) = tokio::sync::oneshot::channel();
        let writer = Arc::clone(&self.writer);
        let pending_null_key_doc = Arc::clone(&self.pending_null_key_doc);
        let reader = self.reader.clone();
        // The prepared commit borrows the writer, so one thread holds it, with the writer's
        // lock, until the table commits the write or abandons it. That thread is the index's
        // own and not one of the runtime's blocking pool: the table's commit, which this wait
        // is for, runs blocking work on that pool, and would wait for the thread held here.
        let held = start_publish_thread(move || {
            hold_window_commit(
                &writer,
                &pending_null_key_doc,
                &reader,
                prepared_tx,
                decision_rx,
                published_tx,
            );
        });
        if let Err(source) = held {
            return Err(publish_thread_not_started(&source));
        }
        match prepared_rx.await {
            Ok(Ok(())) => Ok(Some(Box::new(PreparedWindowCommit {
                decision: decision_tx,
                published: published_rx,
                failure: Arc::clone(&self.window_publish_failure),
            }))),
            Ok(Err(error)) => Err(DataFusionError::External(Box::new(error))),
            Err(_) => Err(DataFusionError::Execution(
                "The full-text index stopped before it prepared the write's entries".to_string(),
            )),
        }
    }

    fn publication(&self, window: spice_table::WriteWindow) -> spice_table::IndexPublication {
        // A write window stages every document until `on_write_complete` commits it
        // (`test_deferred_commit_defers_visibility_until_write_complete`), except an `Append`
        // window of a stream-attached index, whose stream commits as it writes.
        if window == WriteWindow::Append && self.stream_attached.load(Ordering::Acquire) {
            spice_table::IndexPublication::AsItWrites
        } else {
            spice_table::IndexPublication::AfterInputEnds
        }
    }
    fn name(&self) -> &'static str {
        "full_text"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn required_columns(&self) -> Vec<String> {
        // Return primary key, search fields, and any stored metadata columns
        // present in both the Tantivy schema and the base table, deduplicated.
        let base_schema = self.base_table.schema();
        let mut required_columns = HashSet::new();
        required_columns.extend(self.primary_key.iter().cloned());
        required_columns.extend(self.search_fields.iter().cloned());
        let searcher = self.reader.searcher();
        let tantivy_schema = searcher.schema();
        for (_, entry) in tantivy_schema.fields() {
            let name = entry.name();
            if base_schema.index_of(name).is_ok() {
                required_columns.insert(name.to_string());
            }
        }
        required_columns.into_iter().collect()
    }

    fn primary_key_columns(&self) -> Option<Vec<String>> {
        Some(self.primary_key.clone())
    }

    fn requires_external_sync(&self) -> bool {
        true
    }

    async fn compute_index(
        &self,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, DataFusionError> {
        if let Err(e) = self.update_index(batches.as_slice()).await {
            tracing::error!("Failed to update full text search index: {e}");
            return Err(DataFusionError::External(Box::new(e)));
        }
        Ok(batches)
    }

    async fn delete_by_keys(&self, keys: RecordBatch) -> Result<(), DataFusionError> {
        self.delete_terms_for(&keys)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    async fn truncate(&self) -> Result<(), DataFusionError> {
        self.delete_all()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    fn write_start_failure_is_fatal(&self) -> bool {
        // `on_write_start` rolls the writer back to discard operations an earlier abandoned
        // window left staged. If that rollback fails those stale operations are still in the
        // writer, and continuing would sweep them into this window's commit — publishing
        // index state the write never asked for. The window is also left undeferred, so the
        // deferral this write is written against is not the one in effect.
        true
    }

    fn write_complete_failure_is_fatal(&self) -> bool {
        // Documents are only searchable once the tantivy writer commits them, and
        // staged-but-uncommitted documents are discarded. A finalize that fails to
        // commit therefore drops the write's documents while the underlying rows are
        // already visible, so the write must not report success.
        true
    }

    fn requires_rebuild(&self) -> bool {
        // An in-memory index starts every process empty, and a file-backed one is empty when
        // its directory was not carried over. Either way it holds none of the accelerator's
        // rows until they are replayed through `compute_index` (#14618).
        self.reader.searcher().num_docs() == 0
    }

    fn follows_committed_accelerator(&self) -> bool {
        // Documents live in this process's tantivy store, not in the acceleration the
        // replica already follows. A replica never runs refresh or the change stream, so
        // it has to replay the committed table into this index and again when that table
        // changes.
        true
    }

    fn replica_has_no_stream(&self) {
        // A replica never starts the dataset's change stream, so the index is filled only
        // by replaying the committed acceleration. Clearing this flag lets that replay's
        // `Append` windows defer and commit atomically, which a stream-attached index
        // otherwise refuses because the stream writes outside the window.
        self.stream_attached.store(false, Ordering::Release);
    }

    async fn on_write_start(&self, window: WriteWindow) -> Result<(), DataFusionError> {
        // A stream-attached index never defers an `Append` window: its change/append stream
        // calls `compute_index` outside this lifecycle, and the shared writer cannot commit
        // one caller's documents without also publishing (or, on rollback, discarding) the
        // other's.
        //
        // `ReplaceAll` and `Rebuild` windows defer even for a stream-attached index, because
        // its stream writes nothing while they are open: a `Rebuild` window runs before the
        // stream attaches, and a `ReplaceAll` window (a rebuild after the source lost the
        // history that explains the acceleration, or a partition reload) runs from the change
        // ingress while it does not read the source. A `ReplaceAll` window must clear the
        // index: the source dropped some of its rows without sending their deletes. A caller
        // that opened a `ReplaceAll` window while the stream writes would publish or discard
        // the stream's documents with the window.
        if self.stream_attached.load(Ordering::Acquire) && window == WriteWindow::Append {
            return Ok(());
        }

        // Begin a deferred-commit window: subsequent `compute_index` calls stage
        // documents into the writer without committing until `on_write_complete`.
        //
        // Discard anything staged but never committed first. A previous window that
        // was cancelled or aborted before `on_write_complete`/`on_write_failed` ran
        // can leave uncommitted operations in the writer, and they would otherwise be
        // swept into this window's commit. Taking the writer lock before setting the
        // flag also keeps the reset and the flag store atomic w.r.t. `compute_index`.
        // A rollback failure is fatal for the window: proceeding would let stale
        // operations be swept into this window's commit and publish an incorrect
        // index state, so surface the error and leave `defer_commit` unset (the
        // writer keeps its per-write commit behavior rather than deferring on a
        // writer in an unknown state).
        // The writer operations below (rollback, delete_all_documents) are
        // synchronous tantivy work, so run them off the async runtime thread. The
        // writer lock is taken and the flag stored inside the blocking task, so the
        // reset + clear + flag store stay atomic w.r.t. `compute_index` exactly as
        // before.
        let writer = Arc::clone(&self.writer);
        let defer_commit = Arc::clone(&self.defer_commit);
        let pending_null_key_doc = Arc::clone(&self.pending_null_key_doc);
        let is_replace_all = window == WriteWindow::ReplaceAll;
        // A failure reported by an earlier window belongs to that window.
        self.window_publish_failure.lock().take();
        tokio::task::spawn_blocking(move || -> Result<(), super::Error> {
            let mut index_writer = writer.blocking_lock();
            rollback_writer(&mut index_writer).context(TextSearchIndexingSnafu)?;
            // The abandoned window's held-back document goes with the rest of what it staged.
            pending_null_key_doc.lock().take();

            // A replacing write reproduces the table's whole contents, so every document this
            // index already holds is either re-sent by this window or belongs to a row the source
            // dropped. Stage the clear *inside* the window that is about to open:
            // `delete_all_documents` needs a commit to take effect, so the wipe and the
            // repopulation land in the single `on_write_complete` commit and a searcher never
            // observes an empty index (#12066).
            //
            // Ordering matters. The rollback above discards operations staged by an abandoned
            // window, and it must happen before the clear so it cannot revert it.
            if is_replace_all {
                index_writer
                    .delete_all_documents()
                    .context(TextSearchIndexingSnafu)?;
            }

            defer_commit.store(true, Ordering::Release);
            Ok(())
        })
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    async fn on_write_complete(&self) -> Result<(), DataFusionError> {
        // End the deferred-commit window with a single commit + reader reload for
        // the whole refresh/append. Take the writer lock *before* clearing the flag so
        // no concurrent `compute_index` (e.g. the CDC path) can observe a cleared flag
        // and commit the staged window before it is finalized here; clearing it under
        // the lock also ensures a later CDC write is never stuck deferring. Committing
        // when nothing was staged (e.g. an empty refresh) is a harmless no-op.
        // `commit()` fsyncs the file-backed index and the reader reload remaps
        // segments — both synchronous. Run them off the async runtime thread. The
        // flag is cleared under the writer lock inside the task, preserving the
        // ordering guarantee w.r.t. a concurrent `compute_index`.
        let writer = Arc::clone(&self.writer);
        let defer_commit = Arc::clone(&self.defer_commit);
        let pending_null_key_doc = Arc::clone(&self.pending_null_key_doc);
        let reader = self.reader.clone();
        tokio::task::spawn_blocking(move || -> Result<(), super::Error> {
            let mut index_writer = writer.blocking_lock();
            defer_commit.store(false, Ordering::Release);

            // The window's last document for a NULL key replaces the one committed before.
            let pending = pending_null_key_doc.lock().take();
            let commit_result = (|| {
                if let Some((key_field, doc)) = pending {
                    index_writer.delete_query(Box::new(DocumentsWithoutKey { key_field }))?;
                    index_writer.add_document(doc)?;
                }
                index_writer.commit().map(|_| ())
            })()
            .context(FailedToInsertDataIntoIndexSnafu);
            if let Err(e) = &commit_result {
                tracing::warn!("Rolling back full-text index writer after failed commit: {e}");
                if let Err(rb_err) = rollback_writer(&mut index_writer) {
                    tracing::error!("Failed to rollback full-text index writer: {rb_err}");
                }
            }
            drop(index_writer);
            commit_result?;

            reader
                .reload()
                .boxed()
                .context(InvalidIndexingSnafu {
                    context: "Full-text index committed, but failed to reload the reader to the latest revision. Queries will be served from the previous revision until the next update.".to_string(),
                })
        })
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // The table published the write's rows, but the entries it asked this index to publish
        // with them did not commit and were rolled back: the write must not report success.
        match self.window_publish_failure.lock().take() {
            Some(cause) => Err(DataFusionError::Execution(format!(
                "the write's entries could not be made searchable with its rows: {cause}"
            ))),
            None => Ok(()),
        }
    }

    async fn on_write_failed(&self) -> Result<(), DataFusionError> {
        // Discard everything staged in the current window so a partial refresh is
        // never committed, and reset the flag. Take the writer lock *before* clearing
        // the flag: otherwise a concurrent `compute_index` could observe the cleared
        // flag, acquire the lock first, and commit the staged partial refresh — making
        // a failed write visible to queries.
        // Rollback is synchronous tantivy work; run it off the async runtime
        // thread. The flag is cleared under the writer lock inside the task,
        // preserving the ordering guarantee w.r.t. a concurrent `compute_index`.
        let writer = Arc::clone(&self.writer);
        let defer_commit = Arc::clone(&self.defer_commit);
        let pending_null_key_doc = Arc::clone(&self.pending_null_key_doc);
        // The write failed, so what its window could not publish goes with it.
        self.window_publish_failure.lock().take();
        tokio::task::spawn_blocking(move || -> Result<(), super::Error> {
            let mut index_writer = writer.blocking_lock();
            defer_commit.store(false, Ordering::Release);
            pending_null_key_doc.lock().take();

            // A rollback failure must reach the caller: staged operations that could not
            // be discarded may leak into a later commit and make a partial refresh
            // visible.
            rollback_writer(&mut index_writer).context(TextSearchIndexingSnafu)
        })
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .map_err(|e| DataFusionError::External(Box::new(e)))
    }
}

impl FullTextDatabaseIndex {
    pub fn try_new(
        inner: Arc<dyn TableProvider>,
        search_fields: Vec<String>,
        primary_key_override: Option<Vec<String>>,
        directory: Option<PathBuf>,
        store_field: &[String],
        stream_attached: bool,
    ) -> Result<Self, super::Error> {
        Self::try_new_with_analyzers(
            inner,
            search_fields,
            primary_key_override,
            directory,
            store_field,
            stream_attached,
            &BTreeMap::new(),
        )
    }

    /// Create an index with analyzer overrides for individual search fields.
    pub fn try_new_with_analyzers(
        inner: Arc<dyn TableProvider>,
        search_fields: Vec<String>,
        primary_key_override: Option<Vec<String>>,
        directory: Option<PathBuf>,
        store_field: &[String],
        stream_attached: bool,
        analyzers: &BTreeMap<String, Analyzer>,
    ) -> Result<Self, super::Error> {
        if let Some(missing) = analyzers.keys().find(|name| !search_fields.contains(name)) {
            return Err(super::Error::TextSearchIndexMissingColummn {
                missing: missing.clone(),
                index_columns: search_fields,
            });
        }
        let pks = Self::validate_primary_key(&inner, primary_key_override)?;
        let tantivy_schema = Self::create_tantivy_schema(
            &inner,
            search_fields.as_slice(),
            pks.as_slice(),
            store_field,
            analyzers,
        )?;

        let index = if let Some(path) = directory {
            match tantivy::Index::create_in_dir(&path, tantivy_schema.clone()) {
                Ok(idx) => idx,
                Err(TantivyError::IndexAlreadyExists) => {
                    let persisted = tantivy::index::Index::open_in_dir(&path)
                        .context(TextSearchIndexingSnafu)?;
                    ensure_persisted_schema_matches(
                        &path,
                        &persisted.schema(),
                        &tantivy_schema,
                        analyzers,
                    )?;
                    persisted
                }
                Err(e) => return Err(e).context(TextSearchIndexingSnafu),
            }
        } else {
            tantivy::Index::create_in_ram(tantivy_schema)
        };
        register_analyzers(&index);
        let reader = index.reader().context(TextSearchIndexingSnafu)?;
        let writer = index
            .writer(MEMORY_BUDGET_FOR_INDEX_WRITER)
            .context(IndexCreationSnafu)?;
        writer.set_merge_policy(Box::new(index_merge_policy()));

        Ok(Self {
            base_table: inner,
            search_fields,
            writer: Arc::new(Mutex::new(writer)),
            primary_key: pks,
            reader,
            defer_commit: Arc::new(AtomicBool::new(false)),
            stream_attached: Arc::new(AtomicBool::new(stream_attached)),
            pending_null_key_doc: Arc::new(parking_lot::Mutex::new(None)),
            window_publish_failure: Arc::new(parking_lot::Mutex::new(None)),
        })
    }

    fn validate_primary_key(
        inner: &Arc<dyn TableProvider>,
        primary_key_override: Option<Vec<String>>,
    ) -> Result<Vec<String>, super::Error> {
        // Use 'primary_key_override', fallback to underlying in table.
        let pks = match (primary_key_override, get_primary_keys(inner)) {
            // LHS takes precedence.
            (Some(pks), _) | (_, Ok(pks)) if !pks.is_empty() => pks,
            (_, Err(e)) => {
                return Err(super::Error::FailedToRetrievePrimaryKey { source: e });
            }
            _ => return Err(super::Error::NoPrimaryKey),
        };

        // INDEX_UNIQUE_FIELD_NAME is a reserved field name.
        if pks.contains(&INDEX_UNIQUE_FIELD_NAME.to_string()) {
            return Err(super::Error::PrimaryKeyInvalidName {
                column: INDEX_UNIQUE_FIELD_NAME.to_string(),
            });
        }
        Ok(pks)
    }

    pub fn full_text_search_field_index(
        &self,
        search_field: &str,
    ) -> Result<FullTextSearchFieldIndex, super::Error> {
        let mut search_index = FullTextSearchFieldIndex::try_new(
            self.reader.clone(),
            search_field.to_string(),
            self.primary_key.clone(),
        )?;
        search_index.add_type_hints(&self.underlying_table().schema());
        Ok(search_index)
    }

    /// The key field that the document of a row with a NULL key leaves unset, when the key is
    /// one untokenized column: [`Self::existing_terms_to_delete`] has no term for such a row,
    /// so its documents are deleted with [`DocumentsWithoutKey`]. `None` when the key is
    /// addressed through `INDEX_UNIQUE_FIELD_NAME`, which holds a term for a NULL component too.
    fn null_key_field(&self, index_schema: &Schema) -> Option<tantivy::schema::Field> {
        if needs_unique_field(&self.primary_key, &self.search_fields) {
            return None;
        }
        let [key] = self.primary_key.as_slice() else {
            return None;
        };
        index_schema.find_field(key).map(|(field, _)| field)
    }

    /// Given a [`RecordBatch`] of new data, find all [`Term`]s we need to delete. These terms are
    /// an exact match on either a primary key (if one untokenized primary key column), or
    /// `INDEX_UNIQUE_FIELD_NAME`.
    fn existing_terms_to_delete(
        &self,
        index_schema: &tantivy::schema::Schema,
        rb: &[RecordBatch],
    ) -> Result<Vec<tantivy::Term>, super::Error> {
        let Some(pk) = self.primary_key.first() else {
            // Should not occur, but no primary key implies none must be deleted.
            return Ok(vec![]);
        };

        let (pk_field, pk) = if needs_unique_field(&self.primary_key, &self.search_fields) {
            // Either multiple primary key columns, or the single primary key column is also a
            // tokenized search field: neither can be addressed with an exact-match term, so
            // tantivy::Index has derived field `INDEX_UNIQUE_FIELD_NAME` instead.
            let Some((pk_field, _)) = index_schema.find_field(INDEX_UNIQUE_FIELD_NAME) else {
                return Err(super::Error::InvalidIndexingError {
                    source: Box::from(TantivyError::FieldNotFound(pk.clone())),
                    context: format!(
                        "Full text search requires the column '{INDEX_UNIQUE_FIELD_NAME}' for this primary key configuration, but is not present.",
                    ),
                });
            };
            (pk_field, INDEX_UNIQUE_FIELD_NAME.to_string())
        } else {
            let Some((pk_field, _)) = index_schema.find_field(pk.as_str()) else {
                return Err(super::Error::FailedToRetrieveDataFromIndex {
                    source: TantivyError::FieldNotFound(pk.clone()),
                });
            };
            (pk_field, pk.clone())
        };

        Ok(rb
            .iter()
            .filter_map(|r| r.column_by_name(pk.as_str()))
            .map(|arr| array_to_terms(pk_field, arr))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| super::Error::FailedToRetrieveDataFromSource {
                source: DataFusionError::ArrowError(Box::new(e), None),
            })?
            .into_iter()
            .flatten()
            .collect())
    }

    /// Update the underlying [`tantivy::Index`] with new data from [`RecordBatch`]s. Additional
    /// columns present will be ignored.
    ///
    /// If there is a multi-column primary key, or a single primary key column that is also a
    /// tokenized search field (as specified by [`Self::primary_key`] and [`Self::search_fields`]),
    /// an additional column is used in the [`tantivy::Index`] for unique lookup (required since
    /// updates = deletion -> insertion).
    async fn update_index(&self, rb: &[RecordBatch]) -> Result<(), super::Error> {
        let rb = last_row_per_key(rb, &self.primary_key)
            .boxed()
            .context(InvalidIndexingSnafu {
                context: "Failed to resolve repeated primary keys for the full text search index"
                    .to_string(),
            })?;

        // Construct column for `INDEX_UNIQUE_FIELD_NAME` if needed.
        let rb = if needs_unique_field(&self.primary_key, &self.search_fields) {
            rb.iter()
                .map(|r| with_json_subset_column(r, &self.primary_key, INDEX_UNIQUE_FIELD_NAME))
                .collect::<Result<Vec<RecordBatch>, _>>()
                .context(InvalidIndexingSnafu {
                    context: "An error occured creating the a unique column for the full text search index".to_string(),
                })?
        } else {
            rb
        };

        // Updates in tantivy are a deletion then insertion.
        // Prepare documents to insert/delete with read lock.
        let index_schema = self.reader.searcher().schema().clone();
        let terms_to_delete = self.existing_terms_to_delete(&index_schema, &rb)?;
        let null_key_field = self.null_key_field(&index_schema);

        // Convert to tantivy documents one record batch at a time. Encoding all
        // batches into a single JSON string and parsing it into one Vec<Map> held
        // the whole document set in memory three times over (JSON string + maps +
        // documents); decoding per batch bounds the intermediate footprint to a
        // single batch while the documents accumulate.
        //
        // Primary-key columns are excluded from this JSON pipeline and set directly
        // on the parsed documents afterwards, through the same encoding used to build
        // `terms_to_delete` above. Arrow-json's JSON representation for Float32/Float16,
        // Binary, and view types does not always parse back through tantivy's JSON
        // deserializer into the same value `array_to_terms` produces for the delete
        // term, so an update on those types could delete nothing (stale duplicate) or
        // fail to parse at all (#12235).
        let mut docs = Vec::new();
        // The document of the row whose single-column key is NULL. `last_row_per_key` left at
        // most one such row, and it has no term to delete its earlier documents by.
        let mut null_key_doc = None;
        for batch in &rb {
            let non_pk_batch = without_columns(batch, &self.primary_key).map_err(|e| {
                super::Error::FailedToRetrieveDataFromSource {
                    source: DataFusionError::ArrowError(Box::new(e), None),
                }
            })?;
            let doc_json = write_to_json_string(slice::from_ref(&non_pk_batch)).context(
                InvalidIndexingSnafu {
                    context: "Failed to write data to intermediate JSON string for indexing"
                        .to_string(),
                },
            )?;
            let mut batch_docs = parse_json_array(&index_schema, doc_json.as_str())
                .context(FailedToInsertDataIntoIndexSnafu)?;

            for pk in &self.primary_key {
                let Some((pk_field, _)) = index_schema.find_field(pk.as_str()) else {
                    return Err(super::Error::FailedToRetrieveDataFromIndex {
                        source: TantivyError::FieldNotFound(pk.clone()),
                    });
                };
                if let Some(arr) = batch.column_by_name(pk.as_str()) {
                    set_document_values(pk_field, arr, &mut batch_docs).map_err(|e| {
                        super::Error::FailedToRetrieveDataFromSource {
                            source: DataFusionError::ArrowError(Box::new(e), None),
                        }
                    })?;
                }
            }

            if let Some(key_field) = null_key_field
                && let Some(keys) = self
                    .primary_key
                    .first()
                    .and_then(|key| batch.column_by_name(key))
                && keys.null_count() > 0
            {
                let mut keyed = Vec::with_capacity(batch_docs.len());
                for (row, doc) in batch_docs.into_iter().enumerate() {
                    if keys.is_null(row) {
                        null_key_doc = Some((key_field, doc));
                    } else {
                        keyed.push(doc);
                    }
                }
                batch_docs = keyed;
            }

            docs.append(&mut batch_docs);
        }

        // The writer operations (delete_term, add_document, commit) and the reader
        // reload are synchronous tantivy work — commit fsyncs the file-backed index —
        // so run them off the async runtime thread. The deferral flag is read while
        // holding the writer lock inside the task so the decision to commit stays
        // serialized with `on_write_complete`/`on_write_failed` closing the window.
        let writer = Arc::clone(&self.writer);
        let defer_commit_flag = Arc::clone(&self.defer_commit);
        let pending_null_key_doc = Arc::clone(&self.pending_null_key_doc);
        let reader = self.reader.clone();
        tokio::task::spawn_blocking(move || -> Result<(), super::Error> {
            let mut index_writer = writer.blocking_lock();
            let defer_commit = defer_commit_flag.load(Ordering::Acquire);
            // Deletion.
            for t in terms_to_delete {
                index_writer.delete_term(t);
            }
            // An open window holds the NULL-key document back and writes only its last one, at
            // its commit (see `pending_null_key_doc`); a write that commits now deletes the
            // earlier ones itself.
            let null_key_doc = match null_key_doc {
                Some(pending) if defer_commit => {
                    *pending_null_key_doc.lock() = Some(pending);
                    None
                }
                other => other,
            };
            // Insertion. In a sink-driven full refresh or append, `on_write_start` has
            // set `defer_commit`, so documents are staged and the single commit happens
            // once in `on_write_complete` — one fsync barrier per refresh instead of one
            // per record batch. Otherwise (the CDC path, which drives `compute_index`
            // directly without the lifecycle hooks) commit immediately. On failure,
            // rollback to discard staged operations so they don't leak into a later commit.
            let write_result = (|| {
                if let Some((key_field, doc)) = null_key_doc {
                    index_writer
                        .delete_query(Box::new(DocumentsWithoutKey { key_field }))
                        .context(FailedToInsertDataIntoIndexSnafu)?;
                    index_writer.add_document(doc).context(IndexCreationSnafu)?;
                }
                for doc in docs {
                    index_writer.add_document(doc).context(IndexCreationSnafu)?;
                }
                if defer_commit {
                    Ok(())
                } else {
                    index_writer
                        .commit()
                        .map(|_| ())
                        .context(FailedToInsertDataIntoIndexSnafu)
                }
            })();
            if let Err(e) = &write_result {
                tracing::warn!("Rolling back index writer after failed write: {e}");
                // The rollback discards everything staged since the last commit, so the
                // held-back NULL-key document goes with it.
                pending_null_key_doc.lock().take();
                if let Err(rb_err) = rollback_writer(&mut index_writer) {
                    tracing::error!("Failed to rollback index writer: {rb_err}");
                }
            }
            drop(index_writer);
            write_result?;

            if defer_commit {
                // The reader is reloaded once in `on_write_complete`, after the commit.
                return Ok(());
            }

            reader.reload().boxed().context(InvalidIndexingSnafu {
                context: "Data successfully written to full-text index, but failed to update search path to reference the latest commit. Queries will be served from previous revision until the next update.".to_string(),
            })
        })
        .await
        .map_err(|e| super::Error::InvalidIndexingError {
            source: Box::new(e),
            context: "The full-text index write task failed to complete".to_string(),
        })?
    }

    /// Deletes every document whose primary key matches a row of `keys` — the tantivy
    /// counterpart of `update_index`'s delete-then-insert, minus the insert.
    async fn delete_terms_for(&self, keys: &RecordBatch) -> Result<(), super::Error> {
        // Without its key, a deleted row's document would silently stay searchable.
        let missing: Vec<String> = self
            .primary_key
            .iter()
            .filter(|column| keys.column_by_name(column).is_none())
            .cloned()
            .collect();
        if !missing.is_empty() {
            return Err(super::Error::DeleteKeyMissing { columns: missing });
        }
        let rb = if needs_unique_field(&self.primary_key, &self.search_fields) {
            vec![with_json_subset_column(
                keys,
                &self.primary_key,
                INDEX_UNIQUE_FIELD_NAME,
            )
            .context(InvalidIndexingSnafu {
                context: "An error occurred creating the unique column for the full text search index".to_string(),
            })?]
        } else {
            vec![keys.clone()]
        };

        let index_schema = self.reader.searcher().schema().clone();
        let terms_to_delete = self.existing_terms_to_delete(&index_schema, &rb)?;
        // A NULL key has no term: its documents, and one an open window holds back, are
        // deleted by the absence of a key.
        let null_key_field = self.null_key_field(&index_schema).filter(|_| {
            self.primary_key
                .first()
                .and_then(|key| keys.column_by_name(key))
                .is_some_and(|keys| keys.null_count() > 0)
        });
        if terms_to_delete.is_empty() && null_key_field.is_none() {
            return Ok(());
        }

        let pending_null_key_doc = Arc::clone(&self.pending_null_key_doc);
        self.commit_delete(move |index_writer| {
            for t in terms_to_delete {
                index_writer.delete_term(t);
            }
            if let Some(key_field) = null_key_field {
                pending_null_key_doc.lock().take();
                index_writer.delete_query(Box::new(DocumentsWithoutKey { key_field }))?;
            }
            Ok(())
        })
        .await
    }

    /// Deletes every document (a CDC truncate).
    async fn delete_all(&self) -> Result<(), super::Error> {
        let pending_null_key_doc = Arc::clone(&self.pending_null_key_doc);
        self.commit_delete(move |index_writer| {
            pending_null_key_doc.lock().take();
            index_writer.delete_all_documents().map(|_| ())
        })
        .await
    }

    /// Stages `delete` on the writer and commits it, unless a sink write window is open.
    async fn commit_delete(
        &self,
        delete: impl FnOnce(&mut tantivy::IndexWriter) -> Result<(), TantivyError> + Send + 'static,
    ) -> Result<(), super::Error> {
        // delete/commit and the reader reload are synchronous tantivy work
        // (commit fsyncs), so run them off the async runtime thread. The deferral
        // flag is read under the writer lock inside the task, exactly as
        // `update_index` does.
        let writer = Arc::clone(&self.writer);
        let defer_commit_flag = Arc::clone(&self.defer_commit);
        let reader = self.reader.clone();
        tokio::task::spawn_blocking(move || -> Result<(), super::Error> {
            let mut index_writer = writer.blocking_lock();
            // A sink write window shares this one writer, so committing here would publish
            // whatever that window has staged: a partially rewritten table, or the whole-index
            // clear that `on_write_start` stages for a `WriteWindow::ReplaceAll`. Stage the
            // deletes and let the window's own `on_write_complete` commit publish them together.
            let defer_commit = defer_commit_flag.load(Ordering::Acquire);
            delete(&mut index_writer).context(FailedToInsertDataIntoIndexSnafu)?;
            if defer_commit {
                // The reader is reloaded once in `on_write_complete`, after the commit.
                return Ok(());
            }

            let commit_result = index_writer
                .commit()
                .context(FailedToInsertDataIntoIndexSnafu);
            if let Err(e) = &commit_result {
                tracing::warn!("Rolling back index writer after failed delete commit: {e}");
                if let Err(rb_err) = rollback_writer(&mut index_writer) {
                    tracing::error!("Failed to rollback index writer: {rb_err}");
                }
            }
            drop(index_writer);
            commit_result?;

            reader.reload().boxed().context(InvalidIndexingSnafu {
                context: "Deleted from full-text index, but failed to update search path to reference the latest commit. Queries may still return deleted rows until the next update.".to_string(),
            })
        })
        .await
        .map_err(|e| super::Error::InvalidIndexingError {
            source: Box::new(e),
            context: "The full-text index delete task failed to complete".to_string(),
        })?
    }

    #[must_use]
    pub fn as_arc_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    #[must_use]
    pub fn underlying_table(&self) -> Arc<dyn TableProvider> {
        Arc::clone(&self.base_table)
    }

    /// Construct a new [`FullTextDatabaseIndex`] with an updated [`TableProvider`].
    ///
    /// No Checks are done to confirm compatibility between the current index and the provided [`TableProvider`].
    #[must_use]
    pub fn with_new_base(&self, base_table: Arc<dyn TableProvider>) -> Self {
        Self {
            search_fields: self.search_fields.clone(),
            primary_key: self.primary_key.clone(),
            writer: Arc::clone(&self.writer),
            base_table,
            reader: self.reader.clone(),
            // Share the deferred-commit flag: this handle wraps the *same*
            // tantivy writer (Arc::clone above), so both handles must observe a
            // single deferral state or a sink write window could desync.
            defer_commit: Arc::clone(&self.defer_commit),
            // Shared for the same reason as `defer_commit`: both handles drive the
            // same tantivy writer and must agree on whether deferral is allowed.
            stream_attached: Arc::clone(&self.stream_attached),
            // Shared for the same reason: it holds what this writer's open window staged.
            pending_null_key_doc: Arc::clone(&self.pending_null_key_doc),
            // Shared for the same reason: it reports what this writer's open window failed.
            window_publish_failure: Arc::clone(&self.window_publish_failure),
        }
    }

    /// Whether `dt` can be represented as a local Tantivy field by [`Self::add_to_tantivy_schema`].
    /// Callers deriving store/filter fields from a column's type (e.g. vector-search metadata
    /// columns) must check this first and skip unsupported types rather than let index
    /// construction fail — a type such as `Date32`/`Date64`/`Timestamp` may be a valid
    /// `Filterable` metadata column for other index backends (e.g. Elasticsearch) without being
    /// representable in the local FTS schema yet.
    #[must_use]
    pub fn is_field_type_supported(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
        )
    }

    // Adds the Arrow [`Field`] as a stored and indexed field. With `fast`, a numeric or boolean
    // field is also a columnar fast field, so matches can read it without decoding stored
    // documents, and range filters scan it instead of visiting every distinct value in range.
    //
    // Note: for Utf8, does not tokenize.
    fn add_to_tantivy_schema(
        schema_builder: &mut SchemaBuilder,
        field: &Field,
        fast: bool,
    ) -> Result<(), super::Error> {
        let numeric = |opts: NumericOptions| {
            if fast {
                opts | tantivy::schema::FAST
            } else {
                opts
            }
        };
        let stored_indexed =
            || NumericOptions::default() | tantivy::schema::STORED | tantivy::schema::INDEXED;
        match field.data_type() {
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                schema_builder.add_f64_field(field.name().as_str(), numeric(stored_indexed()));
            }
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                schema_builder.add_u64_field(field.name().as_str(), numeric(stored_indexed()));
            }
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                schema_builder.add_i64_field(field.name().as_str(), numeric(stored_indexed()));
            }
            DataType::Boolean => {
                schema_builder.add_bool_field(field.name().as_str(), numeric(stored_indexed()));
            }

            // Text and bytes fast fields store dictionary ordinals, which `text_match` does not
            // read (it reads stored values instead), so these never get `fast`.
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                // [`tantivy::schema::STRING`] means we won't tokenize, important for primary key lookup via [`TermQuery`].
                schema_builder.add_text_field(
                    field.name().as_str(),
                    tantivy::schema::STORED | tantivy::schema::STRING,
                );
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                schema_builder.add_bytes_field(
                    field.name().as_str(),
                    tantivy::schema::STORED | tantivy::schema::INDEXED,
                );
            }
            dt => {
                return Err(super::Error::PrimaryKeyInvalidType {
                    data_type: dt.clone(),
                    column: field.name().clone(),
                });
            }
        }
        Ok(())
    }

    // [`is_fast_metadata_integer`] relies on this field order: primary keys, search fields, then
    // the other stored columns.
    fn create_tantivy_schema(
        base_table: &Arc<dyn TableProvider>,
        search_fields: &[String],
        primary_key: &[String],
        store_field: &[String],
        analyzers: &BTreeMap<String, Analyzer>,
    ) -> Result<tantivy::schema::Schema, super::Error> {
        let schema = base_table.schema();
        let mut schema_builder = tantivy::schema::Schema::builder();
        for p in primary_key {
            if search_fields.contains(p) {
                // Added below, tokenized.
                continue;
            }
            let Some((_, field)) = schema.column_with_name(p) else {
                return Err(super::Error::PrimaryKeyNotFound { column: p.clone() });
            };
            // Primary keys are fast fields, so `text_match` reads them without stored documents.
            Self::add_to_tantivy_schema(&mut schema_builder, field, true)?;
        }

        // If we need `INDEX_UNIQUE_FIELD_NAME`, add to schema.
        if needs_unique_field(primary_key, search_fields) {
            schema_builder.add_text_field(INDEX_UNIQUE_FIELD_NAME, tantivy::schema::STRING);
        }

        for s in search_fields {
            let mut text_opts = analyzers
                .get(s)
                .map_or_else(tokenized_text_options, |analyzer| text_options(*analyzer));
            if store_field.contains(s) || primary_key.contains(s) {
                text_opts = text_opts | tantivy::schema::STORED;
            }
            schema_builder.add_text_field(s, text_opts);
        }

        for f in store_field {
            if !primary_key.contains(f)
                && !search_fields.contains(f)
                && let Some((_, field)) = schema.column_with_name(f)
            {
                Self::add_to_tantivy_schema(
                    &mut schema_builder,
                    field,
                    // Tantivy does not write a fast column whose name contains a NUL byte, and
                    // cuts a longer name to `u16::MAX` bytes.
                    field.data_type().is_integer()
                        && !f.contains('\0')
                        && u16::try_from(f.len()).is_ok(),
                )?;
            }
        }

        Ok(schema_builder.build())
    }

    #[must_use]
    pub fn column_is_part_of_pk(&self, column: &str) -> bool {
        self.primary_key.contains(&column.to_string())
    }
}

#[async_trait]
impl SearchIndex for FullTextDatabaseIndex {
    /// Currently multi-column uses of [`FullTextDatabaseIndex`] do either:
    ///   1. `TextSearchTableFunc` chooses a column from its UDTF params and overrides `self.search_fields` at query time.
    ///   2. `as_candidate_generations` in `crates/runtime/src/search/full_text/mod.rs` creates [`FullTextSearchFieldIndex`].
    fn search_column(&self) -> String {
        // For FTS, return the first search field as the primary search column
        self.search_fields.first().cloned().unwrap_or_default()
    }

    fn primary_fields(&self) -> Vec<Field> {
        // Convert primary key names to Field objects by looking them up in the base table schema
        let schema = self.base_table.schema();
        self.primary_key
            .iter()
            .filter_map(|pk_name| {
                schema
                    .column_with_name(pk_name)
                    .map(|(_, field)| (*field).clone())
            })
            .collect()
    }

    async fn write(
        &self,
        record: RecordBatch,
    ) -> Result<RecordBatch, Box<dyn std::error::Error + Send + Sync>> {
        self.update_index(slice::from_ref(&record)).await.boxed()?;
        Ok(record)
    }

    fn query_table_provider(&self, query: &str) -> Result<Arc<LogicalPlan>, DataFusionError> {
        let field_index = self
            .full_text_search_field_index(&self.search_column())
            .boxed()
            .map_err(DataFusionError::External)?;

        Ok(Arc::new(
            LogicalPlanBuilder::scan(
                self.name(),
                Arc::new(DefaultTableSource::new(Arc::new(FullTextSearchQuery {
                    index: Arc::new(field_index),
                    query: query.to_string(),
                    pre_limit: None,
                }))),
                None,
            )?
            .build()?,
        ))
    }
}

/// An implementation of [`TantivyDocument::parse_json`] that can parse a JSON array of JSON
/// objects that will deserialize to [`TantivyDocument`].
fn parse_json_array(
    schema: &tantivy::schema::Schema,
    doc_json: &str,
) -> Result<Vec<TantivyDocument>, TantivyError> {
    let json_obj: Vec<serde_json::Map<String, serde_json::Value>> = serde_json::from_str(doc_json)
        .map_err(|_| {
            Into::<TantivyError>::into(DocParsingError::InvalidJson(
                doc_json[0..min(20, doc_json.len())].to_string(),
            ))
        })?;

    Ok(json_obj
        .into_iter()
        .map(|obj| TantivyDocument::from_json_object(schema, obj))
        .collect::<Result<Vec<_>, _>>()?)
}

#[cfg(test)]
mod tests {

    use super::*;
    use arrow::{
        array::{
            Array, BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray, UInt64Array,
            new_null_array, record_batch,
        },
        util::pretty::pretty_format_batches,
    };
    use arrow_schema::{ArrowError, Schema};
    use datafusion::datasource::{MemTable, TableProvider};
    use datafusion::logical_expr::TableProviderFilterPushDown;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::{Expr, SessionContext, col, lit, not};
    use futures::{StreamExt, TryStreamExt};
    use spice_table::{Index, WriteWindow};
    use std::time::Duration;

    /// Create a basic [`MemTable`] with fields: `id`, `content`.
    fn create_test_table() -> Arc<dyn TableProvider> {
        let batch = record_batch!(
            ("id", Int32, [1, 2, 3]),
            (
                "content",
                Utf8,
                ["test content 1", "test content 2", "test content 3"]
            )
        )
        .expect("Failed to create test batch");

        Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch]])
                .expect("Failed to create test table"),
        )
    }

    /// Returns a [`RecordBatch`] where the fields are sorted into alphabetical order.
    ///
    /// An error is returned only if [`RecordBatch::try_new`] returns an error (which it should not).
    fn sort_columns_alphabetically(batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        let mut fields_with_indices: Vec<(usize, Field)> = batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(idx, field)| (idx, field.as_ref().clone()))
            .collect();

        fields_with_indices.sort_by(|a, b| a.1.name().cmp(b.1.name()));

        RecordBatch::try_new(
            Arc::new(Schema::new(
                fields_with_indices
                    .iter()
                    .map(|(_, field)| field.clone())
                    .collect::<Vec<_>>(),
            )),
            fields_with_indices
                .iter()
                .map(|(original_idx, _)| Arc::clone(batch.column(*original_idx)))
                .collect::<Vec<_>>(),
        )
    }

    /// The collection size tantivy uses for BM25: the sum of every segment's `max_doc`,
    /// which counts superseded documents until a merge expunges them.
    fn bm25_collection_size(index: &FullTextDatabaseIndex) -> u32 {
        index
            .reader
            .searcher()
            .segment_readers()
            .iter()
            .map(tantivy::SegmentReader::max_doc)
            .sum()
    }

    /// Poll the index's segment set until `reached` holds, reloading the reader each
    /// time. Merges run on their own threads, so a caller that depends on their outcome
    /// has to wait for it rather than assume it has already happened.
    async fn wait_for_segments(
        index: &FullTextDatabaseIndex,
        expectation: &str,
        reached: impl Fn(&[tantivy::SegmentReader]) -> bool,
    ) {
        const ATTEMPTS: usize = 150;
        const INTERVAL: Duration = Duration::from_millis(20);

        let mut observed = "<never sampled>".to_string();
        for _ in 0..ATTEMPTS {
            index
                .reader
                .reload()
                .expect("failed to reload the full-text index reader");
            let searcher = index.reader.searcher();
            if reached(searcher.segment_readers()) {
                return;
            }
            observed = searcher
                .segment_readers()
                .iter()
                .map(|reader| format!("max_doc={} live={}", reader.max_doc(), reader.num_docs()))
                .collect::<Vec<_>>()
                .join(" | ");
            tokio::time::sleep(INTERVAL).await;
        }
        panic!("timed out waiting for {expectation}; last observed segments [{observed}]");
    }

    /// Wait until no segment still holds a superseded document, which is when BM25's
    /// collection size finally matches the live rows.
    async fn wait_for_superseded_docs_expunged(index: &FullTextDatabaseIndex) {
        wait_for_segments(index, "superseded documents to be expunged", |segments| {
            segments
                .iter()
                .all(|reader| reader.max_doc() == reader.num_docs())
        })
        .await;
    }

    /// A full-text index over [`create_test_table`], keyed on `id` and searching `content`.
    fn new_test_index() -> FullTextDatabaseIndex {
        FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex")
    }

    /// One write that carries a key twice (two updates of one row in a source transaction)
    /// leaves one document for the key, with its last text, as the table keeps.
    #[tokio::test]
    async fn a_key_written_twice_in_one_write_keeps_only_its_last_text() {
        let index = new_test_index();
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2]),
                    ("content", Utf8, ["apple", "banana"])
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("failed to compute_index");

        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [2, 1, 2]),
                    ("content", Utf8, ["cherry", "plum", "damson"])
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("failed to compute_index");

        assert_eq!(search_ids(&index, "cherry").await, Vec::<i32>::new());
        assert_eq!(search_ids(&index, "damson").await, vec![2]);
        assert_eq!(search_ids(&index, "cherry damson banana").await, vec![2]);
        assert_eq!(search_ids(&index, "plum").await, vec![1]);
        assert_eq!(index.reader.searcher().num_docs(), 2);
    }

    /// A CDC truncate leaves nothing searchable.
    #[tokio::test]
    async fn a_truncate_removes_every_document() {
        let index = new_test_index();
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2]),
                    ("content", Utf8, ["apple", "banana"])
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("failed to compute_index");

        index.truncate().await.expect("failed to truncate");

        assert_eq!(search_ids(&index, "apple banana").await, Vec::<i32>::new());
        assert_eq!(index.reader.searcher().num_docs(), 0);
    }

    /// Regression test for #14618: an index holding no documents asks to be rebuilt from its
    /// accelerator, and stops asking once it holds them.
    #[tokio::test]
    async fn an_index_requires_a_rebuild_only_while_it_holds_no_documents() {
        let index = new_test_index();
        assert!(
            index.requires_rebuild(),
            "a new in-memory index holds none of the accelerator's rows"
        );

        index
            .compute_index(vec![batch(&[1, 2], &["alpha", "beta"])])
            .await
            .expect("failed to compute_index");
        index.reader.reload().expect("failed to reload the reader");

        assert!(
            !index.requires_rebuild(),
            "an index that holds documents must not be replayed into again"
        );
    }

    /// A file-backed index reopened from a surviving directory already holds its documents,
    /// so a warm restart must not replay the accelerator into it.
    #[tokio::test]
    async fn a_reopened_file_index_does_not_require_a_rebuild() {
        let dir = tempfile::tempdir().expect("failed to create a temp dir");
        let open = || {
            FullTextDatabaseIndex::try_new(
                create_test_table(),
                vec!["content".to_string()],
                Some(vec!["id".to_string()]),
                Some(dir.path().to_path_buf()),
                &["content".to_string()],
                false,
            )
            .expect("Failed to create FullTextDatabaseIndex")
        };

        let first = open();
        assert!(first.requires_rebuild(), "a new index directory is empty");
        first
            .compute_index(vec![batch(&[1], &["alpha"])])
            .await
            .expect("failed to compute_index");
        drop(first);

        assert!(
            !open().requires_rebuild(),
            "the reopened index already holds the committed document"
        );
    }

    /// A stream-attached index does not commit the writes of a `Rebuild` window as they arrive:
    /// a startup replay that fails part-way must leave a file-backed index empty, so the next
    /// startup still sees it needs a rebuild instead of trusting a partial one.
    #[tokio::test]
    async fn a_failed_rebuild_of_a_stream_attached_index_commits_nothing() {
        let dir = tempfile::tempdir().expect("failed to create a temp dir");
        let open = || {
            FullTextDatabaseIndex::try_new(
                create_test_table(),
                vec!["content".to_string()],
                Some(vec!["id".to_string()]),
                Some(dir.path().to_path_buf()),
                &["content".to_string()],
                true,
            )
            .expect("Failed to create FullTextDatabaseIndex")
        };

        let first = open();
        first
            .on_write_start(WriteWindow::Rebuild)
            .await
            .expect("on_write_start failed");
        first
            .compute_index(vec![batch(&[1], &["alpha"])])
            .await
            .expect("failed to compute_index");
        // A later batch of the replay fails, so the window is rolled back.
        first
            .on_write_failed()
            .await
            .expect("on_write_failed failed");
        drop(first);

        let reopened = open();
        assert!(
            reopened.requires_rebuild(),
            "the batch staged before the failure must not have been committed"
        );

        reopened
            .on_write_start(WriteWindow::Rebuild)
            .await
            .expect("on_write_start failed");
        reopened
            .compute_index(vec![batch(&[1, 2], &["alpha", "beta"])])
            .await
            .expect("failed to compute_index");
        reopened
            .on_write_complete()
            .await
            .expect("on_write_complete failed");
        assert!(
            !reopened.requires_rebuild(),
            "a completed rebuild window commits the replayed documents"
        );
    }

    const EXPUNGE_FIXTURE_IDS: [i32; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

    /// Drive an index into the one state in which superseded documents can linger — a
    /// single consolidated segment, half of whose documents have been replaced — and
    /// assert they leave BM25's collection size.
    async fn supersede_half_of_a_consolidated_segment(index: &FullTextDatabaseIndex) {
        // Every document is two tokens long, so its field length equals the collection
        // average and BM25's term-frequency factor cancels to exactly 1. A score is then
        // purely the term's inverse document frequency, and so a direct reading of the
        // collection size the index scored against.
        //
        // One commit per row leaves eight single-document segments, which the merge
        // policy's segment-count rule consolidates into one. That is the shape a
        // long-lived index settles into, and the only shape in which a superseded
        // document has nowhere to go but a segment it shares with live documents: alone
        // in its own segment it is dropped outright at commit and never reaches the
        // statistics at all.
        for id in EXPUNGE_FIXTURE_IDS {
            index
                .compute_index(vec![batch(&[id], &[&format!("term{id} shared")])])
                .await
                .expect("failed to compute_index");
        }
        wait_for_segments(
            index,
            "the single-document segments to consolidate",
            |segments| segments.len() == 1,
        )
        .await;
        assert_eq!(
            bm25_collection_size(index),
            8,
            "the eight rows should have consolidated into one eight-document segment"
        );

        // Supersede half of them: the consolidated segment is now half superseded, and is
        // still the only segment at its size level, so nothing but the deleted-document
        // ratio can select it for a merge.
        index
            .compute_index(vec![batch(
                &[1, 2, 3, 4],
                &[
                    "replaced1 shared",
                    "replaced2 shared",
                    "replaced3 shared",
                    "replaced4 shared",
                ],
            )])
            .await
            .expect("failed to compute_index");

        wait_for_superseded_docs_expunged(index).await;
        assert_eq!(
            bm25_collection_size(index),
            8,
            "the four superseded documents must not be counted in the collection size"
        );
    }

    fn batch(ids: &[i32], contents: &[&str]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("content", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(arrow::array::Int32Array::from(ids.to_vec())),
                Arc::new(arrow::array::StringArray::from(contents.to_vec())),
            ],
        )
        .expect("Failed to create test batch")
    }

    async fn search_and_format(idx: &FullTextSearchFieldIndex, query: impl Into<String>) -> String {
        let rb: Vec<RecordBatch> = idx
            .search(query.into(), vec![], 1000)
            .expect("Failed to search")
            .map(|res| match res {
                Ok(rb) => sort_columns_alphabetically(&rb)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None)),
                Err(e) => Err(e),
            })
            .try_collect()
            .await
            .expect("Failed to collect search results");

        format!("{}", pretty_format_batches(&rb).expect("failed to format"))
    }

    /// Verifies that an exact filter is included in the tantivy query before the top-K limit is
    /// applied. With `id = 47` pushed down, the matching document remains available even when
    /// `limit = 1`. Regression test for #12231.
    #[tokio::test]
    async fn filter_pushdown_finds_row_beyond_candidate_cap() {
        use crate::SEARCH_SCORE_COLUMN_NAME;
        use arrow::array::{Float64Array, Int32Array};
        use datafusion::logical_expr::TableProviderFilterPushDown;
        use datafusion::prelude::{col, lit};

        fn score_for_id(rows: &[RecordBatch], target: i32) -> f64 {
            for rb in rows {
                let ids = rb
                    .column_by_name("id")
                    .expect("id column present")
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("id column is Int32");
                let scores = rb
                    .column_by_name(SEARCH_SCORE_COLUMN_NAME)
                    .expect("score column present")
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("score column is Float64");
                if let Some(row) = (0..ids.len()).find(|&row| ids.value(row) == target) {
                    return scores.value(row);
                }
            }
            panic!("id={target} must be present in the search results");
        }

        let index = new_test_index();
        let ids: Vec<i32> = (1..=50).collect();
        let contents: Vec<String> = ids.iter().map(|id| format!("shared token{id}")).collect();
        let content_refs: Vec<&str> = contents.iter().map(String::as_str).collect();
        index
            .compute_index(vec![batch(&ids, &content_refs)])
            .await
            .expect("failed to compute_index");

        let fts = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");

        // The provider must advertise `id = 47` as an Exact pushdown (`id` is an indexed i64).
        let target_id = 47_i32;
        let target = i64::from(target_id);
        let filter = col("id").eq(lit(target));
        let support = fts.classify_filters(&[&filter]);
        assert!(
            matches!(support.as_slice(), [TableProviderFilterPushDown::Exact]),
            "expected Exact pushdown for `id = {target}`, got {support:?}"
        );

        let unfiltered_rows: Vec<RecordBatch> = fts
            .search("shared".to_string(), vec![], 1000)
            .expect("failed to run unfiltered search")
            .try_collect()
            .await
            .expect("failed to collect unfiltered search results");
        let unfiltered_score = score_for_id(&unfiltered_rows, target_id);

        // With the filter pushed into the index, a limit of 1 still finds the target row.
        let queries = fts
            .translate_filters(std::slice::from_ref(&filter))
            .expect("failed to translate pushable filter");
        let rows: Vec<RecordBatch> = fts
            .search("shared".to_string(), queries, 1)
            .expect("failed to search")
            .try_collect()
            .await
            .expect("failed to collect search results");

        let total: usize = rows.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(
            total, 1,
            "the pushed filter must isolate exactly the target row"
        );
        let rb = &rows[0];
        let id_idx = rb.schema().index_of("id").expect("id column present");
        let ids_out = rb
            .column(id_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id column is Int32");
        assert_eq!(ids_out.value(0), 47, "the filtered row must be id=47");
        assert_eq!(
            score_for_id(&rows, target_id),
            unfiltered_score,
            "SQL filters must not contribute to the full-text relevance score"
        );

        // A range predicate `id BETWEEN 10 AND 12` is likewise Exact and returns exactly that set.
        let range = col("id").between(lit(10_i64), lit(12_i64));
        let range_support = fts.classify_filters(&[&range]);
        assert!(
            matches!(
                range_support.as_slice(),
                [TableProviderFilterPushDown::Exact]
            ),
            "expected Exact pushdown for BETWEEN, got {range_support:?}"
        );
        let range_queries = fts
            .translate_filters(std::slice::from_ref(&range))
            .expect("failed to translate range filter");
        let range_rows: Vec<RecordBatch> = fts
            .search("shared".to_string(), range_queries, 1000)
            .expect("failed to search")
            .try_collect()
            .await
            .expect("failed to collect range results");
        let mut got: Vec<i32> = range_rows
            .iter()
            .flat_map(|rb| {
                let id_idx = rb.schema().index_of("id").expect("id column present");
                let arr = rb
                    .column(id_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("id column is Int32");
                (0..arr.len()).map(|i| arr.value(i)).collect::<Vec<_>>()
            })
            .collect();
        got.sort_unstable();
        assert_eq!(
            got,
            vec![10, 11, 12],
            "BETWEEN must return exactly the in-range rows"
        );
    }

    /// Search `content` for `query` and return the sorted `id`s of the matching documents.
    /// Reloads the reader first so the searcher reflects the most recent commit (a delete
    /// commits synchronously, so a reload after it is deterministic — no fixed sleep).
    async fn search_ids(index: &FullTextDatabaseIndex, query: &str) -> Vec<i32> {
        index.reader.reload().expect("failed to reload the reader");
        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let batches: Vec<RecordBatch> = search_index
            .search(query.to_string(), vec![], 1000)
            .expect("Failed to search")
            .try_collect()
            .await
            .expect("Failed to collect search results");

        let mut ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .expect("results carry the id column")
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .expect("id is Int32")
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// A direct `delete_by_keys` removes the matching documents from the tantivy index — the
    /// deleted row stops matching a search, and the other rows still do.
    #[tokio::test]
    async fn delete_by_keys_removes_matching_documents() {
        let index = new_test_index();
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2, 3]),
                    (
                        "content",
                        Utf8,
                        ["apple banana", "cherry date", "elderberry fig"]
                    )
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("failed to compute_index");

        assert_eq!(search_ids(&index, "apple").await, vec![1]);
        assert_eq!(search_ids(&index, "cherry").await, vec![2]);
        assert_eq!(search_ids(&index, "elderberry").await, vec![3]);

        index
            .delete_by_keys(record_batch!(("id", Int32, [2])).expect("key batch"))
            .await
            .expect("failed to delete_by_keys");

        assert!(
            search_ids(&index, "cherry").await.is_empty(),
            "the deleted document must no longer match"
        );
        assert_eq!(search_ids(&index, "apple").await, vec![1], "id 1 stays");
        assert_eq!(
            search_ids(&index, "elderberry").await,
            vec![3],
            "id 3 stays"
        );
    }

    /// Keys without the index's `row_id` column cannot address a document, so the delete is
    /// refused rather than leaving the deleted row searchable.
    #[tokio::test]
    async fn delete_by_keys_without_the_row_id_is_refused() {
        let index = new_test_index();
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2]),
                    ("content", Utf8, ["apple", "cherry"])
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("failed to compute_index");

        let err = index
            .delete_by_keys(record_batch!(("source_key", Int32, [2])).expect("key batch"))
            .await
            .expect_err("keys without the row_id must be refused");
        let message = err.to_string();
        assert!(message.contains("`id`"), "{message}");
        assert!(message.contains("primary key"), "{message}");
        assert_eq!(search_ids(&index, "cherry").await, vec![2]);
    }

    // Regression test for #12228.
    #[tokio::test]
    async fn test_search_preserves_all_nullable_stored_columns() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("title", DataType::Utf8, false),
                Field::new("subtitle", DataType::Utf8, true),
                Field::new("body", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(arrow::array::Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["first title", "second title"])),
                Arc::new(StringArray::from(vec![None::<&str>, None])),
                Arc::new(StringArray::from(vec![
                    "matching body one",
                    "matching body two",
                ])),
            ],
        )
        .expect("Failed to create test batch");
        let table = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                .expect("Failed to create test table"),
        );
        let index = FullTextDatabaseIndex::try_new(
            table,
            vec!["body".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[
                "title".to_string(),
                "subtitle".to_string(),
                "body".to_string(),
            ],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");
        index
            .compute_index(vec![batch])
            .await
            .expect("failed to compute_index");

        let search_index = index
            .full_text_search_field_index("body")
            .expect("Failed to create FullTextSearchFieldIndex");
        let batches = search_index
            .search("matching".to_string(), vec![], 100)
            .expect("Failed to search")
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to collect search results");

        assert_eq!(batches.len(), 1, "expected one result page");
        let result = &batches[0];
        assert_eq!(result.schema(), search_index.result_schema());
        let titles = result
            .column_by_name("title")
            .expect("result schema must retain title")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("title must retain its Utf8 type");
        let subtitles = result
            .column_by_name("subtitle")
            .expect("result schema must retain subtitle")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("subtitle must retain its Utf8 type");
        let bodies = result
            .column_by_name("body")
            .expect("result schema must retain body")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("body must retain its Utf8 type");
        assert!(titles.iter().any(|title| title == Some("first title")));
        assert!(bodies.iter().any(|body| body == Some("matching body one")));
        assert_eq!(subtitles.null_count(), 2);
        assert!(subtitles.is_null(0));
        assert!(subtitles.is_null(1));
    }

    // Regression test for #12228: exercises the execution path (`FullTextSearchQuery::scan`
    // -> `FullTextSearchExec::execute`), not just `FullTextSearchFieldIndex::search`, since the
    // reported bug was in `FullTextSearchExec`'s positional projection shifting columns.
    #[tokio::test]
    async fn test_search_exec_projection_does_not_shift_columns() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("title", DataType::Utf8, false),
                Field::new("subtitle", DataType::Utf8, true),
                Field::new("body", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(arrow::array::Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["first title", "second title"])),
                Arc::new(StringArray::from(vec![None::<&str>, None])),
                Arc::new(StringArray::from(vec![
                    "matching body one",
                    "matching body two",
                ])),
            ],
        )
        .expect("Failed to create test batch");
        let table = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                .expect("Failed to create test table"),
        );
        let index = FullTextDatabaseIndex::try_new(
            table,
            vec!["body".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[
                "title".to_string(),
                "subtitle".to_string(),
                "body".to_string(),
            ],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");
        index
            .compute_index(vec![batch])
            .await
            .expect("failed to compute_index");

        let search_index = Arc::new(
            index
                .full_text_search_field_index("body")
                .expect("Failed to create FullTextSearchFieldIndex"),
        );
        let query = FullTextSearchQuery {
            index: search_index,
            query: "matching".to_string(),
            pre_limit: None,
        };

        let ctx = SessionContext::new();
        let full_schema = query.schema();
        // Project onto a subset that skips the leading nullable `subtitle` column, so a
        // positional (rather than name-based) projection would shift `body` into
        // `title`'s slot -- the exact regression from #12228.
        let projection = vec![
            full_schema.index_of("body").expect("body in schema"),
            full_schema.index_of("title").expect("title in schema"),
        ];

        let plan = query
            .scan(&ctx.state(), Some(&projection), &[], None)
            .await
            .expect("scan should succeed");
        let batches = collect(plan, ctx.task_ctx())
            .await
            .expect("execution should succeed");

        assert_eq!(batches.len(), 1, "expected one result page");
        let result = &batches[0];
        assert_eq!(result.schema().field(0).name(), "body");
        assert_eq!(result.schema().field(1).name(), "title");

        let bodies = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("body must retain its Utf8 type");
        let titles = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("title must retain its Utf8 type");
        assert!(bodies.iter().any(|body| body == Some("matching body one")));
        assert!(titles.iter().any(|title| title == Some("first title")));
    }

    #[tokio::test]
    async fn test_updates_overwrites_on_compute_index() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        // Use distinct content so each document is independently verifiable.
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2, 3]),
                    (
                        "content",
                        Utf8,
                        [
                            "apple banana cherry",
                            "dog elephant frog",
                            "guitar harmonica instrument"
                        ]
                    )
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("failed to compute_index");

        // All three documents are indexed
        {
            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");

            insta::assert_snapshot!(
                "initial_apple",
                search_and_format(&search_index, "apple").await
            );
            insta::assert_snapshot!(
                "initial_elephant",
                search_and_format(&search_index, "elephant").await
            );
            insta::assert_snapshot!(
                "initial_guitar",
                search_and_format(&search_index, "guitar").await
            );
        }

        // Overwrite id=1 and id=3 with new content
        {
            index
                .compute_index(vec![
                    record_batch!(
                        ("id", Int32, [1, 3]),
                        (
                            "content",
                            Utf8,
                            ["mango nectarine orange", "piano quartet rhythm"]
                        )
                    )
                    .expect("Failed to create test record_batch"),
                ])
                .await
                .expect("failed to compute_index");

            // The `_score` column below is a BM25 score, so it is only stable once the
            // superseded documents have left the collection statistics.
            wait_for_superseded_docs_expunged(&index).await;

            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");

            // Old content for id=1 and id=3 should be gone (expects empty results).
            insta::assert_snapshot!(
                "after_update_apple",
                search_and_format(&search_index, "apple").await
            );
            insta::assert_snapshot!(
                "after_update_guitar",
                search_and_format(&search_index, "guitar").await
            );

            // id=2 unchanged.
            insta::assert_snapshot!(
                "after_update_elephant",
                search_and_format(&search_index, "elephant").await
            );

            // New content is searchable.
            insta::assert_snapshot!(
                "after_update_mango",
                search_and_format(&search_index, "mango").await
            );
            insta::assert_snapshot!(
                "after_update_piano",
                search_and_format(&search_index, "piano").await
            );
        }
    }

    #[tokio::test]
    async fn test_updates_overwrites_on_compute_index_composite_pk() {
        let batch = record_batch!(
            ("id1", Utf8, ["a", "a", "b"]),
            ("id2", Int32, [1, 2, 1]),
            (
                "content",
                Utf8,
                [
                    "apple banana cherry",
                    "dog elephant frog",
                    "guitar harmonica instrument"
                ]
            )
        )
        .expect("Failed to create test batch");

        let index = FullTextDatabaseIndex::try_new(
            Arc::new(
                MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                    .expect("Failed to create test table"),
            ),
            vec!["content".to_string()],
            Some(vec!["id1".to_string(), "id2".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        // Initial table
        index
            .compute_index(vec![batch])
            .await
            .expect("failed to compute_index");

        // All three documents are indexed
        {
            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");

            insta::assert_snapshot!(
                "cpk_initial_apple",
                search_and_format(&search_index, "apple").await
            );
            insta::assert_snapshot!(
                "cpk_initial_elephant",
                search_and_format(&search_index, "elephant").await
            );
            insta::assert_snapshot!(
                "cpk_initial_guitar",
                search_and_format(&search_index, "guitar").await
            );
        }

        // Overwrite (a,1) and (b,1) with new content
        {
            index
                .compute_index(vec![
                    record_batch!(
                        ("id1", Utf8, ["a", "b"]),
                        ("id2", Int32, [1, 1]),
                        (
                            "content",
                            Utf8,
                            ["mango nectarine orange", "piano quartet rhythm"]
                        )
                    )
                    .expect("Failed to create test record_batch"),
                ])
                .await
                .expect("failed to compute_index");

            // See `test_updates_overwrites_on_compute_index`: BM25 scores are only
            // stable once the superseded documents have left the collection statistics.
            wait_for_superseded_docs_expunged(&index).await;

            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");

            // Old content for (a,1) and (b,1) should be gone (expects empty results).
            insta::assert_snapshot!(
                "cpk_after_update_apple",
                search_and_format(&search_index, "apple").await
            );
            insta::assert_snapshot!(
                "cpk_after_update_guitar",
                search_and_format(&search_index, "guitar").await
            );

            // (a,2) unchanged.
            insta::assert_snapshot!(
                "cpk_after_update_elephant",
                search_and_format(&search_index, "elephant").await
            );

            // New content is searchable.
            insta::assert_snapshot!(
                "cpk_after_update_mango",
                search_and_format(&search_index, "mango").await
            );
            insta::assert_snapshot!(
                "cpk_after_update_piano",
                search_and_format(&search_index, "piano").await
            );
        }
    }

    /// When a single-column primary key is also configured as a search field, its tantivy
    /// field is tokenized (see `create_tantivy_schema`), so a delete term built from its raw,
    /// untokenized value would never match the tokenized postings actually indexed. An update
    /// on that primary key must still delete the superseded document rather than leave a
    /// stale duplicate behind.
    #[tokio::test]
    async fn test_updates_overwrite_when_primary_key_is_also_a_tokenized_search_field() {
        let pk_value = "hello world";
        let batch =
            record_batch!(("title", Utf8, [pk_value])).expect("Failed to create test batch");

        let index = FullTextDatabaseIndex::try_new(
            Arc::new(
                MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                    .expect("Failed to create test table"),
            ),
            vec!["title".to_string()],
            Some(vec!["title".to_string()]),
            None,
            &[],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        index
            .compute_index(vec![batch.clone()])
            .await
            .expect("failed to compute_index");
        assert_eq!(bm25_collection_size(&index), 1);

        // Re-index the exact same primary key value. This is a delete-then-insert of the
        // same row: if the delete term fails to match the tokenized postings, the old
        // document lingers as a stale duplicate alongside the new one.
        index
            .compute_index(vec![batch])
            .await
            .expect("failed to compute_index");
        wait_for_superseded_docs_expunged(&index).await;

        assert_eq!(
            bm25_collection_size(&index),
            1,
            "updating a tokenized primary key should replace the document, not duplicate it"
        );
    }

    /// A segment big enough to sit alone at its size level still has to be rewritten once
    /// most of its documents have been superseded. Otherwise tantivy keeps counting those
    /// documents in BM25's collection size and the index scores every query against rows
    /// it has already replaced.
    ///
    /// Regression test for #12053.
    #[tokio::test]
    async fn test_superseded_documents_leave_the_bm25_collection_size() {
        let index = new_test_index();
        supersede_half_of_a_consolidated_segment(&index).await;

        // An index updated in place must score exactly as one rebuilt from the same final
        // rows — the comparison a user makes when they check a refreshed dataset against a
        // freshly loaded one.
        let rebuilt = new_test_index();
        rebuilt
            .compute_index(vec![batch(
                &EXPUNGE_FIXTURE_IDS,
                &[
                    "replaced1 shared",
                    "replaced2 shared",
                    "replaced3 shared",
                    "replaced4 shared",
                    "term5 shared",
                    "term6 shared",
                    "term7 shared",
                    "term8 shared",
                ],
            )])
            .await
            .expect("failed to compute_index");

        let updated_search = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let rebuilt_search = rebuilt
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        assert_eq!(
            search_and_format(&updated_search, "term8").await,
            search_and_format(&rebuilt_search, "term8").await,
            "an updated index must score identically to one rebuilt from the same rows"
        );
    }

    /// `on_write_start` and `on_write_failed` both roll the writer back, and a tantivy
    /// rollback swaps in a freshly built writer carrying the default merge policy. If the
    /// policy is not reinstated, an index stops expunging superseded documents the moment
    /// its first write window opens — which is every refresh.
    #[tokio::test]
    async fn test_merge_policy_survives_a_writer_rollback() {
        let index = new_test_index();
        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");
        index
            .on_write_failed()
            .await
            .expect("on_write_failed failed");

        // Re-run the whole expunge fixture on the rolled-back writer.
        supersede_half_of_a_consolidated_segment(&index).await;
    }

    /// `on_write_start` returns an error precisely so the write is abandoned: the rollback it
    /// performs is what discards operations an earlier abandoned window left staged. The sink
    /// only honours that by declaring the failure fatal — without this the sink logs a warning
    /// and writes anyway, and those stale operations land in this window's commit (#12421).
    #[tokio::test]
    async fn test_a_failed_write_start_is_fatal() {
        let index = new_test_index();
        assert!(index.write_start_failure_is_fatal());
    }

    #[tokio::test]
    async fn test_compute_index_returns_batches_unchanged() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[],
            false,
        )
        .expect("Failed to create index");

        let input_batch = record_batch!(
            ("id", Int32, [4, 5]),
            ("content", Utf8, ["new content 1", "new content 2"])
        )
        .expect("Failed to create test batch");

        let input_batches = vec![input_batch.clone()];
        let result_batches = index
            .compute_index(input_batches.clone())
            .await
            .expect("Failed to compute index");

        assert_eq!(input_batches.len(), result_batches.len());

        for (input, result) in input_batches.iter().zip(result_batches.iter()) {
            assert_eq!(input.schema(), result.schema());
            assert_eq!(input.num_rows(), result.num_rows());
            assert_eq!(input.num_columns(), result.num_columns());

            for col_idx in 0..input.num_columns() {
                let input_col = input.column(col_idx);
                let result_col = result.column(col_idx);
                assert_eq!(input_col, result_col);
            }
        }
    }

    /// A sink-driven refresh (`on_write_start` .. `on_write_complete`) must defer the
    /// tantivy commit: staged documents are invisible to searches until the window is
    /// closed by `on_write_complete`, at which point they all become visible at once.
    #[tokio::test]
    async fn test_deferred_commit_defers_visibility_until_write_complete() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        // Open a deferred-commit window, mirroring the sink's on_write_start hook.
        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");

        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2, 3]),
                    (
                        "content",
                        Utf8,
                        ["apple banana", "dog elephant", "guitar harmonica"]
                    )
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");

        // Before the window closes, the staged documents are not committed and so are
        // not visible to a freshly obtained searcher.
        {
            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");
            let results = search_and_format(&search_index, "apple").await;
            assert!(
                !results.contains("apple banana"),
                "documents must not be visible before on_write_complete, got:\n{results}"
            );
        }

        // Closing the window performs the single commit + reader reload.
        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");

        {
            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");
            let results = search_and_format(&search_index, "apple").await;
            assert!(
                results.contains("apple banana"),
                "documents must be visible after on_write_complete, got:\n{results}"
            );
        }
    }

    async fn index_with_a_staged_window() -> FullTextDatabaseIndex {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");
        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2, 3]),
                    (
                        "content",
                        Utf8,
                        ["apple banana", "dog elephant", "guitar harmonica"]
                    )
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");
        index
    }

    async fn finds_apple(index: &FullTextDatabaseIndex) -> bool {
        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        search_and_format(&search_index, "apple")
            .await
            .contains("apple banana")
    }

    /// A write whose publication thread the operating system refuses is refused with the
    /// reason and publishes nothing. The writer is not held: the window prepares and publishes
    /// when asked again.
    #[tokio::test]
    async fn a_write_whose_publication_thread_cannot_start_is_refused_and_publishes_nothing() {
        let index = index_with_a_staged_window().await;

        PUBLISH_THREAD_REFUSED.with(|refused| refused.set(true));
        let refused = index.prepare_publish().await;
        PUBLISH_THREAD_REFUSED.with(|refused| refused.set(false));
        let Err(error) = refused else {
            panic!("a window whose publication thread did not start must not be prepared");
        };
        assert_eq!(
            error.to_string(),
            "Execution error: The full-text index could not start the thread that prepares the write's entries: refused by the test"
        );
        assert!(
            !finds_apple(&index).await,
            "a refused window must publish nothing"
        );

        let prepared = index
            .prepare_publish()
            .await
            .expect("prepare_publish failed")
            .expect("an open window holds its entries back for the table");
        prepared.publish().await.expect("publish failed");
        assert!(finds_apple(&index).await);
        index
            .on_write_complete()
            .await
            .expect("on_write_complete after a publish must succeed");
    }

    /// The table's flip publishes a window's entries: hidden while the table commits, searchable
    /// once the flip publishes them, before the sink's `on_write_complete` runs.
    #[tokio::test]
    async fn test_prepared_window_is_searchable_once_published() {
        let index = index_with_a_staged_window().await;

        let prepared = index
            .prepare_publish()
            .await
            .expect("prepare_publish failed")
            .expect("an open window holds its entries back for the table");
        assert!(
            !finds_apple(&index).await,
            "a prepared window must stay hidden until the table publishes it"
        );

        prepared.publish().await.expect("publish failed");
        assert!(
            finds_apple(&index).await,
            "a published window must be searchable before on_write_complete"
        );

        index
            .on_write_complete()
            .await
            .expect("on_write_complete after a publish must succeed");
        assert!(finds_apple(&index).await);
    }

    /// A prepared window waits for the table off the runtime's blocking pool, so the table's
    /// own blocking work runs while the commit is held, even on a pool of one thread.
    #[test]
    fn test_a_prepared_window_does_not_hold_a_blocking_pool_thread() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let index = index_with_a_staged_window().await;
            let prepared = index
                .prepare_publish()
                .await
                .expect("prepare_publish failed")
                .expect("an open window holds its entries back for the table");

            // What a table does between the prepare and the publish: blocking file work.
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                tokio::task::spawn_blocking(|| ()),
            )
            .await
            .expect("the pool's one thread runs the table's work while the commit is held")
            .expect("the blocking task");

            prepared.publish().await.expect("publish failed");
            assert!(finds_apple(&index).await);
            index
                .on_write_complete()
                .await
                .expect("on_write_complete after a publish must succeed");
        });
    }

    /// A table that does not commit the write drops what it prepared. The window must be rolled
    /// back then: a later commit must not publish entries for rows that never committed.
    #[tokio::test]
    async fn test_abandoned_prepared_window_is_rolled_back() {
        let index = index_with_a_staged_window().await;

        let prepared = index
            .prepare_publish()
            .await
            .expect("prepare_publish failed")
            .expect("an open window holds its entries back for the table");
        drop(prepared);

        // `on_write_complete` waits for the writer the abandoned commit held, then commits
        // whatever is still staged: nothing, once the abandon has rolled the window back.
        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");
        assert!(
            !finds_apple(&index).await,
            "an abandoned window's entries must never become searchable"
        );
    }

    #[tokio::test]
    async fn test_prepare_publish_outside_a_window_holds_nothing_back() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        let prepared = index
            .prepare_publish()
            .await
            .expect("prepare_publish failed");
        assert!(
            prepared.is_none(),
            "with no window open, entries commit as they are written"
        );
    }

    /// Run one sink-driven write window end to end: `on_write_start(window)`, one batch,
    /// `on_write_complete`.
    async fn write_window(index: &FullTextDatabaseIndex, window: WriteWindow, rb: RecordBatch) {
        index
            .on_write_start(window)
            .await
            .expect("on_write_start failed");
        index
            .compute_index(vec![rb])
            .await
            .expect("compute_index failed");
        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");
    }

    fn replace_all_tier() -> FullTextDatabaseIndex {
        FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex")
    }

    fn three_rows() -> RecordBatch {
        record_batch!(
            ("id", Int32, [1, 2, 3]),
            (
                "content",
                Utf8,
                [
                    "apple banana cherry",
                    "dog elephant frog",
                    "guitar harmonica instrument"
                ]
            )
        )
        .expect("Failed to create test batch")
    }

    /// Regression test for #12066: a `refresh_mode: full` refresh replaces the table's rows, so
    /// a row the source deleted is simply absent from the second window. `compute_index` only
    /// deletes the keys it is handed, so before the `ReplaceAll` clear the dropped row stayed
    /// searchable forever with its stale stored content.
    #[tokio::test]
    async fn replace_all_window_drops_documents_for_rows_the_source_dropped() {
        let index = replace_all_tier();

        // Refresh 1: the source has ids 1, 2, 3.
        write_window(&index, WriteWindow::ReplaceAll, three_rows()).await;

        // Refresh 2: id=2 was deleted at the source, so the refresh returns only 1 and 3.
        write_window(
            &index,
            WriteWindow::ReplaceAll,
            record_batch!(
                ("id", Int32, [1, 3]),
                (
                    "content",
                    Utf8,
                    ["apple banana cherry", "guitar harmonica instrument"]
                )
            )
            .expect("Failed to create test batch"),
        )
        .await;

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");

        let dropped = search_and_format(&search_index, "elephant").await;
        assert!(
            !dropped.contains("dog elephant frog"),
            "a row dropped by a full refresh must not remain searchable, got:\n{dropped}"
        );

        // The rows the refresh *did* re-send must survive the clear.
        let kept = search_and_format(&search_index, "apple").await;
        assert!(
            kept.contains("apple banana cherry"),
            "a row re-sent by the refresh must still be searchable, got:\n{kept}"
        );
    }

    /// The clear must be scoped to a replacing window. An append adds rows and says nothing
    /// about the ones it omits, so wiping on `Append` would delete live rows' documents —
    /// which is also why `InsertOp::Replace` (an upsert) maps to `WriteWindow::Append`.
    #[tokio::test]
    async fn append_window_keeps_documents_absent_from_the_batch() {
        let index = replace_all_tier();

        write_window(&index, WriteWindow::ReplaceAll, three_rows()).await;
        write_window(
            &index,
            WriteWindow::Append,
            record_batch!(("id", Int32, [4]), ("content", Utf8, ["jackal koala"]))
                .expect("Failed to create test batch"),
        )
        .await;

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");

        let results = search_and_format(&search_index, "elephant").await;
        assert!(
            results.contains("dog elephant frog"),
            "an append must not clear rows it does not mention, got:\n{results}"
        );
    }

    /// The clear is staged inside the deferred-commit window rather than applied eagerly, so
    /// the wipe and the repopulation land in one commit. Queries running during the refresh
    /// must keep seeing the *previous* contents, never an empty index.
    #[tokio::test]
    async fn replace_all_clear_is_invisible_until_write_complete() {
        let index = replace_all_tier();
        write_window(&index, WriteWindow::ReplaceAll, three_rows()).await;

        // Open a replacing window and stage its rows, but do not close it.
        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("on_write_start failed");
        index
            .compute_index(vec![
                record_batch!(("id", Int32, [1]), ("content", Utf8, ["apple banana"]))
                    .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");

        {
            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");
            let mid = search_and_format(&search_index, "elephant").await;
            assert!(
                mid.contains("dog elephant frog"),
                "previous contents must stay readable until the window commits, got:\n{mid}"
            );
        }

        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");

        // Each search takes a searcher at the latest commit, so the clear is now visible.
        {
            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");
            let after = search_and_format(&search_index, "elephant").await;
            assert!(
                !after.contains("dog elephant frog"),
                "the clear must take effect once the window commits, got:\n{after}"
            );
        }
    }

    /// A failed replacing window must leave the index exactly as it was: the staged clear is
    /// rolled back along with the staged documents, so a refresh that dies partway does not
    /// empty the index.
    #[tokio::test]
    async fn failed_replace_all_window_leaves_the_index_intact() {
        let index = replace_all_tier();
        write_window(&index, WriteWindow::ReplaceAll, three_rows()).await;

        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("on_write_start failed");
        index
            .on_write_failed()
            .await
            .expect("on_write_failed failed");

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let results = search_and_format(&search_index, "elephant").await;
        assert!(
            results.contains("dog elephant frog"),
            "a failed refresh must not empty the index, got:\n{results}"
        );
    }

    /// `delete_by_keys` shares the one tantivy writer with an open sink window, so it must not
    /// commit while a window is staged: committing would publish that window's staged
    /// `ReplaceAll` clear and empty the index. This matters because a window can be abandoned
    /// without `on_write_failed` running (an upstream stream error returns early from
    /// `MultiSink::insert_into`), leaving the clear staged until the next `on_write_start`
    /// rolls it back.
    #[tokio::test]
    async fn delete_by_keys_does_not_publish_a_staged_replace_all_clear() {
        let index = replace_all_tier();
        write_window(&index, WriteWindow::ReplaceAll, three_rows()).await;

        // Open a replacing window, staging the clear, and never close it.
        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("on_write_start failed");

        // A delete arrives while that window is open.
        index
            .delete_by_keys(record_batch!(("id", Int32, [3])).expect("Failed to create keys"))
            .await
            .expect("delete_by_keys failed");

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let results = search_and_format(&search_index, "elephant").await;
        assert!(
            results.contains("dog elephant frog"),
            "a delete must not publish the window's staged clear, got:\n{results}"
        );
    }

    /// The CDC path drives `compute_index` directly without the sink lifecycle hooks,
    /// so each call must still commit immediately (no deferral) and be visible at once.
    #[tokio::test]
    async fn test_compute_index_commits_immediately_without_write_hooks() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        index
            .compute_index(vec![
                record_batch!(("id", Int32, [1]), ("content", Utf8, ["apple banana"]))
                    .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let results = search_and_format(&search_index, "apple").await;
        assert!(
            results.contains("apple banana"),
            "CDC-style compute_index must commit immediately, got:\n{results}"
        );
    }

    /// A failed sink write (`on_write_failed`) must roll back everything staged in the
    /// deferred window so a partial refresh never becomes visible.
    #[tokio::test]
    async fn test_on_write_failed_discards_deferred_documents() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");

        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2]),
                    ("content", Utf8, ["apple banana", "dog elephant"])
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");

        // The write failed: discard the staged window instead of committing it.
        index
            .on_write_failed()
            .await
            .expect("on_write_failed failed");

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let results = search_and_format(&search_index, "apple").await;
        assert!(
            !results.contains("apple banana"),
            "on_write_failed must discard staged documents, got:\n{results}"
        );
    }

    /// A stream-attached index shares one tantivy writer with the sink write path, so it
    /// must not defer an `Append` window: a window commit would publish a partial refresh,
    /// and a window rollback would discard the stream's documents.
    #[tokio::test]
    async fn test_stream_attached_index_does_not_defer_an_append_window() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            true,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        // Opening a window is a no-op for a stream-attached index.
        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");

        index
            .compute_index(vec![
                record_batch!(("id", Int32, [1]), ("content", Utf8, ["apple banana"]))
                    .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");

        // Visible immediately, without waiting for on_write_complete.
        {
            let search_index = index
                .full_text_search_field_index("content")
                .expect("Failed to create FullTextSearchFieldIndex");
            let results = search_and_format(&search_index, "apple").await;
            assert!(
                results.contains("apple banana"),
                "a stream-attached index must commit immediately even inside a write window, got:\n{results}"
            );
        }

        // And a failed window must not discard those committed documents.
        index
            .on_write_failed()
            .await
            .expect("on_write_failed failed");

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let results = search_and_format(&search_index, "apple").await;
        assert!(
            results.contains("apple banana"),
            "committed stream documents must survive a failed write window, got:\n{results}"
        );
    }

    /// A replica never starts the dataset's change stream. After
    /// [`Index::replica_has_no_stream`], a replacing window may wipe the index, so a
    /// replay of the committed table is not merged into documents the replica never
    /// received from a stream.
    #[tokio::test]
    async fn a_replica_replace_clears_an_index_that_was_built_stream_attached() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            true,
        )
        .expect("Failed to create FullTextDatabaseIndex");

        index
            .compute_index(vec![batch(&[1], &["apple"])])
            .await
            .expect("failed to compute_index");
        assert_eq!(search_ids(&index, "apple").await, vec![1]);

        assert!(
            index.follows_committed_accelerator(),
            "a full-text index lives outside the acceleration a replica follows"
        );
        index.replica_has_no_stream();
        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("on_write_start failed");
        index
            .compute_index(vec![batch(&[2], &["banana"])])
            .await
            .expect("failed to compute_index");
        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");

        assert_eq!(
            search_ids(&index, "apple").await,
            Vec::<i32>::new(),
            "the replacing window must drop documents the committed table no longer holds"
        );
        assert_eq!(search_ids(&index, "banana").await, vec![2]);
    }

    /// A rebuild after the source lost history replaces the table in a `ReplaceAll` window.
    /// The source never sent the deletes for the rows it dropped, so a stream-attached index
    /// must clear itself for that window too, and publish the clear with the repopulation.
    #[tokio::test]
    async fn a_stream_attached_index_drops_the_rows_a_replace_all_window_leaves_out() {
        let index = FullTextDatabaseIndex::try_new(
            create_test_table(),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["content".to_string()],
            true,
        )
        .expect("Failed to create FullTextDatabaseIndex");
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 2, 3]),
                    ("content", Utf8, ["apple", "condor", "cherry"])
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");

        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("on_write_start failed");
        index
            .compute_index(vec![
                record_batch!(
                    ("id", Int32, [1, 3]),
                    ("content", Utf8, ["apple", "cherry"])
                )
                .expect("Failed to create test batch"),
            ])
            .await
            .expect("compute_index failed");
        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let mid_window = search_and_format(&search_index, "condor").await;
        assert!(
            mid_window.contains("condor"),
            "the clear is published with the repopulation, not before it, got:\n{mid_window}"
        );

        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");

        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let dropped = search_and_format(&search_index, "condor").await;
        assert!(
            !dropped.contains("condor"),
            "a row the replace left out must leave the index, got:\n{dropped}"
        );
        let kept = search_and_format(&search_index, "cherry").await;
        assert!(
            kept.contains("cherry"),
            "the replaced rows stay, got:\n{kept}"
        );
    }

    /// A warm full-text tier can be registered inside a
    /// [`CompoundSearchIndex`](crate::index::compound::CompoundSearchIndex) rather than
    /// directly, with writes routed to it via [`SearchIndex::write`]. Once that tier is built
    /// stream-attached, it must not defer an `Append` window, whether writes reach it
    /// directly or through the compound, or a failed write window discards the change
    /// stream's documents for good.
    #[tokio::test]
    async fn test_stream_attached_compound_primary_does_not_defer_an_append_window() {
        use crate::index::compound::{CompoundReadMode, CompoundSearchIndex};

        let new_tier = |stream_attached: bool| {
            FullTextDatabaseIndex::try_new(
                create_test_table(),
                vec!["content".to_string()],
                Some(vec!["id".to_string()]),
                None,
                &["content".to_string()],
                stream_attached,
            )
            .expect("Failed to create FullTextDatabaseIndex")
        };

        // Keep a handle on the warm tier: it shares the tantivy writer and reader with the
        // clone held by the compound, so searching it observes the compound's writes.
        let warm = new_tier(true);
        let compound = CompoundSearchIndex::try_new(
            Arc::new(warm.clone()) as Arc<dyn SearchIndex>,
            Arc::new(new_tier(false)) as Arc<dyn SearchIndex>,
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
                record_batch!(("id", Int32, [1]), ("content", Utf8, ["apple banana"]))
                    .expect("Failed to create test batch"),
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
            .expect("Failed to create FullTextSearchFieldIndex");
        let results = search_and_format(&search_index, "apple").await;
        assert!(
            results.contains("apple banana"),
            "a change-stream document written through a compound must be committed, not staged in the failed window, got:\n{results}"
        );
    }

    /// A table with a second text column, so a search configuration can grow by one column
    /// between two [`FullTextDatabaseIndex`] instances over the same directory.
    fn create_two_column_test_table() -> Arc<dyn TableProvider> {
        let batch = record_batch!(
            ("id", Int32, [1, 2]),
            ("content", Utf8, ["test content 1", "test content 2"]),
            ("title", Utf8, ["first title", "second title"])
        )
        .expect("failed to create test batch");
        Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch]])
                .expect("failed to create test table"),
        )
    }

    fn file_backed_index(
        directory: &Path,
        search_fields: &[&str],
        primary_key: &[&str],
    ) -> Result<FullTextDatabaseIndex, super::super::Error> {
        FullTextDatabaseIndex::try_new(
            create_two_column_test_table(),
            search_fields.iter().map(|f| (*f).to_string()).collect(),
            Some(primary_key.iter().map(|p| (*p).to_string()).collect()),
            Some(directory.to_path_buf()),
            &[],
            false,
        )
    }

    // Regression test for #12274.
    #[test]
    fn test_persisted_index_rejects_a_newly_configured_search_column() {
        let directory = tempfile::tempdir().expect("failed to create a temporary directory");

        drop(
            file_backed_index(directory.path(), &["content"], &["id"])
                .expect("failed to create the index"),
        );

        // Reopening with `title` added to the search configuration cannot serve a search over
        // `title`: the persisted schema has no such field, and tantivy silently drops document
        // values for fields its schema does not declare.
        let error = file_backed_index(directory.path(), &["content", "title"], &["id"])
            .expect_err("a persisted index missing a configured search column must be rejected");
        let message = error.to_string();
        assert!(
            message.contains("title"),
            "the error must name the column the persisted index is missing, got: {message}"
        );
        assert!(
            message.contains(&directory.path().display().to_string()),
            "the error must name the index directory to delete, got: {message}"
        );
        assert!(
            error.is_user_error(),
            "a persisted index the configuration no longer matches is fixable from the spicepod"
        );
    }

    // Regression test for #12274.
    #[test]
    fn test_persisted_index_rejects_a_primary_key_that_became_a_search_column() {
        let directory = tempfile::tempdir().expect("failed to create a temporary directory");

        // `title` is the primary key and not a search column, so it is indexed untokenized —
        // what a primary-key term lookup relies on.
        drop(
            file_backed_index(directory.path(), &["content"], &["title"])
                .expect("failed to create the index"),
        );

        // Configuring `title` as a search column asks for it tokenized instead, which also
        // requires the derived `INDEX_UNIQUE_FIELD_NAME` addressing column (see
        // `needs_unique_field`) that the persisted index — built before `title` became a
        // search column — does not have.
        let error = file_backed_index(directory.path(), &["content", "title"], &["title"])
            .expect_err(
                "a persisted index whose primary key is indexed differently must be rejected",
            );
        let message = error.to_string();
        assert!(
            message.contains(INDEX_UNIQUE_FIELD_NAME),
            "the error must name the missing addressing column, got: {message}"
        );
        assert!(
            error.is_user_error(),
            "a persisted index the configuration no longer matches is fixable from the spicepod"
        );
    }

    // Regression test for #12274.
    #[test]
    fn test_persisted_index_reopens_with_a_compatible_configuration() {
        let directory = tempfile::tempdir().expect("failed to create a temporary directory");

        drop(
            file_backed_index(directory.path(), &["content", "title"], &["id"])
                .expect("failed to create the index"),
        );
        drop(
            file_backed_index(directory.path(), &["content", "title"], &["id"])
                .expect("reopening an unchanged persisted index must succeed"),
        );

        // A column the configuration no longer searches is left alone: nothing queries it.
        drop(
            file_backed_index(directory.path(), &["content"], &["id"])
                .expect("dropping a search column must not reject the persisted index"),
        );
    }

    /// `text_search` / `/v1/search` query strings that use `AND NOT` must return the same
    /// documents as the equivalent `-` form. Regression test for the documented query
    /// syntax (`title:(spice OR runtime) AND NOT draft`) matching nothing.
    #[tokio::test]
    async fn and_not_matches_the_minus_form() {
        let batch = record_batch!(
            ("id", Int32, [1, 2, 3, 4, 5, 6]),
            (
                "title",
                Utf8,
                [
                    "spice runtime",
                    "spice draft",
                    "runtime notes",
                    "draft only",
                    "other",
                    "spice"
                ]
            ),
            (
                "comment",
                Utf8,
                [
                    "dolphins play",
                    "dolphins furiously",
                    "pearls and dolphins",
                    "pearls furiously",
                    "only pearls",
                    "furiously alone"
                ]
            )
        )
        .expect("Failed to create test batch");

        let index = FullTextDatabaseIndex::try_new(
            Arc::new(
                MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                    .expect("Failed to create test table"),
            ),
            vec!["title".to_string(), "comment".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &["title".to_string(), "comment".to_string()],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");
        index
            .compute_index(vec![batch])
            .await
            .expect("failed to compute_index");

        let and_not = search_ids_on(&index, "comment", "dolphins AND NOT furiously").await;
        let minus = search_ids_on(&index, "comment", "dolphins -furiously").await;
        let and_minus = search_ids_on(&index, "comment", "dolphins AND -furiously").await;
        let not_word = search_ids_on(&index, "comment", "dolphins NOT furiously").await;
        let paren = search_ids_on(&index, "comment", "dolphins AND (NOT furiously)").await;
        assert_eq!(and_not, minus, "AND NOT must match the '-' form");
        assert_eq!(and_not, and_minus, "AND NOT must match AND -");
        assert_eq!(and_not, not_word, "AND NOT must match NOT without AND");
        assert_eq!(and_not, paren, "AND NOT must match AND (NOT …)");
        assert_eq!(and_not, vec![1, 3]);

        let grouped_and_not = search_ids_on(
            &index,
            "comment",
            "comment:(dolphins OR pearls) AND NOT furiously",
        )
        .await;
        let grouped_minus =
            search_ids_on(&index, "comment", "comment:(dolphins OR pearls) -furiously").await;
        assert_eq!(
            grouped_and_not, grouped_minus,
            "field-grouped AND NOT must match the '-' form"
        );
        assert_eq!(grouped_and_not, vec![1, 3, 5]);

        let doc_and_not =
            search_ids_on(&index, "title", "title:(spice OR runtime) AND NOT draft").await;
        let doc_minus = search_ids_on(&index, "title", "title:(spice OR runtime) -draft").await;
        assert_eq!(
            doc_and_not, doc_minus,
            "the documented title:(a OR b) AND NOT c form must match the '-' form"
        );
        assert_eq!(doc_and_not, vec![1, 3, 6]);

        assert_eq!(
            search_ids_on(&index, "comment", "NOT furiously").await,
            vec![1, 3, 5],
            "a leading NOT matches every document except the term"
        );
    }

    async fn search_ids_on(index: &FullTextDatabaseIndex, field: &str, query: &str) -> Vec<i32> {
        index.reader.reload().expect("failed to reload the reader");
        let search_index = index
            .full_text_search_field_index(field)
            .expect("Failed to create FullTextSearchFieldIndex");
        let batches: Vec<RecordBatch> = search_index
            .search(query.to_string(), vec![], 1000)
            .expect("Failed to search")
            .try_collect()
            .await
            .expect("Failed to collect search results");

        let mut ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(&index.primary_key[0])
                    .expect("results carry the id column")
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .expect("id is Int32")
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    #[tokio::test]
    async fn file_index_uses_each_fields_analyzer_after_reopen() {
        let directory = tempfile::tempdir().expect("temporary index directory");
        let hash = "0123456789abcdef".repeat(4);
        let texts = ["ORDERS", "café", "cafe", hash.as_str()];
        let batch = record_batch!(
            ("DocumentId", Int32, [1, 2, 3, 4]),
            ("EnglishText", Utf8, texts.to_vec()),
            ("UnicodeText", Utf8, texts.to_vec()),
            ("AsciiText", Utf8, texts.to_vec())
        )
        .expect("construct documents");
        let table: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                .expect("construct document table"),
        );
        let analyzers = BTreeMap::from([
            ("EnglishText".to_owned(), Analyzer::English),
            ("UnicodeText".to_owned(), Analyzer::Standard),
            ("AsciiText".to_owned(), Analyzer::Ascii),
        ]);
        let open = |analyzers: &BTreeMap<String, Analyzer>| {
            FullTextDatabaseIndex::try_new_with_analyzers(
                Arc::clone(&table),
                ["EnglishText", "UnicodeText", "AsciiText"]
                    .map(str::to_owned)
                    .into(),
                Some(vec!["DocumentId".to_owned()]),
                Some(directory.path().into()),
                &[],
                false,
                analyzers,
            )
        };
        let index = open(&analyzers).expect("create index");
        index
            .compute_index(vec![batch])
            .await
            .expect("index documents");
        drop(index);

        let index = open(&analyzers).expect("open persisted index");
        assert_eq!(search_ids_on(&index, "EnglishText", "order").await, [1]);
        assert_eq!(search_ids_on(&index, "UnicodeText", "orders").await, [1]);
        assert_eq!(
            search_ids_on(&index, "UnicodeText", "order").await,
            Vec::<i32>::new()
        );
        assert_eq!(search_ids_on(&index, "UnicodeText", "café").await, [2]);
        assert_eq!(
            search_ids_on(&index, "UnicodeText", "caf").await,
            Vec::<i32>::new()
        );
        assert_eq!(search_ids_on(&index, "AsciiText", "caf").await, [2]);
        assert_eq!(search_ids_on(&index, "AsciiText", "cafe").await, [3]);
        assert_eq!(search_ids_on(&index, "AsciiText", &hash).await, [4]);
        drop(index);

        let reopened = open(&BTreeMap::new()).expect("reuse the persisted analyzer");
        assert_eq!(search_ids_on(&reopened, "AsciiText", "caf").await, [2]);
        drop(reopened);

        let mut changed = analyzers;
        changed.insert("AsciiText".to_owned(), Analyzer::Standard);
        assert!(matches!(
            open(&changed),
            Err(super::super::Error::PersistedIndexColumnChanged { column, .. })
                if column == "AsciiText"
        ));
    }

    /// A window's entries, prepared before the table commits and published by it, and a
    /// replacing replay of all but the third row after them, are written and found with each
    /// field's own analyzer: the unstemmed word, the accented letter, the ASCII letters
    /// before it, the long word. The row the replay leaves out is gone.
    #[tokio::test]
    async fn a_prepared_window_and_a_replacing_replay_use_each_fields_analyzer() {
        async fn found(index: &FullTextDatabaseIndex, hash: &str) -> [Vec<i32>; 8] {
            [
                search_ids_on(index, "EnglishText", "order").await,
                search_ids_on(index, "UnicodeText", "orders").await,
                search_ids_on(index, "UnicodeText", "order").await,
                search_ids_on(index, "UnicodeText", "café").await,
                search_ids_on(index, "UnicodeText", "caf").await,
                search_ids_on(index, "AsciiText", "caf").await,
                search_ids_on(index, "AsciiText", "cafe").await,
                search_ids_on(index, "AsciiText", hash).await,
            ]
        }

        let directory = tempfile::tempdir().expect("temporary index directory");
        let hash = "0123456789abcdef".repeat(4);
        let texts = ["ORDERS", "café", "cafe", hash.as_str()];
        let batch = record_batch!(
            ("DocumentId", Int32, [1, 2, 3, 4]),
            ("EnglishText", Utf8, texts.to_vec()),
            ("UnicodeText", Utf8, texts.to_vec()),
            ("AsciiText", Utf8, texts.to_vec())
        )
        .expect("construct documents");
        let table: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])
                .expect("construct document table"),
        );
        let index = FullTextDatabaseIndex::try_new_with_analyzers(
            table,
            ["EnglishText", "UnicodeText", "AsciiText"]
                .map(str::to_owned)
                .into(),
            Some(vec!["DocumentId".to_owned()]),
            Some(directory.path().into()),
            &[],
            false,
            &BTreeMap::from([
                ("EnglishText".to_owned(), Analyzer::English),
                ("UnicodeText".to_owned(), Analyzer::Standard),
                ("AsciiText".to_owned(), Analyzer::Ascii),
            ]),
        )
        .expect("create index");
        let expected = [
            vec![1],
            vec![1],
            vec![],
            vec![2],
            vec![],
            vec![2],
            vec![3],
            vec![4],
        ];

        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("open the window");
        index
            .compute_index(vec![batch.clone()])
            .await
            .expect("stage the window's documents");
        let prepared = index
            .prepare_publish()
            .await
            .expect("prepare the window")
            .expect("an open window holds its entries back for the table");
        assert_eq!(
            search_ids_on(&index, "UnicodeText", "orders").await,
            Vec::<i32>::new(),
            "a prepared window stays hidden until the table publishes it"
        );
        prepared.publish().await.expect("publish the window");
        assert_eq!(found(&index, &hash).await, expected);
        index
            .on_write_complete()
            .await
            .expect("complete the window");

        index.replica_has_no_stream();
        index
            .on_write_start(WriteWindow::ReplaceAll)
            .await
            .expect("open the replacing window");
        index
            .compute_index(vec![batch.slice(0, 2), batch.slice(3, 1)])
            .await
            .expect("replay every row but the third");
        index
            .on_write_complete()
            .await
            .expect("complete the replay");
        let mut replayed = expected;
        replayed[6] = vec![];
        assert_eq!(found(&index, &hash).await, replayed);
    }

    // Regression test for #12274: an index created before the runtime changed the tokenizer it
    // configures still answers queries consistently with what it indexed, so it must keep
    // loading rather than fail the dataset on upgrade.
    #[test]
    fn test_persisted_index_reopens_when_only_the_tokenizer_differs() {
        let directory = tempfile::tempdir().expect("failed to create a temporary directory");

        // Build the directory with tantivy's stock `TEXT` options — the tokenizer
        // `tokenized_text_options` replaced.
        let mut schema_builder = tantivy::schema::Schema::builder();
        schema_builder.add_i64_field("id", tantivy::schema::STORED | tantivy::schema::INDEXED);
        schema_builder.add_text_field("content", tantivy::schema::TEXT);
        drop(
            tantivy::Index::create_in_dir(directory.path(), schema_builder.build())
                .expect("failed to create a stock-tokenizer index"),
        );

        drop(
            file_backed_index(directory.path(), &["content"], &["id"])
                .expect("a tokenizer-only difference must not reject the persisted index"),
        );
    }

    /// A full-text index keyed on a nullable `Utf8` column `k`, searching `content`.
    fn null_key_index() -> FullTextDatabaseIndex {
        null_key_index_fed_by_a_stream(false)
    }

    /// [`null_key_index`], also fed by a change or append stream when `stream_attached`.
    fn null_key_index_fed_by_a_stream(stream_attached: bool) -> FullTextDatabaseIndex {
        let batch = record_batch!(("k", Utf8, [Some("a")]), ("content", Utf8, ["seed"]))
            .expect("Failed to create test batch");
        let table = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch]])
                .expect("Failed to create test table"),
        );
        FullTextDatabaseIndex::try_new(
            table,
            vec!["content".to_string()],
            Some(vec!["k".to_string()]),
            None,
            &["content".to_string()],
            stream_attached,
        )
        .expect("Failed to create FullTextDatabaseIndex")
    }

    fn keyed_rows(rows: &[(Option<&str>, &str)]) -> RecordBatch {
        let keys: Vec<Option<&str>> = rows.iter().map(|(k, _)| *k).collect();
        let contents: Vec<&str> = rows.iter().map(|(_, c)| *c).collect();
        RecordBatch::try_from_iter(vec![
            ("k", Arc::new(StringArray::from(keys)) as ArrayRef),
            ("content", Arc::new(StringArray::from(contents)) as ArrayRef),
        ])
        .expect("Failed to create test batch")
    }

    /// A full-text index over `contents`, keyed on `id` (1-based row number), with every
    /// document indexed and visible to the reader.
    async fn text_match_index(contents: &[&str]) -> FullTextDatabaseIndex {
        let ids: Vec<i32> = (1..=i32::try_from(contents.len()).expect("few rows")).collect();
        let rb = batch(&ids, contents);
        let index = FullTextDatabaseIndex::try_new(
            Arc::new(
                MemTable::try_new(rb.schema(), vec![vec![rb.clone()]])
                    .expect("Failed to create test table"),
            ),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[],
            false,
        )
        .expect("Failed to create FullTextDatabaseIndex");
        index
            .compute_index(vec![rb])
            .await
            .expect("failed to compute_index");
        index.reader.reload().expect("failed to reload the reader");
        index
    }

    /// The sorted `id`s `text_match` returns for `query` on `content`.
    async fn text_match_ids(
        index: &FullTextDatabaseIndex,
        query: &str,
    ) -> Result<Vec<i32>, DataFusionError> {
        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let batches: Vec<RecordBatch> = search_index
            .text_match(query.to_string())
            .try_collect()
            .await?;
        assert!(
            batches
                .iter()
                .all(|b| b.num_rows() <= super::super::TEXT_MATCH_BATCH_SIZE),
            "text_match batches are bounded"
        );
        let mut ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                assert_eq!(batch.num_columns(), 1, "text_match returns only the key");
                batch
                    .column_by_name("id")
                    .expect("results carry the id column")
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .expect("id keeps the table's Int32 type")
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }

    /// The key of every document matching `query`, sorted with NULL first: one entry per
    /// document, so a key that appears twice has two documents.
    async fn search_keys(index: &FullTextDatabaseIndex, query: &str) -> Vec<Option<String>> {
        index.reader.reload().expect("failed to reload the reader");
        let batches: Vec<RecordBatch> = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex")
            .search(query.to_string(), vec![], 1000)
            .expect("Failed to search")
            .try_collect()
            .await
            .expect("Failed to collect search results");
        let mut keys: Vec<Option<String>> = batches
            .iter()
            .flat_map(|batch| {
                let keys = arrow::compute::cast(
                    batch
                        .column_by_name("k")
                        .expect("results carry the key column"),
                    &DataType::Utf8,
                )
                .expect("the key casts to Utf8");
                keys.as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 key")
                    .iter()
                    .map(|k| k.map(str::to_string))
                    .collect::<Vec<_>>()
            })
            .collect();
        keys.sort_unstable();
        keys
    }

    /// A NULL key has no term to delete its document by, so a write deletes the documents with
    /// no key value before it adds the row's: the row keeps one document, and matches only the
    /// text it holds, as a row with any other key does.
    #[tokio::test]
    async fn a_null_key_keeps_one_document_across_writes() {
        let index = null_key_index();
        for rows in [
            vec![(Some("a"), "apple a"), (None, "apple first")],
            vec![(None, "apple second")],
            vec![(None, "pear third")],
        ] {
            index
                .compute_index(vec![keyed_rows(&rows)])
                .await
                .expect("compute_index failed");
        }

        assert_eq!(
            search_keys(&index, "apple").await,
            vec![Some("a".to_string())]
        );
        assert_eq!(search_keys(&index, "pear").await, vec![None]);
    }

    /// An empty string is a key value, not a missing one: writing a NULL-key row leaves the
    /// document keyed `''` in place.
    #[tokio::test]
    async fn an_empty_string_key_is_not_a_null_key() {
        let index = null_key_index();
        index
            .compute_index(vec![keyed_rows(&[
                (Some(""), "apple empty"),
                (None, "apple null"),
            ])])
            .await
            .expect("compute_index failed");
        index
            .compute_index(vec![keyed_rows(&[(None, "pear null")])])
            .await
            .expect("compute_index failed");

        assert_eq!(
            search_keys(&index, "apple").await,
            vec![Some(String::new())]
        );
        assert_eq!(search_keys(&index, "pear").await, vec![None]);
    }

    /// A zero, `false` or empty key of every key type indexes a value, so writing the NULL-key
    /// row again replaces only the NULL key's document.
    #[tokio::test]
    async fn a_zero_false_or_empty_key_is_not_a_null_key() {
        let keys: [ArrayRef; 5] = [
            Arc::new(Int64Array::from(vec![Some(0), None])),
            Arc::new(UInt64Array::from(vec![Some(0), None])),
            Arc::new(Float64Array::from(vec![Some(0.0), None])),
            Arc::new(BooleanArray::from(vec![Some(false), None])),
            Arc::new(BinaryArray::from(vec![Some(&b""[..]), None])),
        ];
        for keys in keys {
            let data_type = keys.data_type().clone();
            let rows = |keys: ArrayRef, contents: Vec<&str>| {
                RecordBatch::try_from_iter(vec![
                    ("k", keys),
                    ("content", Arc::new(StringArray::from(contents)) as ArrayRef),
                ])
                .expect("Failed to create test batch")
            };
            let first = rows(Arc::clone(&keys), vec!["apple zero", "apple null"]);
            let table = Arc::new(
                MemTable::try_new(first.schema(), vec![vec![first.clone()]])
                    .expect("Failed to create test table"),
            );
            let index = FullTextDatabaseIndex::try_new(
                table,
                vec!["content".to_string()],
                Some(vec!["k".to_string()]),
                None,
                &["content".to_string()],
                false,
            )
            .expect("Failed to create FullTextDatabaseIndex");
            index
                .compute_index(vec![first])
                .await
                .expect("compute_index failed");
            index
                .compute_index(vec![rows(new_null_array(&data_type, 1), vec!["pear null"])])
                .await
                .expect("compute_index failed");

            let zero = arrow::compute::cast(&keys.slice(0, 1), &DataType::Utf8)
                .expect("the key casts to Utf8");
            let zero = zero
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Utf8 key")
                .value(0)
                .to_string();
            assert_eq!(
                search_keys(&index, "apple").await,
                vec![Some(zero)],
                "{data_type}"
            );
            assert_eq!(search_keys(&index, "pear").await, vec![None], "{data_type}");
        }
    }

    /// In a write window, each batch with a NULL-key row replaces the document of the batch
    /// before it, and the window's last one replaces the document committed before the window.
    #[tokio::test]
    async fn a_window_keeps_its_last_null_key_document() {
        let index = null_key_index();
        index
            .compute_index(vec![keyed_rows(&[(None, "apple zero")])])
            .await
            .expect("compute_index failed");

        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");
        for rows in [
            vec![(None, "apple first")],
            vec![(None, "apple second"), (Some(""), "apple empty")],
        ] {
            index
                .compute_index(vec![keyed_rows(&rows)])
                .await
                .expect("compute_index failed");
        }
        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");

        assert_eq!(
            search_keys(&index, "apple").await,
            vec![None, Some(String::new())]
        );
        assert_eq!(search_keys(&index, "second").await, vec![None]);
        assert_eq!(
            search_keys(&index, "zero").await,
            Vec::<Option<String>>::new()
        );
        assert_eq!(
            search_keys(&index, "first").await,
            Vec::<Option<String>>::new()
        );
    }

    /// A failed window writes nothing it was given, its NULL-key row included, and the document
    /// committed before it stays.
    #[tokio::test]
    async fn a_failed_window_keeps_the_committed_null_key_document() {
        let index = null_key_index();
        index
            .compute_index(vec![keyed_rows(&[(None, "apple zero")])])
            .await
            .expect("compute_index failed");

        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");
        index
            .compute_index(vec![keyed_rows(&[(None, "apple failed")])])
            .await
            .expect("compute_index failed");
        index
            .on_write_failed()
            .await
            .expect("on_write_failed failed");
        // The next window commits without the failed one's row.
        write_window(
            &index,
            WriteWindow::Append,
            keyed_rows(&[(Some("b"), "apple b")]),
        )
        .await;

        assert_eq!(
            search_keys(&index, "apple").await,
            vec![None, Some("b".to_string())]
        );
        assert_eq!(search_keys(&index, "zero").await, vec![None]);
    }

    /// A change-stream delete of a NULL-key row removes its document, and one a window holds
    /// back, and no other.
    #[tokio::test]
    async fn delete_by_keys_removes_the_null_key_document() {
        let index = null_key_index();
        index
            .compute_index(vec![keyed_rows(&[
                (Some("a"), "apple a"),
                (None, "apple null"),
            ])])
            .await
            .expect("compute_index failed");
        index
            .delete_by_keys(keyed_rows(&[(None, "")]))
            .await
            .expect("delete_by_keys failed");
        assert_eq!(
            search_keys(&index, "apple").await,
            vec![Some("a".to_string())]
        );

        index
            .on_write_start(WriteWindow::Append)
            .await
            .expect("on_write_start failed");
        index
            .compute_index(vec![keyed_rows(&[(None, "apple again")])])
            .await
            .expect("compute_index failed");
        index
            .delete_by_keys(keyed_rows(&[(None, "")]))
            .await
            .expect("delete_by_keys failed");
        index
            .on_write_complete()
            .await
            .expect("on_write_complete failed");
        assert_eq!(
            search_keys(&index, "apple").await,
            vec![Some("a".to_string())]
        );
    }

    /// The held-back NULL-key document of a window that neither completed nor failed shares the
    /// fate of the other documents that window staged. The next window's start rolls them all
    /// back on an index no stream feeds. On a stream-attached index an append window's start
    /// rolls nothing back, and its commit publishes them all.
    #[tokio::test]
    async fn an_abandoned_window_s_null_key_document_shares_its_siblings_fate() {
        for stream_attached in [false, true] {
            let index = null_key_index_fed_by_a_stream(stream_attached);
            index
                .compute_index(vec![keyed_rows(&[
                    (None, "apple null before"),
                    (Some("b"), "apple b before"),
                ])])
                .await
                .expect("compute_index failed");

            // Neither `on_write_complete` nor `on_write_failed` runs for this window.
            index
                .on_write_start(WriteWindow::Rebuild)
                .await
                .expect("on_write_start failed");
            index
                .compute_index(vec![keyed_rows(&[
                    (None, "apple null abandoned"),
                    (Some("b"), "apple b abandoned"),
                ])])
                .await
                .expect("compute_index failed");

            write_window(
                &index,
                WriteWindow::Append,
                keyed_rows(&[(Some("c"), "apple c")]),
            )
            .await;

            let (published, discarded) = if stream_attached {
                ("abandoned", "before")
            } else {
                ("before", "abandoned")
            };
            assert_eq!(
                search_keys(&index, published).await,
                vec![None, Some("b".to_string())],
                "stream_attached={stream_attached}"
            );
            assert_eq!(
                search_keys(&index, discarded).await,
                Vec::<Option<String>>::new(),
                "stream_attached={stream_attached}"
            );
            assert_eq!(
                search_keys(&index, "apple").await,
                vec![None, Some("b".to_string()), Some("c".to_string())],
                "stream_attached={stream_attached}"
            );
        }
    }

    /// On a stream-attached index, a change stream's write for a NULL-key row decides the row's
    /// document even while an abandoned window holds one back. A delete leaves the row with no
    /// document, and an upsert's document replaces the held-back one. The next append window's
    /// commit publishes that outcome with the rest of what the abandoned window staged.
    #[tokio::test]
    async fn a_stream_write_during_an_abandoned_window_decides_the_null_key_document() {
        for delete in [true, false] {
            let index = null_key_index_fed_by_a_stream(true);
            index
                .compute_index(vec![keyed_rows(&[(None, "apple null committed")])])
                .await
                .expect("compute_index failed");

            // Neither `on_write_complete` nor `on_write_failed` runs for this window.
            index
                .on_write_start(WriteWindow::Rebuild)
                .await
                .expect("on_write_start failed");
            index
                .compute_index(vec![keyed_rows(&[
                    (None, "apple null abandoned"),
                    (Some("b"), "apple b abandoned"),
                ])])
                .await
                .expect("compute_index failed");

            // The change stream writes outside the window lifecycle.
            if delete {
                index
                    .delete_by_keys(keyed_rows(&[(None, "")]))
                    .await
                    .expect("delete_by_keys failed");
            } else {
                index
                    .compute_index(vec![keyed_rows(&[(None, "apple null streamed")])])
                    .await
                    .expect("compute_index failed");
            }

            write_window(
                &index,
                WriteWindow::Append,
                keyed_rows(&[(Some("c"), "apple c")]),
            )
            .await;

            let (apple, streamed) = if delete {
                (vec![Some("b".to_string()), Some("c".to_string())], vec![])
            } else {
                (
                    vec![None, Some("b".to_string()), Some("c".to_string())],
                    vec![None],
                )
            };
            assert_eq!(search_keys(&index, "apple").await, apple, "delete={delete}");
            assert_eq!(
                search_keys(&index, "streamed").await,
                streamed,
                "delete={delete}"
            );
            assert_eq!(
                search_keys(&index, "abandoned").await,
                vec![Some("b".to_string())],
                "delete={delete}"
            );
            assert_eq!(
                search_keys(&index, "committed").await,
                Vec::<Option<String>>::new(),
                "delete={delete}"
            );
        }
    }

    /// tantivy drops a term longer than its maximum token length, so the document of a key that
    /// long has no key term and a zero norm, as a NULL key's has. It still stores the key, and
    /// writing the NULL-key row again leaves it in place.
    #[tokio::test]
    async fn a_key_too_long_to_index_is_not_a_null_key() {
        let index = null_key_index();
        let long_key = "k".repeat(tantivy::tokenizer::MAX_TOKEN_LEN + 1);
        index
            .compute_index(vec![keyed_rows(&[
                (Some(long_key.as_str()), "apple long"),
                (None, "apple null"),
            ])])
            .await
            .expect("compute_index failed");
        index
            .compute_index(vec![keyed_rows(&[(None, "pear null")])])
            .await
            .expect("compute_index failed");

        assert_eq!(search_keys(&index, "apple").await, vec![Some(long_key)]);
        assert_eq!(search_keys(&index, "pear").await, vec![None]);
    }

    /// Primary keys are fast fields, so `text_match` reads ids without stored documents.
    #[tokio::test]
    async fn text_match_index_keeps_the_primary_key_as_a_fast_field() {
        let index = text_match_index(&["alpha"]).await;
        let schema = index.reader.searcher().schema().clone();
        let id = schema.get_field("id").expect("id is in the index");
        assert!(schema.get_field_entry(id).is_fast());
    }

    /// Backward compatibility: an index that an earlier version wrote, where the primary key is
    /// not a fast field, opens without a rebuild. `text_match` reads its rows from the stored
    /// primary keys, and later writes go into the same index.
    #[tokio::test]
    async fn text_match_reads_an_index_written_before_primary_keys_were_fast_fields() {
        let contents = [
            "error in payment",
            "all good",
            "payment error again",
            "noise",
        ];
        let directory = tempfile::tempdir().expect("failed to create a temporary directory");

        // Write the documents with the schema and the field values that earlier versions used:
        // `id` is stored and indexed, not fast.
        {
            let mut schema_builder = tantivy::schema::Schema::builder();
            let id = schema_builder
                .add_i64_field("id", tantivy::schema::STORED | tantivy::schema::INDEXED);
            let content = schema_builder.add_text_field("content", tokenized_text_options());
            let old = tantivy::Index::create_in_dir(directory.path(), schema_builder.build())
                .expect("failed to create an index without fast fields");
            let mut writer: tantivy::IndexWriter = old
                .writer_with_num_threads(1, MEMORY_BUDGET_FOR_INDEX_WRITER)
                .expect("failed to create a writer");
            for (row, text) in (1_i64..).zip(contents) {
                writer
                    .add_document(tantivy::doc!(id => row, content => text))
                    .expect("failed to add a document");
            }
            writer.commit().expect("failed to commit");
        }

        let table_rows = batch(&[1, 2, 3, 4], &contents);
        let index = FullTextDatabaseIndex::try_new(
            Arc::new(
                MemTable::try_new(table_rows.schema(), vec![vec![table_rows]])
                    .expect("Failed to create test table"),
            ),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            Some(directory.path().to_path_buf()),
            &[],
            false,
        )
        .expect("an index without fast fields still opens");
        index.reader.reload().expect("failed to reload the reader");

        let id_is_fast = |index: &FullTextDatabaseIndex| {
            let schema = index.reader.searcher().schema().clone();
            schema
                .get_field_entry(schema.get_field("id").expect("id is in the index"))
                .is_fast()
        };
        assert!(!id_is_fast(&index), "the persisted schema is kept");
        assert!(
            !index.requires_rebuild(),
            "the old documents are used, not replayed"
        );
        assert_eq!(
            text_match_ids(&index, "error").await.expect("query runs"),
            vec![1, 3],
            "documents written by an earlier version are read from stored ids"
        );
        assert_eq!(
            text_match_ids(&text_match_index(&contents).await, "error")
                .await
                .expect("query runs"),
            vec![1, 3],
            "a new index with fast-field ids gives the same result"
        );

        // Writes after the upgrade: replace row 2 and add row 5.
        index
            .compute_index(vec![batch(&[2, 5], &["error resolved", "new error"])])
            .await
            .expect("failed to compute_index");
        index.reader.reload().expect("failed to reload the reader");
        assert!(!id_is_fast(&index), "writes keep the persisted schema");
        assert_eq!(
            text_match_ids(&index, "error").await.expect("query runs"),
            vec![1, 2, 3, 5]
        );
        assert_eq!(
            text_match_ids(&index, "good").await.expect("query runs"),
            Vec::<i32>::new(),
            "the replaced document is deleted"
        );
    }

    /// `text_match` is not capped like `text_search`: every matching row is returned.
    #[tokio::test]
    async fn text_match_returns_every_match_beyond_the_search_limit() {
        const ROWS: usize = 12_345;
        let contents: Vec<String> = (0..ROWS)
            .map(|i| {
                if i % 5 == 0 {
                    format!("rare event {i}")
                } else {
                    format!("common event {i}")
                }
            })
            .collect();
        let contents: Vec<&str> = contents.iter().map(String::as_str).collect();
        let index = text_match_index(&contents).await;

        let all = text_match_ids(&index, "event").await.expect("query runs");
        assert_eq!(all.len(), ROWS, "every document matches 'event'");
        assert_eq!(
            all,
            (1..=i32::try_from(ROWS).expect("fits")).collect::<Vec<_>>()
        );

        let common = text_match_ids(&index, "common").await.expect("query runs");
        assert_eq!(common.len(), ROWS - ROWS.div_ceil(5));
    }

    #[tokio::test]
    async fn text_match_supports_required_and_excluded_terms() {
        let index = text_match_index(&[
            "dolphins play",
            "dolphins furiously",
            "pearls and dolphins",
            "pearls furiously",
        ])
        .await;
        assert_eq!(
            text_match_ids(&index, "+dolphins -furiously")
                .await
                .expect("query runs"),
            vec![1, 3]
        );
        assert_eq!(
            text_match_ids(&index, "dolphins AND NOT furiously")
                .await
                .expect("query runs"),
            vec![1, 3]
        );
        assert_eq!(
            text_match_ids(&index, "-dolphins")
                .await
                .expect("query runs"),
            vec![4],
            "a query of only excluded terms matches every other document"
        );
    }

    #[tokio::test]
    async fn text_match_supports_phrases() {
        let index = text_match_index(&[
            "failed to place order",
            "order failed to place",
            "place order",
        ])
        .await;
        assert_eq!(
            text_match_ids(&index, "\"failed to place order\"")
                .await
                .expect("query runs"),
            vec![1]
        );
        assert_eq!(
            text_match_ids(&index, "\"place order\"")
                .await
                .expect("query runs"),
            vec![1, 3]
        );
    }

    #[tokio::test]
    async fn text_match_supports_regexes() {
        let index = text_match_index(&[
            "connection refused",
            "reconnecting now",
            "cache miss",
            "order placed",
        ])
        .await;
        assert_eq!(
            text_match_ids(&index, "content:/conn.*/")
                .await
                .expect("query runs"),
            vec![1],
            "a regex matches whole indexed terms, so 'reconnecting' does not match 'conn.*'"
        );
        assert_eq!(
            text_match_ids(&index, "content:/.*nnec.*/")
                .await
                .expect("query runs"),
            vec![1, 2]
        );
    }

    #[tokio::test]
    async fn text_match_rejects_an_invalid_query() {
        let index = text_match_index(&["connection refused"]).await;
        let search_index = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");

        // `text_search` falls back to a bag-of-words match; `text_match` must not.
        let err = search_index
            .parse_text_match_query("no_such_field:refused")
            .expect_err("a field the index does not have is an error");
        assert!(
            matches!(
                err,
                crate::generation::text_search::Error::InvalidTextSearchQueryError { .. }
            ),
            "{err}"
        );
        assert!(
            text_match_ids(&index, "no_such_field:refused")
                .await
                .is_err(),
            "the stream fails too"
        );
    }

    /// The in-memory fallback and the full-text index return the same rows for a query.
    #[tokio::test]
    async fn text_match_fallback_agrees_with_the_index() {
        let contents = [
            "failed to place order",
            "order placed",
            "failed to load cart",
            "cart loaded",
            "connection refused",
            "reconnecting to orders service",
        ];
        let index = text_match_index(&contents).await;
        let matcher = crate::generation::text_search::text_match::InMemoryTextMatcher::new();
        let values = StringArray::from(contents.to_vec());

        for query in [
            "failed",
            "+failed +order",
            "failed -cart",
            "\"place order\"",
            "content:/conn.*/",
            "content:/.*nnec.*/",
            "orders",
            "-cart",
            "failed OR cart",
        ] {
            let indexed = text_match_ids(&index, query).await.expect("query runs");
            let scanned = matcher
                .evaluate("content", &values, query)
                .expect("query runs");
            let fallback: Vec<i32> = scanned
                .iter()
                .enumerate()
                .filter(|(_, hit)| *hit == Some(true))
                .map(|(row, _)| i32::try_from(row + 1).expect("few rows"))
                .collect();
            assert_eq!(indexed, fallback, "query {query}");
        }
    }

    /// A table keyed on `id`, searching `content`, with every other column of `rows` stored.
    fn index_with_stored_columns(
        rows: &RecordBatch,
        directory: Option<&Path>,
    ) -> Result<FullTextDatabaseIndex, super::super::Error> {
        let stored = rows
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>();
        FullTextDatabaseIndex::try_new(
            Arc::new(
                MemTable::try_new(rows.schema(), vec![vec![rows.clone()]])
                    .expect("Failed to create test table"),
            ),
            vec!["content".to_string()],
            Some(vec!["id".to_string()]),
            directory.map(Path::to_path_buf),
            &stored,
            false,
        )
    }

    /// Creates `directory` with the schema [`index_with_stored_columns`] uses, except that stored
    /// integer columns are not fast, as earlier versions wrote it.
    fn create_directory_without_fast_metadata(rows: &RecordBatch, directory: &Path) {
        let index = index_with_stored_columns(rows, None).expect("failed to create the index");
        let schema = index.reader.searcher().schema().clone();
        let mut fields = serde_json::to_value(&schema).expect("schema serializes");
        for field in fields.as_array_mut().expect("a schema is a list of fields") {
            let name = field["name"].as_str().expect("field name").to_string();
            let handle = schema.get_field(&name).expect("field exists");
            if is_fast_metadata_integer(&schema, handle) {
                field["options"]["fast"] = serde_json::Value::Bool(false);
            }
        }
        let old: tantivy::schema::Schema =
            serde_json::from_value(fields).expect("schema deserializes");
        drop(tantivy::Index::create_in_dir(directory, old).expect("failed to create the index"));
    }

    fn is_fast(index: &FullTextDatabaseIndex, column: &str) -> bool {
        let searcher = index.reader.searcher();
        let schema = searcher.schema();
        schema
            .get_field_entry(schema.get_field(column).expect("column is in the index"))
            .is_fast()
    }

    /// Writes `rows` through [`Index::compute_index`] and leaves them in one segment of their own.
    async fn write_segment(index: &FullTextDatabaseIndex, rows: RecordBatch) {
        let segment_ids = |index: &FullTextDatabaseIndex| {
            index.reader.reload().expect("failed to reload the reader");
            index
                .reader
                .searcher()
                .segment_readers()
                .iter()
                .map(tantivy::SegmentReader::segment_id)
                .collect::<Vec<_>>()
        };
        // A background merge would race the one below.
        index
            .writer
            .lock()
            .await
            .set_merge_policy(Box::new(tantivy::merge_policy::NoMergePolicy));
        let before = segment_ids(index);
        index
            .compute_index(vec![rows])
            .await
            .expect("failed to compute_index");
        let added = segment_ids(index)
            .into_iter()
            .filter(|id| !before.contains(id))
            .collect::<Vec<_>>();
        if added.len() > 1 {
            merge_segments(index, &added).await;
        }
        assert_eq!(segment_ids(index).len(), before.len() + 1);
    }

    async fn merge_segments(index: &FullTextDatabaseIndex, ids: &[tantivy::index::SegmentId]) {
        let writer = Arc::clone(&index.writer);
        let ids = ids.to_vec();
        #[expect(
            clippy::disallowed_methods,
            reason = "waits for the explicit merge on a blocking thread"
        )]
        tokio::task::spawn_blocking(move || writer.blocking_lock().merge(&ids).wait())
            .await
            .expect("the merge task completes")
            .expect("failed to merge segments");
        index.reader.reload().expect("failed to reload the reader");
    }

    /// The `id` and score of each hit, in result order.
    async fn ranked(
        index: &FullTextDatabaseIndex,
        query: &str,
        filters: &[Expr],
        limit: usize,
    ) -> Vec<(i64, f64)> {
        index.reader.reload().expect("failed to reload the reader");
        let search = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let filters = search
            .translate_filters(filters)
            .expect("filters translate");
        let batches: Vec<RecordBatch> = search
            .search(query.to_string(), filters, limit)
            .expect("Failed to search")
            .try_collect()
            .await
            .expect("Failed to collect search results");
        batches
            .iter()
            .flat_map(|rows| {
                let ids = rows["id"]
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values()
                    .to_vec();
                let scores = rows[crate::SEARCH_SCORE_COLUMN_NAME]
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("score is Float64")
                    .values()
                    .to_vec();
                ids.into_iter().zip(scores)
            })
            .collect()
    }

    fn sorted_ids(hits: &[(i64, f64)]) -> Vec<i64> {
        let mut ids = hits.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    fn ids_of(rows: &[RecordBatch]) -> Vec<i64> {
        let mut ids = rows
            .iter()
            .flat_map(|rows| {
                rows["id"]
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    /// Whether the pushed range `filter` reads the fast field, judged on the document `id`.
    fn served_by_fast_field(index: &FullTextDatabaseIndex, filter: &Expr, id: i64) -> bool {
        let searcher = index.reader.searcher();
        let schema = searcher.schema().clone();
        let query = tantivy_datafusion_filter::translate_filter(&schema, filter)
            .expect("the filter translates");
        let key =
            tantivy::Term::from_field_i64(schema.get_field("id").expect("id is in the index"), id);
        let address = searcher
            .search(
                &tantivy::query::TermQuery::new(key, IndexRecordOption::Basic),
                &tantivy::collector::DocSetCollector,
            )
            .expect("id lookup")
            .into_iter()
            .next()
            .expect("the document exists");
        let explanation = query
            .explain(&searcher, address)
            .expect("the document matches the range");
        serde_json::to_value(&explanation).expect("explanation serializes")["description"]
            == "Const"
    }

    #[test]
    fn only_stored_integer_columns_become_fast_metadata() {
        let longest = "n".repeat(usize::from(u16::MAX));
        let too_long = format!("{longest}n");
        let types = [
            ("i8", DataType::Int8, true),
            ("i16", DataType::Int16, true),
            ("i32", DataType::Int32, true),
            ("i64", DataType::Int64, true),
            ("u8", DataType::UInt8, true),
            ("u16", DataType::UInt16, true),
            ("u32", DataType::UInt32, true),
            ("u64", DataType::UInt64, true),
            ("nul\0name", DataType::Int64, false),
            (longest.as_str(), DataType::Int64, true),
            (too_long.as_str(), DataType::Int64, false),
            ("f16", DataType::Float16, false),
            ("f32", DataType::Float32, false),
            ("f64", DataType::Float64, false),
            ("bool", DataType::Boolean, false),
            ("utf8", DataType::Utf8, false),
            ("large_utf8", DataType::LargeUtf8, false),
            ("utf8_view", DataType::Utf8View, false),
            ("binary", DataType::Binary, false),
            ("large_binary", DataType::LargeBinary, false),
            ("binary_view", DataType::BinaryView, false),
        ];
        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("content", DataType::Utf8, false),
        ];
        fields.extend(
            types
                .iter()
                .map(|(n, t, _)| Field::new(*n, t.clone(), true)),
        );
        let index =
            index_with_stored_columns(&RecordBatch::new_empty(Arc::new(Schema::new(fields))), None)
                .expect("failed to create the index");
        let searcher = index.reader.searcher();
        let schema = searcher.schema();

        for (name, _, integer) in types {
            let field = schema.get_field(name).expect("column is in the index");
            let entry = schema.get_field_entry(field);
            let name = &name[..name.len().min(20)];
            assert_eq!(entry.is_fast(), integer, "{name}");
            assert_eq!(is_fast_metadata_integer(schema, field), integer, "{name}");
            assert!(entry.is_stored() && entry.is_indexed(), "{name}");
        }
        let id = schema.get_field("id").expect("id is in the index");
        assert!(schema.get_field_entry(id).is_fast());
        assert!(
            !is_fast_metadata_integer(schema, id),
            "a primary key is not metadata"
        );
    }

    const SIGNED: [Option<i64>; 12] = [
        None,
        Some(i64::MIN),
        Some(i64::MIN + 1),
        Some(-5),
        Some(-1),
        Some(0),
        Some(1),
        Some(1 << 53),
        Some((1 << 53) + 1),
        Some((1 << 53) + 2),
        Some(i64::MAX - 1),
        Some(i64::MAX),
    ];
    const UNSIGNED: [Option<u64>; 12] = [
        Some(0),
        Some(1),
        Some(2),
        None,
        Some(1 << 53),
        Some((1 << 53) + 1),
        Some((1 << 53) + 2),
        Some(i64::MAX as u64),
        Some(i64::MAX as u64 + 1),
        Some(u64::MAX - 2),
        Some(u64::MAX - 1),
        Some(u64::MAX),
    ];

    fn integer_rows(ids: &[i64], signed: &[Option<i64>], unsigned: &[Option<u64>]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("content", DataType::Utf8, false),
                Field::new("s", DataType::Int64, true),
                Field::new("u", DataType::UInt64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(vec!["common"; ids.len()])),
                Arc::new(Int64Array::from(signed.to_vec())),
                Arc::new(UInt64Array::from(unsigned.to_vec())),
            ],
        )
        .expect("Failed to create test batch")
    }

    /// Two segments that share the values, NULLs included, and one with only NULLs.
    async fn integer_range_index() -> (FullTextDatabaseIndex, Vec<RecordBatch>) {
        let segments = vec![
            integer_rows(&(0..12).collect::<Vec<_>>(), &SIGNED, &UNSIGNED),
            integer_rows(&(12..24).collect::<Vec<_>>(), &SIGNED, &UNSIGNED),
            integer_rows(&[24, 25], &[None, None], &[None, None]),
        ];
        let index = index_with_stored_columns(&segments[0], None).expect("failed to create index");
        for rows in &segments {
            write_segment(&index, rows.clone()).await;
        }
        (index, segments)
    }

    /// Every integer range over `rows` returns the rows DataFusion selects from `rows`, and is
    /// served by the fast field.
    async fn assert_ranges_select(index: &FullTextDatabaseIndex, rows: &[RecordBatch]) {
        let context = SessionContext::new();
        let mut filters = Vec::new();
        let signed = SIGNED.iter().flatten().map(|v| ("s", lit(*v)));
        let unsigned = UNSIGNED.iter().flatten().map(|v| ("u", lit(*v)));
        let bounds = signed.chain(unsigned).collect::<Vec<_>>();
        for (column, bound) in &bounds {
            let column = || col(*column);
            filters.extend([
                (true, column().lt(bound.clone())),
                (true, column().lt_eq(bound.clone())),
                (true, column().gt(bound.clone())),
                (true, column().gt_eq(bound.clone())),
                (true, bound.clone().lt(column())),
                (true, bound.clone().gt_eq(column())),
                (false, not(column().lt(bound.clone()))),
                (false, not(column().gt_eq(bound.clone()))),
            ]);
        }
        for (column, low) in &bounds {
            for (_, high) in bounds.iter().filter(|(other, _)| other == column) {
                filters.push((true, col(*column).between(low.clone(), high.clone())));
                filters.push((false, col(*column).not_between(low.clone(), high.clone())));
            }
        }

        let table = context
            .read_batches(rows.to_vec())
            .expect("failed to read the rows");
        let search = index
            .full_text_search_field_index("content")
            .expect("Failed to create FullTextSearchFieldIndex");
        let mut on_fast_field = 0;
        for (positive, filter) in filters {
            let selected = ids_of(
                &table
                    .clone()
                    .filter(filter.clone())
                    .expect("valid filter")
                    .collect()
                    .await
                    .expect("DataFusion evaluates the filter"),
            );
            let pushed = search.classify_filters(&[&filter]).remove(0);
            if pushed == TableProviderFilterPushDown::Unsupported {
                assert!(!positive, "{filter} must be pushed down");
                continue;
            }
            let mut found =
                sorted_ids(&ranked(index, "common", std::slice::from_ref(&filter), 1000).await);
            if pushed == TableProviderFilterPushDown::Inexact {
                assert!(
                    selected.iter().all(|id| found.contains(id)),
                    "{filter} lost rows: {found:?} does not contain {selected:?}"
                );
                found.retain(|id| selected.contains(id));
            }
            assert_eq!(found, selected, "{filter}");
            if positive && let Some(id) = selected.first() {
                assert!(served_by_fast_field(index, &filter, *id), "{filter}");
                on_fast_field += 1;
            }
        }
        assert!(
            on_fast_field > 100,
            "only {on_fast_field} ranges had a match"
        );
    }

    #[tokio::test]
    async fn integer_ranges_select_the_same_rows_as_sql() {
        let (index, rows) = integer_range_index().await;
        assert_ranges_select(&index, &rows).await;
    }

    #[tokio::test]
    async fn integer_ranges_follow_replaced_deleted_and_merged_documents() {
        let (index, _) = integer_range_index().await;
        let replaced = integer_rows(
            &[3, 14, 25],
            &[Some(i64::MAX), None, Some(-1)],
            &[None, Some(1 << 53), Some(u64::MAX)],
        );
        index
            .compute_index(vec![replaced.clone()])
            .await
            .expect("failed to compute_index");
        index
            .delete_by_keys(record_batch!(("id", Int64, [5, 20])).expect("key batch"))
            .await
            .expect("failed to delete_by_keys");
        index.reader.reload().expect("failed to reload the reader");

        let gone = [3, 14, 25, 5, 20];
        let mut rows = vec![replaced];
        for id in (0..26).filter(|id| !gone.contains(id)) {
            let value = usize::try_from(id % 12).expect("small id");
            let (signed, unsigned) = if id < 24 {
                (SIGNED[value], UNSIGNED[value])
            } else {
                (None, None)
            };
            rows.push(integer_rows(&[id], &[signed], &[unsigned]));
        }
        assert_ranges_select(&index, &rows).await;

        let ids = index
            .reader
            .searcher()
            .segment_readers()
            .iter()
            .map(tantivy::SegmentReader::segment_id)
            .collect::<Vec<_>>();
        merge_segments(&index, &ids).await;
        assert_eq!(index.reader.searcher().segment_readers().len(), 1);
        assert_ranges_select(&index, &rows).await;
    }

    /// Backward compatibility: an index whose stored integer columns are not fast opens without a
    /// rebuild, takes writes and returns the same rows as a new one.
    #[tokio::test]
    async fn an_index_without_fast_metadata_keeps_working() {
        let rows = integer_rows(&(0..12).collect::<Vec<_>>(), &SIGNED, &UNSIGNED);
        let old_directory = tempfile::tempdir().expect("failed to create a temporary directory");
        let new_directory = tempfile::tempdir().expect("failed to create a temporary directory");
        create_directory_without_fast_metadata(&rows, old_directory.path());

        let old = index_with_stored_columns(&rows, Some(old_directory.path()))
            .expect("an index without fast metadata still opens");
        let new = index_with_stored_columns(&rows, Some(new_directory.path()))
            .expect("failed to create the index");
        let filter = col("s").gt_eq(lit(-1_i64));
        for index in [&old, &new] {
            write_segment(index, rows.clone()).await;
            index
                .compute_index(vec![integer_rows(
                    &[3, 30],
                    &[Some(7), Some(8)],
                    &[None; 2],
                )])
                .await
                .expect("failed to compute_index");
        }
        let expected = ranked(&new, "common", std::slice::from_ref(&filter), 1000).await;
        assert_eq!(sorted_ids(&expected), [3, 4, 5, 6, 7, 8, 9, 10, 11, 30]);
        assert_eq!(
            sorted_ids(&ranked(&old, "common", std::slice::from_ref(&filter), 1000).await),
            sorted_ids(&expected)
        );
        assert!(!is_fast(&old, "s"), "writes keep the persisted schema");
        assert!(is_fast(&new, "s"));
        assert!(!served_by_fast_field(&old, &filter, 30));
        assert!(served_by_fast_field(&new, &filter, 30));

        // An earlier version checks a new index against its own schema, which is not fast.
        ensure_persisted_schema_matches(
            new_directory.path(),
            new.reader.searcher().schema(),
            old.reader.searcher().schema(),
            &BTreeMap::new(),
        )
        .expect("an earlier version still opens a new index");
    }

    #[tokio::test]
    async fn two_tables_with_fast_metadata_stay_separate() {
        let directories =
            [(); 2].map(|()| tempfile::tempdir().expect("failed to create a temporary directory"));
        let rows = [
            integer_rows(&[1, 2], &[Some(1), Some(2)], &[None; 2]),
            integer_rows(&[3, 4], &[Some(1), Some(2)], &[None; 2]),
        ];
        let indexes = [0, 1].map(|i| {
            index_with_stored_columns(&rows[i], Some(directories[i].path()))
                .expect("failed to create the index")
        });
        let (first, second) = tokio::join!(
            indexes[0].compute_index(vec![rows[0].clone()]),
            indexes[1].compute_index(vec![rows[1].clone()]),
        );
        first.expect("failed to compute_index");
        second.expect("failed to compute_index");

        index_with_stored_columns(&rows[1], Some(directories[0].path()))
            .expect_err("a directory has one writer");

        let filter = [col("s").gt_eq(lit(2_i64))];
        for (index, expected) in indexes.iter().zip([2, 4]) {
            assert_eq!(
                sorted_ids(&ranked(index, "common", &filter, 1000).await),
                [expected]
            );
            assert!(served_by_fast_field(index, &filter[0], expected));
        }
    }

    /// A segment whose documents are all in range scores like any other segment, so an equal hit
    /// in it is not pushed past the limit.
    #[tokio::test]
    async fn query_string_ranges_score_alike_in_every_segment() {
        let covered = integer_rows(&[1, 2], &[Some(5), Some(6)], &[None; 2]);
        let partial = integer_rows(&[3, 4], &[Some(7), Some(100)], &[None; 2]);
        let old_directory = tempfile::tempdir().expect("failed to create a temporary directory");
        create_directory_without_fast_metadata(&covered, old_directory.path());
        let old = index_with_stored_columns(&covered, Some(old_directory.path()))
            .expect("failed to open the index");
        let new = index_with_stored_columns(&covered, None).expect("failed to create the index");
        for index in [&old, &new] {
            write_segment(index, covered.clone()).await;
            write_segment(index, partial.clone()).await;
        }
        assert!(!is_fast(&old, "s"));
        assert!(is_fast(&new, "s"));

        let pushed = [col("id").gt_eq(lit(0_i64))];
        let cases: [(&str, &[Expr]); 6] = [
            ("common AND s:[1 TO 10]", &[]),
            ("+common s:[1 TO 10]", &[]),
            ("common AND (common AND s:[1 TO 10])", &[]),
            ("common AND s:[1 TO 10]", &pushed),
            ("s:[1 TO 10]", &pushed),
            ("s:[1 TO 10]", &[]),
        ];
        for (query, filters) in cases {
            for limit in [1, 2, 1000] {
                let expected = ranked(&old, query, filters, limit).await;
                assert_eq!(expected[0].0, 1, "{query}: the smallest key wins the tie");
                assert_eq!(
                    ranked(&new, query, filters, limit).await,
                    expected,
                    "{query}, limit {limit}, {filters:?}"
                );
            }
        }

        // Boosts whose product is exactly 1.0 hide the range from the rewrite.
        let nested = "(common AND s:[1 TO 10]^0.5)^2";
        let expected = ranked(&old, nested, &[], 1000).await;
        let found = ranked(&new, nested, &[], 1000).await;
        assert_eq!(sorted_ids(&found), sorted_ids(&expected));
        for (id, score) in found {
            let (_, before) = expected
                .iter()
                .find(|(other, _)| *other == id)
                .expect("same rows");
            let lost = if id < 3 { 1.0 } else { 0.0 };
            assert!(
                (before - score - lost).abs() < 1e-5,
                "{id}: {before} {score}"
            );
        }
    }

    /// A column that was part of the primary key when the directory was created keeps its scores
    /// after it leaves the configured key.
    #[tokio::test]
    async fn a_former_primary_key_column_is_not_rescored() {
        let rows = |attributes: &[&str], timestamps: &[i64]| {
            RecordBatch::try_from_iter(vec![
                (
                    "attributes",
                    Arc::new(StringArray::from(attributes.to_vec())) as ArrayRef,
                ),
                (
                    "id",
                    Arc::new(Int64Array::from(timestamps.to_vec())) as ArrayRef,
                ),
                (
                    "content",
                    Arc::new(StringArray::from(vec!["term"; timestamps.len()])) as ArrayRef,
                ),
            ])
            .expect("Failed to create test batch")
        };
        let covered = rows(&["a"], &[1]);
        let directory = tempfile::tempdir().expect("failed to create a temporary directory");
        let open = |primary_key: &[&str]| {
            FullTextDatabaseIndex::try_new(
                Arc::new(
                    MemTable::try_new(covered.schema(), vec![vec![covered.clone()]])
                        .expect("Failed to create test table"),
                ),
                vec!["content".to_string()],
                Some(primary_key.iter().map(|p| (*p).to_string()).collect()),
                Some(directory.path().to_path_buf()),
                &["id".to_string(), "content".to_string()],
                false,
            )
            .expect("failed to open the index")
        };
        let index = open(&["attributes", "id"]);
        write_segment(&index, covered.clone()).await;
        write_segment(&index, rows(&["b", "c"], &[2, 3])).await;
        drop(index);

        let index = open(&["attributes"]);
        let query = "term AND id:[1 TO 2]";
        let searcher = index.reader.searcher();
        let schema = searcher.schema().clone();
        assert!(is_fast(&index, "id"));
        let content = schema
            .get_field("content")
            .expect("content is in the index");
        let id = schema.get_field("id").expect("id is in the index");
        let unwrapped = tantivy::query::QueryParser::for_index(searcher.index(), vec![content])
            .parse_query(query)
            .expect("the query parses");
        let expected = searcher
            .search(
                &unwrapped,
                &tantivy::collector::TopDocs::with_limit(10).order_by_score(),
            )
            .expect("search runs")
            .into_iter()
            .map(|(score, address)| {
                let document: TantivyDocument = searcher.doc(address).expect("stored document");
                let key = tantivy::schema::OwnedValue::from(
                    document.get_first(id).expect("id is stored"),
                );
                let tantivy::schema::OwnedValue::I64(key) = key else {
                    panic!("id is an integer, got {key:?}");
                };
                (key, f64::from(score))
            })
            .collect::<Vec<_>>();
        assert_eq!(sorted_ids(&expected), [1, 2]);
        assert_eq!(ranked(&index, query, &[], 1000).await, expected);
        assert_eq!(ranked(&index, query, &[], 1).await, expected[..1]);
    }
}
