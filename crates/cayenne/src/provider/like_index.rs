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

//! Answers `column LIKE '%word%'` from an index of the column's words instead
//! of the column itself.
//!
//! One immutable run per data file maps each word of one string column to the
//! rows that hold it ([`cayenne_text_search::containment`], which also proves
//! why the answer is exact). A scan whose predicate has such a conjunct, or an
//! `AND`/`OR` of them, takes the rows from the run as each file opens and
//! leaves the conjunct out of the file's filter, so the column's segments are
//! not read to evaluate it. Every other file, pattern and failure keeps the
//! ordinary scan.
//!
//! # When runs exist
//!
//! A column is indexed only once [`ADMIT_AFTER_SCANS`] scans searched it, and
//! only while scans keep doing so ([`COLUMN_IDLE`]). Writes do nothing for the
//! index. A background pass on the instance that writes the table reads back
//! the live files that have no run, one at a time, uploads each run and then
//! registers it ([`IndexRunRecord`]) in the table's committed state. A file is
//! indexed once it is large or has outlived [`SETTLE`], so files that
//! compaction is about to merge are not.
//!
//! # Lifecycle
//!
//! A run is named after the one data file it covers. Registration is refused
//! once that file is gone, and the orphan sweep retires the run then, so a run
//! outlives every snapshot that can read its file. A replica reads the runs the
//! writer registered and never builds any.
//!
//! Position deletes are not in a run: the opener intersects the rows it names
//! with the file's deletion vectors, and key deletes are filtered above the
//! scan.
//!
//! # Memory
//!
//! Dictionaries and answers live in one process-wide store, least recently used
//! out first. What it holds is taken out of the predicate cache's budget, at
//! most half of it, so a process that never uses the index loses nothing. A
//! read and a build reserve what they hold in the memory pool, and give up,
//! leaving the ordinary scan, when it refuses.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{Duration, Instant};

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::UInt64Type;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use cayenne_text_search::containment::{
    self, BuildError, BuildLimits, Dictionary, MatchLimits, Matches, RunBuilder,
};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::logical_expr::{Expr, Operator};
use datafusion_datasource::PartitionedFile;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, LikeExpr, Literal};
use datafusion_physical_expr::utils::split_conjunction;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parking_lot::Mutex;
use roaring::{RoaringBitmap, RoaringTreemap};
use tokio::sync::{OnceCell, Semaphore};
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::{DType, Nullability};
use vortex::file::OpenOptionsSessionExt;
use vortex::layout::layouts::row_idx::row_idx;
use vortex_datafusion::{
    VortexAccessPlan, VortexConjunctEvaluator, VortexRuntimeAccessPlanProvider,
};
use vortex_scan::selection::Selection;
use vortex_session::VortexSession;

use super::predicate_cache::{self, string_value};
use super::scan_cache_store::{Store, StoreKey};
use crate::MetadataCatalog;
use crate::metadata::IndexRunRecord;

/// Scans that must have searched a column before it is indexed.
const ADMIT_AFTER_SCANS: u32 = 2;

/// Columns of one table indexed at a time: the most recently searched.
const MAX_INDEXED_COLUMNS: usize = 4;

/// Columns of one table whose searches are counted.
const MAX_TRACKED_COLUMNS: usize = 64;

/// A column no scan searched for this long gets no new runs.
const COLUMN_IDLE: Duration = Duration::from_hours(1);

/// How long a small file must have been live before it is indexed.
const SETTLE: Duration = Duration::from_mins(1);

/// A file at least this large is indexed without waiting for [`SETTLE`].
const LARGE_FILE_BYTES: u64 = 16 * 1024 * 1024;

/// The least time between the starts of two background passes over a table.
const PASS_INTERVAL: Duration = Duration::from_secs(10);

/// Bytes the builder of one run may hold.
const MAX_BUILD_BYTES: usize = 256 * 1024 * 1024;

/// Bytes of a run's dictionary, which a reader holds whole.
const MAX_DICTIONARY_BYTES: usize = 16 * 1024 * 1024;

/// A run larger than this must be at most half the size of the text it
/// indexes: reading more than that costs what the scan costs.
const SMALL_RUN_BYTES: usize = 1024 * 1024;

/// Words one needle may match in a file, and those of them whose rows are a
/// bitmap. A needle that matches more is answered by the ordinary scan.
const MATCH_LIMITS: MatchLimits = MatchLimits {
    postings: 4096,
    bitmaps: 50,
};

/// Bytes of postings one needle may read from a file, gaps between them
/// included.
const MAX_POSTING_BYTES: u64 = 16 * 1024 * 1024;

/// Ranges of postings at most this far apart are read as one, as the store
/// would merge them.
const POSTING_GAP_BYTES: u64 = 1024 * 1024;

/// Separate ranges of postings one needle may read from a file.
const MAX_POSTING_RANGES: usize = 64;

/// The first read of a run, which holds the whole dictionary of a small one.
const FIRST_READ_BYTES: u64 = 256 * 1024;

/// Terms of one conjunct answered from the index.
const MAX_TERMS: usize = 16;

/// Bytes the store may hold until the runtime sets its budget.
const DEFAULT_BUDGET_BYTES: usize = 32 * 1024 * 1024;

/// Bytes an entry costs beyond a dictionary: its keys and index entries.
const ENTRY_OVERHEAD_BYTES: usize = 640;

/// Runs read at once in this process.
static READS: Semaphore = Semaphore::const_new(8);

/// Runs built at once in this process.
static BUILDS: Semaphore = Semaphore::const_new(1);

static STORE: LazyLock<Mutex<Store<EntryKey, Cached>>> =
    LazyLock::new(|| Mutex::new(Store::new(DEFAULT_BUDGET_BYTES)));

static NEXT_INDEX_ID: AtomicU64 = AtomicU64::new(1);

/// Bounds the store by `bytes`, which are part of the predicate cache's budget.
pub(crate) fn set_budget(bytes: usize) {
    let mut store = STORE.lock();
    store.resize(bytes);
    predicate_cache::lend_budget(store.bytes());
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct EntryKey {
    index: u64,
    file: Arc<str>,
    column: Arc<str>,
    /// The needle whose rows the entry holds, or `None` for the dictionary.
    needle: Option<Arc<str>>,
}

impl StoreKey for EntryKey {
    fn table(&self) -> u64 {
        self.index
    }

    fn file(&self) -> &Arc<str> {
        &self.file
    }
}

/// The rows of a file that contain a needle, or `None` when the needle matches
/// too much of the file's dictionary to answer from it.
type Answer = Option<Arc<RoaringTreemap>>;

#[derive(Clone)]
enum Cached {
    Dictionary(Arc<Dictionary>),
    Rows(Answer),
}

/// One search of one column: `column LIKE '%needle%'`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Term {
    column: Arc<str>,
    needle: Arc<str>,
}

/// How a conjunct combines its terms, by their positions in
/// [`Condition::terms`]. Without a negation, the rows where it is TRUE are the
/// intersection (`All`) or union (`Any`) of the rows where its parts are,
/// whatever is NULL.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Shape {
    Term(usize),
    All(Box<Shape>, Box<Shape>),
    Any(Box<Shape>, Box<Shape>),
}

/// A conjunct the index can decide.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Condition {
    terms: Vec<Term>,
    shape: Shape,
}

impl Condition {
    /// `conjunct` as a combination of searches of `file_schema`'s own string
    /// columns, or `None` when any part of it is anything else.
    fn of(conjunct: &PhysicalExprRef, file_schema: &Schema) -> Option<Self> {
        let mut terms = Vec::new();
        let shape = Self::shape(conjunct, file_schema, &mut terms)?;
        Some(Self { terms, shape })
    }

    fn shape(expr: &PhysicalExprRef, file_schema: &Schema, terms: &mut Vec<Term>) -> Option<Shape> {
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            let combine = match binary.op() {
                Operator::And => Shape::All,
                Operator::Or => Shape::Any,
                _ => return None,
            };
            let left = Self::shape(binary.left(), file_schema, terms)?;
            let right = Self::shape(binary.right(), file_schema, terms)?;
            return Some(combine(Box::new(left), Box::new(right)));
        }
        let like = expr.downcast_ref::<LikeExpr>()?;
        if like.negated() || like.case_insensitive() || terms.len() >= MAX_TERMS {
            return None;
        }
        let column = like.expr().downcast_ref::<Column>()?;
        if !is_string(file_schema.field_with_name(column.name()).ok()?.data_type()) {
            return None;
        }
        let pattern = string_value(like.pattern().downcast_ref::<Literal>()?.value())?;
        terms.push(Term {
            column: Arc::from(column.name()),
            needle: Arc::from(containment::needle(pattern)?),
        });
        Some(Shape::Term(terms.len() - 1))
    }

    /// The rows where the conjunct is TRUE, given those of each term.
    fn rows(shape: &Shape, answers: &[Arc<RoaringTreemap>]) -> RoaringTreemap {
        match shape {
            Shape::Term(term) => answers[*term].as_ref().clone(),
            Shape::All(left, right) => Self::rows(left, answers) & Self::rows(right, answers),
            Shape::Any(left, right) => Self::rows(left, answers) | Self::rows(right, answers),
        }
    }
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Whether any of a scan's filters may hold a search the index answers: a cheap
/// check that keeps every other scan free of the index.
pub(crate) fn may_answer(filters: &[Expr]) -> bool {
    use datafusion::common::tree_node::TreeNode;
    filters.iter().any(|filter| {
        filter
            .exists(|expr| {
                Ok(match expr {
                    Expr::Like(like) if !like.negated && !like.case_insensitive => {
                        match like.pattern.as_ref() {
                            Expr::Literal(value, _) => string_value(value)
                                .is_some_and(|pattern| containment::needle(pattern).is_some()),
                            _ => false,
                        }
                    }
                    _ => false,
                })
            })
            .unwrap_or(false)
    })
}

/// Counts that let a check prove which path answered a search. Process-local,
/// never exported as metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LikeIndexCounters {
    /// Runs this instance built and registered.
    pub runs_built: u64,
    /// Files found not worth or not possible to index.
    pub files_declined: u64,
    /// Conjuncts a file open took from a run.
    pub conjuncts_decided: u64,
    /// Conjuncts the index supports that a file open left to the scan.
    pub conjuncts_scanned: u64,
    /// Dictionaries read from the store.
    pub dictionary_reads: u64,
}

#[derive(Default)]
struct Counters {
    runs_built: AtomicU64,
    files_declined: AtomicU64,
    conjuncts_decided: AtomicU64,
    conjuncts_scanned: AtomicU64,
    dictionary_reads: AtomicU64,
}

struct SeenColumn {
    scans: u32,
    last_used: Instant,
}

/// Reads of one kind in progress, so that concurrent opens of a file share one.
type InFlight<T> = Mutex<HashMap<EntryKey, Arc<OnceCell<T>>>>;

/// One table's side of the index: which columns its scans search, and its
/// entries in the process-wide store.
pub(crate) struct LikeIndex {
    id: u64,
    columns: Mutex<HashMap<Arc<str>, SeenColumn>>,
    dictionaries: InFlight<Option<Arc<Dictionary>>>,
    answers: InFlight<Answer>,
    counters: Counters,
}

impl fmt::Debug for LikeIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LikeIndex")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Default for LikeIndex {
    fn default() -> Self {
        Self {
            id: NEXT_INDEX_ID.fetch_add(1, Ordering::Relaxed),
            columns: Mutex::default(),
            dictionaries: Mutex::default(),
            answers: Mutex::default(),
            counters: Counters::default(),
        }
    }
}

impl Drop for LikeIndex {
    fn drop(&mut self) {
        self.drop_entries();
    }
}

impl LikeIndex {
    pub(crate) fn counters(&self) -> LikeIndexCounters {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        LikeIndexCounters {
            runs_built: load(&self.counters.runs_built),
            files_declined: load(&self.counters.files_declined),
            conjuncts_decided: load(&self.counters.conjuncts_decided),
            conjuncts_scanned: load(&self.counters.conjuncts_scanned),
            dictionary_reads: load(&self.counters.dictionary_reads),
        }
    }

    pub(crate) fn note_built(&self) {
        self.counters.runs_built.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_declined(&self) {
        self.counters.files_declined.fetch_add(1, Ordering::Relaxed);
    }

    /// Drops every entry of this table.
    pub(crate) fn drop_entries(&self) {
        let dropped = {
            let mut store = STORE.lock();
            let dropped = store.drop_table(self.id);
            if !dropped.is_empty() {
                predicate_cache::lend_budget(store.bytes());
            }
            dropped
        };
        // Freed once the lock is released.
        drop(dropped);
    }

    /// Makes the entries of retired files the first evicted.
    pub(crate) fn retire<'a>(&self, paths: impl IntoIterator<Item = &'a Path>) {
        let names: HashSet<&str> = paths.into_iter().filter_map(Path::filename).collect();
        if !names.is_empty() {
            STORE.lock().demote_files(self.id, &names);
        }
    }

    /// Records that one more scan searched `columns`.
    fn observe<'a>(&self, columns: impl IntoIterator<Item = &'a Arc<str>>) {
        let now = Instant::now();
        let mut seen = self.columns.lock();
        for column in columns {
            if !seen.contains_key(column) && seen.len() >= MAX_TRACKED_COLUMNS {
                let oldest = seen
                    .iter()
                    .min_by_key(|(_, column)| column.last_used)
                    .map(|(name, _)| Arc::clone(name));
                if let Some(oldest) = oldest {
                    seen.remove(&oldest);
                }
            }
            let column = seen.entry(Arc::clone(column)).or_insert(SeenColumn {
                scans: 0,
                last_used: now,
            });
            column.scans = column.scans.saturating_add(1);
            column.last_used = now;
        }
    }

    /// The columns to index now, the most recently searched first.
    pub(crate) fn admitted_columns(&self) -> Vec<Arc<str>> {
        let seen = self.columns.lock();
        let mut admitted: Vec<_> = seen
            .iter()
            .filter(|(_, column)| {
                column.scans >= ADMIT_AFTER_SCANS && column.last_used.elapsed() <= COLUMN_IDLE
            })
            .collect();
        admitted.sort_unstable_by_key(|(_, column)| std::cmp::Reverse(column.last_used));
        admitted
            .into_iter()
            .take(MAX_INDEXED_COLUMNS)
            .map(|(name, _)| Arc::clone(name))
            .collect()
    }

    fn cached(key: &EntryKey) -> Option<Cached> {
        STORE.lock().get(key)
    }

    fn keep(key: EntryKey, value: Cached, bytes: usize) {
        let mut store = STORE.lock();
        store.insert(key, value, bytes);
        predicate_cache::lend_budget(store.bytes());
    }
}

/// Runs `read` for `key` unless another caller already is, and returns what it
/// returned. A caller that leaves mid-read leaves it to the next one waiting.
async fn shared<T: Clone>(
    in_flight: &InFlight<T>,
    key: &EntryKey,
    read: impl Future<Output = T>,
) -> T {
    /// Takes the cell out with its last caller, finished or not.
    struct Leave<'a, T> {
        in_flight: &'a InFlight<T>,
        key: &'a EntryKey,
        cell: Arc<OnceCell<T>>,
    }
    impl<T> Drop for Leave<'_, T> {
        fn drop(&mut self) {
            let mut in_flight = self.in_flight.lock();
            // Counted under the lock callers clone it under: the map's, and this.
            if Arc::strong_count(&self.cell) <= 2 {
                in_flight.remove(self.key);
            }
        }
    }
    let leave = Leave {
        in_flight,
        key,
        cell: Arc::clone(in_flight.lock().entry(key.clone()).or_default()),
    };
    leave.cell.get_or_init(|| read).await.clone()
}

/// What a scan needs to find and read a table's runs.
pub(crate) struct RunSource {
    pub(crate) catalog: Arc<dyn MetadataCatalog>,
    pub(crate) table_id: String,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) table_root: Path,
    pub(crate) pool: Arc<dyn MemoryPool>,
    /// Asks the table to index the files that have no run.
    pub(crate) request_build: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// The index's view of one table scan, shared by its branches, so one query
/// counts as one search of each column.
pub(crate) struct LikeIndexScan {
    index: Arc<LikeIndex>,
    source: RunSource,
    observed: OnceLock<()>,
    /// The table's registered runs, by index key and run name, with their
    /// sizes, listed when the scan opens its first file.
    runs: OnceCell<HashMap<(String, String), u64>>,
}

impl LikeIndexScan {
    pub(crate) fn new(index: Arc<LikeIndex>, source: RunSource) -> Self {
        Self {
            index,
            source,
            observed: OnceLock::new(),
            runs: OnceCell::new(),
        }
    }

    /// The provider for one file branch of the scan, whose files have
    /// `file_schema`. `cache` is asked first, and the index decides only what
    /// it left.
    pub(crate) fn provider(
        self: &Arc<Self>,
        file_schema: Arc<Schema>,
        cache: Arc<dyn VortexRuntimeAccessPlanProvider>,
    ) -> Arc<dyn VortexRuntimeAccessPlanProvider> {
        Arc::new(LikeIndexAccessPlanProvider {
            scan: Arc::clone(self),
            file_schema,
            cache,
        })
    }

    fn observe(&self, conditions: &[(&PhysicalExprRef, Condition)]) {
        self.observed.get_or_init(|| {
            let columns: HashSet<&Arc<str>> = conditions
                .iter()
                .flat_map(|(_, condition)| &condition.terms)
                .map(|term| &term.column)
                .collect();
            self.index.observe(columns);
            if let Some(request_build) = &self.source.request_build
                && !self.index.admitted_columns().is_empty()
            {
                request_build();
            }
        });
    }

    async fn runs(&self) -> &HashMap<(String, String), u64> {
        self.runs
            .get_or_init(|| async {
                match self.source.catalog.list_index_runs(&self.source.table_id).await {
                    Ok(runs) => runs
                        .into_iter()
                        .filter(|run| owns_index_key(&run.index_key))
                        .map(|run| ((run.index_key, run.run_name), run.size_bytes))
                        .collect(),
                    Err(error) => {
                        tracing::debug!(table = %self.source.table_id, %error, "Could not list the text index's runs; the scan reads the column");
                        HashMap::new()
                    }
                }
            })
            .await
    }

    /// The rows of the file named `name` that satisfy `condition`, or `None`
    /// when a run is missing, unreadable or matched too widely.
    async fn rows(
        &self,
        name: &Arc<str>,
        file_bytes: u64,
        condition: &Condition,
    ) -> Option<RoaringTreemap> {
        let runs = self.runs().await;
        let mut found = Vec::with_capacity(condition.terms.len());
        // Every run is looked up before any is read: one missing leaves the
        // conjunct to the scan.
        for term in &condition.terms {
            let id = (
                containment::index_key(&term.column),
                containment::run_name(name),
            );
            let run_bytes = *runs.get(&id)?;
            found.push((term, id, run_bytes));
        }
        let mut answers = Vec::with_capacity(found.len());
        for (term, (index_key, run_name), run_bytes) in found {
            let run = Run {
                scan: self,
                name,
                file_bytes,
                column: &term.column,
                path: cayenne_text_search::object_path(
                    &self.source.table_root,
                    &index_key,
                    &run_name,
                ),
                bytes: run_bytes,
            };
            answers.push(run.answer(&term.needle).await?);
        }
        Some(Condition::rows(&condition.shape, &answers))
    }
}

/// One registered run, as a scan reads it.
struct Run<'a> {
    scan: &'a LikeIndexScan,
    name: &'a Arc<str>,
    file_bytes: u64,
    column: &'a Arc<str>,
    path: Path,
    bytes: u64,
}

impl Run<'_> {
    fn key(&self, needle: Option<&Arc<str>>) -> EntryKey {
        EntryKey {
            index: self.scan.index.id,
            file: Arc::clone(self.name),
            column: Arc::clone(self.column),
            needle: needle.cloned(),
        }
    }

    async fn answer(&self, needle: &Arc<str>) -> Answer {
        let key = self.key(Some(needle));
        if let Some(Cached::Rows(rows)) = LikeIndex::cached(&key) {
            return rows;
        }
        shared(&self.scan.index.answers, &key, async {
            // Kept by a read that finished since the look above.
            if let Some(Cached::Rows(rows)) = LikeIndex::cached(&key) {
                return rows;
            }
            match self.read_answer(needle).await {
                Ok(rows) => {
                    let (rows, bytes) = match rows {
                        Some(rows) => {
                            let (rows, bytes) = predicate_cache::stored(&rows);
                            (Some(rows), bytes)
                        }
                        None => (None, ENTRY_OVERHEAD_BYTES),
                    };
                    LikeIndex::keep(key.clone(), Cached::Rows(rows.clone()), bytes);
                    rows
                }
                Err(error) => {
                    tracing::debug!(run = %self.path, %error, "Could not read a text index run; the scan reads the column");
                    None
                }
            }
        })
        .await
    }

    async fn read_answer(&self, needle: &Arc<str>) -> Result<Option<RoaringTreemap>, String> {
        let Some(dictionary) = self.dictionary().await else {
            return Err("its dictionary is unavailable".to_string());
        };
        let searched = Arc::clone(&dictionary);
        let searched_needle = Arc::clone(needle);
        let matches = blocking(move || searched.matches(&searched_needle, MATCH_LIMITS)).await?;
        let postings = match matches {
            Matches::OverLimit => return Ok(None),
            Matches::Postings(postings) if postings.is_empty() => {
                return Ok(Some(RoaringTreemap::new()));
            }
            Matches::Postings(postings) => postings,
        };
        let Some((ranges, bytes)) = coalesce(&postings) else {
            return Ok(None);
        };
        // The postings, and the bitmaps decoded from them.
        let reservation =
            MemoryConsumer::new("CayenneTextIndexRead").register(&self.scan.source.pool);
        reservation
            .try_grow(bytes.saturating_mul(2))
            .map_err(|error| error.to_string())?;
        let parts = {
            let _permit = READS.acquire().await.map_err(|error| error.to_string())?;
            self.scan
                .source
                .store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(|error| error.to_string())?
        };
        let rows =
            blocking(move || union(&postings, &ranges, &parts, dictionary.row_count())).await??;
        Ok(Some(rows))
    }

    async fn dictionary(&self) -> Option<Arc<Dictionary>> {
        let key = self.key(None);
        if let Some(Cached::Dictionary(dictionary)) = LikeIndex::cached(&key) {
            return Some(dictionary);
        }
        shared(&self.scan.index.dictionaries, &key, async {
            if let Some(Cached::Dictionary(dictionary)) = LikeIndex::cached(&key) {
                return Some(dictionary);
            }
            match self.read_dictionary().await {
                Ok(dictionary) => {
                    let dictionary = Arc::new(dictionary);
                    LikeIndex::keep(
                        key.clone(),
                        Cached::Dictionary(Arc::clone(&dictionary)),
                        dictionary.memory_bytes() + ENTRY_OVERHEAD_BYTES,
                    );
                    Some(dictionary)
                }
                Err(error) => {
                    tracing::debug!(run = %self.path, %error, "Could not read a text index dictionary; the scan reads the column");
                    None
                }
            }
        })
        .await
    }

    async fn read_dictionary(&self) -> Result<Dictionary, String> {
        let store = &self.scan.source.store;
        let reservation =
            MemoryConsumer::new("CayenneTextIndexRead").register(&self.scan.source.pool);
        let _permit = READS.acquire().await.map_err(|error| error.to_string())?;
        let first_bytes = self.bytes.min(FIRST_READ_BYTES);
        reservation
            .try_grow(to_usize(first_bytes)?)
            .map_err(|error| error.to_string())?;
        let first = store
            .get_range(&self.path, 0..first_bytes)
            .await
            .map_err(|error| error.to_string())?;
        let header_bytes =
            Dictionary::header_bytes(&first, self.bytes).map_err(|error| error.to_string())?;
        let header_len = to_usize(header_bytes)?;
        // A builder counts everything but the prefix and the file's name.
        if header_len > MAX_DICTIONARY_BYTES + 64 * 1024 {
            return Err(format!("its dictionary of {header_len} bytes is too large"));
        }
        reservation
            .try_grow(header_len)
            .map_err(|error| error.to_string())?;
        let mut header = Vec::with_capacity(header_len);
        header.extend_from_slice(&first[..header_len.min(first.len())]);
        if header_bytes > first_bytes {
            let rest = store
                .get_range(&self.path, first_bytes..header_bytes)
                .await
                .map_err(|error| error.to_string())?;
            header.extend_from_slice(&rest);
        }
        let run_bytes = self.bytes;
        let dictionary = blocking(move || Dictionary::decode(Bytes::from(header), run_bytes))
            .await?
            .map_err(|error| error.to_string())?;
        if !dictionary.covers(self.name, self.file_bytes) {
            return Err("it covers another data file".to_string());
        }
        self.scan
            .index
            .counters
            .dictionary_reads
            .fetch_add(1, Ordering::Relaxed);
        Ok(dictionary)
    }
}

fn to_usize(bytes: u64) -> Result<usize, String> {
    usize::try_from(bytes).map_err(|error| error.to_string())
}

/// Runs CPU work off the runtime's threads.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| error.to_string())
}

/// `postings`, in increasing order, as the ranges to request and their total
/// size, or `None` when that is more than one needle may read. Ranges as close
/// as a store merges are merged here, so the size is what the store reads.
fn coalesce(postings: &[Range<u64>]) -> Option<(Vec<Range<u64>>, usize)> {
    let mut ranges: Vec<Range<u64>> = Vec::new();
    for posting in postings {
        match ranges.last_mut() {
            Some(last) if posting.start.saturating_sub(last.end) <= POSTING_GAP_BYTES => {
                last.end = posting.end;
            }
            _ => ranges.push(posting.clone()),
        }
    }
    let bytes: u64 = ranges.iter().map(|range| range.end - range.start).sum();
    (bytes <= MAX_POSTING_BYTES && ranges.len() <= MAX_POSTING_RANGES)
        .then_some((ranges, usize::try_from(bytes).ok()?))
}

/// The union of `postings`, read from `parts`, the bytes of `ranges`.
fn union(
    postings: &[Range<u64>],
    ranges: &[Range<u64>],
    parts: &[Bytes],
    row_count: u64,
) -> Result<RoaringTreemap, String> {
    let mut rows = RoaringBitmap::new();
    let mut parts = ranges.iter().zip(parts);
    let mut part = parts.next();
    for posting in postings {
        while part.is_some_and(|(range, _)| range.end < posting.end) {
            part = parts.next();
        }
        let encoded = part
            .and_then(|(range, bytes)| {
                let start = usize::try_from(posting.start.checked_sub(range.start)?).ok()?;
                let end = usize::try_from(posting.end - range.start).ok()?;
                bytes.get(start..end)
            })
            .ok_or("a posting was not read whole")?;
        containment::add_posting(encoded, row_count, &mut rows)
            .map_err(|error| error.to_string())?;
    }
    Ok(RoaringTreemap::from_bitmaps([(0, rows)]))
}

/// Decides a file's searches from its runs, after the predicate cache.
struct LikeIndexAccessPlanProvider {
    scan: Arc<LikeIndexScan>,
    file_schema: Arc<Schema>,
    cache: Arc<dyn VortexRuntimeAccessPlanProvider>,
}

impl fmt::Debug for LikeIndexAccessPlanProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LikeIndexAccessPlanProvider")
            .field("cache", &self.cache)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl VortexRuntimeAccessPlanProvider for LikeIndexAccessPlanProvider {
    async fn runtime_access_plan_for_file(
        &self,
        file: &PartitionedFile,
        predicate: Option<&PhysicalExprRef>,
        evaluator: &Arc<dyn VortexConjunctEvaluator>,
    ) -> Option<Arc<VortexAccessPlan>> {
        let cached = self
            .cache
            .runtime_access_plan_for_file(file, predicate, evaluator)
            .await;
        let conditions: Vec<(&PhysicalExprRef, Condition)> = predicate
            .map(split_conjunction)
            .into_iter()
            .flatten()
            .filter_map(|conjunct| Some((conjunct, Condition::of(conjunct, &self.file_schema)?)))
            .collect();
        if conditions.is_empty() {
            return cached;
        }
        self.scan.observe(&conditions);
        let Some(name) = file.object_meta.location.filename() else {
            return cached;
        };
        let name: Arc<str> = Arc::from(name);
        let counters = &self.scan.index.counters;
        let mut plan = cached;
        for (conjunct, condition) in &conditions {
            if let Some(plan) = plan.as_deref() {
                if plan.is_empty() {
                    break;
                }
                if plan.decided_conjuncts().contains(conjunct) {
                    continue;
                }
            }
            let Some(rows) = self
                .scan
                .rows(&name, file.object_meta.size, condition)
                .await
            else {
                counters.conjuncts_scanned.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            counters.conjuncts_decided.fetch_add(1, Ordering::Relaxed);
            let decided = VortexAccessPlan::default()
                .with_selection(Selection::IncludeRoaring(rows))
                .with_decided_conjuncts(vec![Arc::clone(conjunct)]);
            plan = Some(Arc::new(match plan {
                None => decided,
                Some(plan) => plan.intersect(&decided),
            }));
        }
        plan
    }
}

/// Whether a run of this index is registered under `key`.
pub(crate) fn owns_index_key(key: &str) -> bool {
    key.starts_with(containment::INDEX_KEY_PREFIX)
}

/// One table's background builds. A table's write clones share it.
pub(crate) struct LikeIndexBuilds {
    /// Held by the pass that runs, of which there is at most one.
    pub(crate) running: Arc<tokio::sync::Mutex<()>>,
    /// How long a small file must have been live before a background pass
    /// indexes it: [`SETTLE`], unless a test set it.
    pub(crate) settle: Mutex<Duration>,
    state: Mutex<BuildState>,
}

impl Default for LikeIndexBuilds {
    fn default() -> Self {
        Self {
            running: Arc::default(),
            settle: Mutex::new(SETTLE),
            state: Mutex::default(),
        }
    }
}

#[derive(Default)]
struct BuildState {
    last_pass: Option<Instant>,
    /// When a pass first found each live file.
    found: HashMap<String, Instant>,
    /// Files that cannot have a run, by index key and file name.
    declined: HashSet<(String, String)>,
}

impl LikeIndexBuilds {
    /// Whether a background pass is due; the caller then starts one.
    pub(crate) fn due(&self) -> bool {
        self.state
            .lock()
            .last_pass
            .is_none_or(|last| last.elapsed() >= PASS_INTERVAL)
    }

    /// Starts a pass over the table's live files `files`, their names and
    /// sizes: forgets what it knows of others, and returns those that are large
    /// or were first found at least `settle` ago.
    pub(crate) fn start_pass(
        &self,
        files: Vec<(String, u64)>,
        settle: Duration,
    ) -> Vec<(String, u64)> {
        let now = Instant::now();
        let live: HashSet<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
        let mut state = self.state.lock();
        state.last_pass = Some(now);
        state.found.retain(|name, _| live.contains(name.as_str()));
        state
            .declined
            .retain(|(_, name)| live.contains(name.as_str()));
        drop(live);
        files
            .into_iter()
            .filter(|(name, bytes)| {
                let found = *state.found.entry(name.clone()).or_insert(now);
                *bytes >= LARGE_FILE_BYTES || now.duration_since(found) >= settle
            })
            .collect()
    }

    pub(crate) fn decline(&self, index_key: &str, file: &str) {
        self.state
            .lock()
            .declined
            .insert((index_key.to_string(), file.to_string()));
    }

    pub(crate) fn is_declined(&self, index_key: &str, file: &str) -> bool {
        self.state
            .lock()
            .declined
            .contains(&(index_key.to_string(), file.to_string()))
    }
}

/// Why a file got no run.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NoRun {
    /// It cannot have one: its content never changes.
    Ineligible(String),
    /// Nothing about the file: a later pass tries again.
    Failed(String),
}

/// A data file to index.
pub(crate) struct BuildInput {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) path: Path,
    pub(crate) name: String,
    pub(crate) bytes: u64,
    pub(crate) column: Arc<str>,
}

/// Reads `input`'s column back from the finished file and encodes its run, with
/// the file's row count. Decoding and encoding are CPU work, so it all runs on
/// the blocking pool. It stops early once `closed` is set.
pub(crate) async fn build_run(
    input: BuildInput,
    pool: &Arc<dyn MemoryPool>,
    closed: Arc<AtomicBool>,
) -> Result<(Vec<u8>, u64), NoRun> {
    let failed = |error: &dyn fmt::Display| NoRun::Failed(error.to_string());
    let _permit = BUILDS.acquire().await.map_err(|error| failed(&error))?;
    let reservation = MemoryConsumer::new("CayenneTextIndexBuild").register(pool);
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        runtime.block_on(read_back(&input, &closed, |bytes| {
            reservation
                .try_resize(bytes)
                .map_err(|error| NoRun::Failed(error.to_string()))
        }))
    })
    .await
    .map_err(|error| failed(&error))?
}

async fn read_back(
    input: &BuildInput,
    closed: &AtomicBool,
    reserve: impl Fn(usize) -> Result<(), NoRun>,
) -> Result<(Vec<u8>, u64), NoRun> {
    use vortex::expr::{get_item, pack, root};

    const TEXT: &str = "text";
    const ROW: &str = "row";
    let failed = |error: &dyn fmt::Display| NoRun::Failed(error.to_string());
    let from_build = |error: BuildError| match error {
        BuildError::OverLimit => NoRun::Ineligible(error.to_string()),
        BuildError::InvalidInput { .. } => NoRun::Failed(error.to_string()),
    };

    let session = VortexSession::default();
    let file = session
        .open_options()
        .open_object_store(&input.store, input.path.clone())
        .await
        .map_err(|error| failed(&error))?;
    // A file written before the column existed, or when it had another type.
    let stores_text = file
        .dtype()
        .as_struct_fields_opt()
        .and_then(|fields| fields.field(input.column.as_ref()))
        .is_some_and(|dtype| matches!(dtype, DType::Utf8(_)));
    if !stores_text {
        return Err(NoRun::Ineligible(format!(
            "the file stores no text column '{}'",
            input.column
        )));
    }
    let target = Field::new_struct(
        "",
        vec![
            Field::new(TEXT, DataType::Utf8View, true),
            Field::new(ROW, DataType::UInt64, false),
        ],
        false,
    );
    let projection = pack(
        [
            (TEXT.to_string(), get_item(input.column.as_ref(), root())),
            (ROW.to_string(), row_idx()),
        ],
        Nullability::NonNullable,
    )
    .bind(file.dtype())
    .map_err(|error| failed(&error))?;
    let row_count = file.row_count();
    let mut stream = file
        .scan()
        .map_err(|error| failed(&error))?
        .with_projection(projection)
        .into_stream()
        .map_err(|error| failed(&error))?;
    let mut builder = RunBuilder::new(BuildLimits {
        memory_bytes: MAX_BUILD_BYTES,
        header_bytes: MAX_DICTIONARY_BYTES,
    });
    let mut text_bytes = 0_usize;
    while let Some(chunk) = stream.next().await {
        if closed.load(Ordering::Acquire) {
            return Err(NoRun::Failed("the table is closing".to_string()));
        }
        let chunk = chunk.map_err(|error| failed(&error))?;
        if chunk.is_empty() {
            continue;
        }
        let mut ctx = session.create_execution_ctx();
        let array = session
            .arrow()
            .execute_arrow(chunk, Some(&target), &mut ctx)
            .map_err(|error| failed(&error))?;
        let batch = RecordBatch::from(
            array
                .as_struct_opt()
                .ok_or_else(|| NoRun::Failed("the scan returned no struct".to_string()))?,
        );
        let texts = batch
            .column(0)
            .as_string_view_opt()
            .ok_or_else(|| NoRun::Failed("the column is not text".to_string()))?;
        let rows = batch
            .column(1)
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| NoRun::Failed("the row positions are not UInt64".to_string()))?;
        for (text, row) in texts.iter().zip(rows.values()) {
            text_bytes += text.map_or(0, str::len);
            builder.add_row(*row, text).map_err(from_build)?;
        }
        // What the builder holds, and the run encoded from it.
        reserve(builder.memory_bytes().saturating_mul(2))?;
    }
    let run = builder
        .finish(&input.name, input.bytes, row_count)
        .map_err(from_build)?;
    if run.len() > SMALL_RUN_BYTES && run.len() > text_bytes / 2 {
        return Err(NoRun::Ineligible(format!(
            "an index of {} bytes saves little over {text_bytes} bytes of text",
            run.len()
        )));
    }
    Ok((run, row_count))
}

/// The registration of the run over `file`.
pub(crate) fn run_record(
    table_id: &str,
    index_key: &str,
    file: &str,
    row_count: u64,
    run_bytes: usize,
) -> IndexRunRecord {
    IndexRunRecord {
        table_id: table_id.to_string(),
        index_key: index_key.to_string(),
        run_name: containment::run_name(file),
        row_count,
        size_bytes: run_bytes as u64,
    }
}

#[cfg(test)]
mod tests;
