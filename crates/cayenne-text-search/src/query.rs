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

//! Query execution over immutable index runs and a caller-pinned data snapshot.
//!
//! The snapshot is authoritative for live files, deletion vectors, and total
//! field bytes. The executor reads headers and term postings from the supplied
//! object store, fetches phrase positions only for possible matches, and fetches
//! lengths only for surviving rows. The caller can supply a caching object store,
//! and supplies a [`RunHeaderCache`] that keeps decoded run headers between searches.
//! Results address Vortex rows directly by table-relative path and physical row.
//!
//! The query analyzer must be the same pipeline used to create the runs. This
//! module uses Tantivy query grammar, text analysis, and BM25. Term queries can
//! skip row lengths using a conservative score bound and the current top-k.
//! Boolean clauses are evaluated with set operations on Roaring bitmaps of
//! each file's rows; only rows that a phrase decides read positions. Sloppy
//! phrases count matches the way Tantivy's scored phrase search does.

mod candidates;
mod headers;
mod matching;
mod phrase_query;
mod plan;
mod postings;
mod row_sets;
mod scoring;
mod top_hits;

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore, ObjectStoreExt};
use roaring::RoaringBitmap;
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use tantivy::tokenizer::TextAnalyzer;

use crate::WORD;
use candidates::{PhraseCounts, find_candidates};
use plan::Plan;
use postings::{FilePostings, Scoring, load_files, plan_reads};
use scoring::Weights;
use top_hits::TopHits;

pub use headers::{RunFile, RunHeaderCache, RunIndex};
pub use matching::{FileMatches, MatchPlan, TextSearchConfig, matches, plan_matches};

/// One immutable run object named by the index metastore.
pub struct RunObject {
    /// Path of the run in the provided object store.
    pub path: Path,
    /// Size recorded when the object was published.
    pub size_bytes: u64,
}

/// Physical row visibility within one live data file.
pub struct FileVisibility<'a> {
    /// Physical row count before deletion vectors apply.
    pub row_count: u64,
    /// Deleted physical row numbers, in strictly increasing order.
    pub deleted_rows: &'a [u64],
}

/// File visibility and scoring statistics from one pinned Cayenne snapshot.
pub struct Snapshot<'a> {
    /// Every live indexed file by its table-relative Vortex object path.
    pub files: &'a BTreeMap<String, FileVisibility<'a>>,
    /// Sum of UTF-8 byte lengths across live rows in the indexed column.
    ///
    /// Use the same snapshot as `files`. Nulls contribute zero. Providing this
    /// statistic lets a query read individual lengths only for its matches.
    pub total_field_bytes: u64,
}

/// Error of a [`RowFilter`].
pub type FilterError = Box<dyn std::error::Error + Send + Sync>;

/// The rows that a search may return, besides matching its query.
pub trait RowFilter: Send + Sync {
    /// Whether the data file at table-relative path `file` can hold a row to keep. The search
    /// reads no phrase positions and no row lengths of other files.
    fn may_keep(&self, file: &str) -> bool;

    /// The rows to keep among `rows`, which are rows of `file` that match the query.
    fn keep(
        &self,
        file: &str,
        rows: RoaringBitmap,
    ) -> BoxFuture<'static, std::result::Result<RoaringBitmap, FilterError>>;
}

/// A search of one indexed column.
pub struct SearchRequest<'a> {
    /// Query text in Tantivy syntax.
    pub query: &'a str,
    /// The indexed column accepted by field-qualified clauses.
    pub column: &'a str,
    /// Maximum number of hits to return.
    pub limit: usize,
    regexes_allowed: bool,
    filter: Option<&'a dyn RowFilter>,
}

impl<'a> SearchRequest<'a> {
    /// A request with regexes disabled, as in Tantivy's `QueryParser`.
    #[must_use]
    pub fn new(query: &'a str, column: &'a str, limit: usize) -> Self {
        Self {
            query,
            column,
            limit,
            regexes_allowed: false,
            filter: None,
        }
    }

    /// Evaluate regex clauses such as `body:/fo.*/`.
    ///
    /// Without this, a query with a regex is searched as optional bare words,
    /// like any other query that Tantivy's query parser rejects. A regex runs
    /// over every term in the run dictionaries.
    pub fn allow_regexes(&mut self) {
        self.regexes_allowed = true;
    }

    /// Rank only the rows that `filter` keeps, so [`search`] returns the best `limit` of
    /// them. Scores do not change: BM25 statistics cover every live row. The filter sees only
    /// rows that match the query, at most [`TextSearchConfig::search_batch_size`] at a time, and
    /// [`search`] reads the lengths of only the rows it keeps.
    /// [`matches`] and [`plan_matches`] reject a request with a filter.
    pub fn filter_rows(&mut self, filter: &'a dyn RowFilter) {
        self.filter = Some(filter);
    }
}

/// A hit's physical Vortex address and score.
#[derive(Debug, PartialEq)]
pub struct Hit {
    /// Table-relative Vortex object path.
    pub file: String,
    /// Zero-based physical row number.
    pub row: u64,
    /// BM25 score normalized by UTF-8 byte length.
    pub score: f32,
}

/// Search execution error.
#[derive(Debug, Snafu)]
pub enum Error {
    /// The query uses a syntax this executor cannot evaluate.
    #[snafu(display("Unsupported full-text query syntax: {syntax}"))]
    Unsupported {
        /// Unsupported syntax family.
        syntax: &'static str,
    },
    /// Analyzer positions do not describe an ordered phrase.
    #[snafu(display("Query analyzer returned out-of-order or repeated positions"))]
    InvalidAnalyzer,
    /// An index object could not be read.
    #[snafu(display("Read full-text run '{path}': {source}"))]
    Read {
        /// Object path.
        path: Path,
        /// Object-store error.
        source: object_store::Error,
    },
    /// An index object's size differs from the size published in the metastore.
    #[snafu(display("Full-text run '{path}' has {actual} bytes, expected {expected}"))]
    ObjectSize {
        /// Object path.
        path: Path,
        /// Published size, in bytes.
        expected: u64,
        /// Size reported by the object store, in bytes.
        actual: u64,
    },
    /// An index object's header or payload violated the format.
    #[snafu(display("Invalid full-text run: {source}"))]
    Format {
        /// Format error.
        source: crate::Error,
    },
    /// The snapshot and index cannot describe a complete result together.
    #[snafu(display("Invalid full-text snapshot: {reason}"))]
    InvalidSnapshot {
        /// Condition that the snapshot violated.
        reason: &'static str,
    },
    /// Tantivy could not construct the scoring weights.
    #[snafu(display("Build full-text scoring weights: {source}"))]
    Scoring {
        /// Scoring error.
        source: tantivy::TantivyError,
    },
    /// A payload value or aggregate cannot be represented.
    #[snafu(display("Full-text query value overflow"))]
    Overflow,
    /// The request's row filter failed.
    #[snafu(display("Filter full-text matches: {source}"))]
    Filter {
        /// Filter error.
        source: FilterError,
    },
    /// A decode task was cancelled before it finished.
    #[snafu(display("Full-text decode task was cancelled"))]
    Cancelled,
}

/// Result of executing a full-text search.
pub type Result<T> = std::result::Result<T, Error>;

/// Execute Tantivy query syntax over one column: terms, exact, sloppy and
/// prefix phrases, ranges, comparisons, `IN` sets, regexes, Boolean clauses,
/// boosts, and match-all.
///
/// Bare terms are optional unless required with `AND` or `+`. As in the
/// Tantivy-backed `text_search`, a query that Tantivy rejects is searched as
/// optional bare words. A clause that names another column is an error.
/// Ranges, sets and regexes select terms from the run dictionaries and read
/// the postings of every selected term; a phrase prefix selects at most 50.
///
/// Results are ordered by descending score, then by ascending file path and
/// physical row. Supply runs for one column and analyzer in preference order. The first run
/// covering a file owns that whole file for this search, including when a merged
/// run overlaps one of its inputs. For queries without phrases, a matching row
/// whose score cannot reach the top-k can be excluded before reading its length.
///
/// # Errors
/// Returns an error for a clause on another column, invalid or incomplete
/// snapshot coverage, inconsistent object sizes, malformed payload ranges read
/// by the query, and object-store failures.
pub async fn search(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
    config: &TextSearchConfig,
) -> Result<Vec<Hit>> {
    let Some(mut plan) = plan::plan(
        request.query,
        request.column,
        request.regexes_allowed,
        analyzer,
    )?
    else {
        return Ok(Vec::new());
    };
    if request.limit == 0 {
        return Ok(Vec::new());
    }
    let total_docs = count_live_rows(snapshot)?;
    let (mut reads, shape) = plan_reads(
        store,
        headers,
        runs,
        snapshot,
        &mut plan,
        config,
        Scoring::Scored,
    )
    .await?;
    if let Some(filter) = request.filter {
        for read in &mut reads {
            if !filter.may_keep(read.name()) {
                read.skip_eager_positions();
            }
        }
    }
    // BM25 statistics need every file's postings before the first score.
    let files = load_files(store, runs, reads, shape, config).await?;
    if total_docs == 0 {
        return Ok(Vec::new());
    }
    let weights = Weights::new(
        &plan,
        files.values(),
        total_docs,
        snapshot.total_field_bytes,
    )?;
    let total_docs = usize::try_from(total_docs).unwrap_or(usize::MAX);
    let candidate_bound = if plan.matches_without_terms() {
        total_docs
    } else {
        files
            .values()
            .flat_map(|file| &file.live_counts)
            .fold(0_usize, |sum, &live| {
                sum.saturating_add(usize::try_from(live).unwrap_or(usize::MAX))
            })
            .min(total_docs)
    };
    let limit = request.limit.min(candidate_bound);
    if limit == 0 {
        return Ok(Vec::new());
    }
    // A filter can fail, so it sees every matching row: which rows pruning leaves out depends
    // on the order in which files finish.
    let prune = request.filter.is_none() && limit < candidate_bound && plan.can_prune_lengths();
    let scorer = FileScorer {
        store,
        plan: &plan,
        weights: &weights,
        filter: request.filter,
        batch_size: config.search_batch_size.get(),
        top: Mutex::new(TopHits::new(limit, prune)),
    };
    // Futures are built up front: a stream whose closure borrows `store` makes callers'
    // futures fail `Send` inside `async_trait`.
    let files = files
        .iter()
        .map(|(name, file)| scorer.score(&runs[file.run_id].path, name, file))
        .collect::<Vec<_>>();
    futures::stream::iter(files)
        .buffer_unordered(config.read_concurrency.get())
        .try_collect::<()>()
        .await?;
    Ok(scorer
        .top
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner)
        .into_hits())
}

/// Scores the matches of each file into one top-k that all files share.
struct FileScorer<'a> {
    store: &'a dyn ObjectStore,
    plan: &'a Plan,
    weights: &'a Weights,
    filter: Option<&'a dyn RowFilter>,
    batch_size: usize,
    top: Mutex<TopHits<'a>>,
}

impl<'a> FileScorer<'a> {
    async fn score(&self, path: &Path, name: &'a str, file: &FilePostings) -> Result<()> {
        if self.filter.is_some_and(|filter| !filter.may_keep(name)) {
            return Ok(());
        }
        // Only rows that can match are candidates: set operations on the posting lists
        // decide every row except those a phrase decides.
        let possible = {
            let universe = file.universe();
            let (_, possible) =
                row_sets::evaluate(&self.plan.expr, self.plan, file, &universe).into_parts();
            possible.into_rows(&universe).into_owned()
        };
        let mut rows = possible.iter().map(u64::from);
        loop {
            let batch = rows.by_ref().take(self.batch_size).collect::<Vec<_>>();
            if batch.is_empty() {
                return Ok(());
            }
            // Other files can raise the threshold meanwhile. A lower one only prunes less.
            let cutoff = self
                .top()
                .threshold()
                .map(|threshold| (self.weights, threshold));
            let mut hits = find_candidates(
                self.store,
                path,
                file,
                self.plan,
                &batch,
                cutoff,
                PhraseCounts::All,
            )
            .await?;
            if let Some(filter) = self.filter
                && !hits.is_empty()
            {
                let rows = hits
                    .iter()
                    .map(|hit| u32::try_from(hit.row).ok().context(OverflowSnafu))
                    .collect::<Result<RoaringBitmap>>()?;
                let kept = filter.keep(name, rows).await.context(FilterSnafu)?;
                hits.retain(|hit| u32::try_from(hit.row).is_ok_and(|row| kept.contains(row)));
            }
            let ranges = row_length_ranges(file.lengths.start, hits.iter().map(|hit| hit.row));
            let buffers = read_ranges(self.store, path, &ranges).await?;
            let lengths = buffers
                .iter()
                .flat_map(|bytes| bytes.as_chunks::<{ size_of::<u64>() }>().0);
            for (hit, bytes) in hits.iter().zip(lengths) {
                tokio::task::consume_budget().await;
                let length = u64::from_le_bytes(*bytes);
                let relevance = self.weights.score(self.plan, file, hit, Some(length))?;
                self.top().push(relevance, (name, hit.row));
            }
        }
    }

    fn top(&self) -> std::sync::MutexGuard<'_, TopHits<'a>> {
        self.top.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

// Matches are ordered by row. Read adjacent lengths together without pulling
// in any rows that did not match.
fn row_length_ranges(start: u64, rows: impl Iterator<Item = u64>) -> Vec<Range<u64>> {
    let mut ranges: Vec<Range<u64>> = Vec::new();
    for row in rows {
        let offset = start + row * WORD;
        let end = offset + WORD;
        if let Some(previous) = ranges.last_mut().filter(|range| range.end == offset) {
            previous.end = end;
        } else {
            ranges.push(offset..end);
        }
    }
    ranges
}

fn count_live_rows(snapshot: &Snapshot<'_>) -> Result<u64> {
    snapshot.files.values().try_fold(0_u64, |sum, file| {
        let deleted = file.deleted_rows;
        ensure!(
            deleted.windows(2).all(|pair| pair[0] < pair[1])
                && deleted.last().is_none_or(|&last| last < file.row_count),
            InvalidSnapshotSnafu {
                reason: "deletion vector is out of bounds or out of order"
            }
        );
        sum.checked_add(file.row_count - deleted.len() as u64)
            .context(OverflowSnafu)
    })
}

/// The first `len` bytes of `run`.
async fn read_prefix(store: &dyn ObjectStore, run: &RunObject, len: u64) -> Result<Bytes> {
    // Checking the range response's object size also detects truncation in
    // payload ranges that this query can safely skip.
    let path = &run.path;
    let response = store
        .get_opts(path, GetOptions::new().with_range(Some(0..len)))
        .await
        .with_context(|_| ReadSnafu { path: path.clone() })?;
    ensure!(
        response.meta.size == run.size_bytes,
        ObjectSizeSnafu {
            path: path.clone(),
            expected: run.size_bytes,
            actual: response.meta.size,
        }
    );
    let bytes = response
        .bytes()
        .await
        .with_context(|_| ReadSnafu { path: path.clone() })?;
    if bytes.len() as u64 != len {
        return Err(invalid_payload("short range read"));
    }
    Ok(bytes)
}

async fn read_range(store: &dyn ObjectStore, path: &Path, range: Range<u64>) -> Result<Bytes> {
    let expected = range.end - range.start;
    let bytes = store
        .get_range(path, range)
        .await
        .with_context(|_| ReadSnafu { path: path.clone() })?;
    if bytes.len() as u64 != expected {
        return Err(invalid_payload("short range read"));
    }
    Ok(bytes)
}

async fn read_ranges(
    store: &dyn ObjectStore,
    path: &Path,
    ranges: &[Range<u64>],
) -> Result<Vec<Bytes>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let result = store
        .get_ranges(path, ranges)
        .await
        .with_context(|_| ReadSnafu { path: path.clone() })?;
    if result.len() != ranges.len()
        || result
            .iter()
            .zip(ranges)
            .any(|(bytes, range)| bytes.len() as u64 != range.end - range.start)
    {
        return Err(invalid_payload("short range read"));
    }
    Ok(result)
}

fn invalid_payload(reason: &'static str) -> Error {
    Error::Format {
        source: crate::Error::InvalidRun { reason },
    }
}

#[cfg(test)]
mod tests {
    use super::row_length_ranges;

    #[test]
    fn row_lengths_merge_adjacent_rows_and_preserve_gaps() {
        assert_eq!(
            row_length_ranges(100, [0, 1, 3, 4, 5, 9].into_iter()),
            [100..116, 124..148, 172..180],
        );
    }
}
