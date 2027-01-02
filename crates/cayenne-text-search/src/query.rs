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

use bytes::Bytes;
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore, ObjectStoreExt};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use tantivy::tokenizer::TextAnalyzer;

use crate::{ROW_LENGTH_BLOCK, RowLengthsIndex};
use candidates::{CandidateReader, PhraseCounts, ROW_BATCH_SIZE};
use postings::{ReadPlan, Reader, Scoring, load_file};
use scoring::Weights;
use top_hits::TopHits;

pub use headers::{RunFile, RunHeaderCache, RunIndex};
pub use matching::{
    FileMatches, MatchPlan, TextSearchConfig, count_matches, matches, plan_matches,
};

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

/// A search of one indexed column.
pub struct SearchRequest<'a> {
    /// Query text in Tantivy syntax.
    pub query: &'a str,
    /// The indexed column accepted by field-qualified clauses.
    pub column: &'a str,
    /// Maximum number of hits to return.
    pub limit: usize,
    regexes_allowed: bool,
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
    let Some(plan) = plan::plan(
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
    // BM25 needs statistics from every file. Start loading a file as soon as
    // its run can supply the postings, and restore file order before scoring.
    let ReadPlan { plan, files, .. } = Reader {
        store,
        cache: headers,
        runs,
        snapshot,
        config,
    }
    .read(plan, Scoring::Scored, |read, shape, _| {
        load_file(store, &runs[read.run_id()].path, read, shape)
    })
    .await?;
    let files = files
        .into_iter()
        .map(|file| (file.name.clone(), file))
        .collect::<BTreeMap<_, _>>();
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
    let prune = limit < candidate_bound && plan.can_prune_lengths();
    let mut top = TopHits::new(limit, prune)?;
    for (name, file) in &files {
        let path = &runs[file.run_id].path;
        let mut lengths = FileLengths::default();
        // Only rows that can match are candidates: set operations on the posting lists
        // decide every row except those a phrase decides.
        let universe = file.universe();
        let (_, possible) = row_sets::evaluate(&plan.expr, &plan, file, &universe).into_parts();
        let possible = possible.into_rows(&universe);
        let mut rows = possible.iter().map(u64::from);
        let mut reader = CandidateReader::new(store, path);
        loop {
            let batch = rows.by_ref().take(ROW_BATCH_SIZE).collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            let cutoff = top.threshold().map(|threshold| (&weights, threshold));
            let hits = reader
                .find_candidates(file, &plan, &batch, cutoff, PhraseCounts::All)
                .await?;
            let rows = hits.iter().map(|hit| hit.row).collect::<Vec<_>>();
            let hit_lengths = lengths.read(store, path, file, &rows).await?;
            for (hit, length) in hits.iter().zip(hit_lengths) {
                tokio::task::consume_budget().await;
                let relevance = weights.score(&plan, file, hit, Some(length))?;
                top.push(relevance, (name.as_str(), hit.row));
            }
        }
    }
    Ok(top.into_hits())
}

/// One file's row lengths, read a block at a time. The block offset index is read once, with
/// the first lengths a search needs.
#[derive(Default)]
struct FileLengths {
    index: Option<RowLengthsIndex>,
}

impl FileLengths {
    /// The length of each of `rows`, in that order.
    async fn read(
        &mut self,
        store: &dyn ObjectStore,
        path: &Path,
        file: &postings::FilePostings,
        rows: &[u64],
    ) -> Result<Vec<u64>> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let section = &file.lengths;
        let index = match &mut self.index {
            Some(index) => index,
            empty => {
                let len = RowLengthsIndex::index_bytes(file.row_count);
                let bytes = read_range(store, path, section.start..section.start + len).await?;
                empty.insert(
                    RowLengthsIndex::decode(&bytes, file.row_count, section.end - section.start)
                        .context(FormatSnafu)?,
                )
            }
        };
        let blocks = rows
            .iter()
            .map(|&row| RowLengthsIndex::block_of(row))
            .collect::<std::collections::BTreeSet<_>>();
        let ranges = blocks
            .iter()
            .map(|&block| {
                index
                    .block_bytes(block)
                    .map(|range| section.start + range.start..section.start + range.end)
                    .ok_or_else(|| invalid_payload("row outside its file's row lengths"))
            })
            .collect::<Result<Vec<_>>>()?;
        let buffers = read_ranges(store, path, &ranges).await?;
        let mut decoded = BTreeMap::new();
        for (&block, bytes) in blocks.iter().zip(&buffers) {
            decoded.insert(
                block,
                index.decode_block(block, bytes).context(FormatSnafu)?,
            );
        }
        rows.iter()
            .map(|&row| {
                decoded
                    .get(&RowLengthsIndex::block_of(row))
                    .and_then(|values| values.get((row % ROW_LENGTH_BLOCK) as usize))
                    .copied()
                    .ok_or_else(|| invalid_payload("row outside its file's row lengths"))
            })
            .collect()
    }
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

/// Whether this unfiltered count can use the pipelined posting reader.
/// A single term or regex can count dictionary listings directly. Phrase
/// verification needs separate partitions to run candidate decoding in parallel.
///
/// # Errors
/// Returns a query planning error for invalid syntax or an unknown column.
pub fn use_posting_count(analyzer: &mut TextAnalyzer, request: &SearchRequest<'_>) -> Result<bool> {
    Ok(plan::plan(
        request.query,
        request.column,
        request.regexes_allowed,
        analyzer,
    )?
    .is_some_and(|p| {
        matches!(p.expr, plan::Expr::Clause(_))
            && p.single_term().is_none()
            && p.expansions.is_empty()
            && p.phrases.is_empty()
            && p.prefix_phrases.is_empty()
    }))
}
