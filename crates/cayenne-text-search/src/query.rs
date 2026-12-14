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
//! lengths only for surviving rows. The caller can supply a caching object store.
//! Results address Vortex rows directly by table-relative path and physical row.
//!
//! The query analyzer must be the same pipeline used to create the runs. This
//! module uses Tantivy query grammar, text analysis, and BM25. Term queries can
//! skip row lengths using a conservative score bound and the current top-k.
//! Posting intersections and phrase matching use the on-disk u64 row and
//! position coordinates throughout. Sloppy phrases count matches the way
//! Tantivy's scored phrase search does.

mod plan;
mod top_hits;

use std::cmp::Reverse;
use std::collections::binary_heap::PeekMut;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::ops::Range;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{GetOptions, ObjectStore, ObjectStoreExt};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use tantivy::Term;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::query::{Bm25StatisticsProvider, Bm25Weight};
use tantivy::schema::Field;
use tantivy::tokenizer::TextAnalyzer;

use crate::{Header, Input, PREFIX_BYTES, WORD};
use plan::{Leaf, Match, Phrase, Plan};
use top_hits::TopHits;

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
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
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
    let files = read_postings(store, runs, snapshot, &mut plan).await?;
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
            .flat_map(|file| &file.terms)
            .fold(0_usize, |sum, list| sum.saturating_add(list.len()))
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
        let mut rows = candidate_rows(file, &plan);
        loop {
            let batch = rows.by_ref().take(ROW_BATCH_SIZE).collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            let cutoff = top.threshold().map(|threshold| (&weights, threshold));
            let hits = find_candidates(store, path, file, &plan, &batch, cutoff).await?;
            let ranges = row_length_ranges(file.lengths.start, hits.iter().map(|hit| hit.row));
            let buffers = read_ranges(store, path, &ranges).await?;
            let lengths = buffers
                .iter()
                .flat_map(|bytes| bytes.as_chunks::<{ size_of::<u64>() }>().0);
            for (hit, bytes) in hits.iter().zip(lengths) {
                tokio::task::consume_budget().await;
                let length = u64::from_le_bytes(*bytes);
                let relevance = weights.score(&plan, file, hit, Some(length))?;
                top.push(relevance, (name.as_str(), hit.row));
            }
        }
    }
    Ok(top.into_hits())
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

struct Posting {
    row: u64,
    positions: Range<u64>,
}

impl Posting {
    fn frequency(&self) -> u64 {
        (self.positions.end - self.positions.start) / WORD
    }
}

struct FilePostings<'a> {
    run_id: usize,
    row_count: u64,
    deleted: &'a [u64],
    lengths: Range<u64>,
    terms: Vec<Vec<Posting>>,
    /// Each queried term is absent or has the same nonzero frequency in every
    /// live document, so query membership and score bounds are uniform here.
    uniform_terms: bool,
}

impl FilePostings<'_> {
    fn posting(&self, row: u64, term: usize) -> Option<&Posting> {
        let postings = &self.terms[term];
        let index = postings
            .binary_search_by_key(&row, |posting| posting.row)
            .ok()?;
        postings.get(index)
    }
}

// Read the headers of the runs that own live files, resolve the plan's
// dictionary expansions against them, then read the postings of every term.
async fn read_postings<'a>(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &'a Snapshot<'_>,
    plan: &mut Plan,
) -> Result<BTreeMap<String, FilePostings<'a>>> {
    // The first run that covers a file owns the whole file for this search.
    let mut owned = HashSet::new();
    let mut owners = Vec::new();
    for (run_id, run) in runs.iter().enumerate() {
        if owned.len() == snapshot.files.len() {
            break;
        }
        let prefix = read_prefix(store, run).await?;
        let size = Header::byte_len(&prefix, run.size_bytes).context(FormatSnafu)?;
        let bytes = read_range(store, &run.path, 0..size).await?;
        let header = Header::decode(&bytes, run.size_bytes).context(FormatSnafu)?;
        let mut file_ids = Vec::new();
        for (id, file) in header.files.iter().enumerate() {
            let Some(visible) = snapshot.files.get(file.name) else {
                continue;
            };
            if !owned.insert(file.name.to_owned()) {
                continue;
            }
            ensure!(
                file.row_count == visible.row_count,
                InvalidSnapshotSnafu {
                    reason: "physical row count disagrees with the index"
                }
            );
            file_ids.push(id as u64);
        }
        if !file_ids.is_empty() {
            owners.push((run_id, bytes, file_ids));
        }
    }
    ensure!(
        owned.len() == snapshot.files.len(),
        InvalidSnapshotSnafu {
            reason: "at least one live file has no index run"
        }
    );
    let headers = owners
        .iter()
        .map(|(run_id, bytes, file_ids)| {
            let header = Header::decode(bytes, runs[*run_id].size_bytes).context(FormatSnafu)?;
            Ok((*run_id, header, file_ids))
        })
        .collect::<Result<Vec<_>>>()?;

    if !plan.expansions.is_empty() {
        let mut selected = vec![BTreeSet::new(); plan.expansions.len()];
        for (_, header, file_ids) in &headers {
            // Count only terms that occur in a file this run owns.
            let owned_term = |entry: &&crate::TermEntry<'_>| {
                entry
                    .listings
                    .iter()
                    .any(|list| file_ids.binary_search(&list.file_id).is_ok())
            };
            for (expansion, terms) in plan.expansions.iter().zip(&mut selected) {
                tokio::task::consume_budget().await;
                let limit = expansion.pattern.limit();
                terms.extend(
                    expansion
                        .pattern
                        .select(&header.terms, |entry| entry.term)
                        .into_iter()
                        .filter(owned_term)
                        .take(limit)
                        .map(|entry| entry.term.to_owned()),
                );
            }
        }
        plan.expand(selected);
    }

    let mut files = BTreeMap::new();
    for (run_id, header, file_ids) in &headers {
        let path = &runs[*run_id].path;
        let terms = plan
            .terms
            .iter()
            .map(|term| {
                header
                    .terms
                    .binary_search_by_key(&term.as_str(), |entry| entry.term)
                    .ok()
                    .map(|index| &header.terms[index])
            })
            .collect::<Vec<_>>();
        for &id in *file_ids {
            let file = usize::try_from(id)
                .ok()
                .and_then(|index| header.files.get(index))
                .context(OverflowSnafu)?;
            let Some(visible) = snapshot.files.get(file.name) else {
                continue;
            };
            let requested = terms
                .iter()
                .enumerate()
                .filter_map(|(term, entry)| {
                    let lists = &entry.as_ref()?.listings;
                    let list = lists.binary_search_by_key(&id, |list| list.file_id).ok()?;
                    Some((term, lists[list].bytes.clone()))
                })
                .collect::<Vec<_>>();
            let ranges = requested
                .iter()
                .map(|(_, range)| range.clone())
                .collect::<Vec<_>>();
            let mut postings = (0..terms.len()).map(|_| Vec::new()).collect::<Vec<_>>();
            let live_rows = visible.row_count - visible.deleted_rows.len() as u64;
            let mut uniform_terms = true;
            for ((term, _), bytes) in requested
                .into_iter()
                .zip(read_ranges(store, path, &ranges).await?)
            {
                let (rows, uniform_frequency) =
                    decode_postings(&bytes, visible, &header.positions).await?;
                uniform_terms &=
                    rows.is_empty() || (uniform_frequency && rows.len() as u64 == live_rows);
                postings[term] = rows;
            }
            files.insert(
                file.name.to_owned(),
                FilePostings {
                    run_id: *run_id,
                    row_count: file.row_count,
                    deleted: visible.deleted_rows,
                    lengths: file.row_lengths.clone(),
                    terms: postings,
                    uniform_terms,
                },
            );
        }
    }
    Ok(files)
}

async fn decode_postings(
    bytes: &[u8],
    file: &FileVisibility<'_>,
    position_section: &Range<u64>,
) -> Result<(Vec<Posting>, bool)> {
    let mut entries = Input(bytes);
    let mut postings = Vec::new();
    let mut previous = None;
    let mut next_position = None;
    let mut first_frequency = None;
    let mut uniform_frequency = true;
    while !entries.0.is_empty() {
        tokio::task::consume_budget().await;
        let row = entries.word().context(FormatSnafu)?;
        let freq = entries.word().context(FormatSnafu)?;
        let start = entries.word().context(FormatSnafu)?;
        let end = freq
            .checked_mul(WORD)
            .and_then(|len| start.checked_add(len))
            .context(OverflowSnafu)?;
        if row >= file.row_count
            || previous.is_some_and(|last| last >= row)
            || freq == 0
            || start < position_section.start
            || end > position_section.end
            || !(start - position_section.start).is_multiple_of(WORD)
            || next_position.is_some_and(|next| next != start)
        {
            return Err(invalid_payload("invalid row or positions range in posting"));
        }
        previous = Some(row);
        next_position = Some(end);
        if file.deleted_rows.binary_search(&row).is_err() {
            uniform_frequency &= *first_frequency.get_or_insert(freq) == freq;
            postings.push(Posting {
                row,
                positions: start..end,
            });
        }
    }
    Ok((postings, uniform_frequency))
}

struct Candidate {
    row: u64,
    phrases: Vec<u64>,
    prefix_phrases: Vec<PrefixCount>,
}

#[derive(Clone, Copy, Default)]
struct PrefixCount {
    /// Phrase occurrences followed by an expanded prefix term.
    matched: u64,
    /// Occurrences of the exact phrase before the prefix. Tantivy scores a
    /// prefix phrase with this count, not with `matched`.
    phrase: u64,
}

fn possible_phrase(file: &FilePostings<'_>, row: u64, phrase: &Phrase) -> bool {
    has_all(file, row, &phrase.terms)
}

fn has_all(file: &FilePostings<'_>, row: u64, terms: &[(usize, u64)]) -> bool {
    terms
        .iter()
        .all(|&(term, _)| file.posting(row, term).is_some())
}

fn has_any(file: &FilePostings<'_>, row: u64, terms: &[usize]) -> bool {
    terms.iter().any(|&term| file.posting(row, term).is_some())
}

fn possible_prefix_phrase(file: &FilePostings<'_>, row: u64, plan: &Plan, id: usize) -> bool {
    let prefix = &plan.prefix_phrases[id];
    has_all(file, row, &prefix.terms) && has_any(file, row, &plan.expansions[prefix.suffixes].terms)
}

// Note the positions range of one term's posting for this row.
fn need_positions(
    needed: &mut BTreeMap<u64, Range<u64>>,
    file: &FilePostings<'_>,
    row: u64,
    term: usize,
) -> Result<()> {
    let posting = file.posting(row, term).context(InvalidSnapshotSnafu {
        reason: "missing candidate posting",
    })?;
    if needed
        .insert(posting.positions.start, posting.positions.clone())
        .is_some_and(|previous| previous != posting.positions)
    {
        return Err(invalid_payload("inconsistent positions ranges"));
    }
    Ok(())
}

// Bound the number of candidate rows held while reading positions and lengths.
const ROW_BATCH_SIZE: usize = 128;

fn candidate_rows<'a>(
    file: &'a FilePostings<'_>,
    plan: &Plan,
) -> Box<dyn Iterator<Item = u64> + Send + 'a> {
    if plan.matches_without_terms() {
        Box::new((0..file.row_count).filter(|row| file.deleted.binary_search(row).is_err()))
    } else {
        Box::new(PostingRows::new(&file.terms))
    }
}

/// Merge the ordered postings for candidate generation without copying every row.
struct PostingRows<'a> {
    terms: &'a [Vec<Posting>],
    next_rows: BinaryHeap<Reverse<(u64, usize, usize)>>,
}

impl<'a> PostingRows<'a> {
    fn new(terms: &'a [Vec<Posting>]) -> Self {
        let next_rows = terms
            .iter()
            .enumerate()
            .filter_map(|(term, list)| list.first().map(|entry| Reverse((entry.row, term, 0))))
            .collect();
        Self { terms, next_rows }
    }
}

impl Iterator for PostingRows<'_> {
    type Item = u64;

    fn next(&mut self) -> Option<Self::Item> {
        let Reverse((row, _, _)) = *self.next_rows.peek()?;
        while let Some(mut entry) = self.next_rows.peek_mut() {
            let Reverse((next_row, term, offset)) = *entry;
            if next_row != row {
                break;
            }
            let next = offset + 1;
            if let Some(posting) = self.terms[term].get(next) {
                *entry = Reverse((posting.row, term, next));
            } else {
                PeekMut::pop(entry);
            }
        }
        Some(row)
    }
}

async fn find_candidates(
    store: &dyn ObjectStore,
    path: &Path,
    file: &FilePostings<'_>,
    plan: &Plan,
    rows: &[u64],
    mut cutoff: Option<(&Weights, f32)>,
) -> Result<Vec<Candidate>> {
    let mut hits = Vec::new();
    // Batch the position reads for surviving candidates rather than fetching
    // positions for every row of every term posting list.
    let mut needed = BTreeMap::new();
    for &row in rows {
        tokio::task::consume_budget().await;
        let matched = plan.expr.matches(&|leaf| match leaf {
            Leaf::All => Match::Yes,
            Leaf::Term(term) if file.posting(row, term).is_some() => Match::Yes,
            Leaf::Expansion(id) if has_any(file, row, &plan.expansions[id].terms) => Match::Yes,
            Leaf::Phrase(id) if possible_phrase(file, row, &plan.phrases[id]) => Match::Maybe,
            Leaf::PrefixPhrase(id) if possible_prefix_phrase(file, row, plan, id) => Match::Maybe,
            _ => Match::No,
        });
        if matched == Match::No {
            continue;
        }
        let hit = Candidate {
            row,
            phrases: Vec::new(),
            prefix_phrases: Vec::new(),
        };
        if let Some((weights, threshold)) = cutoff {
            let bound = weights.score(plan, file, &hit, None)?;
            if bound < threshold {
                if file.uniform_terms {
                    return Ok(hits);
                }
                continue;
            }
            // Every row in this batch has the same bound, so the first
            // comparison also establishes that the others need their lengths.
            if file.uniform_terms {
                cutoff = None;
            }
        }
        for phrase in &plan.phrases {
            if possible_phrase(file, row, phrase) {
                for &(term, _) in &phrase.terms {
                    need_positions(&mut needed, file, row, term)?;
                }
            }
        }
        for (id, prefix) in plan.prefix_phrases.iter().enumerate() {
            if possible_prefix_phrase(file, row, plan, id) {
                for &(term, _) in &prefix.terms {
                    need_positions(&mut needed, file, row, term)?;
                }
                for &term in &plan.expansions[prefix.suffixes].terms {
                    if file.posting(row, term).is_some() {
                        need_positions(&mut needed, file, row, term)?;
                    }
                }
            }
        }
        hits.push(hit);
    }
    if plan.phrases.is_empty() && plan.prefix_phrases.is_empty() {
        return Ok(hits);
    }
    let ranges = needed.into_values().collect::<Vec<_>>();
    let mut positions = BTreeMap::new();
    let buffers = read_ranges(store, path, &ranges).await?;
    for (range, bytes) in ranges.into_iter().zip(buffers) {
        let mut input = Input(&bytes);
        let mut tokens = Vec::new();
        while !input.0.is_empty() {
            tokio::task::consume_budget().await;
            let token = input.word().context(FormatSnafu)?;
            if tokens.last().is_some_and(|&last| last >= token) {
                return Err(invalid_payload("positions out of order"));
            }
            tokens.push(token);
        }
        positions.insert(range.start, tokens);
    }
    let mut matched = Vec::new();
    for mut hit in hits {
        tokio::task::consume_budget().await;
        for phrase in &plan.phrases {
            hit.phrases
                .push(phrase_count(file, hit.row, phrase, &positions).await?);
        }
        for id in 0..plan.prefix_phrases.len() {
            hit.prefix_phrases
                .push(prefix_phrase_count(file, hit.row, plan, id, &positions)?);
        }
        if plan
            .expr
            .matches(&|leaf| match_leaf(plan, file, &hit, leaf))
            == Match::Yes
        {
            matched.push(hit);
        }
    }
    Ok(matched)
}

async fn phrase_count(
    file: &FilePostings<'_>,
    row: u64,
    phrase: &Phrase,
    positions: &BTreeMap<u64, Vec<u64>>,
) -> Result<u64> {
    if !possible_phrase(file, row, phrase) {
        return Ok(0);
    }
    let mut words = Vec::with_capacity(phrase.terms.len());
    for &(term, offset) in &phrase.terms {
        let tokens = file
            .posting(row, term)
            .and_then(|posting| positions.get(&posting.positions.start))
            .context(InvalidSnapshotSnafu {
                reason: "missing phrase positions",
            })?;
        words.push((tokens, offset));
    }
    if phrase.slop > 0 {
        return sloppy_phrase_count(&words, u64::from(phrase.slop));
    }
    let mut count = 0;
    if let Some(((first, _), rest)) = words.split_first() {
        for &start in *first {
            tokio::task::consume_budget().await;
            if rest.iter().all(|(tokens, offset)| {
                start
                    .checked_add(*offset)
                    .is_some_and(|position| tokens.binary_search(&position).is_ok())
            }) {
                count += 1;
            }
        }
    }
    Ok(count)
}

// The functions below port Tantivy's `PhraseScorer` slop counting. The count is
// the BM25 term frequency of a phrase, so the port keeps Tantivy's results,
// including where its multi-term count is approximate. Unlike Tantivy, slop
// accumulates in u64, so slops above 255 do not wrap.
fn sloppy_phrase_count(words: &[(&Vec<u64>, u64)], slop: u64) -> Result<u64> {
    // Align every term to the phrase start without subtracting below zero.
    let max_offset = words.iter().map(|&(_, offset)| offset).max().unwrap_or(0);
    let mut aligned = Vec::with_capacity(words.len());
    for &(tokens, offset) in words {
        let shift = max_offset - offset;
        let positions = tokens
            .iter()
            .map(|position| position.checked_add(shift))
            .collect::<Option<Vec<_>>>()
            .context(OverflowSnafu)?;
        aligned.push(positions);
    }
    let Some((last, [first, middle @ ..])) = aligned.split_last() else {
        return Ok(0);
    };
    if middle.is_empty() {
        return Ok(slop_count(first, last, slop));
    }
    let mut left = first.clone();
    let mut left_slops = Vec::new();
    for right in middle {
        carrying_slop_count(&mut left, &mut left_slops, right, slop, true);
        if left.is_empty() {
            return Ok(0);
        }
    }
    Ok(carrying_slop_count(
        &mut left,
        &mut left_slops,
        last,
        slop,
        false,
    ))
}

// Tantivy's `intersection_count_with_slop` for a two-term phrase.
fn slop_count(left: &[u64], right: &[u64], slop: u64) -> u64 {
    let (mut left_index, mut right_index, mut count) = (0, 0, 0);
    while left_index < left.len() && right_index < right.len() {
        let (left_value, right_value) = (left[left_index], right[right_index]);
        if left_value.abs_diff(right_value) <= slop {
            // Prefer the last left position that does not pass the right one.
            while left
                .get(left_index + 1)
                .is_some_and(|&next| next <= right_value)
            {
                left_index += 1;
            }
            count += 1;
            left_index += 1;
            right_index += 1;
        } else if left_value < right_value {
            left_index += 1;
        } else {
            right_index += 1;
        }
    }
    count
}

// Tantivy's `intersection_count_with_carrying_slop`. Each kept left position
// carries the slop spent so far. With `update_left`, `left` becomes the
// positions that can still extend the phrase.
fn carrying_slop_count(
    left: &mut Vec<u64>,
    left_slops: &mut Vec<u64>,
    right: &[u64],
    max_slop: u64,
    update_left: bool,
) -> u64 {
    if left.is_empty() || right.is_empty() {
        if update_left {
            left.clear();
            left_slops.clear();
        }
        return 0;
    }
    let mut positions = Vec::new();
    let mut slops: Vec<u64> = Vec::new();
    let mut keep = |slop: u64, position: u64| {
        if !update_left {
            return;
        }
        if positions.last() == Some(&position) {
            if let Some(last) = slops.last_mut() {
                *last = (*last).min(slop);
            }
        } else {
            positions.push(position);
            slops.push(slop);
        }
    };
    let (mut left_index, mut right_index, mut count) = (0, 0, 0);
    loop {
        let left_value = left[left_index];
        let spent = left_slops.get(left_index).copied().unwrap_or(0);
        let right_value = right[right_index];
        let distance = spent.saturating_add(left_value.abs_diff(right_value));
        if distance <= max_slop {
            let (smaller, larger, mut index, smaller_positions) = if left_value < right_value {
                (left_value, right_value, left_index, left.as_slice())
            } else {
                (right_value, left_value, right_index, right)
            };
            let mut new_slop = distance;
            keep(new_slop, smaller);
            while let Some(&next) = smaller_positions.get(index + 1) {
                if next > larger {
                    break;
                }
                index += 1;
                new_slop = spent.saturating_add(next.abs_diff(larger));
                keep(new_slop, next);
            }
            keep(new_slop, larger);
            count += 1;
            left_index += 1;
            right_index += 1;
        } else if left_value < right_value {
            left_index += 1;
        } else {
            right_index += 1;
        }
        if left_index >= left.len() {
            let left_value = left[left.len() - 1];
            let spent = left_slops.last().copied().unwrap_or(0);
            for &right_value in &right[right_index..] {
                let slop = spent.saturating_add(left_value.abs_diff(right_value));
                if slop <= max_slop {
                    keep(slop, right_value);
                }
            }
            break;
        }
        if right_index >= right.len() {
            let right_value = right[right.len() - 1];
            for (index, &left_value) in left.iter().enumerate().skip(left_index) {
                let spent = left_slops.get(index).copied().unwrap_or(0);
                let slop = spent.saturating_add(left_value.abs_diff(right_value));
                if slop <= max_slop {
                    keep(slop, left_value);
                }
            }
            break;
        }
    }
    if update_left {
        *left = positions;
        *left_slops = slops;
    }
    count
}

// Count a prefix phrase the way Tantivy's `PhrasePrefixScorer` does: each
// expanded suffix term adds the phrase starts that it directly follows.
fn prefix_phrase_count(
    file: &FilePostings<'_>,
    row: u64,
    plan: &Plan,
    id: usize,
    positions: &BTreeMap<u64, Vec<u64>>,
) -> Result<PrefixCount> {
    if !possible_prefix_phrase(file, row, plan, id) {
        return Ok(PrefixCount::default());
    }
    let prefix = &plan.prefix_phrases[id];
    let tokens = |term: usize| {
        file.posting(row, term)
            .and_then(|posting| positions.get(&posting.positions.start))
            .context(InvalidSnapshotSnafu {
                reason: "missing phrase positions",
            })
    };
    let Some(((first, _), rest)) = prefix.terms.split_first() else {
        return Ok(PrefixCount::default());
    };
    let first = tokens(*first)?;
    let rest = rest
        .iter()
        .map(|&(term, offset)| Ok((tokens(term)?, offset)))
        .collect::<Result<Vec<_>>>()?;
    let starts = first
        .iter()
        .copied()
        .filter(|start| {
            rest.iter().all(|(positions, offset)| {
                start
                    .checked_add(*offset)
                    .is_some_and(|position| positions.binary_search(&position).is_ok())
            })
        })
        .collect::<Vec<_>>();
    let mut count = PrefixCount {
        matched: 0,
        phrase: starts.len() as u64,
    };
    for &term in &plan.expansions[prefix.suffixes].terms {
        if file.posting(row, term).is_none() {
            continue;
        }
        let suffix = tokens(term)?;
        count.matched += starts
            .iter()
            .filter(|&&start| {
                start
                    .checked_add(prefix.suffix_offset)
                    .is_some_and(|position| suffix.binary_search(&position).is_ok())
            })
            .count() as u64;
    }
    Ok(count)
}

fn match_leaf(plan: &Plan, file: &FilePostings<'_>, hit: &Candidate, leaf: Leaf) -> Match {
    match leaf {
        Leaf::All => Match::Yes,
        Leaf::Term(term) if file.posting(hit.row, term).is_some() => Match::Yes,
        Leaf::Phrase(id) if hit.phrases[id] > 0 => Match::Yes,
        Leaf::Expansion(id) if has_any(file, hit.row, &plan.expansions[id].terms) => Match::Yes,
        Leaf::PrefixPhrase(id) if hit.prefix_phrases[id].matched > 0 => Match::Yes,
        _ => Match::No,
    }
}

struct Statistics {
    docs: u64,
    field_bytes: u64,
    frequencies: HashMap<Term, u64>,
}

impl Bm25StatisticsProvider for Statistics {
    fn total_num_tokens(&self, _field: Field) -> tantivy::Result<u64> {
        // The v1 format measures field length in UTF-8 bytes.
        Ok(self.field_bytes)
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(self.docs)
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        self.frequencies.get(term).copied().ok_or_else(|| {
            tantivy::TantivyError::InvalidArgument("Missing full-text term frequency".to_owned())
        })
    }
}

struct Weights {
    terms: Vec<Bm25Weight>,
    phrases: Vec<Bm25Weight>,
    /// BM25 over the exact terms of each prefix phrase. `None` for a single
    /// exact term, which Tantivy scores as a constant 1.
    prefix_phrases: Vec<Option<Bm25Weight>>,
}

impl Weights {
    fn new<'a, 'snapshot>(
        plan: &Plan,
        files: impl Iterator<Item = &'a FilePostings<'snapshot>>,
        docs: u64,
        field_bytes: u64,
    ) -> Result<Self>
    where
        'snapshot: 'a,
    {
        let field = Field::from_field_id(0);
        let terms = plan
            .terms
            .iter()
            .map(|term| Term::from_field_text(field, term))
            .collect::<Vec<_>>();
        let mut frequencies = vec![0; terms.len()];
        for file in files {
            for (frequency, postings) in frequencies.iter_mut().zip(&file.terms) {
                // Every posting is for one live row, with at most one posting
                // per row and term. The total live count was checked first.
                *frequency += postings.len() as u64;
            }
        }
        ensure!(
            field_bytes > 0 || frequencies.iter().all(|&freq| freq == 0),
            InvalidSnapshotSnafu {
                reason: "zero field bytes with live postings"
            }
        );
        let statistics = Statistics {
            docs,
            field_bytes,
            frequencies: terms.iter().cloned().zip(frequencies).collect(),
        };
        let weight =
            |terms: &[Term]| Bm25Weight::for_terms(&statistics, terms).context(ScoringSnafu);
        let term_weights = terms
            .iter()
            .map(|term| weight(std::slice::from_ref(term)))
            .collect::<Result<Vec<_>>>()?;
        let phrase_weights = plan
            .phrases
            .iter()
            .map(|phrase| {
                let phrase_terms = phrase
                    .terms
                    .iter()
                    .map(|&(id, _)| terms[id].clone())
                    .collect::<Vec<_>>();
                weight(&phrase_terms)
            })
            .collect::<Result<Vec<_>>>()?;
        let prefix_weights = plan
            .prefix_phrases
            .iter()
            .map(|prefix| {
                if prefix.terms.len() < 2 {
                    return Ok(None);
                }
                let phrase_terms = prefix
                    .terms
                    .iter()
                    .map(|&(id, _)| terms[id].clone())
                    .collect::<Vec<_>>();
                weight(&phrase_terms).map(Some)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            terms: term_weights,
            phrases: phrase_weights,
            prefix_phrases: prefix_weights,
        })
    }

    fn score(
        &self,
        plan: &Plan,
        file: &FilePostings<'_>,
        hit: &Candidate,
        length: Option<u64>,
    ) -> Result<f32> {
        // Without phrases we know which clauses match and their exact term
        // frequencies. Using the smallest field norm produces an upper bound
        // on every nonnegative contribution and preserves the score's f32 sum
        // order. Compare strictly below the threshold to retain score ties.
        // Tantivy quantizes all lengths above its largest fieldnorm to the same
        // ID, including lengths above the u32 input range of the encoder.
        let norm = FieldNormReader::fieldnorm_to_id(
            u32::try_from(length.unwrap_or(0)).unwrap_or(u32::MAX),
        );
        let score = plan
            .expr
            .score(&|leaf| match_leaf(plan, file, hit, leaf), &|leaf| {
                let (weight, frequency) = match leaf {
                    // Tantivy's range, set, regex and match-all queries score 1.
                    Leaf::All | Leaf::Expansion(_) => return Ok(1.0),
                    Leaf::PrefixPhrase(id) => match &self.prefix_phrases[id] {
                        Some(weight) => (weight, hit.prefix_phrases[id].phrase),
                        None => return Ok(1.0),
                    },
                    Leaf::Term(term) => match file.posting(hit.row, term) {
                        Some(posting) => (&self.terms[term], posting.frequency()),
                        None => return Ok(0.0),
                    },
                    Leaf::Phrase(id) => (&self.phrases[id], hit.phrases[id]),
                };
                if length == Some(0) {
                    return Err(invalid_payload("zero-length field with a matching term"));
                }
                let frequency = u32::try_from(frequency).ok().context(OverflowSnafu)?;
                Ok(weight.score(norm, frequency))
            })?;
        ensure!(
            score.is_finite(),
            InvalidSnapshotSnafu {
                reason: "non-finite score"
            }
        );
        Ok(score)
    }
}

async fn read_prefix(store: &dyn ObjectStore, run: &RunObject) -> Result<Bytes> {
    // Checking the range response's object size also detects truncation in
    // payload ranges that this query can safely skip.
    let path = &run.path;
    let response = store
        .get_opts(path, GetOptions::new().with_range(Some(0..PREFIX_BYTES)))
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
    if bytes.len() as u64 != PREFIX_BYTES {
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
    use super::{row_length_ranges, sloppy_phrase_count};

    // Phrase frequencies from Tantivy 0.26.1 `explain` on the same rows with
    // `TopDocs`. Each term is (positions in the row, offset in the query).
    #[test]
    fn sloppy_phrase_counts_match_tantivy() {
        let count = |terms: &[(&[u64], u64)], slop| {
            let terms = terms
                .iter()
                .map(|&(positions, offset)| (positions.to_vec(), offset))
                .collect::<Vec<_>>();
            let words = terms
                .iter()
                .map(|(positions, offset)| (positions, *offset))
                .collect::<Vec<_>>();
            sloppy_phrase_count(&words, slop).ok()
        };
        // "red red fox fox jumps jumps" for "red fox jumps"
        let doubled: &[(&[u64], u64)] = &[(&[0, 1], 0), (&[2, 3], 1), (&[4, 5], 2)];
        assert_eq!(count(doubled, 1), Some(1));
        assert_eq!(count(doubled, 2), Some(2));
        assert_eq!(count(doubled, 4), Some(2));
        // "fox red jumps red fox" for "red fox jumps"
        let shuffled: &[(&[u64], u64)] = &[(&[1, 3], 0), (&[0, 4], 1), (&[2], 2)];
        assert_eq!(count(shuffled, 2), Some(0));
        assert_eq!(count(shuffled, 3), Some(1));
        // "jumps fox red" for "red fox jumps"
        let reversed: &[(&[u64], u64)] = &[(&[2], 0), (&[1], 1), (&[0], 2)];
        assert_eq!(count(reversed, 3), Some(0));
        assert_eq!(count(reversed, 4), Some(1));
        // "fox red jumps red fox" and "red x x x x x fox jumps" for "red fox"~5
        assert_eq!(count(&[(&[1, 3], 0), (&[0, 4], 1)], 5), Some(2));
        assert_eq!(count(&[(&[0], 0), (&[6], 1)], 5), Some(1));
    }

    #[test]
    fn row_lengths_merge_adjacent_rows_and_preserve_gaps() {
        assert_eq!(
            row_length_ranges(100, [0, 1, 3, 4, 5, 9].into_iter()),
            [100..116, 124..148, 172..180],
        );
    }
}
