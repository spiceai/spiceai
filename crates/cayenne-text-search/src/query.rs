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
//! module uses Tantivy query grammar, text analysis, BM25, and top-k collection.
//! Posting intersections and phrase matching use the on-disk u64 row and
//! position coordinates throughout. Sloppy phrases count matches the way
//! Tantivy's scored phrase search does.

mod phrase_query;
mod plan;
mod postings;

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use tantivy::Term;
use tantivy::collector::TopNComputer;
use tantivy::collector::sort_key::NaturalComparator;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::query::{Bm25StatisticsProvider, Bm25Weight};
use tantivy::schema::Field;
use tantivy::tokenizer::TextAnalyzer;

use crate::{Input, WORD};
use phrase_query::{phrase_count, prefix_phrase_count};
use plan::{Leaf, Match, Phrase, Plan};
use postings::{FilePostings, candidate_rows, read_postings};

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
/// run overlaps one of its inputs.
///
/// # Errors
/// Returns an error for a clause on another column, invalid or incomplete
/// snapshot coverage, malformed payloads, and object-store failures.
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
    limit.checked_mul(2).context(OverflowSnafu)?;
    let mut top = TopNComputer::new_with_comparator(limit, NaturalComparator);
    for (name, file) in &files {
        let path = &runs[file.run_id].path;
        let mut rows = candidate_rows(file, &plan);
        loop {
            let batch = rows.by_ref().take(ROW_BATCH_SIZE).collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            let hits = find_candidates(store, path, file, &plan, &batch).await?;
            let ranges = row_length_ranges(file.lengths.start, hits.iter().map(|hit| hit.row));
            let buffers = read_ranges(store, path, &ranges).await?;
            let lengths = buffers
                .iter()
                .flat_map(|bytes| bytes.as_chunks::<{ size_of::<u64>() }>().0);
            for (hit, bytes) in hits.iter().zip(lengths) {
                tokio::task::consume_budget().await;
                let length = u64::from_le_bytes(*bytes);
                let relevance = weights.score(&plan, file, hit, length)?;
                top.push(relevance, (name.as_str(), hit.row));
            }
        }
    }
    Ok(top
        .into_sorted_vec()
        .into_iter()
        .map(|hit| Hit {
            file: hit.doc.0.to_owned(),
            row: hit.doc.1,
            score: hit.sort_key,
        })
        .collect())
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

async fn find_candidates(
    store: &dyn ObjectStore,
    path: &Path,
    file: &FilePostings<'_>,
    plan: &Plan,
    rows: &[u64],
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
        hits.push(Candidate {
            row,
            phrases: Vec::new(),
            prefix_phrases: Vec::new(),
        });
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
        length: u64,
    ) -> Result<f32> {
        // Tantivy quantizes all lengths above its largest fieldnorm to the same
        // ID, including lengths above the u32 input range of the encoder.
        let norm = FieldNormReader::fieldnorm_to_id(u32::try_from(length).unwrap_or(u32::MAX));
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
                if length == 0 {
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
