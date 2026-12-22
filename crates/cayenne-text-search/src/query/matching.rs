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

//! Unscored matching for `text_match`: the rows of each live file that match
//! a query, read file by file.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use tantivy::tokenizer::TextAnalyzer;

use super::candidates::{possible_phrase, possible_prefix_phrase};
use super::phrase_query::{phrase_found, prefix_phrase_count};
use super::plan::{Leaf, Match, Plan};
use super::postings::{
    DecodeShape, FilePostings, FileRead, RowBits, decode_rows, load_file, load_with, plan_reads,
};
use super::{
    Error, Result, RunHeaderCache, RunObject, SearchRequest, Snapshot, count_live_rows, plan,
};

/// The rows of `file` that `expr` matches, by set operations on posting lists, or `None`
/// when `expr` has a phrase, whose match needs positions. Mirrors [`plan::Expr::matches`].
fn match_bits(expr: &plan::Expr, file: &impl RowSource) -> Option<RowBits> {
    use tantivy::query_grammar::Occur;
    match expr {
        plan::Expr::Leaf(Leaf::All) => Some(RowBits::live(file.row_count(), file.deleted())),
        plan::Expr::Leaf(Leaf::Term(term)) => Some(file.term_rows(*term)),
        plan::Expr::Leaf(Leaf::Expansion(id)) => Some(file.expansion_rows(*id).clone()),
        plan::Expr::Leaf(Leaf::Phrase(_) | Leaf::PrefixPhrase(_)) => None,
        plan::Expr::Boost(child, _) => match_bits(child, file),
        plan::Expr::Clause(children) => {
            let mut required = RowBits::live(file.row_count(), file.deleted());
            let mut optional: Option<RowBits> = None;
            let mut has_must = false;
            for (occur, child) in children {
                let bits = match_bits(child, file)?;
                match occur {
                    Occur::Must => {
                        has_must = true;
                        required.and(&bits);
                    }
                    Occur::Should => match optional.as_mut() {
                        Some(optional) => optional.or(&bits),
                        None => optional = Some(bits),
                    },
                    Occur::MustNot => required.and_not(&bits),
                }
            }
            if !has_must && let Some(optional) = optional {
                required.and(&optional);
            }
            Some(required)
        }
    }
}

/// The live rows of one file's terms and expansions, as [`match_bits`] combines them.
trait RowSource {
    fn row_count(&self) -> u64;
    fn deleted(&self) -> &[u64];
    /// The live rows with `term`.
    fn term_rows(&self, term: usize) -> RowBits;
    /// The live rows with any term of expansion `id`.
    fn expansion_rows(&self, id: usize) -> &RowBits;
}

impl RowSource for FilePostings {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn deleted(&self) -> &[u64] {
        &self.deleted
    }

    fn term_rows(&self, term: usize) -> RowBits {
        RowBits::union(self.row_count, std::iter::once(self.terms[term].as_slice()))
    }

    fn expansion_rows(&self, id: usize) -> &RowBits {
        &self.expansions[id]
    }
}

/// One file's live rows per leaf term and per expansion, for a query that matches by rows
/// alone ([`Plan::matches_by_rows`]). Decoded straight from the posting lists, without
/// building a posting per row.
pub(super) struct FileRows {
    pub(super) row_count: u64,
    pub(super) deleted: Arc<[u64]>,
    /// Per term id; `None` for a term that is not a leaf of the query.
    pub(super) terms: Vec<Option<RowBits>>,
    pub(super) expansions: Vec<RowBits>,
}

impl RowSource for FileRows {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn deleted(&self) -> &[u64] {
        &self.deleted
    }

    fn term_rows(&self, term: usize) -> RowBits {
        self.terms[term]
            .clone()
            .unwrap_or_else(|| RowBits::new(self.row_count))
    }

    fn expansion_rows(&self, id: usize) -> &RowBits {
        &self.expansions[id]
    }
}

/// The rows of one data file that match a query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMatches {
    /// Table-relative data file path.
    pub file: Arc<str>,
    /// Physical row numbers, ascending.
    pub rows: Vec<u64>,
}

const DEFAULT_MATCH_BATCH_SIZE: NonZeroUsize = match NonZeroUsize::new(16_384) {
    Some(size) => size,
    None => panic!("the default match batch size is nonzero"),
};

const DEFAULT_READ_CONCURRENCY: NonZeroUsize = match NonZeroUsize::new(16) {
    Some(reads) => reads,
    None => panic!("the default read concurrency is nonzero"),
};

/// Tuning for [`matches`] and [`search`](super::search).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextSearchConfig {
    /// Candidate rows checked for phrases at a time in [`matches`], to bound the candidates
    /// held.
    pub match_batch_size: NonZeroUsize,
    /// Object reads in flight at once while run headers and postings are read. Each file's
    /// postings are decoded on a blocking thread as soon as they arrive, so this also bounds
    /// the files decoded at once. Lower it when several searches run side by side, such as
    /// the partitions of one scan.
    pub read_concurrency: NonZeroUsize,
}

impl Default for TextSearchConfig {
    fn default() -> Self {
        Self {
            match_batch_size: DEFAULT_MATCH_BATCH_SIZE,
            read_concurrency: DEFAULT_READ_CONCURRENCY,
        }
    }
}

/// The rows that match `request.query`, unscored, grouped by file in file order, up to
/// `request.limit` rows. Files without a match are left out. It accepts the same query syntax
/// as [`search`](super::search) and returns the same rows, but reads no row lengths and computes no scores.
///
/// # Errors
/// As for [`search`](super::search).
pub async fn matches(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
    config: &TextSearchConfig,
) -> Result<Vec<FileMatches>> {
    if request.limit == 0 {
        return Ok(Vec::new());
    }
    let mut files = match_files(store, headers, runs, snapshot, analyzer, request, config).await?;
    let mut matched = Vec::new();
    let mut total = 0_usize;
    while let Some(mut file) = files.try_next().await? {
        let room = request.limit - total;
        if file.rows.len() >= room {
            file.rows.truncate(room);
            matched.push(file);
            break;
        }
        total += file.rows.len();
        matched.push(file);
    }
    Ok(matched)
}

/// The files that [`matches`] returns, as a stream in file order, without the limit. Each
/// file's postings are decoded and matched on a blocking thread as soon as they are read, and
/// dropped after, so memory holds the postings of a few files at a time. Dropping the stream
/// stops the reads.
///
/// # Errors
/// As for [`search`](super::search): planning errors, and errors reading run headers and dictionaries, are
/// returned here; errors reading a file's postings are items of the stream.
pub async fn match_files<'a>(
    store: &'a dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &'a [RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
    config: &TextSearchConfig,
) -> Result<futures::stream::BoxStream<'a, Result<FileMatches>>> {
    let plan = plan_matches(store, headers, runs, snapshot, analyzer, request, config).await?;
    let files: Vec<String> = plan.files().map(str::to_owned).collect();
    Ok(plan.stream(
        store,
        runs,
        files,
        Arc::new(|_| true),
        config.read_concurrency.get(),
    ))
}

/// A planned `text_match`: the posting reads of every live file, resolved once from the run
/// headers and dictionaries, so several streams (such as the partitions of one scan) can
/// match disjoint sets of files without reading the headers again.
pub struct MatchPlan {
    /// `None` when the query matches nothing.
    plan: Option<(Arc<Plan>, Arc<DecodeShape>)>,
    reads: Vec<Arc<FileRead>>,
    match_batch_size: usize,
}

/// Plan [`matches`] over `snapshot`: read the run headers and the dictionary blocks the query
/// needs. The limit of `request` is not applied.
///
/// # Errors
/// As for [`search`](super::search).
pub async fn plan_matches(
    store: &dyn ObjectStore,
    headers: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    analyzer: &mut TextAnalyzer,
    request: &SearchRequest<'_>,
    config: &TextSearchConfig,
) -> Result<MatchPlan> {
    let match_batch_size = config.match_batch_size.get();
    let Some(mut plan) = plan::plan(
        request.query,
        request.column,
        request.regexes_allowed,
        analyzer,
    )?
    else {
        return Ok(MatchPlan {
            plan: None,
            reads: Vec::new(),
            match_batch_size,
        });
    };
    count_live_rows(snapshot)?;
    let reads = plan_reads(store, headers, runs, snapshot, &mut plan, config).await?;
    let shape = Arc::new(DecodeShape::new(&plan));
    Ok(MatchPlan {
        plan: Some((Arc::new(plan), shape)),
        reads: reads.into_iter().map(Arc::new).collect(),
        match_batch_size,
    })
}

impl MatchPlan {
    /// The names of the files with postings to read, in file order.
    pub fn files(&self) -> impl Iterator<Item = &str> {
        self.reads.iter().map(|read| &*read.name)
    }

    /// The matches of `files`, in that order, as [`match_files`] streams them, reading and
    /// decoding at most `concurrency` files at once. Names without postings to read are
    /// ignored. A file for which `keep` returns false when its read is due is skipped, so
    /// `keep` can rule out files with what earlier files matched. `runs` must be the runs the
    /// plan was made from.
    pub fn stream<'a, S: AsRef<str>>(
        &self,
        store: &'a dyn ObjectStore,
        runs: &'a [RunObject],
        files: impl IntoIterator<Item = S>,
        keep: Arc<dyn Fn(&str) -> bool + Send + Sync>,
        concurrency: usize,
    ) -> futures::stream::BoxStream<'a, Result<FileMatches>> {
        let Some((plan, shape)) = &self.plan else {
            return futures::stream::empty().boxed();
        };
        let by_name: HashMap<&str, &Arc<FileRead>> =
            self.reads.iter().map(|read| (&*read.name, read)).collect();
        // Futures built up front: a stream whose closure borrows `store` makes callers'
        // futures fail `Send` inside `async_trait`.
        let loads = files
            .into_iter()
            .filter_map(|name| by_name.get(name.as_ref()).copied())
            .map(|read| {
                let read = Arc::clone(read);
                let path = &runs[read.run_id].path;
                let plan = Arc::clone(plan);
                let shape = Arc::clone(shape);
                let keep = Arc::clone(&keep);
                let match_batch_size = self.match_batch_size;
                async move {
                    let name = Arc::clone(&read.name);
                    if !keep(&name) {
                        return Ok(FileMatches {
                            file: name,
                            rows: Vec::new(),
                        });
                    }
                    let rows = if shape.by_rows {
                        load_with(store, path, read, shape, decode_rows, move |file| {
                            Ok(match_bits(&plan.expr, &file)
                                .map(|bits| bits.rows())
                                .unwrap_or_default())
                        })
                        .await?
                    } else {
                        load_file(store, path, read, shape, move |file| {
                            match_file(&file, &plan, match_batch_size)
                        })
                        .await?
                    };
                    Ok::<_, Error>(FileMatches { file: name, rows })
                }
            })
            .collect::<Vec<_>>();
        futures::stream::iter(loads)
            .buffered(concurrency.max(1))
            .try_filter(|file| std::future::ready(!file.rows.is_empty()))
            .boxed()
    }
}

/// The rows of `file` that `plan` matches, ascending.
fn match_file(file: &FilePostings, plan: &Plan, match_batch_size: usize) -> Result<Vec<u64>> {
    // A query without phrases matches by set operations on its posting lists.
    if let Some(bits) = match_bits(&plan.expr, file) {
        return Ok(bits.rows());
    }
    // Rows the terms decide are matched by set operations; only the rows a phrase may decide
    // are checked against positions.
    let Rows3 { yes, possible } = match_rows3(&plan.expr, plan, file);
    let mut unsure = possible;
    unsure.and_not(&yes);
    let mut verified = Vec::new();
    for batch in unsure.rows().chunks(match_batch_size) {
        match_candidates(file, plan, batch, &mut verified)?;
    }
    let mut matched = yes;
    for row in verified {
        matched.insert(row);
    }
    Ok(matched.rows())
}

/// The rows an expression matches before positions are read, as [`plan::Expr::matches`]
/// decides them: `yes` match whatever the positions, `possible` (a superset) may match.
struct Rows3 {
    yes: RowBits,
    possible: RowBits,
}

impl Rows3 {
    fn sure(bits: RowBits) -> Self {
        Self {
            possible: bits.clone(),
            yes: bits,
        }
    }

    fn unsure(row_count: u64, possible: RowBits) -> Self {
        Self {
            yes: RowBits::new(row_count),
            possible,
        }
    }
}

/// [`Rows3`] of `expr` in `file`: [`plan::Expr::matches`] over row bitmaps, with a phrase
/// possible wherever all its terms occur.
fn match_rows3(expr: &plan::Expr, plan: &Plan, file: &FilePostings) -> Rows3 {
    use tantivy::query_grammar::Occur;
    let all_terms = |terms: &[(usize, u64)]| {
        let mut bits = RowBits::live(file.row_count, &file.deleted);
        for &(term, _) in terms {
            bits.and(&file.term_rows(term));
        }
        bits
    };
    match expr {
        plan::Expr::Leaf(Leaf::All) => Rows3::sure(RowBits::live(file.row_count, &file.deleted)),
        plan::Expr::Leaf(Leaf::Term(term)) => Rows3::sure(file.term_rows(*term)),
        plan::Expr::Leaf(Leaf::Expansion(id)) => Rows3::sure(file.expansions[*id].clone()),
        plan::Expr::Leaf(Leaf::Phrase(id)) => {
            Rows3::unsure(file.row_count, all_terms(&plan.phrases[*id].terms))
        }
        plan::Expr::Leaf(Leaf::PrefixPhrase(id)) => {
            let prefix = &plan.prefix_phrases[*id];
            let mut possible = all_terms(&prefix.terms);
            possible.and(&file.expansions[prefix.suffixes]);
            Rows3::unsure(file.row_count, possible)
        }
        plan::Expr::Boost(child, _) => match_rows3(child, plan, file),
        plan::Expr::Clause(children) => {
            let mut required = Rows3::sure(RowBits::live(file.row_count, &file.deleted));
            let mut optional: Option<Rows3> = None;
            let mut has_must = false;
            for (occur, child) in children {
                let child = match_rows3(child, plan, file);
                match occur {
                    Occur::Must => {
                        has_must = true;
                        required.yes.and(&child.yes);
                        required.possible.and(&child.possible);
                    }
                    Occur::Should => match optional.as_mut() {
                        Some(optional) => {
                            optional.yes.or(&child.yes);
                            optional.possible.or(&child.possible);
                        }
                        None => optional = Some(child),
                    },
                    // A row surely passes only where the child cannot match, and may pass
                    // unless the child surely matches.
                    Occur::MustNot => {
                        required.yes.and_not(&child.possible);
                        required.possible.and_not(&child.yes);
                    }
                }
            }
            if !has_must && let Some(optional) = optional {
                required.yes.and(&optional.yes);
                required.possible.and(&optional.possible);
            }
            required
        }
    }
}

/// Appends the rows of `rows` that `plan` matches to `matched`. Unlike
/// [`find_candidates`](super::candidates::find_candidates), which counts every phrase of each candidate for scoring, this reads
/// positions only for rows that the terms alone do not decide, and stops at a phrase's first
/// occurrence.
fn match_candidates(
    file: &FilePostings,
    plan: &Plan,
    rows: &[u64],
    matched: &mut Vec<u64>,
) -> Result<()> {
    let mut error = None;
    for &row in rows {
        let first = plan.expr.matches(&|leaf| match leaf {
            Leaf::All => Match::Yes,
            Leaf::Term(term) if file.posting(row, term).is_some() => Match::Yes,
            Leaf::Expansion(id) if file.expansions[id].contains(row) => Match::Yes,
            Leaf::Phrase(id) if possible_phrase(file, row, &plan.phrases[id]) => Match::Maybe,
            Leaf::PrefixPhrase(id) if possible_prefix_phrase(file, row, plan, id) => Match::Maybe,
            _ => Match::No,
        });
        let yes = match first {
            Match::No => false,
            Match::Yes => true,
            Match::Maybe => {
                let error = std::cell::RefCell::new(&mut error);
                let found = |count: Result<bool>| match count {
                    Ok(true) => Match::Yes,
                    Ok(false) => Match::No,
                    Err(e) => {
                        error.borrow_mut().get_or_insert(e);
                        Match::No
                    }
                };
                plan.expr.matches(&|leaf| match leaf {
                    Leaf::All => Match::Yes,
                    Leaf::Term(term) if file.posting(row, term).is_some() => Match::Yes,
                    Leaf::Expansion(id) if file.expansions[id].contains(row) => Match::Yes,
                    Leaf::Phrase(id) => found(phrase_found(file, row, &plan.phrases[id])),
                    Leaf::PrefixPhrase(id) => found(
                        prefix_phrase_count(file, row, plan, id).map(|count| count.matched > 0),
                    ),
                    _ => Match::No,
                }) == Match::Yes
            }
        };
        if let Some(error) = error.take() {
            return Err(error);
        }
        if yes {
            matched.push(row);
        }
    }
    Ok(())
}
