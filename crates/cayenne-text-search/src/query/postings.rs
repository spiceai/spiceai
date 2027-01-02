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

//! Term postings of the files a search reads: the index run that owns each
//! live file, and per query term in it either its live rows or its postings
//! with their positions ranges.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, TryFutureExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path;
use roaring::RoaringBitmap;
use snafu::{OptionExt, ResultExt, ensure};

use super::headers::{LoadedBlocks, RunHeaderCache, RunIndex, RunTerm};
use super::plan::{Leaf, Pattern, Plan};
use super::row_sets::{LeafRows, Universe};
use super::{
    CancelledSnafu, FileVisibility, FormatSnafu, InvalidSnapshotSnafu, OverflowSnafu, Result,
    RunObject, Snapshot, TextSearchConfig, invalid_payload, read_range, read_ranges,
};
use crate::listing::{ListingReader, POSTING_BLOCK, decode_listing, decode_positions_block};

/// Names the positions of one posting in a file: its query term and its index among all
/// postings of that term's listing, deleted rows included.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PositionsKey {
    term: usize,
    ordinal: usize,
}

impl PositionsKey {
    /// The listing block that holds these positions.
    pub(super) fn block(self) -> usize {
        self.ordinal / POSTING_BLOCK
    }
}

#[derive(Default, Clone)]
struct PositionBlock {
    selected: u128,
    first_span: usize,
}

/// Scratch storage for one batch, reused within a file. Listing ordinals
/// include deleted postings, so no query-time row renumbering is needed.
#[derive(Default)]
pub(super) struct Positions {
    blocks: Vec<Vec<PositionBlock>>,
    needed: Vec<(usize, usize)>,
    values: Vec<u64>,
    spans: Vec<Range<usize>>,
}

impl Positions {
    pub(super) fn clear(&mut self) {
        for (term, block) in self.needed.drain(..) {
            self.blocks[term][block].selected = 0;
        }
        self.values.clear();
        self.spans.clear();
    }

    pub(super) fn need(&mut self, key: PositionsKey) {
        if self.blocks.len() <= key.term {
            self.blocks.resize_with(key.term + 1, Vec::new);
        }
        let blocks = &mut self.blocks[key.term];
        let block = key.block();
        if blocks.len() <= block {
            blocks.resize_with(block + 1, PositionBlock::default);
        }
        let selected = &mut blocks[block].selected;
        if *selected == 0 {
            self.needed.push((key.term, block));
        }
        *selected |= 1 << (key.ordinal % POSTING_BLOCK);
    }

    pub(super) fn get(&self, key: PositionsKey) -> Option<&[u64]> {
        let block = self.blocks.get(key.term)?.get(key.block())?;
        let bit = 1_u128 << (key.ordinal % POSTING_BLOCK);
        if block.selected & bit == 0 {
            return None;
        }
        // Spans follow the set bits in posting order.
        let rank = (block.selected & (bit - 1)).count_ones() as usize;
        let span = self.spans.get(block.first_span + rank)?;
        self.values.get(span.clone())
    }
}

pub(super) struct Posting {
    pub(super) row: u64,
    frequency: u64,
    pub(super) positions: PositionsKey,
}

impl Posting {
    pub(super) fn frequency(&self) -> u64 {
        self.frequency
    }
}

/// What a file's search needs from one listing besides its live postings.
struct ListingBlocks {
    /// Per block: the index of its first live posting in the term's postings, its last row
    /// (`u64::MAX` for the last block), and the byte range of its positions in the run.
    blocks: Vec<(usize, u64, Range<u64>)>,
    /// Term frequency of every posting, deleted rows included, to decode positions blocks.
    frequencies: Vec<u64>,
    /// The listing's whole POSITIONS slice and its start in the run, when it was read with
    /// the ROWS slice.
    eager_positions: Option<(u64, Bytes)>,
}

/// Whether a search scores its matches. A score needs the frequency of every leaf term.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scoring {
    Scored,
    Unscored,
}

/// How a search uses one query term's listing.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TermUse {
    /// Only through the expansions that select the term.
    Expansions,
    /// As a set of live rows.
    Rows,
    /// Scores need frequencies, but only phrases also need positions.
    Postings { positions: bool },
}

/// How a search uses each query term.
struct TermUses {
    uses: Vec<TermUse>,
    /// Per term, the plan expansions that select it.
    expansions: Vec<Vec<usize>>,
}

impl TermUses {
    fn new(plan: &Plan, scoring: Scoring) -> Self {
        let leaves = plan.leaf_terms();
        let positions = phrase_terms(plan);
        let uses = (0..plan.terms.len())
            .map(|term| {
                let positions = positions.contains(&term);
                if positions || (scoring == Scoring::Scored && leaves[term]) {
                    TermUse::Postings { positions }
                } else if leaves[term] {
                    TermUse::Rows
                } else {
                    TermUse::Expansions
                }
            })
            .collect();
        let mut expansions = vec![Vec::new(); plan.terms.len()];
        for (id, expansion) in plan.expansions.iter().enumerate() {
            for &term in &expansion.terms {
                expansions[term].push(id);
            }
        }
        Self { uses, expansions }
    }

    /// Whether the search reads anything of `term`'s listings.
    fn reads(&self, term: usize) -> bool {
        self.uses[term] != TermUse::Expansions || !self.expansions[term].is_empty()
    }
}

pub(super) struct FilePostings {
    /// Table-relative data file path.
    pub(super) name: String,
    pub(super) run_id: usize,
    pub(super) row_count: u64,
    /// Deleted physical rows, ascending.
    deleted: Arc<[u64]>,
    pub(super) lengths: Range<u64>,
    /// Live postings of each query term read as postings, in row order; empty for other
    /// terms.
    terms: Vec<Vec<Posting>>,
    /// Live rows of each query term read as rows or postings; empty for other terms.
    term_rows: Vec<RoaringBitmap>,
    /// Live postings of each query term in this file. In an unscored search, a term limited
    /// by `filter` counts only the blocks it decoded.
    pub(super) live_counts: Vec<u64>,
    /// Per plan expansion, the live rows with any of its terms.
    pub(super) expansions: Vec<RoaringBitmap>,
    /// In an unscored search, the live rows of the shortest required term: every match is
    /// one of them. Other leaf terms then hold only their rows in blocks that can hold one of
    /// these rows, which agree with their full rows inside this set.
    filter: Option<RoaringBitmap>,
    /// Each queried term is absent or has the same nonzero frequency in every
    /// live document, so query membership and score bounds are uniform here.
    pub(super) uniform_terms: bool,
    /// Block layout of each query term's listing; `None` when the file has no listing.
    listings: Vec<Option<ListingBlocks>>,
    /// Per term, the index in `terms` where the last lookup ended. Lookups mostly come in
    /// ascending row order, so the next one usually starts at or just after it.
    cursors: Vec<AtomicUsize>,
}

impl FilePostings {
    fn new_cursors(terms: usize) -> Vec<AtomicUsize> {
        (0..terms).map(|_| AtomicUsize::new(0)).collect()
    }

    /// Whether live row `row` has `term`, for a term read as rows or postings.
    pub(super) fn contains(&self, row: u64, term: usize) -> bool {
        u32::try_from(row).is_ok_and(|row| self.term_rows[term].contains(row))
    }

    /// Whether live row `row` has any term of expansion `id`.
    pub(super) fn in_expansion(&self, row: u64, id: usize) -> bool {
        u32::try_from(row).is_ok_and(|row| self.expansions[id].contains(row))
    }

    /// Every row of the file that can match, built only if a query needs it.
    pub(super) fn universe(&self) -> Universe<'_> {
        Universe::new(self.row_count, &self.deleted, self.filter.as_ref())
    }

    /// The posting of `row`, for a term read as postings.
    pub(super) fn posting(&self, row: u64, term: usize) -> Option<&Posting> {
        let postings = &self.terms[term];
        let blocks = &self.listings[term].as_ref()?.blocks;
        // The skip table names the one block that can hold `row`.
        let block = blocks.partition_point(|&(_, last_row, _)| last_row < row);
        let low = blocks.get(block)?.0;
        let high = blocks.get(block + 1).map_or(postings.len(), |next| next.0);
        let cursor = &self.cursors[term];
        let mut start = cursor.load(Ordering::Relaxed).clamp(low, high);
        if start > low && postings[start - 1].row >= row {
            start = low;
        }
        // Gallop forward from `start` to bracket `row`, then search the bracket.
        let mut step = 1;
        let mut first = start;
        let mut last = start;
        while last < high && postings[last].row < row {
            first = last + 1;
            last = start.saturating_add(step);
            step = step.saturating_mul(2);
        }
        let last = last.min(high);
        let index = first + postings[first..last].partition_point(|posting| posting.row < row);
        cursor.store(index, Ordering::Relaxed);
        postings[..high]
            .get(index)
            .filter(|posting| posting.row == row)
    }

    /// Read needed blocks in one request, retaining only candidate positions.
    pub(super) async fn positions(
        &self,
        store: &dyn ObjectStore,
        path: &Path,
        out: &mut Positions,
    ) -> Result<()> {
        out.needed.sort_unstable();
        let needed = &out.needed;
        let mut ranges = Vec::new();
        let mut sources = Vec::with_capacity(needed.len());
        for &(term, block) in needed {
            let listing = self.listings[term].as_ref().context(InvalidSnapshotSnafu {
                reason: "missing candidate posting",
            })?;
            let range = listing
                .blocks
                .get(block)
                .map(|(_, _, range)| range.clone())
                .context(InvalidSnapshotSnafu {
                    reason: "missing candidate posting",
                })?;
            if let Some((start, bytes)) = &listing.eager_positions {
                let slice = usize::try_from(range.start - start)
                    .ok()
                    .zip(usize::try_from(range.end - start).ok())
                    .and_then(|(from, to)| bytes.get(from..to))
                    .context(OverflowSnafu)?;
                sources.push(bytes.slice_ref(slice));
            } else {
                // Filled in from `ranges` below, in the same order.
                sources.push(Bytes::new());
                ranges.push(range);
            }
        }
        let mut fetched = read_ranges(store, path, &ranges).await?.into_iter();
        for (&(term, block), source) in needed.iter().zip(sources) {
            tokio::task::consume_budget().await;
            let listing = self.listings[term].as_ref().context(OverflowSnafu)?;
            let bytes = if listing.eager_positions.is_some() {
                source
            } else {
                fetched.next().context(OverflowSnafu)?
            };
            let first = block * POSTING_BLOCK;
            let last = (first + POSTING_BLOCK).min(listing.frequencies.len());
            let entry = &mut out.blocks[term][block];
            entry.first_span = out.spans.len();
            decode_positions_block(
                &bytes,
                &listing.frequencies[first..last],
                entry.selected,
                &mut out.values,
                &mut out.spans,
            )
            .context(FormatSnafu)?;
        }
        Ok(())
    }
}

impl LeafRows for FilePostings {
    fn term_rows(&self, term: usize) -> &RoaringBitmap {
        &self.term_rows[term]
    }

    fn expansion_rows(&self, id: usize) -> &RoaringBitmap {
        &self.expansions[id]
    }
}

/// Terms whose positions a phrase or prefix phrase reads.
fn phrase_terms(plan: &Plan) -> BTreeSet<usize> {
    let mut terms = BTreeSet::new();
    for phrase in &plan.phrases {
        terms.extend(phrase.terms.iter().map(|&(term, _)| term));
    }
    for prefix in &plan.prefix_phrases {
        terms.extend(prefix.terms.iter().map(|&(term, _)| term));
        terms.extend(plan.expansions[prefix.suffixes].terms.iter().copied());
    }
    terms
}

/// The files that this run owns, identified by position in its header.
struct OwnedRun {
    id: usize,
    header: Arc<RunIndex>,
    file_ids: Vec<u64>,
}

enum Completed<T> {
    Header(usize, Arc<RunIndex>),
    Dictionary(OwnedRun, LoadedBlocks),
    File(T),
}

pub(super) struct ReadPlan<T> {
    pub(super) plan: Arc<Plan>,
    pub(super) shape: Arc<DecodeShape>,
    pub(super) files: Vec<T>,
}

/// A search's immutable inputs. Read jobs borrow the store and the pinned snapshot.
/// Dropping the search drops its in-flight reads, including those queued after a header.
pub(super) struct Reader<'a> {
    pub(super) store: &'a dyn ObjectStore,
    pub(super) cache: &'a RunHeaderCache,
    pub(super) runs: &'a [RunObject],
    pub(super) snapshot: &'a Snapshot<'a>,
    pub(super) config: &'a TextSearchConfig,
}

// Scored and negated regexes can also filter during dictionary decoding.
// Mixed queries need the other terms in the same blocks.
fn lookup_regex(plan: &Plan) -> Option<&Arc<tantivy_fst::Regex>> {
    if plan.terms.is_empty()
        && let [expansion] = plan.expansions.as_slice()
        && let Pattern::Regex { regex, .. } = &expansion.pattern
    {
        Some(regex)
    } else {
        None
    }
}

impl Reader<'_> {
    /// All stages share one bound. A completed header frees a slot immediately, but
    /// only the contiguous prefix may claim files: the first run covering a file
    /// owns it. No read of its dictionary waits for unrelated later headers.
    ///
    /// A consumer that needs every file (scores and counts) starts its postings
    /// here. A lazy match merely records the read; the stream decides whether to
    /// issue it after applying dynamic file filters and limits.
    pub(super) async fn read<T: Send, F: Future<Output = Result<T>> + Send>(
        &self,
        plan: Plan,
        scoring: Scoring,
        consume: impl Fn(FileRead, Arc<DecodeShape>, Arc<Plan>) -> F,
    ) -> Result<ReadPlan<T>> {
        let mut plan = Arc::new(plan);
        let mut shape = Arc::new(DecodeShape::new(&plan, scoring));
        // Keep a second wave of headers available to bypass slow reads,
        // without pinning an unbounded tail behind one stalled owner.
        let lookahead = self.config.read_concurrency.get().saturating_mul(2);
        let mut headers = BTreeMap::new();
        let mut unread = self.runs.iter().enumerate();
        let mut next = 0;
        let mut owned = HashSet::new();
        let mut claimed = VecDeque::<OwnedRun>::new();
        let mut delayed = Vec::new();
        let mut expanded = Vec::new();
        let mut queued = Vec::new();
        let mut pending = FuturesUnordered::new();
        let mut files = Vec::new();
        let mut prefer_header = false;
        loop {
            // Once every header has been claimed, incomplete coverage is
            // definitive, even if another dictionary or posting is stalled.
            ensure!(
                next < self.runs.len() || owned.len() == self.snapshot.files.len(),
                InvalidSnapshotSnafu {
                    reason: "at least one live file has no index run"
                }
            );
            // Alternate postings and discovery when both are ready. A
            // single owner can have thousands of files. Keep claimed
            // dictionaries in the lookahead budget until they start.
            while pending.len() < self.config.read_concurrency.get() {
                let idle = queued.is_empty() && expanded.is_empty() && claimed.is_empty();
                let ahead = self.runs.len() - unread.len() - next + claimed.len();
                if (prefer_header || idle)
                    && ahead < lookahead
                    && let Some((id, run)) = unread.next()
                {
                    prefer_header = false;
                    pending.push(
                        self.cache
                            .read(self.store, run, self.config)
                            .map_ok(move |index| Completed::Header(id, index))
                            .boxed(),
                    );
                } else if let Some(read) = queued.pop() {
                    prefer_header = true;
                    let job = consume(read, Arc::clone(&shape), Arc::clone(&plan));
                    pending.push(job.map_ok(Completed::File).boxed());
                } else if let Some((run, blocks)) = expanded.pop() {
                    self.requests(&run, &blocks, &plan, &shape, &mut queued)?;
                } else if let Some(run) = claimed.pop_front() {
                    let id = run.id;
                    let query = Arc::clone(&plan);
                    pending.push(
                        async move {
                            let terms = query.terms.iter().map(String::as_str).collect::<Vec<_>>();
                            let ranges = query
                                .expansions
                                .iter()
                                .flat_map(|e| e.pattern.term_ranges())
                                .collect::<Vec<_>>();
                            let regex = lookup_regex(&query);
                            let blocks = self
                                .cache
                                .read_blocks(
                                    self.store,
                                    &self.runs[id],
                                    &run.header,
                                    &terms,
                                    &ranges,
                                    regex,
                                )
                                .await?;
                            Ok(Completed::Dictionary(run, blocks))
                        }
                        .boxed(),
                    );
                } else {
                    break;
                }
            }
            match pending.try_next().await? {
                Some(Completed::Header(id, index)) => {
                    headers.insert(id, index);
                    // Claiming a buffered header needs no I/O slot.
                    while let Some(header) = headers.remove(&next) {
                        if let Some(run) = self.claim(next, header, &mut owned)? {
                            claimed.push_back(run);
                        }
                        next += 1;
                    }
                }
                Some(Completed::Dictionary(run, blocks)) => {
                    if shape.standalone_regex {
                        regex_reads(
                            &mut queued,
                            run.id,
                            &run.header,
                            &run.file_ids,
                            self.snapshot,
                            &blocks,
                        )
                        .await?;
                    } else if plan.expansions.is_empty() {
                        self.requests(&run, &blocks, &plan, &shape, &mut queued)?;
                    } else {
                        // Prefix and pattern expansions choose terms across all
                        // owners. Don't start postings before that choice is final.
                        delayed.push((run, blocks));
                    }
                }
                Some(Completed::File(file)) => files.push(file),
                None => {
                    if delayed.is_empty() {
                        break;
                    }
                    // No posting future has been created for this plan yet.
                    let unexpanded = Arc::get_mut(&mut plan).context(OverflowSnafu)?;
                    self.expand(unexpanded, &mut delayed).await?;
                    shape = Arc::new(DecodeShape::new(&plan, scoring));
                    expanded = std::mem::take(&mut delayed);
                }
            }
        }
        Ok(ReadPlan { plan, shape, files })
    }

    fn claim(
        &self,
        id: usize,
        header: Arc<RunIndex>,
        owned: &mut HashSet<String>,
    ) -> Result<Option<OwnedRun>> {
        let mut file_ids = Vec::new();
        for (index, file) in header.files.iter().enumerate() {
            if owned.len() == self.snapshot.files.len() {
                break;
            }
            let Some(visible) = self.snapshot.files.get(&*file.name) else {
                continue;
            };
            if !owned.insert(file.name.to_string()) {
                continue;
            }
            ensure!(
                file.row_count == visible.row_count,
                InvalidSnapshotSnafu {
                    reason: "physical row count disagrees with the index"
                }
            );
            file_ids.push(index as u64);
        }
        Ok((!file_ids.is_empty()).then_some(OwnedRun {
            id,
            header,
            file_ids,
        }))
    }

    async fn expand(&self, plan: &mut Plan, blocks: &mut [(OwnedRun, LoadedBlocks)]) -> Result<()> {
        let mut selected = vec![BTreeSet::new(); plan.expansions.len()];
        for (run, blocks) in blocks.iter() {
            // Count only terms that occur in a file this run owns.
            let owned_term = |entry: &RunTerm| {
                entry
                    .listings
                    .iter()
                    .any(|list| run.file_ids.binary_search(&list.file_id).is_ok())
            };
            if lookup_regex(plan).is_some() {
                tokio::task::consume_budget().await;
                selected[0].extend(
                    blocks
                        .terms()
                        .filter(|entry| owned_term(entry))
                        .map(|entry| entry.term.to_string()),
                );
                continue;
            }
            let loaded = blocks.terms().collect::<Vec<_>>();
            for (expansion, terms) in plan.expansions.iter().zip(&mut selected) {
                tokio::task::consume_budget().await;
                let limit = expansion.pattern.limit();
                terms.extend(
                    expansion
                        .pattern
                        .select(&loaded, |entry| &*entry.term)
                        .into_iter()
                        .filter(|entry| owned_term(entry))
                        .take(limit)
                        .map(|entry| entry.term.to_string()),
                );
            }
        }
        plan.expand(selected);
        // A term selected in one run lies in the blocks of its pattern in every run, so this
        // usually reads nothing.
        for (run, blocks) in blocks {
            let header = &run.header;
            let names = plan.terms.iter().map(String::as_str).collect::<Vec<_>>();
            let needed = blocks.uncovered(header, &names);
            if !needed.is_empty() {
                blocks.extend(
                    self.cache
                        .read_blocks(self.store, &self.runs[run.id], header, &needed, &[], None)
                        .await?,
                );
            }
        }
        Ok(())
    }

    fn requests(
        &self,
        run: &OwnedRun,
        blocks: &LoadedBlocks,
        plan: &Plan,
        shape: &DecodeShape,
        requests: &mut Vec<FileRead>,
    ) -> Result<()> {
        // One merge per block for every plan term, expansion terms included.
        let names = plan.terms.iter().map(String::as_str).collect::<Vec<_>>();
        let terms = blocks.get_many(&run.header, &names)?;
        for &id in &run.file_ids {
            let file = usize::try_from(id)
                .ok()
                .and_then(|index| run.header.files.get(index))
                .context(OverflowSnafu)?;
            let Some(visible) = self.snapshot.files.get(&*file.name) else {
                continue;
            };
            let requested = terms
                .iter()
                .enumerate()
                .filter(|&(term, _)| shape.uses.reads(term))
                .filter_map(|(term, entry)| {
                    let lists = &entry.as_ref()?.listings;
                    let list = &lists[lists.binary_search_by_key(&id, |list| list.file_id).ok()?];
                    let positions = &list.positions_bytes;
                    let eager =
                        matches!(shape.uses.uses[term], TermUse::Postings { positions: true })
                            && positions.end - positions.start
                                <= self.config.eager_positions_bytes.get() as u64;
                    Some(ListingRead::new(term, list, eager))
                })
                .collect::<Vec<_>>();
            // No row of a file without a listing for a required term can match.
            if !shape
                .required
                .iter()
                .all(|&term| requested.iter().any(|listing| listing.term == term))
            {
                continue;
            }
            // The shortest required listing, by size, is decoded first and limits the others.
            let driver = requested
                .iter()
                .enumerate()
                .filter(|(_, listing)| shape.required.contains(&listing.term))
                .min_by_key(|(_, listing)| listing.rows.end - listing.rows.start)
                .map(|(index, _)| index);
            requests.push(FileRead {
                name: file.name.to_string(),
                run_id: run.id,
                row_count: file.row_count,
                deleted: visible.deleted_rows.into(),
                lengths: file.row_lengths_bytes.clone(),
                listings: requested,
                driver,
            });
        }
        Ok(())
    }
}

/// Gather matching listings in one dictionary pass. The header's file IDs index
/// the output slots directly, leaving files outside this run's ownership empty.
async fn regex_reads(
    requests: &mut Vec<FileRead>,
    run_id: usize,
    header: &RunIndex,
    file_ids: &[u64],
    snapshot: &Snapshot<'_>,
    blocks: &LoadedBlocks,
) -> Result<()> {
    let mut by_file = vec![None; header.files.len()];
    for &file_id in file_ids {
        let id = usize::try_from(file_id).ok().context(OverflowSnafu)?;
        let file = header.files.get(id).context(OverflowSnafu)?;
        let visible = snapshot
            .files
            .get(&*file.name)
            .context(InvalidSnapshotSnafu {
                reason: "owned index file is absent from the snapshot",
            })?;
        by_file[id] = Some(FileRead {
            name: file.name.to_string(),
            run_id,
            row_count: file.row_count,
            deleted: visible.deleted_rows.into(),
            lengths: file.row_lengths_bytes.clone(),
            listings: Vec::new(),
            driver: None,
        });
    }
    for entry in blocks.terms() {
        for list in &entry.listings {
            tokio::task::consume_budget().await;
            let id = usize::try_from(list.file_id).ok().context(OverflowSnafu)?;
            if let Some(read) = by_file.get_mut(id).context(OverflowSnafu)? {
                read.listings.push(ListingRead::new(0, list, false));
            }
        }
    }
    requests.extend(
        by_file
            .into_iter()
            .flatten()
            .filter(|read| !read.listings.is_empty()),
    );
    Ok(())
}

/// One file's listings to read, and what decoding them needs. It owns its data, so a
/// blocking thread can decode it.
#[derive(Clone)]
pub(super) struct FileRead {
    name: String,
    run_id: usize,
    row_count: u64,
    /// Deleted physical rows, ascending.
    deleted: Arc<[u64]>,
    lengths: Range<u64>,
    listings: Vec<ListingRead>,
    /// Index in `listings` of the shortest required listing, decoded first to limit the others.
    driver: Option<usize>,
}

impl FileRead {
    pub(super) fn run_id(&self) -> usize {
        self.run_id
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    /// One posting list with no deletes counts matching rows exactly. More than one
    /// list may share rows, so the decoder has to union their live row IDs.
    pub(super) fn dictionary_count(&self) -> Result<Option<u64>> {
        match self.listings.as_slice() {
            [listing] if self.deleted.is_empty() => listing.checked_count(self.row_count).map(Some),
            _ => Ok(None),
        }
    }

    /// Live postings of `term` in this file: the dictionary's posting count when no row is
    /// deleted, else the term's ROWS slice read and decoded without the deleted rows.
    pub(super) async fn live_count(
        &self,
        store: &dyn ObjectStore,
        path: &Path,
        term: usize,
    ) -> Result<u64> {
        let Some(listing) = self.listings.iter().find(|listing| listing.term == term) else {
            return Ok(0);
        };
        let count = listing.checked_count(self.row_count)?;
        if self.deleted.is_empty() {
            return Ok(count);
        }
        let bytes = read_range(store, path, listing.rows.clone()).await?;
        let visible = FileVisibility {
            row_count: self.row_count,
            deleted_rows: &self.deleted,
        };
        Ok(decode_rows(&bytes, listing.count, &visible)?.len())
    }
}

/// One listing of a [`FileRead`].
#[derive(Clone)]
struct ListingRead {
    term: usize,
    /// Postings in the listing, deleted rows included.
    count: u64,
    rows: Range<u64>,
    positions: Range<u64>,
    /// Whether the POSITIONS slice is read with the ROWS slice.
    eager: bool,
}

impl ListingRead {
    fn new(term: usize, list: &crate::PostingList, eager: bool) -> Self {
        Self {
            term,
            count: list.posting_count,
            rows: list.rows_bytes.clone(),
            positions: list.positions_bytes.clone(),
            eager,
        }
    }

    fn checked_count(&self, row_count: u64) -> Result<u64> {
        if self.count == 0 || self.count > row_count {
            return Err(invalid_payload("invalid posting count"));
        }
        // Check what the ROWS length can rule out without reading the postings.
        // A full block needs two bit widths, each trailing posting two varints,
        // and every block except the last a skip entry of three varints.
        let count = u128::from(self.count);
        let block = POSTING_BLOCK as u128;
        let skips = (count - 1) / block;
        let minimum = 2 * (count / block + count % block) + 3 * skips;
        if u128::from(self.rows.end.saturating_sub(self.rows.start)) < minimum {
            return Err(invalid_payload("invalid posting count"));
        }
        Ok(self.count)
    }
}

/// What decoding a file needs from the plan.
pub(super) struct DecodeShape {
    uses: TermUses,
    expansions: usize,
    required: BTreeSet<usize>,
    pub(super) standalone_regex: bool,
}

impl DecodeShape {
    fn new(plan: &Plan, scoring: Scoring) -> Self {
        // An unscored standalone regex can union the selected listings of
        // each file without expanding to a global list of matching terms.
        if scoring == Scoring::Unscored
            && plan.terms.is_empty()
            && let [expansion] = plan.expansions.as_slice()
            && matches!(&expansion.pattern, Pattern::Regex { .. })
            && plan.expr.equivalent_to(Leaf::Expansion(0))
        {
            return Self {
                uses: TermUses {
                    uses: vec![TermUse::Expansions],
                    expansions: vec![vec![0]],
                },
                expansions: 1,
                required: BTreeSet::new(),
                standalone_regex: true,
            };
        }
        Self {
            standalone_regex: false,
            uses: TermUses::new(plan, scoring),
            expansions: plan.expansions.len(),
            // BM25 needs each term's full count; only unscored queries skip blocks.
            required: match scoring {
                Scoring::Unscored => plan.required_terms(),
                Scoring::Scored => BTreeSet::new(),
            },
        }
    }
}

/// The postings of `read`'s file: its listings in one request, decoded on a blocking thread.
pub(super) async fn load_file(
    store: &dyn ObjectStore,
    path: &Path,
    read: FileRead,
    shape: Arc<DecodeShape>,
) -> Result<FilePostings> {
    load_file_then(store, path, read, shape, Ok).await
}

/// [`load_file`], then `then` on the decoded postings, on the same blocking thread.
pub(super) async fn load_file_then<T: Send + 'static>(
    store: &dyn ObjectStore,
    path: &Path,
    read: FileRead,
    shape: Arc<DecodeShape>,
    then: impl FnOnce(FilePostings) -> Result<T> + Send + 'static,
) -> Result<T> {
    // Each listing's ROWS slice, then the eager POSITIONS slices, in one request.
    let ranges = read
        .listings
        .iter()
        .map(|listing| listing.rows.clone())
        .chain(
            read.listings
                .iter()
                .filter(|listing| listing.eager)
                .map(|listing| listing.positions.clone()),
        )
        .collect::<Vec<_>>();
    let buffers = read_ranges(store, path, &ranges).await?;
    match tokio::task::spawn_blocking(move || then(decode_file(read, &buffers, &shape)?)).await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => CancelledSnafu.fail(),
    }
}

/// Decode a file's fetched listings: each listing's ROWS slice, then the eager POSITIONS
/// slices, as [`load_file`] requests them.
fn decode_file(read: FileRead, buffers: &[Bytes], shape: &DecodeShape) -> Result<FilePostings> {
    let uses = &shape.uses;
    let FileRead {
        name,
        run_id,
        row_count,
        deleted,
        lengths,
        listings: requested,
        driver,
    } = read;
    let visible = &FileVisibility {
        row_count,
        deleted_rows: &deleted,
    };
    {
        let terms = uses.uses.len();
        let mut postings = (0..terms).map(|_| Vec::new()).collect::<Vec<_>>();
        let mut term_rows = vec![RoaringBitmap::new(); terms];
        let mut live_counts = vec![0; terms];
        let mut expansions = vec![RoaringBitmap::new(); shape.expansions];
        let mut listings = (0..terms).map(|_| None).collect::<Vec<_>>();
        let live_rows = row_count - deleted.len() as u64;
        let mut uniform_terms = true;
        let (rows_buffers, positions_buffers) = buffers.split_at(requested.len());
        let mut positions_buffers = positions_buffers.iter();
        let eager_buffers = requested
            .iter()
            .map(|listing| {
                if listing.eager {
                    positions_buffers.next()
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        // The driver's live rows: every match of this file is one of them.
        let mut filter: Option<RoaringBitmap> = None;
        let order = driver
            .into_iter()
            .chain((0..requested.len()).filter(|&index| Some(index) != driver));
        for index in order {
            let listing = &requested[index];
            let term = listing.term;
            let bytes = rows_buffers.get(index).context(OverflowSnafu)?;
            let (rows, uniform_frequency) = if matches!(uses.uses[term], TermUse::Postings { .. }) {
                let eager_positions = if listing.eager {
                    let bytes = eager_buffers[index].context(OverflowSnafu)?;
                    Some((listing.positions.start, bytes.clone()))
                } else {
                    None
                };
                let decoded = decode_postings(
                    bytes,
                    listing.count,
                    visible,
                    term,
                    &listing.positions,
                    eager_positions,
                )?;
                postings[term] = decoded.postings;
                listings[term] = Some(decoded.blocks);
                (decoded.rows, decoded.uniform_frequency)
            } else if let Some(filter) = filter
                .as_ref()
                .filter(|_| uses.uses[term] == TermUse::Rows && uses.expansions[term].is_empty())
            {
                // Rows outside the filter cannot match, so only the blocks that can hold a row
                // of the filter are decoded.
                (
                    decode_rows_in(bytes, listing.count, visible, filter)?.rows,
                    true,
                )
            } else {
                // Only expansions, which score a constant, use these frequencies.
                (decode_rows(bytes, listing.count, visible)?, true)
            };
            if Some(index) == driver {
                filter = Some(rows.clone());
            }
            live_counts[term] = rows.len();
            uniform_terms &= rows.is_empty() || (uniform_frequency && rows.len() == live_rows);
            for &id in &uses.expansions[term] {
                expansions[id] |= &rows;
            }
            if uses.uses[term] != TermUse::Expansions {
                term_rows[term] = rows;
            }
        }
        Ok(FilePostings {
            name,
            run_id,
            row_count,
            lengths,
            uniform_terms,
            listings,
            cursors: FilePostings::new_cursors(postings.len()),
            terms: postings,
            term_rows,
            live_counts,
            expansions,
            filter,
            deleted,
        })
    }
}

/// Removes deleted rows from rows that come in increasing order.
struct LiveRows<'a> {
    /// The deleted rows not yet passed, in increasing order.
    deleted: &'a [u64],
}

impl LiveRows<'_> {
    fn contains(&mut self, row: u64) -> bool {
        if self.deleted.first().is_some_and(|&first| first < row) {
            let passed = self.deleted.partition_point(|&deleted| deleted < row);
            self.deleted = &self.deleted[passed..];
        }
        self.deleted.first() != Some(&row)
    }
}

/// A row number as stored in a Roaring bitmap. Every row of a valid run fits.
fn bitmap_row(row: u64) -> Result<u32> {
    u32::try_from(row).ok().context(OverflowSnafu)
}

/// Add the live rows of one posting block. Roaring's checked single-row push
/// searches a dense container for its maximum each time. A sorted append does
/// that once, then checks each row against the preceding row in this block.
fn append_block(bitmap: &mut RoaringBitmap, rows: impl Iterator<Item = u64>) -> Result<()> {
    let mut block = [0_u32; POSTING_BLOCK];
    let mut len = 0;
    for row in rows {
        *block.get_mut(len).context(OverflowSnafu)? = bitmap_row(row)?;
        len += 1;
    }
    bitmap
        .append(block[..len].iter().copied())
        .ok()
        .context(InvalidSnapshotSnafu {
            reason: "posting rows are not strictly increasing",
        })?;
    Ok(())
}

/// The live rows of `rows`, an increasing run of one listing's rows, added to `bitmap`.
fn push_live(bitmap: &mut RoaringBitmap, rows: &[u64], live: &mut LiveRows<'_>) -> Result<()> {
    // The decoder has already proved strict monotonicity. When a whole
    // block is live and consecutive, set its bits in one operation.
    if let [first, .., last] = rows
        && last.checked_sub(*first) == Some(rows.len() as u64 - 1)
        && live.contains(*first)
        && live.deleted.first().is_none_or(|deleted| deleted > last)
    {
        let first = bitmap_row(*first)?;
        let last = bitmap_row(*last)?;
        if bitmap.max().is_some_and(|max| max >= first) {
            return Err(super::Error::InvalidSnapshot {
                reason: "posting rows are not strictly increasing",
            });
        }
        bitmap.insert_range(first..=last);
        return Ok(());
    }
    append_block(
        bitmap,
        rows.iter().copied().filter(|&row| live.contains(row)),
    )
}

/// Decode one listing's ROWS slice into its live rows, skipping frequencies.
fn decode_rows(bytes: &[u8], count: u64, file: &FileVisibility<'_>) -> Result<RoaringBitmap> {
    let reader = ListingReader::new(bytes, count, file.row_count).context(FormatSnafu)?;
    let mut live = LiveRows {
        deleted: file.deleted_rows,
    };
    let mut bitmap = RoaringBitmap::new();
    let mut rows = Vec::with_capacity(POSTING_BLOCK);
    for block in 0..reader.block_count() {
        rows.clear();
        reader
            .decode_block(block, &mut rows, None)
            .context(FormatSnafu)?;
        push_live(&mut bitmap, &rows, &mut live)?;
    }
    Ok(bitmap)
}

/// Rows decoded from the blocks of a listing that can hold a candidate row.
struct PartialRows {
    /// The live rows of the decoded blocks.
    rows: RoaringBitmap,
    /// Blocks decoded.
    blocks: usize,
}

/// Decode only the blocks of one listing's ROWS slice that can hold a row of `candidates`,
/// as the skip table bounds each block's rows. Inside `candidates`, the result equals the
/// listing's live rows.
fn decode_rows_in(
    bytes: &[u8],
    count: u64,
    file: &FileVisibility<'_>,
    candidates: &RoaringBitmap,
) -> Result<PartialRows> {
    let reader = ListingReader::new(bytes, count, file.row_count).context(FormatSnafu)?;
    let mut live = LiveRows {
        deleted: file.deleted_rows,
    };
    let mut decoded = PartialRows {
        rows: RoaringBitmap::new(),
        blocks: 0,
    };
    let mut rows = Vec::with_capacity(POSTING_BLOCK);
    let mut remaining = candidates.iter();
    let mut candidate = remaining.next();
    for block in 0..reader.block_count() {
        let bounds = reader.block_rows(block);
        let first = bitmap_row(*bounds.start())?;
        if candidate.is_some_and(|candidate| candidate < first) {
            remaining.advance_to(first);
            candidate = remaining.next();
        }
        let Some(next) = candidate else {
            break;
        };
        if u64::from(next) > *bounds.end() {
            continue;
        }
        rows.clear();
        reader
            .decode_block(block, &mut rows, None)
            .context(FormatSnafu)?;
        push_live(&mut decoded.rows, &rows, &mut live)?;
        decoded.blocks += 1;
    }
    Ok(decoded)
}

/// A listing decoded with its postings.
struct DecodedPostings {
    postings: Vec<Posting>,
    rows: RoaringBitmap,
    blocks: ListingBlocks,
    /// Every live posting has the same frequency.
    uniform_frequency: bool,
}

/// Decode one listing's ROWS slice: its live postings and rows, its block layout, and
/// whether every live posting has the same frequency.
fn decode_postings(
    bytes: &[u8],
    count: u64,
    file: &FileVisibility<'_>,
    term: usize,
    positions_bytes: &Range<u64>,
    eager_positions: Option<(u64, Bytes)>,
) -> Result<DecodedPostings> {
    let listing = decode_listing(bytes, count, file.row_count).context(FormatSnafu)?;
    let positions_len = positions_bytes.end - positions_bytes.start;
    let mut postings = Vec::new();
    let mut rows = RoaringBitmap::new();
    let mut live = LiveRows {
        deleted: file.deleted_rows,
    };
    let mut blocks = Vec::with_capacity(listing.block_positions_offsets.len());
    let mut first_frequency = None;
    let mut uniform_frequency = true;
    for (block, &offset) in listing.block_positions_offsets.iter().enumerate() {
        let end = listing
            .block_positions_offsets
            .get(block + 1)
            .copied()
            .unwrap_or(positions_len);
        if offset >= end || end > positions_len {
            return Err(invalid_payload("positions block outside its listing"));
        }
        let first = block * POSTING_BLOCK;
        let last = (first + POSTING_BLOCK).min(listing.rows.len());
        let last_row = if last == listing.rows.len() {
            u64::MAX
        } else {
            listing.rows[last - 1]
        };
        blocks.push((
            postings.len(),
            last_row,
            positions_bytes.start + offset..positions_bytes.start + end,
        ));
        let base = postings.len();
        for ordinal in first..last {
            let row = listing.rows[ordinal];
            let frequency = listing.frequencies[ordinal];
            if live.contains(row) {
                uniform_frequency &= *first_frequency.get_or_insert(frequency) == frequency;
                postings.push(Posting {
                    row,
                    frequency,
                    positions: PositionsKey { term, ordinal },
                });
            }
        }
        append_block(
            &mut rows,
            postings[base..].iter().map(|posting| posting.row),
        )?;
    }
    Ok(DecodedPostings {
        postings,
        rows,
        blocks: ListingBlocks {
            blocks,
            frequencies: listing.frequencies,
            eager_positions,
        },
        uniform_frequency,
    })
}

#[cfg(test)]
mod tests {
    use roaring::RoaringBitmap;

    use super::{FileVisibility, decode_rows, decode_rows_in};
    use crate::listing::{POSTING_BLOCK, encode_listing};

    #[test]
    fn a_limited_decode_reads_only_the_blocks_that_can_hold_a_candidate() {
        // Ten full blocks: rows 0, 2, 4, ... so block `i` holds rows 256 * i..256 * (i + 1).
        let docs = (0..10 * POSTING_BLOCK as u64)
            .map(|index| (2 * index, usize::try_from(index).expect("index") + 1))
            .collect::<Vec<_>>();
        let positions = vec![0; docs.len()];
        let encoded = encode_listing(&docs, &positions);
        let file = FileVisibility {
            row_count: 2560,
            deleted_rows: &[4, 1282],
        };
        let count = docs.len() as u64;
        let all = decode_rows(&encoded.rows, count, &file).expect("decode every block");
        assert_eq!(all.len(), 1278);

        // Candidates in blocks 0 and 5, one in the gap of block 5, and one past the last row.
        let candidates = [5_u32, 1281, 1282, 1283, 3000]
            .into_iter()
            .collect::<RoaringBitmap>();
        let decoded = decode_rows_in(&encoded.rows, count, &file, &candidates).expect("decode");
        assert_eq!(decoded.blocks, 2);
        let expected = (0..256_u32)
            .chain(1280..1536)
            .filter(|row| row % 2 == 0 && *row != 4 && *row != 1282)
            .collect::<RoaringBitmap>();
        assert_eq!(decoded.rows, expected);
        // Inside the candidates, the limited rows equal the full rows.
        assert_eq!(&decoded.rows & &candidates, &all & &candidates);

        let none =
            decode_rows_in(&encoded.rows, count, &file, &RoaringBitmap::new()).expect("decode");
        assert_eq!(none.blocks, 0);
        assert!(none.rows.is_empty());
    }
}
