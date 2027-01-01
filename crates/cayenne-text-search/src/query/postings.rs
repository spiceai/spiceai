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

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::{StreamExt, TryFutureExt, TryStreamExt};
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
    /// As live rows and postings with frequencies and positions, for a score or a phrase.
    Postings,
}

/// How a search uses each query term.
struct TermUses {
    uses: Vec<TermUse>,
    /// Per term, the plan expansions that select it.
    expansions: Vec<Vec<usize>>,
}

impl TermUses {
    fn new(plan: &Plan, scoring: Scoring, positions: &BTreeSet<usize>) -> Self {
        let leaves = plan.leaf_terms();
        let uses = (0..plan.terms.len())
            .map(|term| {
                if positions.contains(&term) || (scoring == Scoring::Scored && leaves[term]) {
                    TermUse::Postings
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

    /// The positions of every posting in the listing blocks named by `needed` (term,
    /// block). Reads the blocks whose listings were not read whole with their rows, in one
    /// request.
    pub(super) async fn positions(
        &self,
        store: &dyn ObjectStore,
        path: &Path,
        needed: &BTreeSet<(usize, usize)>,
    ) -> Result<BTreeMap<PositionsKey, Vec<u64>>> {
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
        let mut out = BTreeMap::new();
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
            let decoded = decode_positions_block(&bytes, &listing.frequencies[first..last])
                .context(FormatSnafu)?;
            for (ordinal, positions) in (first..).zip(decoded) {
                out.insert(PositionsKey { term, ordinal }, positions);
            }
        }
        Ok(out)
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

/// Read the headers of the runs that own live files, resolve the plan's dictionary
/// expansions against them, and list what to read of every file. Reads no postings.
pub(super) async fn plan_reads(
    store: &dyn ObjectStore,
    cache: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    plan: &mut Plan,
    config: &TextSearchConfig,
    scoring: Scoring,
) -> Result<(Vec<FileRead>, DecodeShape)> {
    let read_concurrency = config.read_concurrency.get();
    // Every run's decoded header, `read_concurrency` at a time. Futures are built up front: a
    // stream whose closure borrows `store` makes callers' futures fail `Send` inside
    // `async_trait`.
    let reads = runs
        .iter()
        .enumerate()
        .map(|(id, run)| {
            cache
                .read(store, run, config)
                .map_ok(move |index| (id, index))
        })
        .collect::<Vec<_>>();
    // A slow object must not hold the read slots of later, completed requests.
    // Restore snapshot order before assigning files to their first covering run.
    let mut indexes: Vec<_> = futures::stream::iter(reads)
        .buffer_unordered(read_concurrency)
        .try_collect()
        .await?;
    indexes.sort_unstable_by_key(|(id, _)| *id);
    // The first run that covers a file owns the whole file for this search.
    let mut owned = HashSet::new();
    let mut headers = Vec::new();
    for (run_id, header) in &indexes {
        if owned.len() == snapshot.files.len() {
            break;
        }
        let mut file_ids = Vec::new();
        for (id, file) in header.files.iter().enumerate() {
            let Some(visible) = snapshot.files.get(&*file.name) else {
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
            file_ids.push(id as u64);
        }
        if !file_ids.is_empty() {
            headers.push((*run_id, header, file_ids));
        }
    }
    ensure!(
        owned.len() == snapshot.files.len(),
        InvalidSnapshotSnafu {
            reason: "at least one live file has no index run"
        }
    );

    // The dictionary blocks each run needs: one per term, and those of each expansion.
    let terms = plan.terms.iter().map(String::as_str).collect::<Vec<_>>();
    let ranges = plan
        .expansions
        .iter()
        .flat_map(|expansion| expansion.pattern.term_ranges())
        .collect::<Vec<_>>();
    // A single regex can select its terms during decoding. Mixed queries need all
    // entries in the requested blocks for their other terms and expansions.
    let regex = if terms.is_empty()
        && let [expansion] = plan.expansions.as_slice()
        && let Pattern::Regex { regex, .. } = &expansion.pattern
    {
        Some(regex)
    } else {
        None
    };
    let reads = headers
        .iter()
        .map(|entry @ (run_id, header, _)| {
            cache
                .read_blocks(store, &runs[*run_id], header, &terms, &ranges, regex)
                .map_ok(move |blocks| (entry, blocks))
        })
        .collect::<Vec<_>>();
    let mut loaded = futures::stream::iter(reads).buffer_unordered(read_concurrency);
    // A standalone regex has no global term limit, score or phrase offsets to resolve.
    // Drop each run's dictionary as soon as its matched listings are assigned.
    if scoring == Scoring::Unscored
        && regex.is_some()
        && plan.expr.equivalent_to(Leaf::Expansion(0))
    {
        let mut requests = Vec::new();
        while let Some(((run_id, header, file_ids), blocks)) = loaded.try_next().await? {
            regex_reads(&mut requests, *run_id, header, file_ids, snapshot, &blocks).await?;
        }
        // Every listed term belongs only to expansion zero. Route them all through
        // one decoder slot, which ORs their live row IDs into that expansion.
        return Ok((
            requests,
            DecodeShape {
                uses: TermUses {
                    uses: vec![TermUse::Expansions],
                    expansions: vec![vec![0]],
                },
                expansions: 1,
                standalone_regex: true,
            },
        ));
    }

    let mut blocks: Vec<_> = loaded.try_collect().await?;
    blocks.sort_unstable_by_key(|((id, ..), _)| *id);
    if !plan.expansions.is_empty() {
        let mut selected = vec![BTreeSet::new(); plan.expansions.len()];
        for ((_, _, file_ids), blocks) in &blocks {
            // Count only terms that occur in a file this run owns.
            let owned_term = |entry: &RunTerm| {
                entry
                    .listings
                    .iter()
                    .any(|list| file_ids.binary_search(&list.file_id).is_ok())
            };
            if regex.is_some() {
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
        for ((run_id, header, _), blocks) in &mut blocks {
            let names = plan.terms.iter().map(String::as_str).collect::<Vec<_>>();
            let needed = blocks.uncovered(header, &names);
            if !needed.is_empty() {
                blocks.extend(
                    cache
                        .read_blocks(store, &runs[*run_id], header, &needed, &[], None)
                        .await?,
                );
            }
        }
    }

    // Terms with phrases read positions. A listing whose POSITIONS slice is small is read
    // whole with its ROWS slice; others read only the blocks that hold candidates.
    let phrase_terms = phrase_terms(plan);
    let uses = TermUses::new(plan, scoring, &phrase_terms);
    let eager_positions_bytes = config.eager_positions_bytes.get() as u64;
    // An unscored search uses the terms that every match has to skip files and blocks. A
    // scored search reads every listing whole, because BM25 needs each term's full count.
    let required = match scoring {
        Scoring::Unscored => plan.required_terms(),
        Scoring::Scored => BTreeSet::new(),
    };
    // The listings of every owned file: (run, file, visibility, [(term, listing, eager)],
    // the index in that list of the required listing that drives the others).
    let mut requests = Vec::new();
    for ((run_id, header, file_ids), blocks) in &blocks {
        // One merge per block for every plan term, expansion terms included.
        let names = plan.terms.iter().map(String::as_str).collect::<Vec<_>>();
        let terms = blocks.get_many(header, &names)?;
        for &id in file_ids {
            let file = usize::try_from(id)
                .ok()
                .and_then(|index| header.files.get(index))
                .context(OverflowSnafu)?;
            let Some(visible) = snapshot.files.get(&*file.name) else {
                continue;
            };
            let requested = terms
                .iter()
                .enumerate()
                .filter(|&(term, _)| uses.reads(term))
                .filter_map(|(term, entry)| {
                    let lists = &entry.as_ref()?.listings;
                    let list = &lists[lists.binary_search_by_key(&id, |list| list.file_id).ok()?];
                    let positions = &list.positions_bytes;
                    let eager = phrase_terms.contains(&term)
                        && positions.end - positions.start <= eager_positions_bytes;
                    Some(ListingRead::new(term, list, eager))
                })
                .collect::<Vec<_>>();
            // No row of a file without a listing for a required term can match.
            if !required
                .iter()
                .all(|&term| requested.iter().any(|listing| listing.term == term))
            {
                continue;
            }
            // The shortest required listing, by size, is decoded first and limits the others.
            let driver = requested
                .iter()
                .enumerate()
                .filter(|(_, listing)| required.contains(&listing.term))
                .min_by_key(|(_, listing)| listing.rows.end - listing.rows.start)
                .map(|(index, _)| index);
            requests.push(FileRead {
                name: file.name.to_string(),
                run_id: *run_id,
                row_count: file.row_count,
                deleted: visible.deleted_rows.into(),
                lengths: file.row_lengths_bytes.clone(),
                listings: requested,
                driver,
            });
        }
    }
    let shape = DecodeShape {
        uses,
        expansions: plan.expansions.len(),
        standalone_regex: false,
    };
    Ok((requests, shape))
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
    pub(super) standalone_regex: bool,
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

/// The postings of every file of `reads`, `read_concurrency` files at a time, by file name.
pub(super) async fn load_files(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    reads: Vec<FileRead>,
    shape: DecodeShape,
    config: &TextSearchConfig,
) -> Result<BTreeMap<String, FilePostings>> {
    let shape = Arc::new(shape);
    let loads = reads
        .into_iter()
        .map(|read| {
            let path = &runs[read.run_id].path;
            load_file(store, path, read, Arc::clone(&shape))
        })
        .collect::<Vec<_>>();
    futures::stream::iter(loads)
        .buffered(config.read_concurrency.get())
        .map_ok(|file| (file.name.clone(), file))
        .try_collect()
        .await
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
            let (rows, uniform_frequency) = if uses.uses[term] == TermUse::Postings {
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

/// Appends `row` to `bitmap`. Rows of one listing are strictly increasing, so a
/// row at or below the bitmap's maximum means the run is corrupt.
fn push_row(bitmap: &mut RoaringBitmap, row: u64) -> Result<()> {
    bitmap
        .try_push(bitmap_row(row)?)
        .ok()
        .context(InvalidSnapshotSnafu {
            reason: "posting rows are not strictly increasing",
        })
}

/// The live rows of `rows`, an increasing run of one listing's rows, added to `bitmap`.
fn push_live(bitmap: &mut RoaringBitmap, rows: &[u64], live: &mut LiveRows<'_>) -> Result<()> {
    for &row in rows {
        if live.contains(row) {
            push_row(bitmap, row)?;
        }
    }
    Ok(())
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
        for ordinal in first..last {
            let row = listing.rows[ordinal];
            let frequency = listing.frequencies[ordinal];
            if live.contains(row) {
                uniform_frequency &= *first_frequency.get_or_insert(frequency) == frequency;
                push_row(&mut rows, row)?;
                postings.push(Posting {
                    row,
                    frequency,
                    positions: PositionsKey { term, ordinal },
                });
            }
        }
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
