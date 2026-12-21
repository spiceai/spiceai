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
//! live file, the rows and positions ranges of every query term in it, and the
//! ordered merge of those rows into candidates.

use std::cmp::Reverse;
use std::collections::binary_heap::PeekMut;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt, ensure};

use super::headers::{RunHeaderCache, RunIndex, RunTerm};
use super::plan::Plan;
use super::{
    FileVisibility, FormatSnafu, InvalidSnapshotSnafu, OverflowSnafu, Result, RunObject, Snapshot,
    TextSearchConfig, invalid_payload, read_ranges,
};
use crate::listing::{POSTING_BLOCK, decode_listing, decode_positions_block};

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

pub(super) struct FilePostings<'a> {
    pub(super) run_id: usize,
    pub(super) row_count: u64,
    pub(super) deleted: &'a [u64],
    pub(super) lengths: Range<u64>,
    /// Live postings of each query term, in row order.
    pub(super) terms: Vec<Vec<Posting>>,
    /// Each queried term is absent or has the same nonzero frequency in every
    /// live document, so query membership and score bounds are uniform here.
    pub(super) uniform_terms: bool,
    /// Block layout of each query term's listing; `None` when the file has no listing.
    listings: Vec<Option<ListingBlocks>>,
    /// Per term, the index in `terms` where the last lookup ended. Lookups mostly come in
    /// ascending row order, so the next one usually starts at or just after it.
    cursors: Vec<AtomicUsize>,
}

impl FilePostings<'_> {
    fn new_cursors(terms: usize) -> Vec<AtomicUsize> {
        (0..terms).map(|_| AtomicUsize::new(0)).collect()
    }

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
            match &listing.eager_positions {
                Some((start, bytes)) => {
                    let slice = usize::try_from(range.start - start)
                        .ok()
                        .zip(usize::try_from(range.end - start).ok())
                        .and_then(|(from, to)| bytes.get(from..to))
                        .context(OverflowSnafu)?;
                    sources.push(bytes.slice_ref(slice));
                }
                None => {
                    // Filled in from `ranges` below, in the same order.
                    sources.push(Bytes::new());
                    ranges.push(range);
                }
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

// Read the headers of the runs that own live files, resolve the plan's
// dictionary expansions against them, then read the postings of every term.
pub(super) async fn read_postings<'a>(
    store: &dyn ObjectStore,
    cache: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &'a Snapshot<'_>,
    plan: &mut Plan,
    config: &TextSearchConfig,
) -> Result<BTreeMap<String, FilePostings<'a>>> {
    let read_concurrency = config.read_concurrency.get();
    // Every run's decoded header, read concurrently.
    // Chunks of eagerly built futures: a stream whose closure borrows `store` makes callers'
    // futures fail `Send` inside `async_trait`.
    let mut indexes: Vec<Arc<RunIndex>> = Vec::with_capacity(runs.len());
    for chunk in runs.chunks(read_concurrency) {
        indexes.extend(
            futures::future::try_join_all(chunk.iter().map(|run| cache.read(store, run))).await?,
        );
    }
    // The first run that covers a file owns the whole file for this search.
    let mut owned = HashSet::new();
    let mut headers = Vec::new();
    for (run_id, header) in indexes.iter().enumerate() {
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
            headers.push((run_id, header, file_ids));
        }
    }
    ensure!(
        owned.len() == snapshot.files.len(),
        InvalidSnapshotSnafu {
            reason: "at least one live file has no index run"
        }
    );

    if !plan.expansions.is_empty() {
        let mut selected = vec![BTreeSet::new(); plan.expansions.len()];
        for (_, header, file_ids) in &headers {
            // Count only terms that occur in a file this run owns.
            let owned_term = |entry: &&RunTerm| {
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
                        .select(&header.terms, |entry| &entry.term)
                        .into_iter()
                        .filter(owned_term)
                        .take(limit)
                        .map(|entry| entry.term.to_string()),
                );
            }
        }
        plan.expand(selected);
    }

    // Terms with phrases read positions. A listing whose POSITIONS slice is small is read
    // whole with its ROWS slice; others read only the blocks that hold candidates.
    let position_terms = phrase_terms(plan);
    let eager_positions_bytes = config.eager_positions_bytes.get() as u64;
    // The listings of every owned file: (run, file, visibility, [(term, listing, eager)]).
    let mut requests = Vec::new();
    for (run_id, header, file_ids) in &headers {
        let terms = plan
            .terms
            .iter()
            .map(|term| {
                header
                    .terms
                    .binary_search_by_key(&term.as_str(), |entry| &*entry.term)
                    .ok()
                    .map(|index| &header.terms[index])
            })
            .collect::<Vec<_>>();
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
                .filter_map(|(term, entry)| {
                    let lists = &entry.as_ref()?.listings;
                    let list = &lists[lists.binary_search_by_key(&id, |list| list.file_id).ok()?];
                    let positions = &list.positions_bytes;
                    let eager = position_terms.contains(&term)
                        && positions.end - positions.start <= eager_positions_bytes;
                    Some((term, list, eager))
                })
                .collect::<Vec<_>>();
            requests.push((*run_id, file, visible, requested));
        }
    }
    // Read every file's postings, `read_concurrency` files at a time.
    let mut fetched: Vec<Vec<Bytes>> = Vec::with_capacity(requests.len());
    for chunk in requests.chunks(read_concurrency) {
        let reads = chunk.iter().map(|(run_id, _, _, requested)| {
            // Each listing's ROWS slice, then the eager POSITIONS slices, in one request.
            let ranges = requested
                .iter()
                .map(|(_, list, _)| list.rows_bytes.clone())
                .chain(
                    requested
                        .iter()
                        .filter(|(_, _, eager)| *eager)
                        .map(|(_, list, _)| list.positions_bytes.clone()),
                )
                .collect::<Vec<_>>();
            let path = &runs[*run_id].path;
            async move { read_ranges(store, path, &ranges).await }
        });
        fetched.extend(futures::future::try_join_all(reads).await?);
    }

    let mut files = BTreeMap::new();
    for ((run_id, file, visible, requested), buffers) in requests.into_iter().zip(fetched) {
        let mut postings = (0..plan.terms.len())
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        let mut listings = (0..plan.terms.len()).map(|_| None).collect::<Vec<_>>();
        let live_rows = visible.row_count - visible.deleted_rows.len() as u64;
        let mut uniform_terms = true;
        let (rows_buffers, positions_buffers) = buffers.split_at(requested.len());
        let mut positions_buffers = positions_buffers.iter();
        for ((term, list, eager), bytes) in requested.into_iter().zip(rows_buffers) {
            let eager_positions = if eager {
                let bytes = positions_buffers.next().context(OverflowSnafu)?;
                Some((list.positions_bytes.start, bytes.clone()))
            } else {
                None
            };
            let (rows, blocks, uniform_frequency) =
                decode_postings(bytes, visible, term, &list.positions_bytes, eager_positions)
                    .await?;
            uniform_terms &=
                rows.is_empty() || (uniform_frequency && rows.len() as u64 == live_rows);
            postings[term] = rows;
            listings[term] = Some(blocks);
        }
        files.insert(
            file.name.to_string(),
            FilePostings {
                run_id,
                row_count: file.row_count,
                deleted: visible.deleted_rows,
                lengths: file.row_lengths_bytes.clone(),
                uniform_terms,
                listings,
                cursors: FilePostings::new_cursors(postings.len()),
                terms: postings,
            },
        );
    }
    Ok(files)
}

/// Decode one listing's ROWS slice: its live postings, its block layout, and whether every
/// live posting has the same frequency.
async fn decode_postings(
    bytes: &[u8],
    file: &FileVisibility<'_>,
    term: usize,
    positions_bytes: &Range<u64>,
    eager_positions: Option<(u64, Bytes)>,
) -> Result<(Vec<Posting>, ListingBlocks, bool)> {
    tokio::task::consume_budget().await;
    let listing = decode_listing(bytes, file.row_count).context(FormatSnafu)?;
    let positions_len = positions_bytes.end - positions_bytes.start;
    let mut postings = Vec::new();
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
            if file.deleted_rows.binary_search(&row).is_err() {
                uniform_frequency &= *first_frequency.get_or_insert(frequency) == frequency;
                postings.push(Posting {
                    row,
                    frequency,
                    positions: PositionsKey { term, ordinal },
                });
            }
        }
    }
    Ok((
        postings,
        ListingBlocks {
            blocks,
            frequencies: listing.frequencies,
            eager_positions,
        },
        uniform_frequency,
    ))
}

pub(super) fn candidate_rows<'a>(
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
