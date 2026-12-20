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
use std::ops::{Bound, Range};
use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use snafu::{OptionExt, ResultExt, ensure};

use super::headers::{HeaderCache, LoadedBlocks, RunIndex, read_blocks, read_index};
use super::plan::Plan;
use super::{
    FileVisibility, FormatSnafu, InvalidSnapshotSnafu, OverflowSnafu, READ_CONCURRENCY, Result,
    RunObject, Snapshot, invalid_payload, read_ranges,
};
use crate::{Dictionary, PostingList, read_varint};

struct Posting {
    row: u64,
    /// Index range of the row's positions in [`FilePostings::positions`].
    positions: Range<u64>,
}

impl Posting {
    fn frequency(&self) -> u64 {
        self.positions.end - self.positions.start
    }
}

/// A set of a file's physical rows, one bit per row.
pub(super) struct RowBits(Vec<u64>);

impl RowBits {
    fn new(row_count: u64) -> Self {
        Self(vec![
            0;
            usize::try_from(row_count.div_ceil(64)).unwrap_or(0)
        ])
    }

    /// The rows of every posting in `lists`.
    fn union<'p>(row_count: u64, lists: impl IntoIterator<Item = &'p Vec<Posting>>) -> Self {
        let mut bits = Self::new(row_count);
        for list in lists {
            for posting in list {
                bits.insert(posting.row);
            }
        }
        bits
    }

    fn insert(&mut self, row: u64) {
        if let Some(word) = usize::try_from(row / 64)
            .ok()
            .and_then(|i| self.0.get_mut(i))
        {
            *word |= 1 << (row % 64);
        }
    }

    fn contains(&self, row: u64) -> bool {
        usize::try_from(row / 64)
            .ok()
            .and_then(|i| self.0.get(i))
            .is_some_and(|word| word & (1 << (row % 64)) != 0)
    }

    /// Every row of a file with `row_count` rows except `deleted`.
    fn live(row_count: u64, deleted: &[u64]) -> Self {
        let mut bits = Self(vec![
            u64::MAX;
            usize::try_from(row_count.div_ceil(64)).unwrap_or(0)
        ]);
        if row_count % 64 != 0
            && let Some(last) = bits.0.last_mut()
        {
            *last = (1 << (row_count % 64)) - 1;
        }
        for &row in deleted {
            if let Some(word) = usize::try_from(row / 64)
                .ok()
                .and_then(|i| bits.0.get_mut(i))
            {
                *word &= !(1 << (row % 64));
            }
        }
        bits
    }

    fn and(&mut self, other: &Self) {
        for (word, other) in self.0.iter_mut().zip(&other.0) {
            *word &= other;
        }
    }

    fn or(&mut self, other: &Self) {
        for (word, other) in self.0.iter_mut().zip(&other.0) {
            *word |= other;
        }
    }

    fn and_not(&mut self, other: &Self) {
        for (word, other) in self.0.iter_mut().zip(&other.0) {
            *word &= !other;
        }
    }

    fn rows(&self) -> impl Iterator<Item = u64> + '_ {
        self.0.iter().enumerate().flat_map(|(index, &word)| {
            let mut word = word;
            std::iter::from_fn(move || {
                if word == 0 {
                    return None;
                }
                let bit = u64::from(word.trailing_zeros());
                word &= word - 1;
                Some(index as u64 * 64 + bit)
            })
        })
    }
}

pub(super) struct FilePostings<'a> {
    run_id: usize,
    row_count: u64,
    deleted: &'a [u64],
    lengths: Range<u64>,
    terms: Vec<Vec<Posting>>,
    /// Positions of every posting in `terms`, decoded with the postings.
    positions: Vec<u64>,
    /// Per plan expansion, the rows with any of its terms.
    expansions: Vec<RowBits>,
    /// Per term, the index in `terms` where the last lookup ended. Lookups mostly come in
    /// ascending row order, so the next one usually starts at or just after it.
    cursors: Vec<std::sync::atomic::AtomicUsize>,
}

impl FilePostings<'_> {
    fn new_cursors(terms: usize) -> Vec<std::sync::atomic::AtomicUsize> {
        (0..terms)
            .map(|_| std::sync::atomic::AtomicUsize::new(0))
            .collect()
    }

    /// The positions of `term` in `row`, when the row has the term.
    fn positions_of(&self, row: u64, term: usize) -> Option<&[u64]> {
        let posting = self.posting(row, term)?;
        let start = usize::try_from(posting.positions.start).ok()?;
        let end = usize::try_from(posting.positions.end).ok()?;
        self.positions.get(start..end)
    }

    fn posting(&self, row: u64, term: usize) -> Option<&Posting> {
        use std::sync::atomic::Ordering::Relaxed;
        let postings = &self.terms[term];
        let cursor = &self.cursors[term];
        let mut start = cursor.load(Relaxed).min(postings.len());
        if start > 0 && postings[start - 1].row >= row {
            // An earlier row than the last lookup: search from the beginning.
            start = 0;
        }
        // Gallop forward from `start` to bracket `row`, then search the bracket.
        let mut step = 1;
        let mut low = start;
        let mut high = start;
        while high < postings.len() && postings[high].row < row {
            low = high + 1;
            high = start.saturating_add(step);
            step = step.saturating_mul(2);
        }
        let high = high.min(postings.len());
        let index = low + postings[low..high].partition_point(|posting| posting.row < row);
        cursor.store(index, Relaxed);
        postings.get(index).filter(|posting| posting.row == row)
    }
}

// Read the headers of the runs that own live files, resolve the plan's
// dictionary expansions against them, then read the postings of every term.
pub(super) async fn read_postings<'a>(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &'a Snapshot<'_>,
    plan: &mut Plan,
    cache: Option<&HeaderCache>,
) -> Result<BTreeMap<String, FilePostings<'a>>> {
    // Every run's decoded header, read concurrently.
    // Chunks of eagerly built futures: a stream whose closure borrows `store` makes callers'
    // futures fail `Send` inside `async_trait`.
    let mut indexes: Vec<Arc<RunIndex>> = Vec::with_capacity(runs.len());
    for chunk in runs.chunks(READ_CONCURRENCY) {
        indexes.extend(
            futures::future::try_join_all(chunk.iter().map(|run| read_index(store, run, cache)))
                .await?,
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

    // The dictionary blocks each run needs for the plan's terms and expansions.
    let mut blocks: Vec<LoadedBlocks> = Vec::with_capacity(headers.len());
    for chunk in headers.chunks(READ_CONCURRENCY) {
        let reads = chunk.iter().map(|(run_id, header, _)| {
            let mut needed = BTreeSet::new();
            for term in &plan.terms {
                let term = Bound::Included(term.as_bytes());
                needed.extend(header.dictionary.blocks_between(term, term));
            }
            for expansion in &plan.expansions {
                for range in expansion.pattern.blocks(&header.dictionary) {
                    needed.extend(range);
                }
            }
            read_blocks(store, &runs[*run_id], &header.dictionary, needed, cache)
        });
        blocks.extend(futures::future::try_join_all(reads).await?);
    }

    if !plan.expansions.is_empty() {
        let mut selected = vec![BTreeSet::new(); plan.expansions.len()];
        for ((_, header, file_ids), blocks) in headers.iter().zip(&blocks) {
            let dictionary = Dictionary {
                index: &header.dictionary,
                blocks,
            };
            // Count only terms that occur in a file this run owns.
            let owned_term = |listings: &[PostingList]| {
                listings
                    .iter()
                    .any(|list| file_ids.binary_search(&list.file_id).is_ok())
            };
            for (expansion, terms) in plan.expansions.iter().zip(&mut selected) {
                tokio::task::consume_budget().await;
                terms.extend(
                    expansion
                        .pattern
                        .select_from(&dictionary, owned_term, expansion.pattern.limit())
                        .context(FormatSnafu)?,
                );
            }
        }
        plan.expand(selected);
    }

    // The posting ranges of every owned file: (run, file, visibility, [(term, range)]).
    let mut requests = Vec::new();
    for ((run_id, header, file_ids), blocks) in headers.iter().zip(&blocks) {
        let dictionary = Dictionary {
            index: &header.dictionary,
            blocks,
        };
        let terms = plan
            .terms
            .iter()
            .map(|term| dictionary.get(term))
            .collect::<std::result::Result<Vec<_>, _>>()
            .context(FormatSnafu)?;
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
                    let lists = entry.as_ref()?;
                    let list = lists.binary_search_by_key(&id, |list| list.file_id).ok()?;
                    Some((term, lists[list].bytes.clone()))
                })
                .collect::<Vec<_>>();
            requests.push((*run_id, header, file, visible, requested));
        }
    }
    // Read every file's postings, READ_CONCURRENCY files at a time.
    let mut fetched: Vec<Vec<Bytes>> = Vec::with_capacity(requests.len());
    for chunk in requests.chunks(READ_CONCURRENCY) {
        let reads = chunk.iter().map(|(run_id, _, _, _, requested)| {
            let ranges = requested
                .iter()
                .map(|(_, range)| range.clone())
                .collect::<Vec<_>>();
            let path = &runs[*run_id].path;
            async move { read_ranges(store, path, &ranges).await }
        });
        fetched.extend(futures::future::try_join_all(reads).await?);
    }

    let mut files = BTreeMap::new();
    for ((run_id, _, file, visible, requested), buffers) in requests.into_iter().zip(fetched) {
        let mut postings = (0..plan.terms.len())
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        let mut positions = Vec::new();
        for ((term, _), bytes) in requested.into_iter().zip(buffers) {
            postings[term] = decode_postings(&bytes, visible, &mut positions).await?;
        }
        files.insert(
            file.name.to_string(),
            FilePostings {
                run_id,
                row_count: file.row_count,
                deleted: visible.deleted_rows,
                lengths: file.row_lengths.clone(),
                cursors: FilePostings::new_cursors(postings.len()),
                expansions: plan
                    .expansions
                    .iter()
                    .map(|expansion| {
                        RowBits::union(
                            file.row_count,
                            expansion.terms.iter().map(|&term| &postings[term]),
                        )
                    })
                    .collect(),
                terms: postings,
                positions,
            },
        );
    }
    Ok(files)
}

/// Decode one posting list, appending each live row's positions to `positions`.
async fn decode_postings(
    bytes: &[u8],
    file: &FileVisibility<'_>,
    positions: &mut Vec<u64>,
) -> Result<Vec<Posting>> {
    let mut input = bytes;
    let mut postings = Vec::new();
    let mut previous: Option<u64> = None;
    while !input.is_empty() {
        tokio::task::consume_budget().await;
        let delta = read_varint(&mut input).context(FormatSnafu)?;
        let row = match previous {
            None => delta,
            Some(_) if delta == 0 => {
                return Err(invalid_payload("rows out of order in posting"));
            }
            Some(last) => last.checked_add(delta).context(OverflowSnafu)?,
        };
        let freq = read_varint(&mut input).context(FormatSnafu)?;
        if row >= file.row_count || freq == 0 || freq > input.len() as u64 {
            return Err(invalid_payload("invalid row or frequency in posting"));
        }
        previous = Some(row);
        let live = file.deleted_rows.binary_search(&row).is_err();
        let start = positions.len() as u64;
        let mut position: Option<u64> = None;
        for _ in 0..freq {
            let delta = read_varint(&mut input).context(FormatSnafu)?;
            let next = match position {
                None => delta,
                Some(_) if delta == 0 => {
                    return Err(invalid_payload("positions out of order"));
                }
                Some(last) => last.checked_add(delta).context(OverflowSnafu)?,
            };
            position = Some(next);
            if live {
                positions.push(next);
            }
        }
        if live {
            postings.push(Posting {
                row,
                positions: start..positions.len() as u64,
            });
        }
    }
    Ok(postings)
}

pub(super) fn candidate_rows<'a>(
    file: &'a FilePostings<'_>,
    plan: &Plan,
) -> Box<dyn Iterator<Item = u64> + Send + 'a> {
    if plan.matches_without_terms() {
        return Box::new(
            (0..file.row_count).filter(|row| file.deleted.binary_search(row).is_err()),
        );
    }
    // Every match contains every required term, so the shortest required posting list holds
    // every match (a superset; candidates are verified). A phrase of a common word walks
    // only its rarest word's rows.
    let required = plan.expr.required_terms(plan);
    if let Some(&shortest) = required.iter().min_by_key(|&&term| file.terms[term].len()) {
        return Box::new(file.terms[shortest].iter().map(|posting| posting.row));
    }
    if file.terms.len() > HEAP_MERGE_MAX_TERMS {
        // Many lists (a regex or prefix expansion): a row bitmap merges them in one pass.
        let bits = RowBits::union(file.row_count, &file.terms);
        return Box::new(bits.rows().collect::<Vec<_>>().into_iter());
    }
    Box::new(PostingRows::new(&file.terms))
}

/// Posting lists that [`candidate_rows`] merges with a heap; more use a row bitmap.
const HEAP_MERGE_MAX_TERMS: usize = 8;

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
