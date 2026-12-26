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
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt, ensure};

use super::headers::{LoadedBlocks, RunHeaderCache, RunIndex, read_blocks};
use super::matching::FileRows;
use super::plan::Plan;
use super::{
    Error, FormatSnafu, InvalidSnapshotSnafu, OverflowSnafu, Result, RunObject, Snapshot,
    TextSearchConfig, invalid_payload, read_ranges,
};
use crate::{Dictionary, PostingList, read_varint};

pub(super) struct Posting {
    row: u64,
    /// Index of the row's first position in [`FilePostings::positions`], when the term's
    /// positions were decoded.
    first_position: u64,
    /// Occurrences of the term in the row.
    frequency: u32,
}

impl Posting {
    pub(super) fn frequency(&self) -> u64 {
        u64::from(self.frequency)
    }
}

/// A set of a file's physical rows, one bit per row.
#[derive(Clone)]
pub(super) struct RowBits(Vec<u64>);

impl RowBits {
    pub(super) fn new(row_count: u64) -> Self {
        Self(vec![
            0;
            usize::try_from(row_count.div_ceil(64)).unwrap_or(0)
        ])
    }

    /// The rows of every posting in `lists`.
    pub(super) fn union<'p>(
        row_count: u64,
        lists: impl IntoIterator<Item = &'p [Posting]>,
    ) -> Self {
        let mut bits = Self::new(row_count);
        for list in lists {
            for posting in list {
                bits.insert(posting.row);
            }
        }
        bits
    }

    pub(super) fn insert(&mut self, row: u64) {
        if let Some(word) = usize::try_from(row / 64)
            .ok()
            .and_then(|i| self.0.get_mut(i))
        {
            *word |= 1 << (row % 64);
        }
    }

    pub(super) fn contains(&self, row: u64) -> bool {
        usize::try_from(row / 64)
            .ok()
            .and_then(|i| self.0.get(i))
            .is_some_and(|word| word & (1 << (row % 64)) != 0)
    }

    /// Every row of a file with `row_count` rows except `deleted`.
    pub(super) fn live(row_count: u64, deleted: &[u64]) -> Self {
        let mut bits = Self(vec![
            u64::MAX;
            usize::try_from(row_count.div_ceil(64)).unwrap_or(0)
        ]);
        if !row_count.is_multiple_of(64)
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

    pub(super) fn and(&mut self, other: &Self) {
        for (word, other) in self.0.iter_mut().zip(&other.0) {
            *word &= other;
        }
    }

    pub(super) fn or(&mut self, other: &Self) {
        for (word, other) in self.0.iter_mut().zip(&other.0) {
            *word |= other;
        }
    }

    pub(super) fn and_not(&mut self, other: &Self) {
        for (word, other) in self.0.iter_mut().zip(&other.0) {
            *word &= !other;
        }
    }

    /// The set rows, ascending.
    pub(super) fn rows(&self) -> Vec<u64> {
        let count: u32 = self.0.iter().map(|word| word.count_ones()).sum();
        let mut rows = Vec::with_capacity(count as usize);
        for (index, &word) in self.0.iter().enumerate() {
            let base = index as u64 * 64;
            let mut word = word;
            while word != 0 {
                rows.push(base + u64::from(word.trailing_zeros()));
                word &= word - 1;
            }
        }
        rows
    }
}

/// The decoded postings of one live file. Owned, so a blocking thread can match it.
pub(super) struct FilePostings {
    pub(super) run_id: usize,
    pub(super) row_count: u64,
    pub(super) deleted: Arc<[u64]>,
    pub(super) lengths: Range<u64>,
    pub(super) terms: Vec<Vec<Posting>>,
    /// Each queried term is absent or has the same nonzero frequency in every
    /// live row, so query membership and score bounds are uniform here.
    pub(super) uniform_terms: bool,
    /// Per term, whether its positions are in `positions`. Only phrase terms need them.
    positional: Arc<[bool]>,
    /// Positions of every posting of a positional term in `terms`.
    positions: Vec<u64>,
    /// Per plan expansion, the rows with any of its terms.
    pub(super) expansions: Vec<RowBits>,
    /// Per term, the index in `terms` where the last lookup ended. Lookups mostly come in
    /// ascending row order, so the next one usually starts at or just after it.
    cursors: Vec<std::sync::atomic::AtomicUsize>,
}

impl FilePostings {
    fn new_cursors(terms: usize) -> Vec<std::sync::atomic::AtomicUsize> {
        (0..terms)
            .map(|_| std::sync::atomic::AtomicUsize::new(0))
            .collect()
    }

    /// The positions of `term` in `row`, when the row has the term and its positions were
    /// decoded.
    pub(super) fn positions_of(&self, row: u64, term: usize) -> Option<&[u64]> {
        if !self.positional[term] {
            return None;
        }
        let posting = self.posting(row, term)?;
        let start = usize::try_from(posting.first_position).ok()?;
        let end = start.checked_add(usize::try_from(posting.frequency).ok()?)?;
        self.positions.get(start..end)
    }

    pub(super) fn posting(&self, row: u64, term: usize) -> Option<&Posting> {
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

/// One live file's postings to read: its run, visibility, row lengths, and the byte range
/// of each plan term's posting list in the run.
pub(super) struct FileRead {
    pub(super) run_id: usize,
    pub(super) name: Arc<str>,
    row_count: u64,
    deleted: Arc<[u64]>,
    lengths: Range<u64>,
    /// (plan term, byte range in the run), for the terms the file has.
    requested: Vec<(usize, Range<u64>)>,
}

/// What [`decode_file`] builds from a file's posting lists, from the expanded plan.
pub(super) struct DecodeShape {
    terms: usize,
    positional: Arc<[bool]>,
    /// Per term id, whether the query names it as a leaf.
    leaves: Vec<bool>,
    /// Whether the query matches by rows alone, so a match can decode [`FileRows`](super::matching::FileRows).
    pub(super) by_rows: bool,
    /// Per plan expansion, its term ids.
    expansions: Vec<Vec<usize>>,
}

impl DecodeShape {
    pub(super) fn new(plan: &Plan) -> Self {
        Self {
            terms: plan.terms.len(),
            positional: plan.positional_terms().into(),
            leaves: plan.leaf_terms(),
            by_rows: plan.matches_by_rows(),
            expansions: plan
                .expansions
                .iter()
                .map(|expansion| expansion.terms.clone())
                .collect(),
        }
    }
}

// Read every run's dictionary index, the dictionary blocks that the plan's terms and
// expansions need, resolve the expansions, and return the posting reads of every live file.
pub(super) async fn plan_reads(
    store: &dyn ObjectStore,
    cache: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    plan: &mut Plan,
    config: &TextSearchConfig,
) -> Result<Vec<FileRead>> {
    let read_concurrency = config.read_concurrency.get();
    // Futures built up front: a stream whose closure borrows `store` makes callers' futures
    // fail `Send` inside `async_trait`.
    let indexes: Vec<Arc<RunIndex>> = futures::stream::iter(
        runs.iter()
            .map(|run| cache.read(store, run))
            .collect::<Vec<_>>(),
    )
    .buffered(read_concurrency)
    .try_collect()
    .await?;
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
    let block_reads = headers
        .iter()
        .map(|(run_id, header, _)| {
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
        })
        .collect::<Vec<_>>();
    let blocks: Vec<LoadedBlocks> = futures::stream::iter(block_reads)
        .buffered(read_concurrency)
        .try_collect()
        .await?;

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

    let mut reads = Vec::new();
    for ((run_id, header, file_ids), blocks) in headers.iter().zip(&blocks) {
        let dictionary = Dictionary {
            index: &header.dictionary,
            blocks,
        };
        let terms = dictionary.get_many(&plan.terms).context(FormatSnafu)?;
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
            reads.push(FileRead {
                run_id: *run_id,
                name: Arc::from(&*file.name),
                row_count: file.row_count,
                deleted: visible.deleted_rows.into(),
                lengths: file.row_lengths.clone(),
                requested,
            });
        }
    }
    Ok(reads)
}

/// Read one file's posting lists from the run at `path`, then decode them and pass them to
/// `then` on a blocking thread, so decoding and matching use every core.
pub(super) async fn load_file<T: Send + 'static>(
    store: &dyn ObjectStore,
    path: &Path,
    read: Arc<FileRead>,
    shape: Arc<DecodeShape>,
    then: impl FnOnce(FilePostings) -> Result<T> + Send + 'static,
) -> Result<T> {
    load_with(store, path, read, shape, decode_file, then).await
}

/// [`load_file`], decoding with `decode`.
pub(super) async fn load_with<D: 'static, T: Send + 'static>(
    store: &dyn ObjectStore,
    path: &Path,
    read: Arc<FileRead>,
    shape: Arc<DecodeShape>,
    decode: fn(&FileRead, &[Bytes], &DecodeShape) -> Result<D>,
    then: impl FnOnce(D) -> Result<T> + Send + 'static,
) -> Result<T> {
    let ranges = read
        .requested
        .iter()
        .map(|(_, range)| range.clone())
        .collect::<Vec<_>>();
    let buffers = read_ranges(store, path, &ranges).await?;
    match tokio::task::spawn_blocking(move || then(decode(&read, &buffers, &shape)?)).await {
        Ok(result) => result,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => Err(Error::Cancelled),
    }
}

// Read the postings of every live file, decoded, by file name.
pub(super) async fn read_postings(
    store: &dyn ObjectStore,
    cache: &RunHeaderCache,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    plan: &mut Plan,
    config: &TextSearchConfig,
) -> Result<BTreeMap<String, FilePostings>> {
    let read_concurrency = config.read_concurrency.get();
    let reads = plan_reads(store, cache, runs, snapshot, plan, config).await?;
    let shape = Arc::new(DecodeShape::new(plan));
    let loads = reads
        .into_iter()
        .map(|read| {
            let path = &runs[read.run_id].path;
            let name = read.name.to_string();
            let shape = Arc::clone(&shape);
            async move {
                let file = load_file(store, path, Arc::new(read), shape, Ok).await?;
                Ok::<_, Error>((name, file))
            }
        })
        .collect::<Vec<_>>();
    futures::stream::iter(loads)
        .buffered(read_concurrency)
        .try_collect()
        .await
}

/// Decode the posting lists `buffers` (one per `read.requested` entry) of one file.
fn decode_file(read: &FileRead, buffers: &[Bytes], shape: &DecodeShape) -> Result<FilePostings> {
    let mut postings = (0..shape.terms).map(|_| Vec::new()).collect::<Vec<_>>();
    let mut positions = Vec::new();
    let live_rows = read.row_count.saturating_sub(read.deleted.len() as u64);
    let mut uniform_terms = true;
    for ((term, _), bytes) in read.requested.iter().zip(buffers) {
        let keep = shape.positional[*term].then_some(&mut positions);
        let rows = decode_postings(bytes, read.row_count, &read.deleted, keep)?;
        uniform_terms &= rows.is_empty()
            || (rows.len() as u64 == live_rows
                && rows
                    .iter()
                    .all(|posting| posting.frequency == rows[0].frequency));
        postings[*term] = rows;
    }
    let expansions = shape
        .expansions
        .iter()
        .map(|terms| {
            RowBits::union(
                read.row_count,
                terms.iter().map(|&term| postings[term].as_slice()),
            )
        })
        .collect();
    Ok(FilePostings {
        run_id: read.run_id,
        row_count: read.row_count,
        deleted: Arc::clone(&read.deleted),
        lengths: read.lengths.clone(),
        cursors: FilePostings::new_cursors(postings.len()),
        uniform_terms,
        expansions,
        terms: postings,
        positional: Arc::clone(&shape.positional),
        positions,
    })
}

/// Decode a file's posting lists into [`FileRows`](super::matching::FileRows): each leaf term's rows, and each
/// expansion's rows.
pub(super) fn decode_rows(
    read: &FileRead,
    buffers: &[Bytes],
    shape: &DecodeShape,
) -> Result<FileRows> {
    let mut terms: Vec<Option<RowBits>> = (0..shape.terms).map(|_| None).collect();
    let mut expansions: Vec<RowBits> = shape
        .expansions
        .iter()
        .map(|_| RowBits::new(read.row_count))
        .collect();
    let mut in_expansions: Vec<Vec<usize>> = vec![Vec::new(); shape.terms];
    for (id, expansion) in shape.expansions.iter().enumerate() {
        for &term in expansion {
            in_expansions[term].push(id);
        }
    }
    // One row buffer for every list, so decoding allocates once per file.
    let mut rows = Vec::new();
    for ((term, _), bytes) in read.requested.iter().zip(buffers) {
        let term = *term;
        rows.clear();
        walk_postings(bytes, read.row_count, &read.deleted, None, |posting| {
            rows.push(posting.row);
        })?;
        if shape.leaves[term] {
            let mut bits = RowBits::new(read.row_count);
            for &row in &rows {
                bits.insert(row);
            }
            terms[term] = Some(bits);
        }
        for &id in &in_expansions[term] {
            for &row in &rows {
                expansions[id].insert(row);
            }
        }
    }
    Ok(FileRows {
        row_count: read.row_count,
        deleted: Arc::clone(&read.deleted),
        terms,
        expansions,
    })
}

/// Decode one posting list of a file with `row_count` rows, without the `deleted` rows.
/// Appends the positions to `positions` when given, and otherwise skips them.
fn decode_postings(
    bytes: &[u8],
    row_count: u64,
    deleted: &[u64],
    positions: Option<&mut Vec<u64>>,
) -> Result<Vec<Posting>> {
    let mut postings = Vec::new();
    walk_postings(bytes, row_count, deleted, positions, |posting| {
        postings.push(posting);
    })?;
    Ok(postings)
}

/// Pass each live posting of one posting list to `emit`, in row order, as
/// [`decode_postings`] describes.
fn walk_postings(
    bytes: &[u8],
    row_count: u64,
    deleted: &[u64],
    mut positions: Option<&mut Vec<u64>>,
    mut emit: impl FnMut(Posting),
) -> Result<()> {
    let mut input = bytes;
    let mut previous: Option<u64> = None;
    while !input.is_empty() {
        let delta = read_varint(&mut input).context(FormatSnafu)?;
        let row = match previous {
            None => delta,
            Some(_) if delta == 0 => {
                return Err(invalid_payload("rows out of order in posting"));
            }
            Some(last) => last.checked_add(delta).context(OverflowSnafu)?,
        };
        let freq = read_varint(&mut input).context(FormatSnafu)?;
        if row >= row_count || freq == 0 || freq > input.len() as u64 {
            return Err(invalid_payload("invalid row or frequency in posting"));
        }
        let frequency = u32::try_from(freq).ok().context(OverflowSnafu)?;
        previous = Some(row);
        let live = deleted.binary_search(&row).is_err();
        let first_position = positions
            .as_ref()
            .map_or(0, |positions| positions.len() as u64);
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
            if live && let Some(positions) = positions.as_mut() {
                positions.push(next);
            }
        }
        if live {
            emit(Posting {
                row,
                first_position,
                frequency,
            });
        }
    }
    Ok(())
}

pub(super) fn candidate_rows<'a>(
    file: &'a FilePostings,
    plan: &Plan,
) -> Box<dyn Iterator<Item = u64> + Send + 'a> {
    if plan.matches_without_terms() {
        return Box::new(
            (0..file.row_count).filter(|row| file.deleted.binary_search(row).is_err()),
        );
    }
    // Every match contains at least one term of the cover, so the cover's postings hold
    // every match (a superset; candidates are verified). A phrase walks only its rarest
    // word's rows, and an optional phrase does not pull in every row of its common words.
    let Some(cover) = plan.expr.cover(plan, &|term| file.terms[term].len()) else {
        return Box::new(
            (0..file.row_count).filter(|row| file.deleted.binary_search(row).is_err()),
        );
    };
    let lists = cover
        .iter()
        .map(|&term| file.terms[term].as_slice())
        .collect::<Vec<_>>();
    match lists.as_slice() {
        [] => Box::new(std::iter::empty()),
        [list] => Box::new(list.iter().map(|posting| posting.row)),
        _ if lists.len() > HEAP_MERGE_MAX_TERMS => {
            // Many lists (a regex or prefix expansion): a row bitmap merges them in one pass.
            let bits = RowBits::union(file.row_count, lists.iter().copied());
            Box::new(bits.rows().into_iter())
        }
        _ => Box::new(PostingRows::new(lists)),
    }
}

/// Posting lists that [`candidate_rows`] merges with a heap; more use a row bitmap.
const HEAP_MERGE_MAX_TERMS: usize = 8;

/// Merge the ordered postings for candidate generation without copying every row.
struct PostingRows<'a> {
    terms: Vec<&'a [Posting]>,
    next_rows: BinaryHeap<Reverse<(u64, usize, usize)>>,
}

impl<'a> PostingRows<'a> {
    fn new(terms: Vec<&'a [Posting]>) -> Self {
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
