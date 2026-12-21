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

use bytes::Bytes;
use object_store::ObjectStore;
use snafu::{OptionExt, ResultExt, ensure};

use super::headers::{RunHeaderCache, RunIndex, RunTerm};
use super::plan::Plan;
use super::{
    FileVisibility, FormatSnafu, InvalidSnapshotSnafu, OverflowSnafu, Result, RunObject, Snapshot,
    TextSearchConfig, invalid_payload, read_ranges,
};
use crate::{Input, WORD};

pub(super) struct Posting {
    pub(super) row: u64,
    pub(super) positions: Range<u64>,
}

impl Posting {
    pub(super) fn frequency(&self) -> u64 {
        (self.positions.end - self.positions.start) / WORD
    }
}

pub(super) struct FilePostings<'a> {
    pub(super) run_id: usize,
    pub(super) row_count: u64,
    pub(super) deleted: &'a [u64],
    pub(super) lengths: Range<u64>,
    pub(super) terms: Vec<Vec<Posting>>,
    /// Each queried term is absent or has the same nonzero frequency in every
    /// live document, so query membership and score bounds are uniform here.
    pub(super) uniform_terms: bool,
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

    // The posting ranges of every owned file: (run, file, visibility, [(term, range)]).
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
                    let list = lists.binary_search_by_key(&id, |list| list.file_id).ok()?;
                    Some((term, lists[list].bytes.clone()))
                })
                .collect::<Vec<_>>();
            requests.push((*run_id, header, file, visible, requested));
        }
    }
    // Read every file's postings, `read_concurrency` files at a time.
    let mut fetched: Vec<Vec<Bytes>> = Vec::with_capacity(requests.len());
    for chunk in requests.chunks(read_concurrency) {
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
    for ((run_id, header, file, visible, requested), buffers) in requests.into_iter().zip(fetched) {
        let mut postings = (0..plan.terms.len())
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        let live_rows = visible.row_count - visible.deleted_rows.len() as u64;
        let mut uniform_terms = true;
        for ((term, _), bytes) in requested.into_iter().zip(buffers) {
            let (rows, uniform_frequency) =
                decode_postings(&bytes, visible, &header.positions).await?;
            uniform_terms &=
                rows.is_empty() || (uniform_frequency && rows.len() as u64 == live_rows);
            postings[term] = rows;
        }
        files.insert(
            file.name.to_string(),
            FilePostings {
                run_id,
                row_count: file.row_count,
                deleted: visible.deleted_rows,
                lengths: file.row_lengths.clone(),
                uniform_terms,
                cursors: FilePostings::new_cursors(postings.len()),
                terms: postings,
            },
        );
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
