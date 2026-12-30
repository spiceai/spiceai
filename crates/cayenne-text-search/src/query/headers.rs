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

//! Index run headers read for a search, and the cache that keeps them decoded
//! between searches: each run's files and dictionary root, the dictionary pages
//! that searches read, and the dictionary blocks that searches looked up.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroU64;
use std::ops::{Bound, Range};
use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};
use tantivy_fst::Regex;

use super::plan::{regex_matcher, regex_matches};
use super::{
    CancelledSnafu, FormatSnafu, OverflowSnafu, Result, RunObject, TextSearchConfig, read_prefix,
    read_range, read_ranges,
};
use crate::{DictionaryIndex, DictionaryPage, Header, PREFIX_BYTES, PostingList, RunHeader};

/// Pages of one run that a lookup reads through the caches. A lookup that needs more reads
/// them without caching.
const SCAN_PAGES: usize = 8;

/// A dictionary block of a run: its page, and its index in the page.
pub(super) type BlockId = (usize, usize);

/// A term range of a dictionary lookup, as UTF-8 byte bounds.
pub(super) type TermBounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

fn bounds(range: &TermBounds) -> (Bound<&[u8]>, Bound<&[u8]>) {
    (
        range.0.as_ref().map(Vec::as_slice),
        range.1.as_ref().map(Vec::as_slice),
    )
}

/// Decoded run roots by object path, dictionary pages by (object path, page), and decoded
/// dictionary blocks by (object path, page, block), kept between searches. Each part has its
/// own memory budget, and entries are weighed by their size in memory.
///
/// A run's name is the hash of its bytes, so the object at a path never changes and a cached
/// entry never goes stale.
#[derive(Clone)]
pub struct RunHeaderCache {
    indexes: moka::sync::Cache<Path, Arc<RunIndex>>,
    pages: moka::sync::Cache<(Path, usize), Arc<DictionaryPage>>,
    blocks: moka::sync::Cache<(Path, usize, usize), Arc<DecodedBlock>>,
}

impl RunHeaderCache {
    /// A cache of about `max_bytes`: a quarter for run roots, the rest for dictionary pages
    /// and blocks.
    #[must_use]
    pub fn new(max_bytes: NonZeroU64) -> Self {
        let index_bytes = (max_bytes.get() / 4).max(1);
        let block_bytes = (max_bytes.get() - max_bytes.get() / 4).max(1);
        Self::with_budgets(
            NonZeroU64::new(index_bytes).unwrap_or(NonZeroU64::MIN),
            NonZeroU64::new(block_bytes).unwrap_or(NonZeroU64::MIN),
        )
    }

    /// A cache that holds run roots of up to `index_bytes`, and dictionary pages and decoded
    /// blocks of up to `block_bytes` each, in memory.
    #[must_use]
    pub fn with_budgets(index_bytes: NonZeroU64, block_bytes: NonZeroU64) -> Self {
        Self {
            indexes: moka::sync::Cache::builder()
                .weigher(|_, index: &Arc<RunIndex>| {
                    u32::try_from(index.memory_bytes).unwrap_or(u32::MAX)
                })
                .max_capacity(index_bytes.get())
                .build(),
            pages: moka::sync::Cache::builder()
                .weigher(|_, page: &Arc<DictionaryPage>| {
                    u32::try_from(page.memory_bytes()).unwrap_or(u32::MAX)
                })
                .max_capacity(block_bytes.get())
                .build(),
            blocks: moka::sync::Cache::builder()
                .weigher(|_, block: &Arc<DecodedBlock>| {
                    u32::try_from(block.memory_bytes).unwrap_or(u32::MAX)
                })
                .max_capacity(block_bytes.get())
                .build(),
        }
    }

    /// The files and dictionary index of `run`, from the cache or the store. On a miss, it
    /// checks the object size against `run.size_bytes`, reads the run only to the end of
    /// its dictionary index, decodes it once, and caches it.
    ///
    /// The first read is `config.index_read_bytes` from the start of the run. A second read
    /// follows only when the index is longer.
    ///
    /// # Errors
    /// Returns an error if the object size differs from `run.size_bytes`, the header is
    /// invalid, or the store read fails.
    pub async fn read(
        &self,
        store: &dyn ObjectStore,
        run: &RunObject,
        config: &TextSearchConfig,
    ) -> Result<Arc<RunIndex>> {
        if let Some(index) = self.indexes.get(&run.path) {
            return Ok(index);
        }
        let first = (config.index_read_bytes.get() as u64).min(run.size_bytes);
        let mut bytes = read_prefix(store, run, first.max(PREFIX_BYTES))
            .await?
            .to_vec();
        let end = match RunHeader::index_end(&bytes, run.size_bytes).context(FormatSnafu)? {
            Some(end) => end,
            // The files section is longer than the first read: read the whole header.
            None => Header::byte_len(&bytes, run.size_bytes).context(FormatSnafu)?,
        };
        if end > bytes.len() as u64 {
            let rest = read_range(store, &run.path, bytes.len() as u64..end).await?;
            bytes.extend_from_slice(&rest);
        }
        let index = Arc::new(RunIndex::decode(&bytes, run.size_bytes)?);
        self.indexes.insert(run.path.clone(), Arc::clone(&index));
        Ok(index)
    }

    /// The dictionary blocks of `run` that can hold `terms` or terms in `ranges`, from the
    /// cache or the store. The pages that hold them are read first, one range read per run
    /// of adjacent missing pages. When only a regex selects terms, an uncached scan
    /// can discard nonmatching entries as it decodes the blocks. A scan decodes on a
    /// blocking thread, so the scans of many runs use many cores.
    pub(super) async fn read_blocks(
        &self,
        store: &dyn ObjectStore,
        run: &RunObject,
        index: &Arc<RunIndex>,
        terms: &[&str],
        ranges: &[TermBounds],
        regex: Option<&Arc<Regex>>,
    ) -> Result<LoadedBlocks> {
        let dictionary = &index.dictionary;
        let mut sorted = terms.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let term_pages = dictionary.pages_of_sorted(&sorted);
        let mut needed_pages = BTreeSet::new();
        needed_pages.extend(term_pages.iter().flatten());
        for range in ranges {
            let (lower, upper) = bounds(range);
            needed_pages.extend(dictionary.pages_between(lower, upper));
        }
        // A lookup over many pages, such as a regex without a literal prefix, would evict the
        // cache for entries that the next scan evicts again: it bypasses both caches.
        let scan = needed_pages.len() > SCAN_PAGES;
        let mut pages = BTreeMap::new();
        let mut missing: Vec<(Range<usize>, Range<u64>)> = Vec::new();
        for page in needed_pages {
            if let Some(decoded) = self.pages.get(&(run.path.clone(), page)).filter(|_| !scan) {
                pages.insert(page, decoded);
                continue;
            }
            let bytes = dictionary.page_bytes(page);
            match missing.last_mut() {
                Some((pages, range)) if pages.end == page => {
                    pages.end = page + 1;
                    range.end = bytes.end;
                }
                _ => missing.push((page..page + 1, bytes)),
            }
        }
        let fetch = missing
            .iter()
            .map(|(_, range)| range.clone())
            .collect::<Vec<_>>();
        let fetched = read_ranges(store, &run.path, &fetch).await?;
        let lookup = BlockLookup {
            run: run.path.clone(),
            index: Arc::clone(index),
            sorted: sorted.into_iter().map(str::to_owned).collect(),
            term_pages,
            ranges: ranges.to_vec(),
            regex: regex.cloned(),
            scan,
            pages,
            missing,
        };
        if !scan {
            return self.decode_blocks(lookup, fetched);
        }
        let cache = self.clone();
        match tokio::task::spawn_blocking(move || cache.decode_blocks(lookup, fetched)).await {
            Ok(result) => result,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => CancelledSnafu.fail(),
        }
    }

    /// Decode the pages `fetched` for `lookup`, then the blocks it needs from every page.
    fn decode_blocks(&self, lookup: BlockLookup, fetched: Vec<Bytes>) -> Result<LoadedBlocks> {
        let BlockLookup {
            run,
            index,
            sorted,
            term_pages,
            ranges,
            regex,
            scan,
            mut pages,
            missing,
        } = lookup;
        let dictionary = &index.dictionary;
        for ((group, range), bytes) in missing.into_iter().zip(fetched) {
            for page in group {
                let within = dictionary.page_bytes(page);
                let start = usize::try_from(within.start - range.start)
                    .ok()
                    .context(OverflowSnafu)?;
                let end = usize::try_from(within.end - range.start)
                    .ok()
                    .context(OverflowSnafu)?;
                let decoded = Arc::new(
                    dictionary
                        .decode_page(page, bytes.get(start..end).context(OverflowSnafu)?)
                        .context(FormatSnafu)?,
                );
                if !scan {
                    self.pages.insert((run.clone(), page), Arc::clone(&decoded));
                }
                pages.insert(page, decoded);
            }
        }
        let pending_regex = regex.as_ref().filter(|_| !scan).cloned();
        let sorted = sorted.iter().map(String::as_str).collect::<Vec<_>>();
        // Only filter scans that bypass the block cache. A shared entry must always
        // contain the entire block for later queries with different predicates.
        let mut matcher = regex
            .as_deref()
            .filter(|_| scan)
            .map(|re| regex_matcher(re));
        let mut blocks = BTreeMap::new();
        for (&page, decoded) in &pages {
            // Sorted terms map to pages in order, so this page's terms are contiguous.
            let first = term_pages.partition_point(|found| found.is_none_or(|found| found < page));
            let end = term_pages.partition_point(|found| found.is_none_or(|found| found <= page));
            let mut needed = BTreeSet::new();
            needed.extend(
                decoded
                    .blocks_of_sorted(&sorted[first..end])
                    .into_iter()
                    .flatten(),
            );
            for range in &ranges {
                let (lower, upper) = bounds(range);
                if dictionary.pages_between(lower, upper).contains(&page) {
                    needed.extend(decoded.blocks_between(lower, upper));
                }
            }
            for block in needed {
                let key = (run.clone(), page, block);
                let entry = if let Some(entry) = self.blocks.get(&key).filter(|_| !scan) {
                    entry
                } else {
                    let terms = match &mut matcher {
                        Some(keep) => decoded.decode_block_matching(block, keep),
                        None => decoded.decode_block(block),
                    }
                    .context(FormatSnafu)?;
                    let entry = Arc::new(DecodedBlock::new(terms));
                    if !scan {
                        self.blocks.insert(key, Arc::clone(&entry));
                    }
                    entry
                };
                blocks.insert((page, block), entry);
            }
        }
        Ok(LoadedBlocks {
            pages,
            blocks,
            pending_regex,
        })
    }
}

/// A dictionary lookup whose missing pages are read, with owned data so that a blocking
/// thread can decode it.
struct BlockLookup {
    run: Path,
    index: Arc<RunIndex>,
    sorted: Vec<String>,
    term_pages: Vec<Option<usize>>,
    ranges: Vec<TermBounds>,
    regex: Option<Arc<Regex>>,
    scan: bool,
    /// Pages found in the cache.
    pages: BTreeMap<usize, Arc<DictionaryPage>>,
    /// Pages to decode from the fetched bytes: page numbers, and their byte range.
    missing: Vec<(Range<usize>, Range<u64>)>,
}

impl fmt::Debug for RunHeaderCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunHeaderCache")
            .field("indexes", &self.indexes.entry_count())
            .field("index_bytes", &self.indexes.weighted_size())
            .field("pages", &self.pages.entry_count())
            .field("page_bytes", &self.pages.weighted_size())
            .field("blocks", &self.blocks.entry_count())
            .field("block_bytes", &self.blocks.weighted_size())
            .finish()
    }
}

/// A run's files and dictionary root, decoded once into owned data so a [`RunHeaderCache`]
/// can keep it. Dictionary pages are read on demand.
pub struct RunIndex {
    /// Physical files in file ID order.
    pub(super) files: Vec<RunFile>,
    pub(super) dictionary: DictionaryIndex,
    /// Bytes the decoded index holds in memory, approximately.
    memory_bytes: usize,
}

impl RunIndex {
    fn decode(bytes: &[u8], object_size: u64) -> Result<Self> {
        let header = RunHeader::decode(bytes, object_size).context(FormatSnafu)?;
        let files = header
            .files
            .into_iter()
            .map(|file| RunFile {
                name: file.name.into(),
                row_count: file.row_count,
                row_lengths_bytes: file.row_lengths_bytes,
            })
            .collect::<Vec<_>>();
        let memory_bytes = size_of::<Self>()
            + header.dictionary.memory_bytes()
            + files
                .iter()
                .map(|file| size_of::<RunFile>() + file.name.len())
                .sum::<usize>();
        Ok(Self {
            files,
            dictionary: header.dictionary,
            memory_bytes,
        })
    }

    /// Physical files in file ID order.
    #[must_use]
    pub fn files(&self) -> &[RunFile] {
        &self.files
    }
}

/// One physical file that a run indexes.
pub struct RunFile {
    /// Table-relative data file path.
    pub name: Box<str>,
    /// Physical row count of the file.
    pub row_count: u64,
    /// Byte range of the file's row lengths in the run object.
    pub row_lengths_bytes: Range<u64>,
}

pub(super) struct RunTerm {
    pub(super) term: Box<str>,
    pub(super) listings: Vec<PostingList>,
}

/// The decoded terms of one dictionary block.
pub(super) struct DecodedBlock {
    terms: Vec<RunTerm>,
    /// Bytes the decoded block holds in memory, approximately.
    memory_bytes: usize,
}

impl DecodedBlock {
    fn new(terms: Vec<crate::TermEntry>) -> Self {
        let terms = terms
            .into_iter()
            .map(|entry| RunTerm {
                term: entry.term.into(),
                listings: entry.listings,
            })
            .collect::<Vec<_>>();
        let memory_bytes = size_of::<Self>()
            + terms
                .iter()
                .map(|term| {
                    size_of::<RunTerm>()
                        + term.term.len()
                        + term.listings.capacity() * size_of::<PostingList>()
                })
                .sum::<usize>();
        Self {
            terms,
            memory_bytes,
        }
    }
}

/// The dictionary pages and blocks of one run that a search loaded.
pub(super) struct LoadedBlocks {
    pages: BTreeMap<usize, Arc<DictionaryPage>>,
    blocks: BTreeMap<BlockId, Arc<DecodedBlock>>,
    pending_regex: Option<Arc<Regex>>,
}

impl LoadedBlocks {
    /// Terms in dictionary order. Apply the lookup regex here for full, cached blocks.
    pub(super) fn terms(&self) -> impl Iterator<Item = &RunTerm> {
        self.blocks
            .values()
            .flat_map(|block| &block.terms)
            .filter(move |entry| {
                self.pending_regex
                    .as_ref()
                    .is_none_or(|re| regex_matches(re, &entry.term))
            })
    }

    /// The block that can hold each of `sorted` (ascending), in one merge pass per level:
    /// `None` when no block can, an error when a needed page is not loaded.
    fn blocks_of_sorted(&self, index: &RunIndex, sorted: &[&str]) -> Result<Vec<Option<BlockId>>> {
        let pages = index.dictionary.pages_of_sorted(sorted);
        let mut found = vec![None; sorted.len()];
        let mut start = 0;
        while start < sorted.len() {
            let Some(page) = pages[start] else {
                start += 1;
                continue;
            };
            let end = start + pages[start..].partition_point(|other| *other == Some(page));
            let decoded = self
                .pages
                .get(&page)
                .context(crate::BlockNotLoadedSnafu { block: page })
                .context(FormatSnafu)?;
            for (slot, block) in found[start..end]
                .iter_mut()
                .zip(decoded.blocks_of_sorted(&sorted[start..end]))
            {
                *slot = block.map(|block| (page, block));
            }
            start = end;
        }
        Ok(found)
    }

    /// The entry of each of `terms` in the run, if it has the term, in `terms` order. The
    /// terms are sorted and grouped by the block that can hold them, and each block is merged
    /// once with its group.
    ///
    /// # Errors
    /// Returns an error when a block that can hold one of `terms` is not loaded.
    pub(super) fn get_many<'b>(
        &'b self,
        index: &RunIndex,
        terms: &[&str],
    ) -> Result<Vec<Option<&'b RunTerm>>> {
        let mut order: Vec<usize> = (0..terms.len()).collect();
        order.sort_by_key(|&term| terms[term]);
        let sorted = order.iter().map(|&term| terms[term]).collect::<Vec<_>>();
        let blocks = self.blocks_of_sorted(index, &sorted)?;
        let mut found = vec![None; terms.len()];
        let mut next = 0;
        while next < order.len() {
            let Some(block) = blocks[next] else {
                // Before the first block: only this term is absent.
                next += 1;
                continue;
            };
            // Sorted terms map to blocks in order, so this block's group is contiguous.
            let end = next + blocks[next..].partition_point(|other| *other == Some(block));
            let decoded = self
                .blocks
                .get(&block)
                .context(crate::BlockNotLoadedSnafu { block: block.1 })
                .context(FormatSnafu)?;
            let mut cursor = 0;
            for &term in &order[next..end] {
                let wanted = terms[term];
                cursor += decoded.terms[cursor..].partition_point(|entry| &*entry.term < wanted);
                found[term] = decoded
                    .terms
                    .get(cursor)
                    .filter(|entry| &*entry.term == wanted);
            }
            next = end;
        }
        Ok(found)
    }

    /// The terms of `terms` whose block is not loaded (no block can hold the others).
    pub(super) fn uncovered<'t>(&self, index: &RunIndex, terms: &[&'t str]) -> Vec<&'t str> {
        let mut sorted = terms.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let pages = index.dictionary.pages_of_sorted(&sorted);
        let mut missing = Vec::new();
        let mut start = 0;
        while start < sorted.len() {
            let Some(page) = pages[start] else {
                start += 1;
                continue;
            };
            let end = start + pages[start..].partition_point(|other| *other == Some(page));
            match self.pages.get(&page) {
                None => missing.extend_from_slice(&sorted[start..end]),
                Some(decoded) => missing.extend(
                    sorted[start..end]
                        .iter()
                        .zip(decoded.blocks_of_sorted(&sorted[start..end]))
                        .filter(|(_, block)| {
                            block.is_some_and(|block| !self.blocks.contains_key(&(page, block)))
                        })
                        .map(|(term, _)| *term),
                ),
            }
            start = end;
        }
        missing
    }

    /// Add more pages and blocks.
    pub(super) fn extend(&mut self, other: Self) {
        self.pages.extend(other.pages);
        self.blocks.extend(other.blocks);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::{DecodedBlock, LoadedBlocks, RunIndex};
    use crate::RunBuilder;

    #[test]
    fn a_batch_lookup_equals_a_lookup_of_each_term() {
        // 100 terms t000, t002, ... t198 over four blocks.
        let words = (0..100)
            .map(|word| format!("t{:03}", 2 * word))
            .collect::<Vec<_>>();
        let mut builder = RunBuilder::default();
        builder.start_file("a.vortex").expect("start file");
        for word in &words {
            builder.add_token(word, 0).expect("add token");
            builder.end_row(4).expect("end row");
        }
        let run = builder.finish().expect("encode");
        let index = RunIndex::decode(&run.bytes, run.bytes.len() as u64).expect("decode index");
        let dictionary = &index.dictionary;
        let mut pages = BTreeMap::new();
        let mut blocks = BTreeMap::new();
        for page in 0..dictionary.page_count() {
            let range = dictionary.page_bytes(page);
            let bytes = &run.bytes[usize::try_from(range.start).expect("start")
                ..usize::try_from(range.end).expect("end")];
            let decoded = dictionary.decode_page(page, bytes).expect("decode page");
            for block in 0..decoded.block_count() {
                let terms = decoded.decode_block(block).expect("decode block");
                blocks.insert((page, block), Arc::new(DecodedBlock::new(terms)));
            }
            pages.insert(page, Arc::new(decoded));
        }
        assert_eq!(blocks.len(), 4);
        let loaded = LoadedBlocks {
            pages,
            blocks,
            pending_regex: None,
        };

        // Shuffled, with misses inside and between blocks, terms before the first block and
        // after the last, and a repeated term.
        let mut batch: Vec<&str> = words.iter().rev().step_by(3).map(String::as_str).collect();
        batch.extend([
            "a", "t", "t001", "t0631", "t063", "u", "t100", "t100", "t000",
        ]);
        let many = loaded.get_many(&index, &batch).expect("batch lookup");
        // The reference: a scan of every loaded term.
        let all = loaded.terms().collect::<Vec<_>>();
        for (term, entry) in batch.iter().zip(&many) {
            let single = all.iter().find(|entry| &*entry.term == *term);
            assert_eq!(
                entry.map(|entry| &*entry.term),
                single.map(|entry| &*entry.term),
                "{term}"
            );
            if let (Some(entry), Some(single)) = (entry, single) {
                assert_eq!(entry.listings[0].rows_bytes, single.listings[0].rows_bytes);
            }
        }
        assert_eq!(many.iter().filter(|entry| entry.is_some()).count(), 37);
        // A block that is not loaded is an error, not a miss.
        let partial = LoadedBlocks {
            pages: BTreeMap::new(),
            blocks: BTreeMap::new(),
            pending_regex: None,
        };
        assert!(partial.get_many(&index, &["t100"]).is_err());
        // Every block is loaded; with no page loaded, every term a page can hold is missing.
        assert_eq!(
            loaded.uncovered(&index, &["t100", "a", "t063"]),
            [] as [&str; 0]
        );
        assert_eq!(
            partial.uncovered(&index, &["t100", "a", "t063"]),
            ["t063", "t100"]
        );
    }
}
