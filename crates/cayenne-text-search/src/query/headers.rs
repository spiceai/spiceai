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

use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::{
    FormatSnafu, OverflowSnafu, Result, RunObject, TextSearchConfig, read_prefix, read_range,
    read_ranges,
};
use crate::{DictionaryIndex, DictionaryPage, Header, PREFIX_BYTES, PostingList, RunHeader};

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
    /// of adjacent missing pages.
    pub(super) async fn read_blocks(
        &self,
        store: &dyn ObjectStore,
        run: &RunObject,
        index: &RunIndex,
        terms: &[&str],
        ranges: &[TermBounds],
    ) -> Result<LoadedBlocks> {
        let dictionary = &index.dictionary;
        let mut needed_pages = BTreeSet::new();
        needed_pages.extend(terms.iter().filter_map(|term| dictionary.page_of(term)));
        for range in ranges {
            let (lower, upper) = bounds(range);
            needed_pages.extend(dictionary.pages_between(lower, upper));
        }
        let mut pages = BTreeMap::new();
        let mut missing: Vec<(Range<usize>, Range<u64>)> = Vec::new();
        for page in needed_pages {
            if let Some(decoded) = self.pages.get(&(run.path.clone(), page)) {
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
        for ((group, range), bytes) in missing.into_iter().zip(fetched) {
            for page in group {
                tokio::task::consume_budget().await;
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
                self.pages
                    .insert((run.path.clone(), page), Arc::clone(&decoded));
                pages.insert(page, decoded);
            }
        }
        let mut blocks = BTreeMap::new();
        for (&page, decoded) in &pages {
            let mut needed = BTreeSet::new();
            needed.extend(
                terms
                    .iter()
                    .filter(|term| dictionary.page_of(term) == Some(page))
                    .filter_map(|term| decoded.block_of(term)),
            );
            for range in ranges {
                let (lower, upper) = bounds(range);
                if dictionary.pages_between(lower, upper).contains(&page) {
                    needed.extend(decoded.blocks_between(lower, upper));
                }
            }
            for block in needed {
                let key = (run.path.clone(), page, block);
                let entry = match self.blocks.get(&key) {
                    Some(entry) => entry,
                    None => {
                        tokio::task::consume_budget().await;
                        let entry = Arc::new(DecodedBlock::new(
                            decoded.decode_block(block).context(FormatSnafu)?,
                        ));
                        self.blocks.insert(key, Arc::clone(&entry));
                        entry
                    }
                };
                blocks.insert((page, block), entry);
            }
        }
        Ok(LoadedBlocks { pages, blocks })
    }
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
}

impl LoadedBlocks {
    /// Every loaded term, in dictionary order.
    pub(super) fn terms(&self) -> Vec<&RunTerm> {
        self.blocks
            .values()
            .flat_map(|block| &block.terms)
            .collect()
    }

    /// The block that can hold `term`: `Ok(None)` when no block can, an error when its page
    /// is not loaded.
    fn block_of(&self, index: &RunIndex, term: &str) -> Result<Option<BlockId>> {
        let Some(page) = index.dictionary.page_of(term) else {
            return Ok(None);
        };
        let decoded = self
            .pages
            .get(&page)
            .context(crate::BlockNotLoadedSnafu { block: page })
            .context(FormatSnafu)?;
        Ok(decoded.block_of(term).map(|block| (page, block)))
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
        let blocks = order
            .iter()
            .map(|&term| self.block_of(index, terms[term]))
            .collect::<Result<Vec<_>>>()?;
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

    /// Whether the block that can hold `term` is loaded, or no block can hold it.
    pub(super) fn covers(&self, index: &RunIndex, term: &str) -> bool {
        match self.block_of(index, term) {
            Ok(None) => true,
            Ok(Some(block)) => self.blocks.contains_key(&block),
            Err(_) => false,
        }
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
        let loaded = LoadedBlocks { pages, blocks };

        // Shuffled, with misses inside and between blocks, terms before the first block and
        // after the last, and a repeated term.
        let mut batch: Vec<&str> = words.iter().rev().step_by(3).map(String::as_str).collect();
        batch.extend([
            "a", "t", "t001", "t0631", "t063", "u", "t100", "t100", "t000",
        ]);
        let many = loaded.get_many(&index, &batch).expect("batch lookup");
        // The reference: a scan of every loaded term.
        let all = loaded.terms();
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
        };
        assert!(partial.get_many(&index, &["t100"]).is_err());
    }
}
