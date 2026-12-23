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
//! between searches: each run's files and dictionary index, and the dictionary
//! blocks that searches looked up.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::Arc;

use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::{
    FormatSnafu, OverflowSnafu, Result, RunObject, TextSearchConfig, read_prefix, read_range,
    read_ranges,
};
use crate::{DictionaryIndex, Header, PREFIX_BYTES, PostingList, RunHeader};

/// Decoded run indexes by object path, and decoded dictionary blocks by (object path,
/// block), kept between searches. Each part has its own memory budget, and entries are
/// weighed by their decoded size in memory.
///
/// A run's name is the hash of its bytes, so the object at a path never changes and a cached
/// entry never goes stale.
#[derive(Clone)]
pub struct RunHeaderCache {
    indexes: moka::sync::Cache<Path, Arc<RunIndex>>,
    blocks: moka::sync::Cache<(Path, usize), Arc<DecodedBlock>>,
}

impl RunHeaderCache {
    /// A cache of about `max_bytes`: a quarter for run indexes, the rest for dictionary
    /// blocks.
    #[must_use]
    pub fn new(max_bytes: NonZeroU64) -> Self {
        let index_bytes = (max_bytes.get() / 4).max(1);
        let block_bytes = (max_bytes.get() - max_bytes.get() / 4).max(1);
        Self::with_budgets(
            NonZeroU64::new(index_bytes).unwrap_or(NonZeroU64::MIN),
            NonZeroU64::new(block_bytes).unwrap_or(NonZeroU64::MIN),
        )
    }

    /// A cache that holds run indexes of up to `index_bytes` and dictionary blocks of up to
    /// `block_bytes`, as decoded in memory.
    #[must_use]
    pub fn with_budgets(index_bytes: NonZeroU64, block_bytes: NonZeroU64) -> Self {
        Self {
            indexes: moka::sync::Cache::builder()
                .weigher(|_, index: &Arc<RunIndex>| {
                    u32::try_from(index.memory_bytes).unwrap_or(u32::MAX)
                })
                .max_capacity(index_bytes.get())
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

    /// The `needed` dictionary blocks of `run`, from the cache or the store. Adjacent missing
    /// blocks are read as one range.
    pub(super) async fn read_blocks(
        &self,
        store: &dyn ObjectStore,
        run: &RunObject,
        index: &RunIndex,
        needed: BTreeSet<usize>,
    ) -> Result<LoadedBlocks> {
        let dictionary = &index.dictionary;
        let mut loaded = BTreeMap::new();
        let mut missing: Vec<(Range<usize>, Range<u64>)> = Vec::new();
        for block in needed {
            if block >= dictionary.block_count() {
                continue;
            }
            if let Some(decoded) = self.blocks.get(&(run.path.clone(), block)) {
                loaded.insert(block, decoded);
                continue;
            }
            let bytes = dictionary.block_bytes(block);
            match missing.last_mut() {
                Some((blocks, range)) if blocks.end == block => {
                    blocks.end = block + 1;
                    range.end = bytes.end;
                }
                _ => missing.push((block..block + 1, bytes)),
            }
        }
        let ranges = missing
            .iter()
            .map(|(_, range)| range.clone())
            .collect::<Vec<_>>();
        let fetched = read_ranges(store, &run.path, &ranges).await?;
        for ((blocks, range), bytes) in missing.into_iter().zip(fetched) {
            for block in blocks {
                tokio::task::consume_budget().await;
                let within = dictionary.block_bytes(block);
                let start = usize::try_from(within.start - range.start)
                    .ok()
                    .context(OverflowSnafu)?;
                let end = usize::try_from(within.end - range.start)
                    .ok()
                    .context(OverflowSnafu)?;
                let terms = dictionary
                    .decode_block(block, bytes.get(start..end).context(OverflowSnafu)?)
                    .context(FormatSnafu)?;
                let decoded = Arc::new(DecodedBlock::new(terms));
                self.blocks
                    .insert((run.path.clone(), block), Arc::clone(&decoded));
                loaded.insert(block, decoded);
            }
        }
        Ok(LoadedBlocks(loaded))
    }
}

impl fmt::Debug for RunHeaderCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunHeaderCache")
            .field("indexes", &self.indexes.entry_count())
            .field("index_bytes", &self.indexes.weighted_size())
            .field("blocks", &self.blocks.entry_count())
            .field("block_bytes", &self.blocks.weighted_size())
            .finish()
    }
}

/// A run's files and dictionary index, decoded once into owned data so a [`RunHeaderCache`]
/// can keep it. Dictionary blocks are read on demand.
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

/// The dictionary blocks of one run that a search loaded, by block.
pub(super) struct LoadedBlocks(BTreeMap<usize, Arc<DecodedBlock>>);

impl LoadedBlocks {
    /// Every loaded term, in dictionary order.
    pub(super) fn terms(&self) -> Vec<&RunTerm> {
        self.0.values().flat_map(|block| &block.terms).collect()
    }

    /// The entry of `term` in the run, if it has the term.
    ///
    /// # Errors
    /// Returns an error when the block that can hold `term` is not loaded.
    pub(super) fn get(&self, index: &RunIndex, term: &str) -> Result<Option<&RunTerm>> {
        let Some(block) = index.dictionary.block_of(term) else {
            return Ok(None);
        };
        let decoded = self
            .0
            .get(&block)
            .context(crate::BlockNotLoadedSnafu { block })
            .context(FormatSnafu)?;
        Ok(decoded
            .terms
            .binary_search_by_key(&term, |entry| &*entry.term)
            .ok()
            .map(|position| &decoded.terms[position]))
    }

    /// Whether the block that can hold `term` is loaded, or no block can hold it.
    pub(super) fn covers(&self, index: &RunIndex, term: &str) -> bool {
        index
            .dictionary
            .block_of(term)
            .is_none_or(|block| self.0.contains_key(&block))
    }

    /// Add more blocks.
    pub(super) fn extend(&mut self, other: Self) {
        self.0.extend(other.0);
    }
}
