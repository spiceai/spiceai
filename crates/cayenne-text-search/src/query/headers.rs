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
//! between searches.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::{FormatSnafu, OverflowSnafu, Result, RunObject, read_prefix, read_range, read_ranges};
use crate::{DictionaryBlocks, DictionaryIndex, Header, RunHeader};

/// Decoded run dictionary indexes by object path and dictionary blocks by (path, block),
/// kept between searches.
///
/// A run's name is the hash of its bytes, so the object at a path never changes and a cached
/// entry never goes stale.
#[derive(Clone)]
pub struct RunHeaderCache {
    indexes: moka::sync::Cache<Path, Arc<RunIndex>>,
    blocks: moka::sync::Cache<(Path, usize), Bytes>,
}

/// Bytes a cached block costs beyond its contents, approximately.
const BLOCK_ENTRY_OVERHEAD: usize = 96;

impl RunHeaderCache {
    /// A cache that holds up to about `max_bytes` in memory: a quarter for dictionary
    /// indexes, the rest for dictionary blocks.
    #[must_use]
    pub fn new(max_bytes: NonZeroU64) -> Self {
        let max_bytes = max_bytes.get();
        Self {
            indexes: moka::sync::Cache::builder()
                .weigher(|_, index: &Arc<RunIndex>| {
                    u32::try_from(index.memory_bytes).unwrap_or(u32::MAX)
                })
                .max_capacity(max_bytes / 4)
                .build(),
            blocks: moka::sync::Cache::builder()
                .weigher(|_, block: &Bytes| {
                    u32::try_from(block.len() + BLOCK_ENTRY_OVERHEAD).unwrap_or(u32::MAX)
                })
                .max_capacity(max_bytes - max_bytes / 4)
                .build(),
        }
    }

    /// The decoded files and dictionary index of `run`, from the cache or the store. On a
    /// miss, it checks the object size against `run.size_bytes`, decodes the index once,
    /// and caches it.
    ///
    /// # Errors
    /// Returns an error if the object size differs from `run.size_bytes`, the header is
    /// invalid, or the store read fails.
    pub async fn read(&self, store: &dyn ObjectStore, run: &RunObject) -> Result<Arc<RunIndex>> {
        if let Some(index) = self.indexes.get(&run.path) {
            return Ok(index);
        }
        let mut bytes = read_prefix(store, run, INDEX_READ_BYTES.min(run.size_bytes)).await?;
        let end = match RunHeader::index_end(&bytes, run.size_bytes).context(FormatSnafu)? {
            Some(end) => end,
            // The files section is larger than the first read: read the whole header.
            None => Header::byte_len(&bytes, run.size_bytes).context(FormatSnafu)?,
        };
        if end > bytes.len() as u64 {
            let rest = read_range(store, &run.path, bytes.len() as u64..end).await?;
            bytes = [bytes, rest].concat().into();
        }
        let index = Arc::new(RunIndex::decode(&bytes, run.size_bytes)?);
        self.indexes.insert(run.path.clone(), Arc::clone(&index));
        Ok(index)
    }
}

impl fmt::Debug for RunHeaderCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunHeaderCache")
            .field("indexes", &self.indexes.entry_count())
            .field("indexes_bytes", &self.indexes.weighted_size())
            .field("blocks", &self.blocks.entry_count())
            .field("blocks_bytes", &self.blocks.weighted_size())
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

/// One physical file that a run indexes.
pub struct RunFile {
    /// Table-relative data file path.
    pub name: Box<str>,
    /// Physical row count of the file.
    pub row_count: u64,
    /// Byte range of the file's row lengths in the run object.
    pub row_lengths: Range<u64>,
}

impl RunIndex {
    fn decode(bytes: &[u8], object_size: u64) -> Result<Self> {
        let header = RunHeader::decode(bytes, object_size).context(FormatSnafu)?;
        let files: Vec<RunFile> = header
            .files
            .into_iter()
            .map(|file| RunFile {
                name: file.name.into(),
                row_count: file.row_count,
                row_lengths: file.row_lengths,
            })
            .collect();
        let memory_bytes = header.dictionary.memory_bytes()
            + files
                .iter()
                .map(|file| file.name.len() + std::mem::size_of::<RunFile>())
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

/// Bytes read from the start of a run to find its dictionary index. Usually enough for the
/// whole index, so one request suffices.
const INDEX_READ_BYTES: u64 = 1 << 20;

/// Dictionary blocks of one run, by block index.
pub(super) struct LoadedBlocks(BTreeMap<usize, Bytes>);

impl DictionaryBlocks for LoadedBlocks {
    fn block(&self, _: &DictionaryIndex, block: usize) -> Option<&[u8]> {
        self.0.get(&block).map(|bytes| &bytes[..])
    }
}

/// The `needed` dictionary blocks of `run`, from `cache` or the store.
pub(super) async fn read_blocks(
    store: &dyn ObjectStore,
    run: &RunObject,
    dictionary: &DictionaryIndex,
    needed: BTreeSet<usize>,
    cache: &RunHeaderCache,
) -> Result<LoadedBlocks> {
    let mut loaded = BTreeMap::new();
    let mut missing = Vec::new();
    for block in needed {
        match cache.blocks.get(&(run.path.clone(), block)) {
            Some(bytes) => {
                loaded.insert(block, bytes);
            }
            None => missing.push(block),
        }
    }
    // Adjacent blocks are one range, so a wide expansion is one request, not many.
    let mut ranges: Vec<(Range<usize>, Range<u64>)> = Vec::new();
    for block in missing {
        let bytes = dictionary.block_bytes(block);
        match ranges.last_mut() {
            Some((blocks, range)) if blocks.end == block => {
                blocks.end = block + 1;
                range.end = bytes.end;
            }
            _ => ranges.push((block..block + 1, bytes)),
        }
    }
    let byte_ranges = ranges
        .iter()
        .map(|(_, range)| range.clone())
        .collect::<Vec<_>>();
    let fetched = read_ranges(store, &run.path, &byte_ranges).await?;
    for ((blocks, range), bytes) in ranges.into_iter().zip(fetched) {
        for block in blocks {
            let within = dictionary.block_bytes(block);
            let start = usize::try_from(within.start - range.start)
                .ok()
                .context(OverflowSnafu)?;
            let end = usize::try_from(within.end - range.start)
                .ok()
                .context(OverflowSnafu)?;
            // Copy so a cached block does not keep a larger read buffer alive.
            let block_bytes = Bytes::copy_from_slice(&bytes[start..end]);
            cache
                .blocks
                .insert((run.path.clone(), block), block_bytes.clone());
            loaded.insert(block, block_bytes);
        }
    }
    Ok(LoadedBlocks(loaded))
}
