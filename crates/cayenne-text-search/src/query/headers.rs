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

use std::fmt;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::Arc;

use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::{FormatSnafu, Result, RunObject, read_prefix, read_range};
use crate::Header;

/// Decoded run headers by object path, kept between searches.
///
/// A run's name is the hash of its bytes, so the object at a path never changes and a cached
/// header never goes stale.
#[derive(Clone)]
pub struct RunHeaderCache {
    headers: moka::sync::Cache<Path, Arc<RunIndex>>,
}

impl RunHeaderCache {
    /// A cache that holds headers whose encoded size totals at most `max_bytes`.
    #[must_use]
    pub fn new(max_bytes: NonZeroU64) -> Self {
        Self {
            headers: moka::sync::Cache::builder()
                .weigher(|_, index: &Arc<RunIndex>| {
                    u32::try_from(index.encoded_bytes).unwrap_or(u32::MAX)
                })
                .max_capacity(max_bytes.get())
                .build(),
        }
    }

    /// The decoded header of `run`, from the cache or the store. On a miss, it checks the
    /// object size against `run.size_bytes`, decodes the header once, and caches it.
    ///
    /// # Errors
    /// Returns an error if the object size differs from `run.size_bytes`, the header is
    /// invalid, or the store read fails.
    pub async fn read(&self, store: &dyn ObjectStore, run: &RunObject) -> Result<Arc<RunIndex>> {
        if let Some(index) = self.headers.get(&run.path) {
            return Ok(index);
        }
        let prefix = read_prefix(store, run).await?;
        let size = Header::byte_len(&prefix, run.size_bytes).context(FormatSnafu)?;
        let bytes = read_range(store, &run.path, 0..size).await?;
        let index = Arc::new(RunIndex::decode(&bytes, run.size_bytes)?);
        self.headers.insert(run.path.clone(), Arc::clone(&index));
        Ok(index)
    }
}

impl fmt::Debug for RunHeaderCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunHeaderCache")
            .field("entries", &self.headers.entry_count())
            .field("bytes", &self.headers.weighted_size())
            .finish()
    }
}

/// A run header, decoded once into owned data so a [`RunHeaderCache`] can keep it.
pub struct RunIndex {
    /// Physical files in file ID order.
    pub(super) files: Vec<RunFile>,
    /// Terms in UTF-8 byte order.
    pub(super) terms: Vec<RunTerm>,
    /// Byte range of the entire positions section.
    pub(super) positions: Range<u64>,
    /// Size of the encoded header.
    encoded_bytes: usize,
}

impl RunIndex {
    fn decode(bytes: &[u8], object_size: u64) -> Result<Self> {
        let header = Header::decode(bytes, object_size).context(FormatSnafu)?;
        Ok(Self {
            files: header
                .files
                .into_iter()
                .map(|file| RunFile {
                    name: file.name.into(),
                    row_count: file.row_count,
                    row_lengths: file.row_lengths,
                })
                .collect(),
            terms: header
                .terms
                .into_iter()
                .map(|entry| RunTerm {
                    term: entry.term.into(),
                    listings: entry.listings,
                })
                .collect(),
            positions: header.positions,
            encoded_bytes: bytes.len(),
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
    pub row_lengths: Range<u64>,
}

pub(super) struct RunTerm {
    pub(super) term: Box<str>,
    pub(super) listings: Vec<crate::PostingList>,
}
