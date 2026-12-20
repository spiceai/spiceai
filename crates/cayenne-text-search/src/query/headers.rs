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

use std::ops::Range;
use std::sync::Arc;

use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::{FormatSnafu, Result, RunObject, read_range};
use crate::{Header, PREFIX_BYTES};

/// Decoded run headers by object path, kept across searches.
///
/// Use one only for runs whose object names identify their bytes (as
/// `EncodedRun::run_name` does), in stores where a path names one object: a cached header
/// is never checked against the store again.
#[derive(Clone)]
pub struct HeaderCache(moka::sync::Cache<Path, Arc<RunIndex>>);

impl HeaderCache {
    /// A cache of headers that took up to about `max_bytes` encoded.
    #[must_use]
    pub fn new(max_bytes: u64) -> Self {
        Self(
            moka::sync::Cache::builder()
                .weigher(|_, index: &Arc<RunIndex>| {
                    u32::try_from(index.encoded_bytes).unwrap_or(u32::MAX)
                })
                .max_capacity(max_bytes)
                .build(),
        )
    }
}

impl std::fmt::Debug for HeaderCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeaderCache")
            .field("weighted_size", &self.0.weighted_size())
            .finish()
    }
}

/// A run header, decoded once into owned data so a [`HeaderCache`] can keep it.
pub struct RunIndex {
    /// Physical files in file ID order.
    files: Vec<RunFile>,
    /// Terms in UTF-8 byte order.
    terms: Vec<RunTerm>,
    /// Byte range of the entire positions section.
    positions: Range<u64>,
    /// Size of the encoded header.
    encoded_bytes: usize,
}

struct RunFile {
    name: Box<str>,
    row_count: u64,
    row_lengths: Range<u64>,
}

pub(super) struct RunTerm {
    term: Box<str>,
    listings: Vec<crate::PostingList>,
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
}

/// The decoded header of `run`, from `cache` or the store.
pub(super) async fn read_index(
    store: &dyn ObjectStore,
    run: &RunObject,
    cache: Option<&HeaderCache>,
) -> Result<Arc<RunIndex>> {
    if let Some(index) = cache.and_then(|cache| cache.0.get(&run.path)) {
        return Ok(index);
    }
    let prefix = read_range(store, &run.path, 0..PREFIX_BYTES).await?;
    let size = Header::byte_len(&prefix, run.size_bytes).context(FormatSnafu)?;
    let bytes = read_range(store, &run.path, 0..size).await?;
    let index = Arc::new(RunIndex::decode(&bytes, run.size_bytes)?);
    if let Some(cache) = cache {
        cache.0.insert(run.path.clone(), Arc::clone(&index));
    }
    Ok(index)
}
