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

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::{FormatSnafu, Result, RunObject, read_prefix, read_range};
use crate::Header;

/// Encoded run headers by object path, kept between searches.
///
/// A run's name is the hash of its bytes, so the object at a path never changes and a cached
/// header never goes stale.
#[derive(Clone)]
pub struct RunHeaderCache {
    headers: moka::sync::Cache<Path, Bytes>,
}

impl RunHeaderCache {
    /// A cache that holds at most `max_bytes` of encoded headers.
    #[must_use]
    pub fn new(max_bytes: NonZeroU64) -> Self {
        Self {
            headers: moka::sync::Cache::builder()
                .weigher(|_, bytes: &Bytes| u32::try_from(bytes.len()).unwrap_or(u32::MAX))
                .max_capacity(max_bytes.get())
                .build(),
        }
    }

    /// The encoded header of `run`, from the cache or the store. On a miss, it checks the
    /// object size against `run.size_bytes` and caches the header.
    ///
    /// # Errors
    /// Returns an error if the object size differs from `run.size_bytes`, the header prefix is
    /// invalid, or the store read fails.
    pub async fn read(&self, store: &dyn ObjectStore, run: &RunObject) -> Result<Bytes> {
        if let Some(bytes) = self.headers.get(&run.path) {
            return Ok(bytes);
        }
        let prefix = read_prefix(store, run).await?;
        let size = Header::byte_len(&prefix, run.size_bytes).context(FormatSnafu)?;
        let bytes = read_range(store, &run.path, 0..size).await?;
        self.headers.insert(run.path.clone(), bytes.clone());
        Ok(bytes)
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
