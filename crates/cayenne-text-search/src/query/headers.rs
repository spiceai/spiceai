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

use std::sync::LazyLock;

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path;
use snafu::{OptionExt, ResultExt};

use super::{FormatSnafu, Result, RunObject, read_range};
use crate::{Header, PREFIX_BYTES};

/// Bytes of run headers kept in memory across searches.
const HEADER_CACHE_BYTES: u64 = 1 << 30;

/// Run headers by object path. A run's name is the hash of its bytes, so the object at a path
/// never changes and a cached header never goes stale.
static HEADERS: LazyLock<moka::sync::Cache<Path, Bytes>> = LazyLock::new(|| {
    moka::sync::Cache::builder()
        .weigher(|_, bytes: &Bytes| u32::try_from(bytes.len()).unwrap_or(u32::MAX))
        .max_capacity(HEADER_CACHE_BYTES)
        .build()
});

/// The encoded header of `run`, from the cache or the store.
pub(super) async fn read_header(store: &dyn ObjectStore, run: &RunObject) -> Result<Bytes> {
    if let Some(bytes) = HEADERS.get(&run.path) {
        return Ok(bytes);
    }
    let prefix = read_range(store, &run.path, 0..PREFIX_BYTES).await?;
    let size = Header::byte_len(&prefix, run.size_bytes).context(FormatSnafu)?;
    let bytes = read_range(store, &run.path, 0..size).await?;
    HEADERS.insert(run.path.clone(), bytes.clone());
    Ok(bytes)
}
