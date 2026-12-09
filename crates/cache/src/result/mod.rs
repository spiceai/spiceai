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

pub mod embeddings;
pub(crate) mod prefetch;
pub mod query;
pub mod search;

use arrow::array::RecordBatch;

/// Readies batches for long-term retention in a cache entry.
///
/// Every store of raw batches funnels through here rather than through its call
/// sites, so both of the things a retained batch needs happen exactly once:
///
/// * **Compaction.** `LIMIT`/`OFFSET` and top-k plans emit zero-copy slices of
///   the scan batches they came from, and an entry built from one of those pins
///   the whole scan batch for the lifetime of the entry.
/// * **Schema interning.** Every `RecordBatch` carries its own `SchemaRef`, and
///   nothing upstream shares them — batches do not even share with the stream
///   that carried them — so a collection of small batches re-holds one schema
///   per element.
///
/// Encoded entries need neither: serialization writes only the rows a batch
/// holds, and writes the schema once.
pub(crate) fn prepare_for_storage(mut batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
    for batch in &mut batches {
        *batch = arrow_tools::record_batch::compact_retained_buffers(batch);
    }
    crate::intern::schema::intern_batch_schemas(&mut batches);
    batches
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheStatus {
    // The request was not eligible for caching, and thus the cache was not checked.
    CacheDisabled,
    // The request asked to bypass the cache, i.e. via `Cache-Control: no-cache`.
    CacheBypass,
    // The request was a cache hit.
    CacheHit,
    // The request was a cache miss.
    CacheMiss,
    // The request was a cache hit, but the entry is stale and being revalidated in the background.
    CacheStaleWhileRevalidate,
}

impl CacheStatus {
    #[must_use]
    pub fn to_header_string(self) -> Option<&'static str> {
        match self {
            CacheStatus::CacheDisabled => None,
            CacheStatus::CacheBypass => Some("BYPASS"),
            CacheStatus::CacheHit => Some("HIT"),
            CacheStatus::CacheMiss => Some("MISS"),
            CacheStatus::CacheStaleWhileRevalidate => Some("STALE"),
        }
    }
}

/// What the results cache did for one response: its [`CacheStatus`] and, for a
/// result it served, how long before the serve the query that produced the
/// result started (the instant `item_ttl` counts from).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheOutcome {
    pub status: CacheStatus,
    pub age: Option<std::time::Duration>,
}

impl CacheOutcome {
    /// The `Age` response header in whole seconds, rounded down: sent only
    /// when the result came from the cache (`HIT` or `STALE`).
    #[must_use]
    pub fn age_header_secs(self) -> Option<u64> {
        match self.status {
            CacheStatus::CacheHit | CacheStatus::CacheStaleWhileRevalidate => {
                self.age.map(|age| age.as_secs())
            }
            CacheStatus::CacheDisabled | CacheStatus::CacheBypass | CacheStatus::CacheMiss => None,
        }
    }
}

impl From<CacheStatus> for CacheOutcome {
    fn from(status: CacheStatus) -> Self {
        Self { status, age: None }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{CacheOutcome, CacheStatus};

    fn age_secs(status: CacheStatus, age: Option<Duration>) -> Option<u64> {
        CacheOutcome { status, age }.age_header_secs()
    }

    #[test]
    fn age_is_sent_in_whole_seconds_rounded_down_for_hit_and_stale() {
        for status in [
            CacheStatus::CacheHit,
            CacheStatus::CacheStaleWhileRevalidate,
        ] {
            assert_eq!(
                age_secs(status, Some(Duration::ZERO)),
                Some(0),
                "{status:?}"
            );
            assert_eq!(
                age_secs(status, Some(Duration::from_millis(999))),
                Some(0),
                "{status:?}"
            );
            assert_eq!(
                age_secs(status, Some(Duration::from_millis(1_000))),
                Some(1),
                "{status:?}"
            );
            assert_eq!(
                age_secs(status, Some(Duration::from_millis(742_999))),
                Some(742),
                "{status:?}"
            );
        }
    }

    #[test]
    fn age_is_not_sent_unless_the_result_came_from_the_cache() {
        let age = Some(Duration::from_secs(5));
        for status in [
            CacheStatus::CacheMiss,
            CacheStatus::CacheBypass,
            CacheStatus::CacheDisabled,
        ] {
            assert_eq!(age_secs(status, age), None, "{status:?}");
        }
        // A hit that carries no age (none is known) sends none rather than 0.
        assert_eq!(age_secs(CacheStatus::CacheHit, None), None);
        assert_eq!(CacheOutcome::from(CacheStatus::CacheHit).age, None);
    }
}
