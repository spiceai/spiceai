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

//! The pages of paged runs kept in memory, up to a fixed number of bytes.
//!
//! A page is admitted to a probation list and moves to a protected one when it
//! is used again, and the least recently used page on probation goes first. A
//! pass that reads each page once (a merge, a backfill) therefore replaces
//! other pages read once, not the ones lookups keep returning to.
//!
//! The keys of pages lately let go are remembered, and one read again while
//! remembered is protected at once: a set of pages newly in use that is larger
//! than the probation list would otherwise never stay long enough to be used
//! twice, and the pages it replaces would never leave.
//!
//! A caller holds the pages of one batch itself ([`super::Pages`]) and asks
//! the cache for each once, so a batch counts as one use. Pages a caller holds
//! outlive their eviction and are not counted here.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use lru::LruCache;
use parking_lot::Mutex;

use super::{Page, PageId};

/// Bytes a cached page takes beside its own: its key and links in a list, and
/// those of a remembered key, of which there are at most as many.
const ENTRY_BYTES: usize = 192;
const MAX_SHARDS: usize = 16;
/// The least a shard holds, so that a small cache is not split into shards
/// too small for a few pages each.
const MIN_SHARD_BYTES: usize = 4 << 20;
/// The part of a shard protected pages may take, in percent.
const PROTECTED_PERCENT: usize = 80;

type Key = (u64, PageId);

struct Shard {
    probation: LruCache<Key, Arc<Page>>,
    protected: LruCache<Key, Arc<Page>>,
    probation_bytes: usize,
    protected_bytes: usize,
    /// Keys lately let go: at most as many as pages held.
    gone: LruCache<Key, ()>,
}

impl Default for Shard {
    fn default() -> Self {
        Self {
            probation: LruCache::unbounded(),
            protected: LruCache::unbounded(),
            probation_bytes: 0,
            protected_bytes: 0,
            gone: LruCache::unbounded(),
        }
    }
}

fn protected_limit(limit: usize) -> usize {
    limit / 100 * PROTECTED_PERCENT
}

fn cost(page: &Page) -> usize {
    page.heap_bytes() + ENTRY_BYTES
}

impl Shard {
    fn get(&mut self, key: &Key, limit: usize) -> Option<Arc<Page>> {
        if let Some(page) = self.protected.get(key) {
            return Some(Arc::clone(page));
        }
        // Protected, a page this large would displace all others and then itself.
        if self.probation.peek(key).map(|page| cost(page))? > protected_limit(limit) {
            return self.probation.get(key).map(Arc::clone);
        }
        let page = self.probation.pop(key)?;
        self.probation_bytes -= cost(&page);
        self.protect(*key, &page, limit);
        Some(page)
    }

    fn protect(&mut self, key: Key, page: &Arc<Page>, limit: usize) {
        self.protected_bytes += cost(page);
        self.protected.put(key, Arc::clone(page));
        self.demote(limit);
    }

    /// Moves the protected pages past their part of `limit` to probation.
    fn demote(&mut self, limit: usize) {
        while self.protected_bytes > protected_limit(limit) {
            let Some((key, page)) = self.protected.pop_lru() else {
                break;
            };
            self.protected_bytes -= cost(&page);
            self.probation_bytes += cost(&page);
            self.probation.put(key, page);
        }
    }

    fn insert(&mut self, key: Key, page: &Arc<Page>, limit: usize) {
        if cost(page) > limit || self.protected.contains(&key) {
            return;
        }
        if let Some(old) = self.probation.pop(&key) {
            self.probation_bytes -= cost(&old);
        }
        if self.gone.pop(&key).is_some() && cost(page) <= protected_limit(limit) {
            self.protect(key, page, limit);
        } else {
            self.probation_bytes += cost(page);
            self.probation.put(key, Arc::clone(page));
        }
        self.shrink_to(limit);
    }

    fn shrink_to(&mut self, limit: usize) {
        self.demote(limit);
        while self.probation_bytes + self.protected_bytes > limit {
            let key = if let Some((key, page)) = self.probation.pop_lru() {
                self.probation_bytes -= cost(&page);
                key
            } else if let Some((key, page)) = self.protected.pop_lru() {
                self.protected_bytes -= cost(&page);
                key
            } else {
                break;
            };
            self.gone.put(key, ());
        }
        self.trim_gone();
    }

    fn trim_gone(&mut self) {
        while self.gone.len() > self.probation.len() + self.protected.len() {
            self.gone.pop_lru();
        }
    }

    fn forget(&mut self, run: u64) {
        let gone: Vec<Key> = (self.gone.iter())
            .filter(|((id, _), ())| *id == run)
            .map(|(key, ())| *key)
            .collect();
        for key in gone {
            self.gone.pop(&key);
        }
        for (list, bytes) in [
            (&mut self.probation, &mut self.probation_bytes),
            (&mut self.protected, &mut self.protected_bytes),
        ] {
            let gone: Vec<Key> = list
                .iter()
                .filter(|((id, _), _)| *id == run)
                .map(|(key, _)| *key)
                .collect();
            for key in gone {
                if let Some(page) = list.pop(&key) {
                    *bytes -= cost(&page);
                }
            }
        }
        self.trim_gone();
    }
}

/// A bounded cache of runs' pages, shared by every run given to it.
pub struct PageCache {
    shards: Box<[Mutex<Shard>]>,
    shard_limit: AtomicUsize,
    /// Held by a [`Self::resize`] throughout, so that the last limit set is
    /// the one every shard was shrunk to.
    resizing: Mutex<()>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl std::fmt::Debug for PageCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageCache")
            .field("shards", &self.shards.len())
            .field("shard_limit", &self.shard_limit)
            .finish_non_exhaustive()
    }
}

impl PageCache {
    /// A cache that holds at most `limit` bytes.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self::growing(limit, limit)
    }

    /// A cache that holds at most `limit` bytes for now and is split for
    /// growing to `most` ([`Self::resize`]). A caller that accounts for memory
    /// starts it at zero and raises the limit by what it has reserved.
    #[must_use]
    pub fn growing(limit: usize, most: usize) -> Self {
        let shards = (most / MIN_SHARD_BYTES).clamp(1, MAX_SHARDS);
        Self {
            shards: (0..shards).map(|_| Mutex::default()).collect(),
            shard_limit: AtomicUsize::new(limit / shards),
            resizing: Mutex::new(()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn shard(&self, key: &Key) -> &Mutex<Shard> {
        let (run, page) = key;
        let page = match page {
            PageId::Filter(at) => u64::from(*at) << 1,
            PageId::Keys(at) => (u64::from(*at) << 1) | 1,
        };
        let hash = super::word_hash(run.rotate_left(32) ^ page);
        // The remainder is below the shard count, which is at least one.
        let at = usize::try_from(hash % self.shards.len() as u64).unwrap_or(0);
        &self.shards[at]
    }

    /// Page `page` of run `run` ([`super::PagedRun::id`]), counting the use.
    #[must_use]
    pub fn get(&self, run: u64, page: PageId) -> Option<Arc<Page>> {
        let key = (run, page);
        let mut shard = self.shard(&key).lock();
        let found = shard.get(&key, self.shard_limit.load(Ordering::Relaxed));
        drop(shard);
        let counter = if found.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    /// Keeps a page that was read, letting go of others to stay in bounds.
    pub fn insert(&self, page: &Arc<Page>) {
        let key = (page.run(), page.id());
        let mut shard = self.shard(&key).lock();
        // Read with the shard held, so that a page never enters by a limit
        // from before a `resize` that already went through the shard.
        let limit = self.shard_limit.load(Ordering::Relaxed);
        shard.insert(key, page, limit);
    }

    /// Changes the bytes held at most, letting go of pages at once when it is
    /// less than those held.
    pub fn resize(&self, limit: usize) {
        let _resizing = self.resizing.lock();
        let limit = limit / self.shards.len();
        self.shard_limit.store(limit, Ordering::Relaxed);
        for shard in &self.shards {
            shard.lock().shrink_to(limit);
        }
    }

    /// Lets go of every page of `run`, once it is no longer looked up.
    pub fn forget_run(&self, run: u64) {
        for shard in &self.shards {
            shard.lock().forget(run);
        }
    }

    /// Bytes held.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                let shard = shard.lock();
                shard.probation_bytes + shard.protected_bytes
            })
            .sum()
    }

    /// Lookups of a page that found it, and that did not.
    #[must_use]
    pub fn hits_and_misses(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests;
