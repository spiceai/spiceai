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

use std::fmt::{Debug, Display, Formatter};
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;

use crate::{CacheProvider, HashProvider};

/// One user's share of a cache that several share: the same key names a different entry for each
/// `ScopedCache`, so one never reads what another wrote. They share the cache's size limit,
/// eviction and metrics.
///
/// Every operation that is not on one key, [`CacheProvider::invalidate_all`] included, is on the
/// whole shared cache.
pub struct ScopedCache<V: Clone + Send + Sync + 'static> {
    inner: Arc<dyn CacheProvider<V> + Send + Sync>,
    scope: u64,
}

impl<V: Clone + Send + Sync + 'static> ScopedCache<V> {
    /// A share of `inner` that no other `ScopedCache` in this process has.
    #[must_use]
    pub fn new(inner: Arc<dyn CacheProvider<V> + Send + Sync>) -> Self {
        static NEXT_SCOPE: AtomicU64 = AtomicU64::new(0);
        Self {
            inner,
            scope: NEXT_SCOPE.fetch_add(1, Ordering::Relaxed),
        }
    }

    fn key(&self, key: u64) -> u64 {
        let mut hasher = self.inner.hasher();
        hasher.write_u64(self.scope);
        hasher.write_u64(key);
        hasher.finish()
    }
}

impl<V: Clone + Send + Sync + 'static> Debug for ScopedCache<V> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedCache")
            .field("inner", &self.inner)
            .field("scope", &self.scope)
            .finish()
    }
}

impl<V: Clone + Send + Sync + 'static> Display for ScopedCache<V> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.inner, f)
    }
}

impl<V: Clone + Send + Sync + 'static> HashProvider for ScopedCache<V> {
    fn hasher(&self) -> Box<dyn Hasher> {
        self.inner.hasher()
    }
}

#[async_trait]
impl<V: Clone + Send + Sync + 'static> CacheProvider<V> for ScopedCache<V> {
    async fn get_raw_key(&self, key: &u64) -> Option<Arc<V>> {
        self.inner.get_raw_key(&self.key(*key)).await
    }

    async fn get_raw_key_validated(
        &self,
        key: &u64,
        is_valid: &(dyn for<'v> Fn(&'v V) -> bool + Send + Sync),
    ) -> Option<Arc<V>> {
        self.inner
            .get_raw_key_validated(&self.key(*key), is_valid)
            .await
    }

    async fn put_raw_key(&self, key: &u64, value: V) {
        self.inner.put_raw_key(&self.key(*key), value).await;
    }

    async fn put_raw_key_with_weight(&self, key: &u64, value: V, weight: usize) {
        self.inner
            .put_raw_key_with_weight(&self.key(*key), value, weight)
            .await;
    }

    async fn replace_if(
        &self,
        key: &u64,
        value: V,
        should_replace: &(dyn for<'v> Fn(&'v V) -> bool + Send + Sync),
    ) -> bool {
        self.inner
            .replace_if(&self.key(*key), value, should_replace)
            .await
    }

    async fn put_if(
        &self,
        key: &u64,
        value: V,
        weight: usize,
        admit: &(dyn for<'v> Fn(Option<&'v V>) -> bool + Send + Sync),
    ) -> bool {
        self.inner
            .put_if(&self.key(*key), value, weight, admit)
            .await
    }

    async fn invalidate_all(&self) {
        self.inner.invalidate_all().await;
    }

    async fn size_bytes(&self) -> u64 {
        self.inner.size_bytes().await
    }

    async fn item_count(&self) -> u64 {
        self.inner.item_count().await
    }

    fn max_size(&self) -> usize {
        self.inner.max_size()
    }

    async fn checkpoint(&self) {
        self.inner.checkpoint().await;
    }
}

#[cfg(test)]
mod tests {
    use super::ScopedCache;
    use crate::{CacheProvider, SimpleCache};
    use std::sync::Arc;
    use std::time::Duration;

    /// What one scope writes through each keyed operation, only that scope reads.
    #[tokio::test]
    async fn a_scope_reads_only_what_it_wrote() {
        let shared: Arc<dyn CacheProvider<u64> + Send + Sync> = Arc::new(SimpleCache::new(
            100,
            Duration::from_mins(10),
            std::hash::RandomState::new(),
        ));
        let a = ScopedCache::new(Arc::clone(&shared));
        let b = ScopedCache::new(Arc::clone(&shared));

        a.put_raw_key(&1, 10).await;
        a.put_raw_key_with_weight(&2, 20, 8).await;
        assert!(a.put_if(&3, 30, 8, &|current| current.is_none()).await);
        for (key, value) in [(1, 10), (2, 20), (3, 30)] {
            assert_eq!(a.get_raw_key(&key).await.as_deref(), Some(&value));
            assert_eq!(
                a.get_raw_key_validated(&key, &|_| true).await.as_deref(),
                Some(&value)
            );
            assert_eq!(b.get_raw_key(&key).await, None);
            assert_eq!(b.get_raw_key_validated(&key, &|_| true).await, None);
        }

        assert!(!b.replace_if(&1, 11, &|_| true).await);
        assert!(a.replace_if(&1, 12, &|_| true).await);
        b.put_raw_key(&1, 13).await;
        assert_eq!(a.get_raw_key(&1).await.as_deref(), Some(&12));
        assert_eq!(b.get_raw_key(&1).await.as_deref(), Some(&13));

        // Clearing the cache through one scope clears it for both.
        a.invalidate_all().await;
        assert_eq!(a.get_raw_key(&1).await, None);
        assert_eq!(b.get_raw_key(&1).await, None);
    }
}
