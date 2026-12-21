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

use crate::{CacheProvider, HashProvider};
use async_trait::async_trait;
use std::fmt::{Debug, Display};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// A view of a shared cache whose keys also hash `scope`, so views with
/// different scopes never read each other's entries.
///
/// The views share the capacity, eviction and metrics of the cache they view.
/// Counts, sizes and [`CacheProvider::invalidate_all`] apply to the whole
/// shared cache.
pub struct ScopedCache<V: Clone + Send + Sync + 'static> {
    inner: Arc<dyn CacheProvider<V> + Send + Sync>,
    scope: Arc<str>,
}

impl<V: Clone + Send + Sync + 'static> ScopedCache<V> {
    #[must_use]
    pub fn new(inner: Arc<dyn CacheProvider<V> + Send + Sync>, scope: impl Into<Arc<str>>) -> Self {
        Self {
            inner,
            scope: scope.into(),
        }
    }
}

impl<V: Clone + Send + Sync + 'static> Debug for ScopedCache<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedCache")
            .field("scope", &self.scope)
            .field("inner", &self.inner)
            .finish()
    }
}

impl<V: Clone + Send + Sync + 'static> Display for ScopedCache<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (scope '{}')", self.inner, self.scope)
    }
}

impl<V: Clone + Send + Sync + 'static> HashProvider for ScopedCache<V> {
    fn hasher(&self) -> Box<dyn Hasher> {
        let mut hasher = self.inner.hasher();
        self.scope.hash(&mut hasher);
        hasher
    }
}

#[async_trait]
impl<V: Clone + Send + Sync + 'static> CacheProvider<V> for ScopedCache<V> {
    async fn get_raw_key(&self, key: &u64) -> Option<Arc<V>> {
        self.inner.get_raw_key(key).await
    }

    async fn get_raw_key_validated(
        &self,
        key: &u64,
        is_valid: &(dyn for<'v> Fn(&'v V) -> bool + Send + Sync),
    ) -> Option<Arc<V>> {
        self.inner.get_raw_key_validated(key, is_valid).await
    }

    async fn put_raw_key(&self, key: &u64, value: V) {
        self.inner.put_raw_key(key, value).await;
    }

    async fn put_raw_key_with_weight(&self, key: &u64, value: V, weight: usize) {
        self.inner.put_raw_key_with_weight(key, value, weight).await;
    }

    async fn replace_if(
        &self,
        key: &u64,
        value: V,
        should_replace: &(dyn for<'v> Fn(&'v V) -> bool + Send + Sync),
    ) -> bool {
        self.inner.replace_if(key, value, should_replace).await
    }

    async fn put_if(
        &self,
        key: &u64,
        value: V,
        weight: usize,
        admit: &(dyn for<'v> Fn(Option<&'v V>) -> bool + Send + Sync),
    ) -> bool {
        self.inner.put_if(key, value, weight, admit).await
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
    use super::*;
    use crate::SimpleCache;
    use crate::key::CacheKey;
    use std::hash::RandomState;
    use std::time::Duration;

    fn shared() -> Arc<dyn CacheProvider<String> + Send + Sync> {
        Arc::new(SimpleCache::<String, _, _>::new(
            1024 * 1024,
            Duration::from_mins(10),
            RandomState::new(),
        ))
    }

    async fn put(cache: &dyn CacheProvider<String>, query: &str, value: &str) {
        let key = CacheKey::Query(query, None).as_raw_key(cache.hasher());
        cache.put_raw_key(&key.as_u64(), value.to_string()).await;
    }

    async fn get(cache: &dyn CacheProvider<String>, query: &str) -> Option<String> {
        let key = CacheKey::Query(query, None).as_raw_key(cache.hasher());
        cache
            .get_raw_key(&key.as_u64())
            .await
            .map(|value| value.as_ref().clone())
    }

    #[tokio::test]
    async fn a_scope_reads_only_its_own_entries() {
        let shared = shared();
        let local = ScopedCache::new(Arc::clone(&shared), "local");
        let other = ScopedCache::new(Arc::clone(&shared), "other");

        put(&local, "hello", "from local").await;
        put(&other, "hello", "from other").await;

        assert_eq!(get(&local, "hello").await.as_deref(), Some("from local"));
        assert_eq!(get(&other, "hello").await.as_deref(), Some("from other"));
        assert_eq!(get(shared.as_ref(), "hello").await, None);
        assert_eq!(
            get(&ScopedCache::new(Arc::clone(&shared), "hosted"), "hello").await,
            None
        );
    }

    #[tokio::test]
    async fn two_views_of_one_scope_share_entries() {
        let shared = shared();
        put(
            &ScopedCache::new(Arc::clone(&shared), "local"),
            "hello",
            "cached",
        )
        .await;

        let again = ScopedCache::new(Arc::clone(&shared), "local");
        assert_eq!(get(&again, "hello").await.as_deref(), Some("cached"));
    }
}
