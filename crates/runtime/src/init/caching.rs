/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::{sync::Arc, time::Duration};

use cache::{Caching, QueryResultsCacheProvider, SimpleCache, get_hash_builder, lru_cache};
use spicepod::component::caching::{
    CacheConfig, Caching as CachingConfig, HashingAlgorithm, SQLResultsCacheConfig,
};
use spicepod::component::runtime::ZeroDataRetention;

use crate::{Runtime, datafusion::SPICE_RUNTIME_SCHEMA};

/// How many logical plans the plans cache keeps.
pub(crate) const DEFAULT_CACHED_PLANS_MAX_CAPACITY: u64 = 512;

/// How long the plans cache keeps a plan.
pub(crate) const CACHED_PLANS_TTL: Duration = Duration::from_hours(1);

impl Runtime {
    /// Plans contain SQL literals. Search and embedding cache keys contain request text.
    #[must_use]
    pub fn init_caching(
        cache_config: Option<&CachingConfig>,
        zero_data_retention: ZeroDataRetention,
    ) -> Arc<Caching> {
        let Some(cache_config) = cache_config else {
            return Arc::new(Caching::new());
        };

        let mut caching = Caching::new();

        let sql_results_config = cache_config
            .sql_results
            .clone()
            .unwrap_or(SQLResultsCacheConfig::default());
        let search_results_config = cache_config
            .search_results
            .clone()
            .unwrap_or(CacheConfig::default());
        let embeddings_config = cache_config
            .embeddings
            .clone()
            .unwrap_or(CacheConfig::default());

        for (cache, hashing_algorithm) in [
            ("sql_results", sql_results_config.hashing_algorithm),
            ("search_results", search_results_config.hashing_algorithm),
            ("embeddings", embeddings_config.hashing_algorithm),
        ] {
            if hashing_algorithm == HashingAlgorithm::XXH32 {
                tracing::warn!(
                    "`runtime.caching.{cache}.hashing_algorithm: xxh32` is deprecated, use `xxh3` (the default) instead",
                );
            }
        }

        if sql_results_config.enabled {
            match QueryResultsCacheProvider::try_new(
                &sql_results_config,
                Box::new([SPICE_RUNTIME_SCHEMA.into(), "information_schema".into()]),
            ) {
                Ok(cache_provider) => {
                    tracing::info!("Initialized sql results cache; {cache_provider}");
                    caching = caching.with_results_cache(Arc::new(cache_provider));
                }
                Err(e) => {
                    tracing::error!("Failed to initialize sql results cache: {e}");
                }
            }
        }

        if zero_data_retention.is_enabled() {
            return Arc::new(caching);
        }

        match get_hash_builder(sql_results_config.hashing_algorithm) {
            Ok(hash_builder) => {
                let plans_cache_provider = Arc::new(SimpleCache::new(
                    DEFAULT_CACHED_PLANS_MAX_CAPACITY,
                    CACHED_PLANS_TTL,
                    hash_builder,
                ))
                .as_tabled_provider();
                caching = caching.with_plans_cache(plans_cache_provider);
            }
            Err(e) => {
                tracing::error!("Failed to initialize plans cache: {e}");
            }
        }

        if search_results_config.enabled {
            match lru_cache::build_from_config(&search_results_config) {
                Ok(cache_provider) => {
                    tracing::info!("Initialized search results cache; {cache_provider}");
                    caching = caching.with_search_cache(cache_provider.as_tabled_provider());
                }
                Err(e) => {
                    tracing::error!("Failed to initialize search results cache: {e}");
                }
            }
        }

        if embeddings_config.enabled {
            match lru_cache::build_from_config(&embeddings_config) {
                Ok(cache_provider) => {
                    tracing::info!("Initialized embeddings cache; {cache_provider}");
                    caching = caching.with_embeddings_cache(cache_provider);
                }
                Err(e) => {
                    tracing::error!("Failed to initialize embeddings cache: {e}");
                }
            }
        }

        Arc::new(caching)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_retention_excludes_caches_that_hold_request_text() {
        let config = CachingConfig::default();
        let standard = Runtime::init_caching(Some(&config), ZeroDataRetention::Disabled);
        assert!(standard.plans.is_some());
        assert!(standard.search.is_some());
        assert!(standard.embeddings.is_some());

        let zero = Runtime::init_caching(Some(&config), ZeroDataRetention::Enabled);
        assert!(zero.plans.is_none());
        assert!(zero.search.is_none());
        assert!(zero.embeddings.is_none());
        assert!(zero.results.is_some());
    }
}
