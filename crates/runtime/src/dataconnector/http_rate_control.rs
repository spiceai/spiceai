/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Re-export of connector HTTP rate control, which lives in
//! `data-http-rate-control` so a connector can reach it without the runtime.
//!
//! The crate's entry points name a [`ConnectorComponent`] and a spicepod name;
//! [`resolve_config`] here is the `&Dataset` convenience form for the runtime's
//! own connectors, which have a dataset handle in hand.

use std::collections::HashMap;
use std::hash::BuildHasher;

pub use data_http_rate_control::*;

use crate::component::dataset::DatasetSpec;
use crate::dataconnector::{ConnectorComponent, DataConnectorResult};
use crate::parameters::Parameters;

/// Resolve a dataset's rate-control configuration.
///
/// # Errors
/// Returns an invalid-configuration error for any unparseable or out-of-range
/// `rate_control_*` / `http_*` parameter.
pub fn resolve_config<S: BuildHasher>(
    params: &Parameters,
    runtime_params: Option<&HashMap<String, String, S>>,
    dataset: &DatasetSpec,
    dataconnector: &'static str,
) -> DataConnectorResult<HttpRateControlConfig> {
    resolve_config_for_component(
        params,
        runtime_params,
        &ConnectorComponent::from(dataset),
        dataconnector,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::component::dataset::Dataset;
    use crate::component::dataset::builder::DatasetBuilder;
    #[cfg(feature = "rate-control")]
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::time::Duration;
    use url::Url;

    use crate::dataconnector::{DataConnectorError, DataConnectorResult};
    #[cfg(feature = "rate-control")]
    use futures::{StreamExt, TryStreamExt};
    #[cfg(feature = "rate-control")]
    use object_store::ObjectStore;

    async fn test_dataset() -> Dataset {
        named_test_dataset("rate_control_registry_test").await
    }

    async fn named_test_dataset(name: &str) -> Dataset {
        let app = Arc::new(app::AppBuilder::new("rate_control_registry_test".to_string()).build());
        let runtime = Arc::new(crate::Runtime::builder().build().await);

        DatasetBuilder::try_new(
            "https://rate-control-registry.example.com/data".to_string(),
            name,
        )
        .expect("test dataset builder should be valid")
        .with_app(app)
        .with_runtime(runtime)
        .build()
        .expect("test dataset should build")
    }

    fn test_config(max_concurrent_requests: usize) -> HttpRateControlConfig {
        HttpRateControlConfig {
            max_concurrent_requests: Some(max_concurrent_requests),
            requests_per_second: None,
            requests_per_minute: None,
            jitter_min: Duration::ZERO,
            jitter_max: Duration::ZERO,
            adaptive: AdaptiveRateControl::default(),
            acquire_timeout: None,
        }
    }

    #[cfg(feature = "rate-control")]
    fn persisted_test_config() -> HttpRateControlConfig {
        HttpRateControlConfig {
            max_concurrent_requests: None,
            requests_per_second: Some(
                NonZeroU32::new(10).expect("test rate limit should be non-zero"),
            ),
            requests_per_minute: None,
            jitter_min: Duration::ZERO,
            jitter_max: Duration::ZERO,
            adaptive: AdaptiveRateControl::default(),
            acquire_timeout: None,
        }
    }

    /// Wait for a persisted-state object keyed by this spicepod and origin. The
    /// exact key ends in a hash of the origin that the rate-control crate keeps
    /// private, so match on the `{spicepod}/{host}_{port}-` prefix it derives.
    #[cfg(feature = "rate-control")]
    async fn wait_for_persisted_origin(store: &Arc<dyn ObjectStore>, spicepod: &str, url: &Url) {
        let origin = rate_control_key(url);
        let host_and_port = origin
            .split_once("://")
            .map_or(origin.as_str(), |(_, rest)| rest)
            .replace(':', "_");
        let prefix = format!("{spicepod}/{host_and_port}-");
        let start = tokio::time::Instant::now();

        loop {
            // `next()` yields `Option<Result<_>>`, so a listing *error* must not
            // read as "the object appeared" — fail on it instead of polling on.
            let found = match store
                .list(None)
                .try_filter(|object| {
                    std::future::ready(object.location.as_ref().starts_with(&prefix))
                })
                .next()
                .await
            {
                Some(Ok(_)) => true,
                Some(Err(error)) => panic!("failed to list persisted state objects: {error}"),
                None => false,
            };
            if found {
                return;
            }

            assert!(
                start.elapsed() < Duration::from_secs(1),
                "no persisted state object was written under {prefix}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[cfg(feature = "rate-control")]
    #[tokio::test]
    async fn registry_persistence_task_persists_all_registered_origins() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let registry = Arc::new(HttpRateControlRegistry::with_persisted_governor_state(
            Arc::clone(&store),
            "",
            Duration::from_millis(20),
        ));
        registry.start_persistence_task(None);
        registry.start_persistence_task(None);

        let dataset = test_dataset().await;
        let config = persisted_test_config();
        let first_url = Url::parse("https://first.example.com/data").expect("first URL parses");
        let second_url = Url::parse("https://second.example.com/data").expect("second URL parses");

        let first = registry
            .shared_rate_controller_for_component(
                &first_url,
                &config,
                dataset.app.name.as_str(),
                &ConnectorComponent::from(&dataset),
                "https",
            )
            .await
            .expect("first controller should build");
        let second = registry
            .shared_rate_controller_for_component(
                &second_url,
                &config,
                dataset.app.name.as_str(),
                &ConnectorComponent::from(&dataset),
                "https",
            )
            .await
            .expect("second controller should build");

        let first_permit = first
            .controller
            .as_ref()
            .expect("first controller should exist")
            .acquire()
            .await
            .expect("first permit should acquire");
        drop(first_permit);
        let second_permit = second
            .controller
            .as_ref()
            .expect("second controller should exist")
            .acquire()
            .await
            .expect("second permit should acquire");
        drop(second_permit);

        wait_for_persisted_origin(&store, dataset.app.name.as_str(), &first_url).await;
        wait_for_persisted_origin(&store, dataset.app.name.as_str(), &second_url).await;
    }

    #[tokio::test]
    async fn rolled_back_controller_reservation_allows_new_config() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry.example.com/data")
            .expect("test URL should parse");
        let first = named_test_dataset("first").await;
        let second = named_test_dataset("second").await;

        reserve(&registry, &url, 2, &first)
            .await
            .expect("initial reservation should succeed")
            .rollback()
            .await;

        let reservation = reserve(&registry, &url, 3, &second)
            .await
            .expect("rolled back reservation should not leave stale config");

        assert_eq!(reservation.shared().config.max_concurrent_requests, Some(3));
    }

    async fn reserve(
        registry: &Arc<HttpRateControlRegistry>,
        url: &Url,
        max_concurrent_requests: usize,
        dataset: &Dataset,
    ) -> DataConnectorResult<SharedRateControllerReservation> {
        Arc::clone(registry)
            .reserve_shared_rate_controller_for_component(
                url,
                &test_config(max_concurrent_requests),
                dataset.app.name.as_str(),
                &ConnectorComponent::from(dataset),
                "https",
            )
            .await
    }

    /// Registers `dataset` as a component that loaded.
    async fn load(
        registry: &Arc<HttpRateControlRegistry>,
        url: &Url,
        max_concurrent_requests: usize,
        dataset: &Dataset,
    ) -> SharedRateController {
        reserve(registry, url, max_concurrent_requests, dataset)
            .await
            .expect("the reservation should succeed")
            .commit()
            .await
            .expect("the reservation should commit")
    }

    fn conflict_message(error: DataConnectorError) -> String {
        match error {
            DataConnectorError::InvalidConfigurationNoSource { message, .. } => message,
            other => panic!("expected rate-control conflict, got: {other}"),
        }
    }

    #[tokio::test]
    async fn another_components_registration_keeps_the_origin_config() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry-conflict.example.com/data")
            .expect("test URL should parse");
        let first = named_test_dataset("first").await;
        let second = named_test_dataset("second").await;

        load(&registry, &url, 2, &first).await;
        let error = reserve(&registry, &url, 3, &second)
            .await
            .expect_err("another component's settings keep the origin config");

        let message = conflict_message(error);
        assert!(
            message.contains(
                "differs from those already targeting it: `max_concurrent_requests` is 3 here and 2 there."
            ),
            "expected conflict message, got: {message}"
        );
    }

    /// A dataset removed from the app no longer holds its origin, so another
    /// dataset may register other settings there.
    #[tokio::test]
    async fn a_removed_dataset_releases_its_origin() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry-removed.example.com/data")
            .expect("test URL should parse");
        let removed = named_test_dataset("removed").await;
        let added = named_test_dataset("added").await;

        load(&registry, &url, 2, &removed).await;
        registry.release_dataset(&removed.name).await;

        let added_controller = load(&registry, &url, 3, &added).await;
        assert_eq!(added_controller.config.max_concurrent_requests, Some(3));
    }

    /// The origin keeps its settings while another dataset still uses them.
    #[tokio::test]
    async fn a_removed_dataset_leaves_the_settings_another_dataset_holds() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry-shared.example.com/data")
            .expect("test URL should parse");
        let removed = named_test_dataset("removed").await;
        let kept = named_test_dataset("kept").await;
        let added = named_test_dataset("added").await;

        load(&registry, &url, 2, &removed).await;
        load(&registry, &url, 2, &kept).await;
        registry.release_dataset(&removed.name).await;

        let error = reserve(&registry, &url, 3, &added)
            .await
            .expect_err("the kept dataset still holds the origin's settings");
        let message = conflict_message(error);
        assert!(
            message.contains("`max_concurrent_requests` is 3 here and 2 there."),
            "expected conflict message, got: {message}"
        );

        registry.release_dataset(&kept.name).await;
        let added_controller = load(&registry, &url, 3, &added).await;
        assert_eq!(added_controller.config.max_concurrent_requests, Some(3));
    }

    /// A reload builds the component again with its new settings: the
    /// registration it kept from before must not refuse them.
    #[tokio::test]
    async fn a_component_reloaded_with_new_settings_replaces_its_own() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry-reload.example.com/data")
            .expect("test URL should parse");
        let dataset = test_dataset().await;
        let other = named_test_dataset("other").await;

        load(&registry, &url, 2, &dataset).await;
        let reloaded = load(&registry, &url, 3, &dataset).await;
        assert_eq!(reloaded.config.max_concurrent_requests, Some(3));

        let error = reserve(&registry, &url, 2, &other)
            .await
            .expect_err("the reloaded settings are the origin's");
        let message = conflict_message(error);
        assert!(
            message.contains("`max_concurrent_requests` is 2 here and 3 there."),
            "expected conflict message, got: {message}"
        );
    }

    /// A reload that fails to build rolls its reservation back, and the dataset
    /// keeps serving with its earlier settings, so the origin keeps them too.
    #[tokio::test]
    async fn a_rolled_back_reload_keeps_the_earlier_settings() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry-rollback.example.com/data")
            .expect("test URL should parse");
        let dataset = test_dataset().await;
        let other = named_test_dataset("other").await;

        load(&registry, &url, 2, &dataset).await;
        reserve(&registry, &url, 3, &dataset)
            .await
            .expect("the component's own registration does not conflict")
            .rollback()
            .await;

        let error = reserve(&registry, &url, 3, &other)
            .await
            .expect_err("the rolled back reload left the earlier settings");
        let message = conflict_message(error);
        assert!(
            message.contains("`max_concurrent_requests` is 3 here and 2 there."),
            "expected conflict message, got: {message}"
        );
    }

    /// Until a reload commits, its component keeps the origin's settings, and
    /// another component may join them; the reload then cannot replace them.
    #[tokio::test]
    async fn a_reload_does_not_replace_settings_another_component_joined() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry-pending.example.com/data")
            .expect("test URL should parse");
        let dataset = test_dataset().await;
        let other = named_test_dataset("other").await;

        load(&registry, &url, 2, &dataset).await;
        let reload = reserve(&registry, &url, 3, &dataset)
            .await
            .expect("the component's own registration does not conflict");
        load(&registry, &url, 2, &other).await;

        let error = reload
            .commit()
            .await
            .expect_err("another component holds the earlier settings");
        let message = conflict_message(error);
        assert!(
            message.contains("`max_concurrent_requests` is 3 here and 2 there."),
            "expected conflict message, got: {message}"
        );
    }

    /// Of two overlapping reloads with the same settings, the second commit finds
    /// them registered, by the first and by another component, and succeeds
    /// instead of failing the reload.
    #[tokio::test]
    async fn a_reload_commits_when_its_settings_are_already_registered() {
        let registry = Arc::new(HttpRateControlRegistry::default());
        let url = Url::parse("https://rate-control-registry-overlap.example.com/data")
            .expect("test URL should parse");
        let dataset = test_dataset().await;
        let other = named_test_dataset("other").await;

        load(&registry, &url, 2, &dataset).await;
        let first = reserve(&registry, &url, 3, &dataset)
            .await
            .expect("the component's own registration does not conflict");
        load(&registry, &url, 3, &dataset).await;
        load(&registry, &url, 3, &other).await;

        let committed = first
            .commit()
            .await
            .expect("the same settings are already the origin's");
        assert_eq!(committed.config.max_concurrent_requests, Some(3));
    }

    /// With cluster rate control, the leases this instance holds belong to the
    /// controller that leased them, so a component keeps its settings until a
    /// restart, also once it is removed.
    #[cfg(feature = "rate-control")]
    #[tokio::test]
    async fn cluster_rate_control_keeps_a_components_settings_until_restart() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let registry = Arc::new(HttpRateControlRegistry::with_persisted_governor_state(
            store,
            "",
            Duration::from_secs(30),
        ));
        let url = Url::parse("https://rate-control-registry-cluster.example.com/data")
            .expect("test URL should parse");
        let dataset = test_dataset().await;

        load(&registry, &url, 2, &dataset).await;
        let error = reserve(&registry, &url, 3, &dataset)
            .await
            .expect_err("cluster rate control keeps the component's settings");
        let message = conflict_message(error);
        assert!(
            message.contains("`max_concurrent_requests` is 3 here and 2 there."),
            "expected conflict message, got: {message}"
        );

        registry.release_dataset(&dataset.name).await;
        let added = named_test_dataset("added").await;
        let error = reserve(&registry, &url, 3, &added)
            .await
            .expect_err("cluster rate control keeps a removed component's settings");
        let message = conflict_message(error);
        assert!(
            message.contains("`max_concurrent_requests` is 3 here and 2 there."),
            "expected conflict message, got: {message}"
        );
    }
}
