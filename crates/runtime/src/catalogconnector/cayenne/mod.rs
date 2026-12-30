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

//! Catalog connector for Cayenne catalogs backed by local file storage.
//!
//! Cayenne catalogs use `SQLite` for metadata and Vortex files for columnar data,
//! with data stored on local disk.

use super::{CatalogConnector, ConnectorComponent, ParameterSpec};
use crate::{
    Runtime,
    component::catalog::{Catalog, table_selector},
    dataconnector::parameters::ConnectorParams,
    parameters::Parameters,
};
use async_trait::async_trait;
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

/// Catalog connector prefix for Cayenne catalogs.
pub static PREFIX: &str = "cayenne";

/// Parameters for configuring a Cayenne catalog.
pub const PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::component("data_dir")
        .description("Local directory for table data files. Defaults to spice data directory."),
    ParameterSpec::component("metadata_dir").description(
        "Local directory for Cayenne SQLite metadata. Defaults to spice data directory.",
    ),
    ParameterSpec::component("segment_cache_mb")
        .description("Ignored: the Vortex segment cache is now one budget shared by every Cayenne table rather than a cache per catalog, so a per-catalog size no longer has anything to size. Set runtime.params.cayenne_segment_cache_mb instead (in MB; 0 disables caching). A value set here is reported at startup and otherwise has no effect."),
    ParameterSpec::component("target_file_size_mb")
        .description("Target Vortex file size in MB. Default: 256.")
        .default("256"),
    ParameterSpec::component("compression_strategy")
        .description("Compression: 'btrblocks' (default) or 'zstd'.")
        .default("btrblocks"),
    ParameterSpec::component("pk_conflict_detection")
        .description("Whether Cayenne scans existing primary keys on insert. 'auto' (default) detects conflicts; 'none' skips conflict detection and is only safe when the source enforces primary-key uniqueness and ingestion cannot replay existing rows.")
        .one_of(&["auto", "none"])
        .default("auto"),
    ParameterSpec::component("upload_concurrency")
        .description("Maximum number of concurrent file uploads when writing multiple Vortex files. Defaults to available CPU parallelism."),
    ParameterSpec::component("write_concurrency")
        .description("Optional writer partition override for unsorted Cayenne ingests. Defaults to runtime.query.target_partitions."),
    ParameterSpec::component("inline_max_rows")
        .description("Maximum rows in a single write that can be inlined into the Cayenne metastore instead of writing a Vortex file. Set to 0 to disable write-entry inlining. Default: 1024.")
        .default("1024"),
    ParameterSpec::component("inline_max_bytes")
        .description("Maximum serialized Arrow IPC bytes in a single inlined Cayenne metastore entry. Set to 0 to disable write-entry inlining. Default: 1048576.")
        .default("1048576"),
    ParameterSpec::component("inline_max_buffer_bytes")
        .description("Maximum Arrow in-memory bytes buffered while deciding whether to inline a write. Set to 0 to force the Vortex write path after the first buffered batch. Default: 4194304.")
        .default("4194304"),
    ParameterSpec::component("inline_flush_max_rows")
        .description("Maximum inline rows before checkpointing inline data to Vortex. Default: 10000.")
        .default("10000"),
    ParameterSpec::component("inline_flush_max_segments")
        .description("Maximum inline entries before checkpointing inline data to Vortex. Default: 64.")
        .default("64"),
    ParameterSpec::component("inline_flush_max_bytes")
        .description("Maximum inline IPC bytes before checkpointing inline data to Vortex. Default: 8388608.")
        .default("8388608"),
    // Retired: tuning and the goals moved to the runtime (`runtime.adaptive_tuning`, `runtime.params.target_*`). Listed only so `Parameters` drops
    // it without a second, generic warning; left out of the published schema.
    ParameterSpec::component("tuning").moved_to("runtime.adaptive_tuning"),
    ParameterSpec::component("goal_replication_lag")
        .moved_to("runtime.params.target_replication_lag"),
    ParameterSpec::component("goal_freshness").moved_to("runtime.params.target_freshness"),
    ParameterSpec::component("goal_query_latency")
        .moved_to("runtime.params.target_query_latency"),
    ParameterSpec::component("goal_convergence_window")
        .moved_to("runtime.params.target_convergence_window"),
    ParameterSpec::component("goal_qph").moved_to("runtime.params.target_qph"),
];

/// The catalog's params keyed by unprefixed name, as the engine reads them.
fn engine_params(params: &Parameters) -> HashMap<String, String> {
    PARAMETERS
        .iter()
        .filter_map(|spec| {
            params
                .get(spec.name)
                .expose()
                .ok()
                .map(|value| (spec.name.to_string(), value.to_string()))
        })
        .collect()
}

/// A catalog connector for Cayenne lakehouse catalogs (`from: cayenne`).
#[derive(Clone)]
pub struct CayenneCatalogConnector {
    params: Parameters,
}

impl CayenneCatalogConnector {
    /// Create a new Cayenne catalog connector from the given parameters.
    #[must_use]
    pub fn new_connector(params: ConnectorParams) -> Arc<dyn CatalogConnector> {
        Arc::new(Self {
            params: params.parameters,
        })
    }
}

#[async_trait]
impl CatalogConnector for CayenneCatalogConnector {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn writes_unsupported(&self, _catalog: &Catalog) -> Option<String> {
        None
    }

    fn parameters(&self) -> Option<&Parameters> {
        Some(&self.params)
    }

    async fn refreshable_catalog_provider(
        self: Arc<Self>,
        runtime: Arc<Runtime>,
        catalog: &Catalog,
    ) -> super::Result<Arc<dyn data_components::RefreshableCatalogProvider>> {
        if runtime
            .datafusion()
            .cluster_config
            .effective_role()
            .is_none()
        {
            return Err(super::Error::InvalidConfigurationNoSource {
                connector: PREFIX.to_string(),
                connector_component: ConnectorComponent::from(catalog),
                message: "Cayenne catalog is only supported in distributed Spice mode. Start Spice with `--role scheduler` or `--role executor` (with `--scheduler-address`). See https://spiceai.org/docs/features/distributed-query".to_string(),
            });
        }

        for warning in spicepod::component::runtime::retired_tuning_param_warnings(
            "catalog",
            &catalog.name,
            &catalog.params,
            spicepod::component::runtime::RETIRED_CATALOG_TUNING_PARAMS,
        ) {
            tracing::warn!("{warning}");
        }

        let (adaptive_tuning, runtime_params) = runtime
            .app()
            .read()
            .await
            .as_ref()
            .map_or_default(|app| (app.runtime.adaptive_tuning, app.runtime.params.clone()));
        let runtime_env = runtime.datafusion().ctx.runtime_env();
        let Some(engine) = runtime.datafusion().accelerator_engine.clone() else {
            return Err(super::Error::UnableToGetCatalogProvider {
                connector: PREFIX.to_string(),
                connector_component: ConnectorComponent::from(catalog),
                source: Box::new(data_accelerator_api::planning::engine_unavailable(
                    "open the Cayenne catalog",
                )),
            });
        };
        let params = engine_params(&self.params);
        let refreshable_provider = engine
            .catalog_provider(data_accelerator_api::catalog::CatalogProviderRequest {
                catalog_name: Some(catalog.name.clone()),
                params,
                adaptive_tuning,
                runtime_params,
                runtime_env,
                table_selector: table_selector(catalog),
            })
            .await
            .map_err(|source| super::Error::UnableToGetCatalogProvider {
                connector: PREFIX.to_string(),
                connector_component: ConnectorComponent::from(catalog),
                source,
            })?;
        refreshable_provider.refresh().await.map_err(|source| {
            super::Error::UnableToGetCatalogProvider {
                connector: PREFIX.to_string(),
                connector_component: ConnectorComponent::from(catalog),
                source,
            }
        })?;

        Ok(refreshable_provider)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parameters::Parameters;
    use runtime_secrets::Secrets;
    use secrecy::SecretString;
    use tokio::sync::RwLock;

    #[test]
    fn catalog_parameter_specs_render_single_cayenne_prefix() {
        let display_names: Vec<String> = PARAMETERS
            .iter()
            .map(|parameter| parameter.display_name(PREFIX))
            .collect();

        assert!(display_names.contains(&"cayenne_upload_concurrency".to_string()));
        assert!(display_names.contains(&"cayenne_write_concurrency".to_string()));
        assert!(display_names.contains(&"cayenne_inline_max_rows".to_string()));
        assert!(display_names.contains(&"cayenne_inline_flush_max_bytes".to_string()));
        assert!(display_names.contains(&"cayenne_pk_conflict_detection".to_string()));
        assert!(
            display_names
                .iter()
                .all(|name| !name.starts_with("cayenne_cayenne_")),
            "Cayenne catalog parameter specs should not include the prefix in component names"
        );
    }

    #[tokio::test]
    async fn engine_params_are_keyed_by_unprefixed_name() {
        let params = Parameters::try_new(
            "connector cayenne",
            vec![
                (
                    "cayenne_data_dir".to_string(),
                    SecretString::new("/tmp/cayenne-data".to_string().into()),
                ),
                (
                    "cayenne_upload_concurrency".to_string(),
                    SecretString::new("0".to_string().into()),
                ),
                (
                    "cayenne_write_concurrency".to_string(),
                    SecretString::new("8".to_string().into()),
                ),
                (
                    "cayenne_inline_max_rows".to_string(),
                    SecretString::new("0".to_string().into()),
                ),
                (
                    "cayenne_inline_flush_max_bytes".to_string(),
                    SecretString::new("2097152".to_string().into()),
                ),
                (
                    "cayenne_pk_conflict_detection".to_string(),
                    SecretString::new("none".to_string().into()),
                ),
            ],
            PREFIX,
            Arc::new(RwLock::new(Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("single-prefixed Cayenne catalog params should validate");
        let map = engine_params(&params);

        // The engine reads params by unprefixed name: each declared default from
        // the spec, overridden by what the catalog sets, passed through untouched
        // so the engine owns every parse and clamp.
        let mut expected: HashMap<String, String> = PARAMETERS
            .iter()
            .filter_map(|spec| {
                spec.default
                    .map(|default| (spec.name.to_string(), default.to_string()))
            })
            .collect();
        expected.extend(
            [
                ("data_dir", "/tmp/cayenne-data"),
                ("upload_concurrency", "0"),
                ("write_concurrency", "8"),
                ("inline_max_rows", "0"),
                ("inline_flush_max_bytes", "2097152"),
                ("pk_conflict_detection", "none"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string())),
        );
        assert_eq!(map, expected);
    }

    #[tokio::test]
    async fn retired_catalog_tuning_param_is_not_applied() {
        let params = Parameters::try_new(
            "connector cayenne",
            vec![(
                "cayenne_tuning".to_string(),
                SecretString::new("enabled".to_string().into()),
            )],
            PREFIX,
            Arc::new(RwLock::new(Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("a retired parameter must not fail validation");
        assert!(
            !params.to_secret_map().contains_key("tuning"),
            "`cayenne_tuning` must be dropped, not carried into the catalog config"
        );
    }

    #[test]
    fn retired_catalog_params_are_listed_so_they_are_dropped_silently() {
        for name in [
            "tuning",
            "goal_replication_lag",
            "goal_freshness",
            "goal_query_latency",
            "goal_convergence_window",
            "goal_qph",
        ] {
            let spec = PARAMETERS
                .iter()
                .find(|p| p.name == name)
                .expect("a retired catalog parameter must stay listed so it is dropped silently");
            assert!(spec.is_retired(), "`{name}` must be retired");
        }
    }

    #[tokio::test]
    async fn retired_catalog_goal_params_are_not_applied() {
        let params = Parameters::try_new(
            "connector cayenne",
            vec![
                (
                    "cayenne_goal_freshness".to_string(),
                    SecretString::new("5s".to_string().into()),
                ),
                (
                    "goal_qph".to_string(),
                    SecretString::new("100".to_string().into()),
                ),
            ],
            PREFIX,
            Arc::new(RwLock::new(Secrets::new())),
            PARAMETERS,
        )
        .await
        .expect("a retired parameter must not fail validation");
        let map = params.to_secret_map();
        assert!(!map.contains_key("goal_freshness") && !map.contains_key("goal_qph"));
    }
}
