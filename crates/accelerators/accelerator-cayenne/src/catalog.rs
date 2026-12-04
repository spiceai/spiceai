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

//! Opening a Cayenne catalog: the catalog's `params` vocabulary and its
//! adaptive-tuning seeds.

use std::collections::HashMap;
use std::sync::Arc;

use cayenne::{CayenneCatalogProvider, CayenneCatalogProviderConfig};
use data_accelerator_api::catalog::CatalogProviderRequest;
use data_accelerator_api::store::BoxError;
use spicepod::component::runtime::AdaptiveTuning;

/// The target for this module's events. `spiced`'s default log filter enables `runtime` but not
/// `accelerator_cayenne`, so these user-facing lines log under the `runtime` path that users'
/// `runtime::…` filters already select.
const LOG_TARGET: &str = "runtime::catalogconnector::cayenne";

pub(crate) async fn catalog_provider(
    engine: &crate::CayenneAccelerator,
    request: CatalogProviderRequest,
) -> Result<Arc<dyn data_components::RefreshableCatalogProvider>, BoxError> {
    let provider_config = parse_provider_config(
        engine,
        &request.params,
        request.catalog_name.as_deref(),
        request.adaptive_tuning,
        &request.runtime_params,
    )
    .await;
    Ok(Arc::new(
        CayenneCatalogProvider::try_new(
            provider_config,
            request.runtime_env,
            request.table_selector,
        )
        .await?,
    ))
}

async fn parse_provider_config(
    engine: &crate::CayenneAccelerator,
    params: &HashMap<String, String>,
    catalog_name: Option<&str>,
    adaptive_tuning: AdaptiveTuning,
    runtime_params: &HashMap<String, String>,
) -> CayenneCatalogProviderConfig {
    // Parse a numeric catalog parameter, warning (and ignoring) on a value
    // that does not parse, so a typo surfaces instead of being silently
    // dropped — matching the acceleration-param path's behavior.
    fn parse_num_param<T: std::str::FromStr>(value: &str, key: &str) -> Option<T> {
        if let Ok(parsed) = value.parse::<T>() {
            Some(parsed)
        } else {
            tracing::warn!(target: LOG_TARGET,
                "Invalid Cayenne catalog parameter `{key}` value `{value}`; expected a number, ignoring it. See https://spiceai.org/docs/components/catalogs/cayenne"
            );
            None
        }
    }
    let data_dir = params
        .get("data_dir")
        .map(String::as_str)
        .map(ToOwned::to_owned);
    let metadata_dir = params
        .get("metadata_dir")
        .map(String::as_str)
        .map(ToOwned::to_owned);

    // The segment cache is process-wide, so a per-catalog size has nothing to
    // size. Report it the same way the per-dataset parameter is reported,
    // rather than discarding it silently — a catalog that set `0` to disable
    // caching would otherwise be given a cache with no indication why.
    let segment_cache_mb = params
        .get("segment_cache_mb")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<usize>(v, "segment_cache_mb"));
    if params.get("segment_cache_mb").map(String::as_str).is_some() {
        tracing::warn!(target: LOG_TARGET,
            "catalog.params.cayenne_segment_cache_mb is ignored. The Vortex segment cache is now a single budget shared by every Cayenne table instead of one cache per catalog. To control it, set runtime.params.cayenne_segment_cache_mb (in MB; 0 disables caching). See: https://spiceai.org/docs/components/catalogs/cayenne"
        );
    }
    let target_file_size_mb = params
        .get("target_file_size_mb")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<usize>(v, "target_file_size_mb"));
    let compression_strategy = params.get("compression_strategy").map(String::as_str)
        .and_then(|v| match v.to_lowercase().as_str() {
            "zstd" => Some(cayenne::metadata::CompressionStrategy::Zstd),
            "btrblocks" => Some(cayenne::metadata::CompressionStrategy::Btrblocks),
            other => {
                tracing::warn!(target: LOG_TARGET,
                    "Invalid Cayenne catalog parameter `compression_strategy` value `{other}`; expected `zstd` or `btrblocks`, ignoring it."
                );
                None
            }
        });
    let pk_conflict_detection = params.get("pk_conflict_detection").map(String::as_str)
        .and_then(|v| {
            cayenne::metadata::PkConflictDetection::parse(v).or_else(|| {
                tracing::warn!(target: LOG_TARGET,
                    "Invalid Cayenne catalog parameter `pk_conflict_detection` value `{v}`; expected `auto` or `none`, ignoring it."
                );
                None
            })
        });
    let upload_concurrency = params
        .get("upload_concurrency")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<usize>(v, "upload_concurrency"))
        .map(|v| v.max(1));
    let write_concurrency = params
        .get("write_concurrency")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<usize>(v, "write_concurrency"))
        .map(|v| v.max(1));
    let inline_max_rows = params
        .get("inline_max_rows")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<usize>(v, "inline_max_rows"));
    let inline_max_bytes = params
        .get("inline_max_bytes")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<usize>(v, "inline_max_bytes"));
    let inline_max_buffer_bytes = params
        .get("inline_max_buffer_bytes")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<usize>(v, "inline_max_buffer_bytes"));
    let inline_flush_max_rows = params
        .get("inline_flush_max_rows")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<i64>(v, "inline_flush_max_rows"))
        .map(|v| v.max(0));
    let inline_flush_max_segments = params
        .get("inline_flush_max_segments")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<i64>(v, "inline_flush_max_segments"))
        .map(|v| v.max(0));
    let inline_flush_max_bytes = params
        .get("inline_flush_max_bytes")
        .map(String::as_str)
        .and_then(|v| parse_num_param::<i64>(v, "inline_flush_max_bytes"))
        .map(|v| v.max(0));

    // Tuning mode (`runtime.adaptive_tuning`): `disabled` (default) keeps the static,
    // hardware-derived knobs; `enabled` additionally runs the closed-loop
    // controller in `cayenne::provider::context`. Unlike the accelerator
    // path, the catalog path has no schema inference, so `enabled` is seeded
    // purely from the detected `HardwareProfile` — the controller's bounds
    // anchor to `[floor, 4×seed]`, so a host-appropriate seed is essential.

    // Probe under the resolved data/metadata dirs, falling back to the data base path.
    let base = data_accelerator_api::spice_data_base_path();
    let data_path = data_dir.clone().unwrap_or_else(|| base.clone());
    let metastore_path = metadata_dir.clone().unwrap_or(base);

    // The engine owns both the `adaptive_tuning` vocabulary and the hardware probe: a catalog
    // has no schema inference, so the seed comes from the host alone, and the
    // controller anchors its bounds to `[floor, 4x seed]` — a seed that ignored the
    // host would leave it riding the wrong window. Asked through the registration
    // slice rather than by naming the engine crate.
    let outcome = data_accelerator_api::DataAccelerator::adaptive_tuning_seeds(
        engine,
        adaptive_tuning,
        runtime_params,
        &data_path,
        &metastore_path,
    )
    .await;

    if let Some(warning) = ignored_targets_warning(catalog_name, adaptive_tuning, runtime_params) {
        tracing::warn!(target: LOG_TARGET, "{warning}");
    }

    let dynamic_tuning = outcome.seeds.is_some();

    let (
        seed_compaction_background_interval_ms,
        seed_compaction_trigger_files,
        seed_inline_flush_max_rows,
        seed_inline_flush_max_segments,
        seed_inline_flush_max_bytes,
        seed_write_concurrency,
    ) = match outcome.seeds {
        Some(seeds) => (
            Some(seeds.compaction_background_interval_ms),
            Some(seeds.compaction_trigger_files),
            Some(seeds.inline_flush_max_rows),
            Some(seeds.inline_flush_max_segments),
            Some(seeds.inline_flush_max_bytes),
            Some(seeds.write_concurrency),
        ),
        None => (None, None, None, None, None, None),
    };

    // The seed only applies where the operator did not set the knob; an
    // explicit catalog param always wins.
    let inline_flush_max_rows = inline_flush_max_rows.or(seed_inline_flush_max_rows);
    let inline_flush_max_segments = inline_flush_max_segments.or(seed_inline_flush_max_segments);
    let inline_flush_max_bytes = inline_flush_max_bytes.or(seed_inline_flush_max_bytes);
    let write_concurrency = write_concurrency.or(seed_write_concurrency);

    CayenneCatalogProviderConfig {
        data_dir,
        metadata_dir,
        spice_data_base_path: data_accelerator_api::spice_data_base_path(),
        catalog_name: catalog_name.map(ToOwned::to_owned),
        footer_cache_mb: None,
        segment_cache_mb,
        target_file_size_mb,
        compression_strategy,
        pk_conflict_detection,
        upload_concurrency,
        write_concurrency,
        inline_max_rows,
        inline_max_bytes,
        inline_max_buffer_bytes,
        inline_flush_max_rows,
        inline_flush_max_segments,
        inline_flush_max_bytes,
        dynamic_tuning,
        target_replication_lag_secs: outcome.targets.replication_lag_secs,
        target_freshness_secs: outcome.targets.freshness_secs,
        target_query_latency_ms: outcome.targets.query_latency_ms,
        target_convergence_window_secs: outcome.targets.convergence_window_secs,
        target_qph: outcome.targets.qph,
        compaction_background_interval_ms: seed_compaction_background_interval_ms,
        compaction_trigger_files: seed_compaction_trigger_files,
        // The catalog path keeps the engine default (50_000) as the bake-trigger
        // anchor; the adaptive controller can still move it within its bounds.
        bake_deletion_index_trigger: None,
    }
}

fn ignored_targets_warning(
    catalog_name: Option<&str>,
    adaptive_tuning: AdaptiveTuning,
    runtime_params: &HashMap<String, String>,
) -> Option<String> {
    (!adaptive_tuning.is_enabled() && spicepod::component::runtime::tuning_targets_set(runtime_params))
        .then(|| {
            format!(
                "`runtime.params.target_*` is set but `runtime.adaptive_tuning` is `disabled`, so catalog '{}' ignores the targets. Set `runtime.adaptive_tuning` to `enabled` to enable target-seeking. See: https://spiceai.org/docs/reference/spicepod/runtime",
                catalog_name.unwrap_or_default()
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn parse_provider_config_reads_unprefixed_catalog_params() {
        let params: HashMap<String, String> = [
            ("data_dir", "/tmp/cayenne-data"),
            ("upload_concurrency", "0"),
            ("write_concurrency", "8"),
            ("inline_max_rows", "0"),
            ("inline_flush_max_bytes", "2097152"),
            ("pk_conflict_detection", "none"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let config = parse_provider_config(
            &crate::CayenneAccelerator::default(),
            &params,
            Some("warehouse"),
            AdaptiveTuning::Disabled,
            &HashMap::new(),
        )
        .await;

        // Carried for diagnostics only — the storage paths stay keyed on the constant, so
        // a rename must not relocate anybody's data.
        assert_eq!(config.catalog_name.as_deref(), Some("warehouse"));
        assert_eq!(config.data_dir.as_deref(), Some("/tmp/cayenne-data"));
        assert_eq!(config.upload_concurrency, Some(1));
        assert_eq!(config.write_concurrency, Some(8));
        assert_eq!(config.inline_max_rows, Some(0));
        assert_eq!(config.inline_flush_max_bytes, Some(2_097_152));
        assert_eq!(
            config.pk_conflict_detection,
            Some(cayenne::metadata::PkConflictDetection::None)
        );
    }

    fn targets_warning(
        adaptive_tuning: AdaptiveTuning,
        runtime_params: &[(&str, &str)],
    ) -> Option<String> {
        let runtime_params: HashMap<String, String> = runtime_params
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        ignored_targets_warning(Some("warehouse"), adaptive_tuning, &runtime_params)
    }

    #[test]
    fn targets_without_adaptive_tuning_are_reported() {
        let warning = targets_warning(AdaptiveTuning::Disabled, &[("target_freshness", "5s")])
            .expect("targets set while adaptive tuning is disabled must be reported");
        assert_eq!(
            warning,
            "`runtime.params.target_*` is set but `runtime.adaptive_tuning` is `disabled`, so catalog 'warehouse' ignores the targets. Set `runtime.adaptive_tuning` to `enabled` to enable target-seeking. See: https://spiceai.org/docs/reference/spicepod/runtime"
        );
        assert_eq!(
            targets_warning(AdaptiveTuning::Enabled, &[("target_freshness", "5s")]),
            None
        );
        assert_eq!(targets_warning(AdaptiveTuning::Disabled, &[]), None);
        // `runtime.adaptive_tuning` is not the switch.
        assert!(
            targets_warning(
                AdaptiveTuning::Disabled,
                &[("adaptive_tuning", "enabled"), ("target_freshness", "5s")]
            )
            .is_some()
        );
    }
}
