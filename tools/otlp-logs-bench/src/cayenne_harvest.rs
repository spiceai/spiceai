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

//! Direct read-only harvesting from an object-native Cayenne (`cayenne_vnext`) state location.
//!
//! Opens the catalog in [`cayenne::metastore::object_native::Access::Replica`] mode so no writer
//! lease is taken and no object is written, scans the target `otel_logs` table in chronological
//! time-bounded windows with min/max file pruning, filters synthetic replay/probe records, and
//! writes scrubbed `.otlp.zst` corpus chunks with durable per-window watermarks.

#[cfg(not(feature = "cayenne"))]
use crate::corpus::ChunkWriter;
#[cfg(not(feature = "cayenne"))]
use anyhow::Result;
#[cfg(not(feature = "cayenne"))]
use std::path::Path;

/// Default `log.source` values excluded when harvesting from a live Cayenne logs sink.
pub const DEFAULT_EXCLUDE_LOG_SOURCES: &[&str] = &["cloud_replay", "freshness_probe"];

/// Configuration for direct object-native Cayenne harvesting (`--sources cayenne-vnext`).
#[derive(Debug, Clone)]
#[cfg_attr(
    not(feature = "cayenne"),
    expect(
        dead_code,
        reason = "options fields are read when compiled with --features cayenne"
    )
)]
pub struct CayenneHarvestOptions {
    /// Object-native Cayenne `runtime.state.location` (`s3://<bucket>/<prefix>`, `file:///path`, or local path).
    pub state_location: String,
    /// Dataset name inside the Cayenne catalog (typically `otel_logs`).
    pub dataset: String,
    /// Optional S3-compatible endpoint URL (e.g. `http://rustfs.spiceai-testing:9000`).
    pub s3_endpoint: Option<String>,
    /// AWS region used for `s3://` state locations.
    pub s3_region: String,
    /// `log.source` values to skip (e.g. `cloud_replay`, `freshness_probe`).
    pub exclude_sources: Vec<String>,
    /// When set, keep only rows whose `log.source` equals this value.
    pub include_source: Option<String>,
    /// Chronological scan window width in minutes.
    pub window_minutes: u64,
    /// Safety lag behind `Utc::now()` in seconds so late-arriving rows are not skipped past the watermark.
    pub safety_lag_seconds: u64,
}

#[cfg(not(feature = "cayenne"))]
pub async fn harvest_cayenne_vnext(
    _out_dir: &Path,
    _opts: &CayenneHarvestOptions,
    _budget_bytes: u64,
    _writer: &mut ChunkWriter,
) -> Result<()> {
    anyhow::bail!(
        "Source 'cayenne-vnext' requires compiling otlp-logs-bench with `--features cayenne` \
         (e.g. `cargo run --release -p otlp-logs-bench --features cayenne -- corpus harvest ...`)"
    );
}

#[cfg(feature = "cayenne")]
mod imp {
    use super::CayenneHarvestOptions;
    use crate::corpus::{ChunkWriter, HarvestRecord, deterministic_trace_id};
    use crate::harvest::{load_json_or_default, save_json_atomic};
    use anyhow::{Context, Result};
    use arrow::array::{
        Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, StringArray,
        StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
        UInt64Array,
    };
    use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use cayenne::metadata::ObjectStoreConfig;
    use cayenne::metastore::object_native::{Access, NativeCatalogConfig, ObjectNativeCatalog};
    use cayenne::{CayenneTableProviderBuilder, MetadataCatalog};
    use datafusion::datasource::TableProvider;
    use datafusion::functions_aggregate::expr_fn::{max, min};
    use datafusion::prelude::{Expr, SessionContext, col, ident, lit};
    use datafusion::scalar::ScalarValue;
    use futures::TryStreamExt;
    use object_store::aws::AmazonS3Builder;
    use object_store::local::LocalFileSystem;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt};
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use url::Url;

    #[derive(Debug, Default, Serialize, Deserialize)]
    struct CayenneVnextWatermark {
        /// Exclusive upper timestamp bound (Unix nanoseconds) of the last durably flushed window,
        /// keyed by `<scrubbed_state_location>::<dataset>`.
        last_timestamp_ns: BTreeMap<String, i64>,
    }

    struct ResolvedLocation {
        store: Arc<dyn ObjectStore>,
        catalog_prefix: ObjectPath,
        location_v1: String,
        root_url: String,
        scrubbed_location: String,
    }

    pub async fn harvest_cayenne_vnext(
        out_dir: &Path,
        opts: &CayenneHarvestOptions,
        budget_bytes: u64,
        writer: &mut ChunkWriter,
    ) -> Result<()> {
        let resolved = resolve_state_location(opts, writer)?;
        harvest_cayenne_with_location(out_dir, opts, &resolved, budget_bytes, writer).await
    }

    async fn harvest_cayenne_with_location(
        out_dir: &Path,
        opts: &CayenneHarvestOptions,
        loc: &ResolvedLocation,
        budget_bytes: u64,
        writer: &mut ChunkWriter,
    ) -> Result<()> {
        validate_dataset_name(&opts.dataset)?;

        // Guard before opening: `open_or_create_at_with_config` creates an empty catalog if `head` is missing.
        let head_path = loc.catalog_prefix.clone().join("head");
        loc.store.head(&head_path).await.map_err(|err| {
            anyhow::anyhow!(
                "No object-native Cayenne catalog found at '{}' (expected '{}'): {err}",
                loc.scrubbed_location,
                head_path
            )
        })?;

        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&loc.store),
            loc.catalog_prefix.clone(),
            &loc.location_v1,
            NativeCatalogConfig {
                access: Access::Replica,
                ..NativeCatalogConfig::default()
            },
        )
        .await
        .with_context(|| {
            format!(
                "Failed to open object-native Cayenne catalog at '{}' in read-only replica mode",
                loc.scrubbed_location
            )
        })?
        .with_data_store(Arc::clone(&loc.store));
        catalog
            .init()
            .await
            .context("Failed to initialize Cayenne replica catalog")?;

        let table_meta = catalog
            .get_table(&opts.dataset)
            .await
            .with_context(|| format!("Dataset '{}' not found in Cayenne catalog", opts.dataset))?;
        let data_url =
            resolve_table_data_url(&table_meta.path, &loc.root_url, catalog.datasets_prefix())?;

        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&data_url, Arc::clone(&loc.store));

        let catalog_arc: Arc<dyn MetadataCatalog> = Arc::new(catalog);
        let provider = CayenneTableProviderBuilder::new(catalog_arc, ctx.runtime_env())
            .with_object_store(ObjectStoreConfig {
                url: data_url,
                store: Arc::clone(&loc.store),
            })
            .open(&opts.dataset)
            .await
            .with_context(|| format!("Failed to open Cayenne dataset '{}'", opts.dataset))?;

        let schema = provider.schema();
        let (ts_unit, ts_tz) = timestamp_column_type(&schema)?;
        let projection = build_projection(&schema);

        ctx.register_table(&opts.dataset, Arc::new(provider))
            .with_context(|| format!("Failed to register '{}' in DataFusion", opts.dataset))?;

        let wm_path = out_dir
            .join("manifest")
            .join("watermarks")
            .join("cayenne_vnext.json");
        let mut wm: CayenneVnextWatermark = load_json_or_default(&wm_path);
        let wm_key = format!("{}::{}", loc.scrubbed_location, opts.dataset);
        let prev_watermark_ns = wm.last_timestamp_ns.get(&wm_key).copied();

        let Some((min_ts_ns, max_ts_ns)) = query_timestamp_bounds(
            &ctx,
            &opts.dataset,
            prev_watermark_ns,
            ts_unit,
            ts_tz.as_ref(),
        )
        .await?
        else {
            eprintln!(
                "[harvest:cayenne-vnext] No new rows in '{}' at {}",
                opts.dataset, loc.scrubbed_location
            );
            return Ok(());
        };

        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
        let lag_ns = i64::try_from(opts.safety_lag_seconds)
            .unwrap_or(i64::MAX / 1_000_000_000)
            .saturating_mul(1_000_000_000);
        let safe_now_ns = now_ns.saturating_sub(lag_ns);
        let upper_bound_ns = max_ts_ns.saturating_add(1).min(safe_now_ns);
        let start_ns = prev_watermark_ns.map_or(min_ts_ns, |wm_ns| wm_ns.max(min_ts_ns));

        if start_ns >= upper_bound_ns {
            eprintln!(
                "[harvest:cayenne-vnext] Caught up on '{}' at {} (latest row within {}s safety lag)",
                opts.dataset, loc.scrubbed_location, opts.safety_lag_seconds
            );
            return Ok(());
        }

        let window_ns = i64::try_from(opts.window_minutes.max(1))
            .unwrap_or(10)
            .saturating_mul(60)
            .saturating_mul(1_000_000_000);

        let mut cursor_ns = start_ns;
        let mut seq = 0u64;
        let mut total_scanned = 0u64;
        let mut total_kept = 0u64;
        let mut total_filtered = 0u64;
        let mut windows_completed = 0u64;

        while cursor_ns < upper_bound_ns {
            // Check soft budget between completed windows so watermarks never split a window.
            if budget_bytes > 0 && writer.total_raw_bytes() >= budget_bytes {
                break;
            }
            let window_end_ns = cursor_ns.saturating_add(window_ns).min(upper_bound_ns);

            let df = ctx
                .table(&opts.dataset)
                .await?
                .filter(
                    col("timestamp")
                        .gt_eq(timestamp_scalar_lit(cursor_ns, ts_unit, ts_tz.as_ref()))
                        .and(col("timestamp").lt(timestamp_scalar_lit(
                            window_end_ns,
                            ts_unit,
                            ts_tz.as_ref(),
                        ))),
                )?
                .select(projection.exprs.clone())?;

            let mut stream = df.execute_stream().await?;
            let mut window_kept = 0u64;
            while let Some(batch) = stream.try_next().await? {
                let stats = process_batch(&batch, &projection, opts, &mut seq, writer)?;
                total_scanned += stats.scanned;
                total_kept += stats.kept;
                total_filtered += stats.filtered;
                window_kept += stats.kept;
            }

            if window_kept > 0 {
                writer.flush_durable()?;
            }
            wm.last_timestamp_ns.insert(wm_key.clone(), window_end_ns);
            save_json_atomic(&wm_path, &wm)?;

            windows_completed += 1;
            cursor_ns = window_end_ns;
        }

        #[expect(clippy::cast_precision_loss, reason = "display stats fit in f64")]
        let mib = writer.total_raw_bytes() as f64 / (1024.0 * 1024.0);
        eprintln!(
            "[harvest:cayenne-vnext] {} ({} windows): scanned={total_scanned} kept={total_kept} filtered={total_filtered} ({mib:.1} MiB raw)",
            opts.dataset, windows_completed
        );
        Ok(())
    }

    struct ProjectedColumns {
        exprs: Vec<Expr>,
        timestamp_idx: usize,
        severity_number_idx: Option<usize>,
        severity_text_idx: Option<usize>,
        body_idx: Option<usize>,
        attributes_idx: Option<usize>,
        trace_id_idx: Option<usize>,
        span_id_idx: Option<usize>,
        event_name_idx: Option<usize>,
        service_name_idx: Option<usize>,
        resource_attributes_idx: Option<usize>,
    }

    fn build_projection(schema: &SchemaRef) -> ProjectedColumns {
        let mut exprs = Vec::with_capacity(10);
        let mut push_if_present = |name: &str| -> Option<usize> {
            if schema.index_of(name).is_ok() {
                let idx = exprs.len();
                exprs.push(ident(name));
                Some(idx)
            } else {
                None
            }
        };

        let timestamp_idx = push_if_present("timestamp").unwrap_or(0);
        let severity_number_idx = push_if_present("severity_number");
        let severity_text_idx = push_if_present("severity_text");
        let body_idx = push_if_present("body");
        let attributes_idx = push_if_present("attributes");
        let trace_id_idx = push_if_present("trace_id");
        let span_id_idx = push_if_present("span_id");
        let event_name_idx = push_if_present("event_name");
        let service_name_idx = push_if_present("service_name");
        let resource_attributes_idx = push_if_present("resource_attributes");

        ProjectedColumns {
            exprs,
            timestamp_idx,
            severity_number_idx,
            severity_text_idx,
            body_idx,
            attributes_idx,
            trace_id_idx,
            span_id_idx,
            event_name_idx,
            service_name_idx,
            resource_attributes_idx,
        }
    }

    struct BatchStats {
        scanned: u64,
        kept: u64,
        filtered: u64,
    }

    fn process_batch(
        batch: &RecordBatch,
        proj: &ProjectedColumns,
        opts: &CayenneHarvestOptions,
        seq: &mut u64,
        writer: &mut ChunkWriter,
    ) -> Result<BatchStats> {
        let num_rows = batch.num_rows();
        let ts_col = batch.column(proj.timestamp_idx).as_ref();
        let sev_num_col = proj.severity_number_idx.map(|i| batch.column(i).as_ref());
        let sev_text_col = proj.severity_text_idx.map(|i| batch.column(i).as_ref());
        let body_col = proj.body_idx.map(|i| batch.column(i).as_ref());
        let attrs_col = proj.attributes_idx.map(|i| batch.column(i).as_ref());
        let trace_col = proj.trace_id_idx.map(|i| batch.column(i).as_ref());
        let span_col = proj.span_id_idx.map(|i| batch.column(i).as_ref());
        let event_col = proj.event_name_idx.map(|i| batch.column(i).as_ref());
        let svc_col = proj.service_name_idx.map(|i| batch.column(i).as_ref());
        let res_attrs_col = proj
            .resource_attributes_idx
            .map(|i| batch.column(i).as_ref());

        let mut kept = 0u64;
        let mut filtered = 0u64;

        for row in 0..num_rows {
            let raw_res_attrs = res_attrs_col.and_then(|c| get_str_value(c, row));
            let raw_attrs = attrs_col.and_then(|c| get_str_value(c, row));

            let (res_attrs, res_log_source, res_service_name) =
                unpack_json_attributes(raw_res_attrs, "source.resource_attributes");
            let (attrs, attr_log_source, _) =
                unpack_json_attributes(raw_attrs, "source.attributes");

            let log_source = res_log_source.as_deref().or(attr_log_source.as_deref());
            if !should_keep_log_source(log_source, opts) {
                filtered += 1;
                continue;
            }

            let ts_ns_i64 = get_timestamp_ns(ts_col, row).unwrap_or(0);
            let ts_ns = u64::try_from(ts_ns_i64).unwrap_or(0);

            let body = body_col
                .and_then(|c| get_str_value(c, row))
                .unwrap_or("")
                .to_string();
            let sev_num = sev_num_col.and_then(|c| get_i32_value(c, row)).unwrap_or(9);
            let sev_text = sev_text_col
                .and_then(|c| get_str_value(c, row))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| severity_text_from_number(sev_num))
                .to_string();
            let service_name = svc_col
                .and_then(|c| get_str_value(c, row))
                .filter(|s| !s.is_empty())
                .or(res_service_name.as_deref().filter(|s| !s.is_empty()))
                .unwrap_or("cayenne-vnext")
                .to_string();
            let event_name = event_col
                .and_then(|c| get_str_value(c, row))
                .unwrap_or("")
                .to_string();

            *seq += 1;
            let trace_id = trace_col
                .and_then(|c| get_str_value(c, row))
                .and_then(|h| hex::decode(h).ok())
                .filter(|b| b.len() == 16)
                .unwrap_or_else(|| deterministic_trace_id("cayenne_vnext", ts_ns, *seq));
            let span_id = span_col
                .and_then(|c| get_str_value(c, row))
                .and_then(|h| hex::decode(h).ok())
                .filter(|b| b.len() == 8)
                .unwrap_or_else(|| seq.to_be_bytes().to_vec());

            writer.push(HarvestRecord {
                service_name,
                resource_attrs: res_attrs,
                timestamp_ns: ts_ns,
                severity_number: sev_num,
                severity_text: sev_text,
                body,
                attributes: attrs,
                trace_id,
                span_id,
                event_name,
            })?;
            kept += 1;
        }

        Ok(BatchStats {
            scanned: num_rows as u64,
            kept,
            filtered,
        })
    }

    fn should_keep_log_source(log_source: Option<&str>, opts: &CayenneHarvestOptions) -> bool {
        if let Some(ref required) = opts.include_source {
            return log_source == Some(required.as_str());
        }
        if let Some(src) = log_source
            && opts.exclude_sources.iter().any(|ex| ex == src)
        {
            return false;
        }
        true
    }

    /// Parses a JSON object attribute column into `(key, value)` pairs, extracting `log.source`
    /// (for include/exclude filtering and stripped so replay can stamp its own `log.source`) and
    /// `service.name` (as fallback when the `service_name` column is null).
    fn unpack_json_attributes(
        raw: Option<&str>,
        fallback_key: &str,
    ) -> (Vec<(String, String)>, Option<String>, Option<String>) {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty() && *s != "{}") else {
            return (Vec::new(), None, None);
        };
        let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(text)
        else {
            return (
                vec![(fallback_key.to_string(), text.to_string())],
                None,
                None,
            );
        };

        let mut attrs = Vec::with_capacity(map.len());
        let mut log_source = None;
        let mut service_name = None;
        for (k, v) in map {
            let val_str = match v {
                serde_json::Value::Null => continue,
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            };
            if k == "log.source" {
                log_source = Some(val_str);
                continue;
            }
            if k == "service.name" {
                service_name = Some(val_str);
                continue;
            }
            attrs.push((k, val_str));
        }
        (attrs, log_source, service_name)
    }

    fn resolve_state_location(
        opts: &CayenneHarvestOptions,
        writer: &ChunkWriter,
    ) -> Result<ResolvedLocation> {
        let trimmed = opts.state_location.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            anyhow::bail!("--cayenne-state-location must not be empty");
        }

        if trimmed.starts_with("s3://") {
            let url = Url::parse(trimmed).with_context(|| {
                format!("Invalid S3 URL '{}'", writer.scrubber().scrub(trimmed))
            })?;
            let bucket = url
                .host_str()
                .filter(|h| !h.is_empty())
                .context("S3 state location is missing a bucket name")?;
            let state_prefix = ObjectPath::from_url_path(url.path())
                .with_context(|| format!("Invalid S3 path '{}'", url.path()))?;
            let catalog_prefix = if state_prefix.as_ref().is_empty() {
                ObjectPath::from("cayenne/v1/catalog")
            } else {
                state_prefix.join("cayenne").join("v1").join("catalog")
            };
            let store = build_s3_store(&url, opts)?;
            let scrubbed_location = writer.scrubber().scrub(trimmed);
            Ok(ResolvedLocation {
                store,
                catalog_prefix,
                location_v1: format!("{trimmed}/cayenne/v1"),
                root_url: format!("s3://{bucket}"),
                scrubbed_location,
            })
        } else {
            let local_path = resolve_local_path(trimmed)?;
            if !local_path.is_dir() {
                anyhow::bail!(
                    "Cayenne local state location '{}' does not exist or is not a directory",
                    local_path.display()
                );
            }
            let canonical = local_path.canonicalize().unwrap_or(local_path);
            let file_url = Url::from_file_path(&canonical).map_err(|()| {
                anyhow::anyhow!(
                    "Failed to convert local path '{}' to file:// URL",
                    canonical.display()
                )
            })?;
            let state_prefix = ObjectPath::from_absolute_path(&canonical).with_context(|| {
                format!(
                    "Failed to map local path '{}' to object path",
                    canonical.display()
                )
            })?;
            let catalog_prefix = state_prefix.join("cayenne").join("v1").join("catalog");
            let file_url_str = file_url.as_str().trim_end_matches('/');
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            Ok(ResolvedLocation {
                store,
                catalog_prefix,
                location_v1: format!("{file_url_str}/cayenne/v1"),
                root_url: "file://".to_string(),
                scrubbed_location: writer.scrubber().scrub(file_url_str),
            })
        }
    }

    fn resolve_local_path(raw: &str) -> Result<PathBuf> {
        if raw.starts_with("file://") {
            let url = Url::parse(raw)
                .with_context(|| format!("Invalid file:// state location '{raw}'"))?;
            return url
                .to_file_path()
                .map_err(|()| anyhow::anyhow!("Invalid file:// state location '{raw}'"));
        }
        if raw.contains("://") {
            anyhow::bail!(
                "Unsupported state location scheme in '{raw}'. Supported: s3://, file://, or local directory path"
            );
        }
        let path = PathBuf::from(raw);
        if path.is_absolute() {
            Ok(path)
        } else {
            Ok(std::env::current_dir()?.join(path))
        }
    }

    fn build_s3_store(url: &Url, opts: &CayenneHarvestOptions) -> Result<Arc<dyn ObjectStore>> {
        let bucket = url
            .host_str()
            .filter(|h| !h.is_empty())
            .context("Cayenne S3 state location is missing a bucket name")?;
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
        if !opts.s3_region.is_empty() {
            builder = builder.with_region(&opts.s3_region);
        }

        let endpoint = opts
            .s3_endpoint
            .clone()
            .or_else(|| env_non_empty("CAYENNE_S3_ENDPOINT"))
            .or_else(|| env_non_empty("AWS_ENDPOINT_URL"));
        if let Some(ep) = endpoint {
            let allow_http = ep.starts_with("http://");
            builder = builder
                .with_endpoint(ep)
                .with_virtual_hosted_style_request(false);
            if allow_http {
                builder = builder.with_allow_http(true);
            }
        }

        if let Some(key) = env_non_empty("CAYENNE_S3_ACCESS_KEY")
            .or_else(|| env_non_empty("CAYENNE_S3_KEY"))
            .or_else(|| env_non_empty("RUSTFS_S3_KEY"))
        {
            builder = builder.with_access_key_id(key);
        }
        if let Some(secret) = env_non_empty("CAYENNE_S3_SECRET_KEY")
            .or_else(|| env_non_empty("CAYENNE_S3_SECRET"))
            .or_else(|| env_non_empty("RUSTFS_S3_SECRET"))
        {
            builder = builder.with_secret_access_key(secret);
        }

        let store = builder
            .build()
            .with_context(|| format!("Failed to build S3 object store for bucket '{bucket}'"))?;
        Ok(Arc::new(store))
    }

    fn resolve_table_data_url(
        table_path: &str,
        root_url: &str,
        datasets_prefix: &ObjectPath,
    ) -> Result<Url> {
        if let Ok(url) = Url::parse(table_path) {
            return Ok(url);
        }
        let fallback = format!(
            "{}/{}",
            root_url.trim_end_matches('/'),
            datasets_prefix.as_ref().trim_start_matches('/')
        );
        Url::parse(&fallback)
            .with_context(|| format!("Failed to construct Cayenne data URL '{fallback}'"))
    }

    fn validate_dataset_name(name: &str) -> Result<()> {
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        {
            anyhow::bail!(
                "Invalid Cayenne dataset name '{name}': expected non-empty ASCII alphanumeric, '_', or '-'"
            );
        }
        Ok(())
    }

    fn timestamp_column_type(schema: &SchemaRef) -> Result<(TimeUnit, Option<Arc<str>>)> {
        let field = schema
            .field_with_name("timestamp")
            .context("Cayenne dataset schema is missing required 'timestamp' column")?;
        match field.data_type() {
            DataType::Timestamp(unit, tz) => Ok((*unit, tz.clone())),
            other => anyhow::bail!(
                "Cayenne dataset 'timestamp' column has unsupported type {other:?}; expected Timestamp"
            ),
        }
    }

    fn timestamp_scalar_lit(ns: i64, unit: TimeUnit, tz: Option<&Arc<str>>) -> Expr {
        let tz = tz.cloned();
        let scalar = match unit {
            TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(ns), tz),
            TimeUnit::Microsecond => {
                ScalarValue::TimestampMicrosecond(Some(ns.div_euclid(1_000)), tz)
            }
            TimeUnit::Millisecond => {
                ScalarValue::TimestampMillisecond(Some(ns.div_euclid(1_000_000)), tz)
            }
            TimeUnit::Second => {
                ScalarValue::TimestampSecond(Some(ns.div_euclid(1_000_000_000)), tz)
            }
        };
        lit(scalar)
    }

    async fn query_timestamp_bounds(
        ctx: &SessionContext,
        dataset: &str,
        resume_from_ns: Option<i64>,
        ts_unit: TimeUnit,
        ts_tz: Option<&Arc<str>>,
    ) -> Result<Option<(i64, i64)>> {
        let mut df = ctx.table(dataset).await?;
        if let Some(start_ns) = resume_from_ns {
            df =
                df.filter(col("timestamp").gt_eq(timestamp_scalar_lit(start_ns, ts_unit, ts_tz)))?;
        }
        let batches = df
            .aggregate(
                vec![],
                vec![
                    min(col("timestamp")).alias("min_ts"),
                    max(col("timestamp")).alias("max_ts"),
                ],
            )?
            .collect()
            .await?;

        let mut min_ns: Option<i64> = None;
        let mut max_ns: Option<i64> = None;
        for batch in &batches {
            if batch.num_rows() == 0 {
                continue;
            }
            if let Some(v) = get_timestamp_ns(batch.column(0).as_ref(), 0) {
                min_ns = Some(min_ns.map_or(v, |prev| prev.min(v)));
            }
            if let Some(v) = get_timestamp_ns(batch.column(1).as_ref(), 0) {
                max_ns = Some(max_ns.map_or(v, |prev| prev.max(v)));
            }
        }
        Ok(min_ns.zip(max_ns))
    }

    fn env_non_empty(name: &str) -> Option<String> {
        std::env::var(name)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    fn get_str_value(col: &dyn Array, row: usize) -> Option<&str> {
        if col.is_null(row) {
            return None;
        }
        if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
            Some(a.value(row))
        } else if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
            Some(a.value(row))
        } else if let Some(a) = col.as_any().downcast_ref::<LargeStringArray>() {
            Some(a.value(row))
        } else {
            None
        }
    }

    fn get_timestamp_ns(col: &dyn Array, row: usize) -> Option<i64> {
        if col.is_null(row) {
            return None;
        }
        if let Some(a) = col.as_any().downcast_ref::<TimestampNanosecondArray>() {
            Some(a.value(row))
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
            a.value(row).checked_mul(1_000)
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
            a.value(row).checked_mul(1_000_000)
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampSecondArray>() {
            a.value(row).checked_mul(1_000_000_000)
        } else {
            None
        }
    }

    fn get_i32_value(col: &dyn Array, row: usize) -> Option<i32> {
        if col.is_null(row) {
            return None;
        }
        if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
            Some(a.value(row))
        } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
            i32::try_from(a.value(row)).ok()
        } else if let Some(a) = col.as_any().downcast_ref::<Int16Array>() {
            Some(i32::from(a.value(row)))
        } else if let Some(a) = col.as_any().downcast_ref::<Int8Array>() {
            Some(i32::from(a.value(row)))
        } else if let Some(a) = col.as_any().downcast_ref::<UInt32Array>() {
            i32::try_from(a.value(row)).ok()
        } else if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
            i32::try_from(a.value(row)).ok()
        } else if let Some(a) = col.as_any().downcast_ref::<UInt16Array>() {
            Some(i32::from(a.value(row)))
        } else {
            col.as_any()
                .downcast_ref::<UInt8Array>()
                .map(|a| i32::from(a.value(row)))
        }
    }

    fn severity_text_from_number(num: i32) -> &'static str {
        match num {
            1..=4 => "TRACE",
            5..=8 => "DEBUG",
            13..=16 => "WARN",
            17..=20 => "ERROR",
            21..=24 => "FATAL",
            _ => "INFO",
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::corpus::read_chunk_manifest;
        use arrow::array::{Int32Array, StringArray, TimestampNanosecondArray, UInt32Array};
        use arrow::datatypes::{Field, Schema};
        use cayenne::metadata::{CreateTableOptions, VortexConfig};
        use cayenne::metastore::object_native::new_dataset_folder;
        use object_store::memory::InMemory;
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use prost::Message;

        fn otel_logs_schema() -> SchemaRef {
            let ts = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
            Arc::new(Schema::new(vec![
                Field::new("timestamp", ts.clone(), false),
                Field::new("observed_timestamp", ts, true),
                Field::new("severity_number", DataType::Int32, true),
                Field::new("severity_text", DataType::Utf8, true),
                Field::new("body", DataType::Utf8, true),
                Field::new("attributes", DataType::Utf8, true),
                Field::new("trace_id", DataType::Utf8, true),
                Field::new("span_id", DataType::Utf8, true),
                Field::new("flags", DataType::UInt32, true),
                Field::new("event_name", DataType::Utf8, true),
                Field::new("service_name", DataType::Utf8, true),
                Field::new("resource_attributes", DataType::Utf8, true),
            ]))
        }

        struct TestLogRow<'a> {
            ts_ns: i64,
            severity_number: i32,
            severity_text: &'a str,
            body: &'a str,
            attributes: &'a str,
            trace_id: &'a str,
            span_id: &'a str,
            service_name: &'a str,
            resource_attributes: &'a str,
        }

        fn build_logs_batch(rows: &[TestLogRow<'_>]) -> Result<RecordBatch> {
            let schema = otel_logs_schema();
            let ts: Vec<i64> = rows.iter().map(|r| r.ts_ns).collect();
            let obs: Vec<Option<i64>> = rows.iter().map(|r| Some(r.ts_ns)).collect();
            let sev_num: Vec<Option<i32>> = rows.iter().map(|r| Some(r.severity_number)).collect();
            let sev_text: Vec<Option<&str>> = rows.iter().map(|r| Some(r.severity_text)).collect();
            let body: Vec<Option<&str>> = rows.iter().map(|r| Some(r.body)).collect();
            let attrs: Vec<Option<&str>> = rows.iter().map(|r| Some(r.attributes)).collect();
            let trace_id: Vec<Option<&str>> = rows.iter().map(|r| Some(r.trace_id)).collect();
            let span_id: Vec<Option<&str>> = rows.iter().map(|r| Some(r.span_id)).collect();
            let flags: Vec<Option<u32>> = vec![Some(0); rows.len()];
            let event_name: Vec<Option<&str>> = vec![Some(""); rows.len()];
            let svc: Vec<Option<&str>> = rows.iter().map(|r| Some(r.service_name)).collect();
            let res_attrs: Vec<Option<&str>> =
                rows.iter().map(|r| Some(r.resource_attributes)).collect();

            Ok(RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(TimestampNanosecondArray::from(ts).with_timezone("UTC")),
                    Arc::new(TimestampNanosecondArray::from(obs).with_timezone("UTC")),
                    Arc::new(Int32Array::from(sev_num)),
                    Arc::new(StringArray::from(sev_text)),
                    Arc::new(StringArray::from(body)),
                    Arc::new(StringArray::from(attrs)),
                    Arc::new(StringArray::from(trace_id)),
                    Arc::new(StringArray::from(span_id)),
                    Arc::new(UInt32Array::from(flags)),
                    Arc::new(StringArray::from(event_name)),
                    Arc::new(StringArray::from(svc)),
                    Arc::new(StringArray::from(res_attrs)),
                ],
            )?)
        }

        async fn list_store_snapshot(
            store: &Arc<dyn ObjectStore>,
        ) -> Result<Vec<(String, u64, Option<String>)>> {
            let mut items: Vec<_> = store
                .list(None)
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .map(|m| (m.location.to_string(), m.size, m.e_tag))
                .collect();
            items.sort();
            Ok(items)
        }

        fn decode_corpus_chunks(corpus_dir: &Path) -> Result<Vec<ExportLogsServiceRequest>> {
            let entries = read_chunk_manifest(corpus_dir)?;
            let mut reqs = Vec::new();
            for entry in entries {
                let compressed = std::fs::read(corpus_dir.join(&entry.path))?;
                let raw = zstd::stream::decode_all(compressed.as_slice())?;
                let mut pos = 0usize;
                while pos + 4 <= raw.len() {
                    let len = u32::from_le_bytes(
                        raw[pos..pos + 4]
                            .try_into()
                            .context("frame length header")?,
                    ) as usize;
                    pos += 4;
                    reqs.push(ExportLogsServiceRequest::decode(&raw[pos..pos + len])?);
                    pos += len;
                }
            }
            Ok(reqs)
        }

        /// Copies every object from an in-memory store rooted at absolute path keys to the real filesystem.
        async fn sync_in_memory_to_disk(store: &Arc<dyn ObjectStore>) -> Result<()> {
            let metas: Vec<_> = store.list(None).try_collect().await?;
            for meta in metas {
                let bytes = store.get(&meta.location).await?.bytes().await?;
                let dest = PathBuf::from(format!("/{}", meta.location.as_ref()));
                if let Some(parent) = dest.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&dest, &bytes)?;
            }
            Ok(())
        }

        #[tokio::test]
        async fn harvest_cayenne_vnext_filters_scrubs_and_advances_watermark_read_only()
        -> Result<()> {
            let tmp = tempfile::tempdir()?;
            let state_dir = tmp.path().join("state");
            std::fs::create_dir_all(&state_dir)?;
            let state_canonical = state_dir.canonicalize()?;
            let state_prefix = ObjectPath::from_absolute_path(&state_canonical)?;
            let catalog_prefix = state_prefix.join("cayenne").join("v1").join("catalog");
            let file_url =
                Url::from_file_path(&state_canonical).map_err(|()| anyhow::anyhow!("file url"))?;
            let location_v1 = format!("{}/cayenne/v1", file_url.as_str().trim_end_matches('/'));

            // Seed a real object-native Cayenne `otel_logs` table with Vortex files.
            let mem_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let writer_catalog = ObjectNativeCatalog::open_or_create_at_with_config(
                Arc::clone(&mem_store),
                catalog_prefix.clone(),
                &location_v1,
                NativeCatalogConfig {
                    access: Access::Writer,
                    ..NativeCatalogConfig::default()
                },
            )
            .await?
            .with_data_store(Arc::clone(&mem_store));
            writer_catalog.init().await?;

            let data_url_str = format!(
                "file:///{}/{}/data",
                writer_catalog
                    .datasets_prefix()
                    .as_ref()
                    .trim_start_matches('/'),
                new_dataset_folder("otel_logs")
            );
            let data_url = Url::parse(&data_url_str)?;
            let writer_ctx = SessionContext::new();
            writer_ctx
                .runtime_env()
                .register_object_store(&data_url, Arc::clone(&mem_store));
            let writer_catalog_arc: Arc<dyn MetadataCatalog> = Arc::new(writer_catalog);
            let table = Arc::new(
                CayenneTableProviderBuilder::new(writer_catalog_arc, writer_ctx.runtime_env())
                    .with_object_store(ObjectStoreConfig {
                        url: data_url,
                        store: Arc::clone(&mem_store),
                    })
                    .create(CreateTableOptions {
                        table_name: "otel_logs".to_string(),
                        schema: otel_logs_schema(),
                        primary_key: Vec::new(),
                        on_conflict: None,
                        base_path: data_url_str,
                        partition_column: None,
                        vortex_config: VortexConfig {
                            inline_max_rows: 0,
                            inline_max_bytes: 0,
                            ..VortexConfig::default()
                        },
                    })
                    .await?,
            );
            writer_ctx.register_table("otel_logs", Arc::clone(&table) as Arc<dyn TableProvider>)?;

            let base_ts: i64 = 1_765_000_000_000_000_000;
            let trace_hex = "0123456789abcdef0123456789abcdef";
            let span_hex = "fedcba9876543210";
            let batch1 = build_logs_batch(&[
                TestLogRow {
                    ts_ns: base_ts,
                    severity_number: 17,
                    severity_text: "ERROR",
                    body: "auth failed with token ghp_1234567890abcdefghij1234567890",
                    attributes: r#"{"k8s.pod.name":"spiced-0","log.source":"live_cluster"}"#,
                    trace_id: trace_hex,
                    span_id: span_hex,
                    service_name: "spiced",
                    resource_attributes: r#"{"service.name":"spiced","k8s.namespace":"spiceai-testing","log.source":"live_cluster"}"#,
                },
                TestLogRow {
                    ts_ns: base_ts + 1_000_000_000,
                    severity_number: 9,
                    severity_text: "INFO",
                    body: "replayed synthetic line",
                    attributes: r#"{"log.source":"cloud_replay"}"#,
                    trace_id: "",
                    span_id: "",
                    service_name: "replay-svc",
                    resource_attributes: r#"{"log.source":"cloud_replay"}"#,
                },
                TestLogRow {
                    ts_ns: base_ts + 2_000_000_000,
                    severity_number: 9,
                    severity_text: "INFO",
                    body: "probe ping",
                    attributes: r#"{"log.source":"freshness_probe"}"#,
                    trace_id: "",
                    span_id: "",
                    service_name: "probe-svc",
                    resource_attributes: r#"{"log.source":"freshness_probe"}"#,
                },
            ])?;
            writer_ctx.register_batch("src1", batch1)?;
            writer_ctx
                .sql("INSERT INTO otel_logs SELECT * FROM src1")
                .await?
                .collect()
                .await?;

            // Mirror the object-native layout onto real disk so we exercise the file:// reader end-to-end.
            sync_in_memory_to_disk(&mem_store).await?;

            // Verify s3-style in-memory harvest sends zero writes.
            let snap_before = list_store_snapshot(&mem_store).await?;
            let mem_corpus_dir = tmp.path().join("corpus-mem");
            let opts_mem = CayenneHarvestOptions {
                state_location: "s3://test-bucket/state".to_string(),
                dataset: "otel_logs".to_string(),
                s3_endpoint: None,
                s3_region: "us-east-1".to_string(),
                exclude_sources: vec!["cloud_replay".to_string(), "freshness_probe".to_string()],
                include_source: None,
                window_minutes: 10,
                safety_lag_seconds: 0,
            };
            let resolved_mem = ResolvedLocation {
                store: Arc::clone(&mem_store),
                catalog_prefix: catalog_prefix.clone(),
                location_v1: location_v1.clone(),
                root_url: "file://".to_string(),
                scrubbed_location: "s3://test-bucket/state".to_string(),
            };
            let mut mem_writer =
                ChunkWriter::new(&mem_corpus_dir, "live_cluster", 2_000, 1024 * 1024)?;
            harvest_cayenne_with_location(
                &mem_corpus_dir,
                &opts_mem,
                &resolved_mem,
                0,
                &mut mem_writer,
            )
            .await?;
            mem_writer.finish()?;
            let snap_after = list_store_snapshot(&mem_store).await?;
            assert_eq!(
                snap_before, snap_after,
                "Replica harvest must perform zero writes"
            );

            // Now run the full public `harvest_cayenne_vnext` against the real on-disk state directory.
            let disk_corpus_dir = tmp.path().join("corpus-disk");
            let opts_disk = CayenneHarvestOptions {
                state_location: state_canonical.to_string_lossy().into_owned(),
                dataset: "otel_logs".to_string(),
                s3_endpoint: None,
                s3_region: "us-east-1".to_string(),
                exclude_sources: vec!["cloud_replay".to_string(), "freshness_probe".to_string()],
                include_source: None,
                window_minutes: 10,
                safety_lag_seconds: 0,
            };
            let mut writer1 =
                ChunkWriter::new(&disk_corpus_dir, "live_cluster", 2_000, 1024 * 1024)?;
            harvest_cayenne_vnext(&disk_corpus_dir, &opts_disk, 0, &mut writer1).await?;
            writer1.finish()?;

            let reqs1 = decode_corpus_chunks(&disk_corpus_dir)?;
            let records1: Vec<_> = reqs1
                .iter()
                .flat_map(|r| &r.resource_logs)
                .flat_map(|rl| &rl.scope_logs)
                .flat_map(|sl| &sl.log_records)
                .collect();
            assert_eq!(
                records1.len(),
                1,
                "only live_cluster row should be harvested"
            );
            let rec = records1[0];
            assert_eq!(rec.time_unix_nano, u64::try_from(base_ts)?);
            assert_eq!(rec.severity_number, 17);
            assert_eq!(rec.severity_text, "ERROR");
            assert_eq!(rec.trace_id, hex::decode(trace_hex)?);
            assert_eq!(rec.span_id, hex::decode(span_hex)?);
            let body_str = match rec.body.as_ref().and_then(|b| b.value.as_ref()) {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(s)) => {
                    s.as_str()
                }
                other => anyhow::bail!("Unexpected body value: {other:?}"),
            };
            assert!(
                body_str.contains("[REDACTED_GH_TOKEN]"),
                "secret must be scrubbed: {body_str}"
            );
            assert!(
                !body_str.contains("ghp_"),
                "raw token must not remain: {body_str}"
            );
            assert!(
                rec.attributes.iter().any(|kv| kv.key == "k8s.pod.name"),
                "log attributes should be unpacked"
            );
            assert!(
                !rec.attributes.iter().any(|kv| kv.key == "log.source"),
                "log.source should be stripped so replay can stamp its own"
            );

            // Re-running with no new data writes zero additional rows.
            let mut writer_noop =
                ChunkWriter::new(&disk_corpus_dir, "live_cluster", 2_000, 1024 * 1024)?;
            harvest_cayenne_vnext(&disk_corpus_dir, &opts_disk, 0, &mut writer_noop).await?;
            writer_noop.finish()?;
            assert!(
                writer_noop.written_chunks.is_empty(),
                "idempotent rerun must write zero chunks"
            );

            // Append a second batch with a newer timestamp and verify incremental harvest picks up only the new row.
            let batch2 = build_logs_batch(&[TestLogRow {
                ts_ns: base_ts + 600_000_000_000,
                severity_number: 13,
                severity_text: "WARN",
                body: "second batch cluster warning",
                attributes: r#"{"k8s.pod.name":"spiced-1"}"#,
                trace_id: "",
                span_id: "",
                service_name: "spiced",
                resource_attributes: r#"{"log.source":"live_cluster"}"#,
            }])?;
            writer_ctx.register_batch("src2", batch2)?;
            writer_ctx
                .sql("INSERT INTO otel_logs SELECT * FROM src2")
                .await?
                .collect()
                .await?;
            sync_in_memory_to_disk(&mem_store).await?;

            let mut writer2 =
                ChunkWriter::new(&disk_corpus_dir, "live_cluster", 2_000, 1024 * 1024)?;
            harvest_cayenne_vnext(&disk_corpus_dir, &opts_disk, 0, &mut writer2).await?;
            writer2.finish()?;

            let reqs_all = decode_corpus_chunks(&disk_corpus_dir)?;
            let total_rows: usize = reqs_all
                .iter()
                .flat_map(|r| &r.resource_logs)
                .flat_map(|rl| &rl.scope_logs)
                .map(|sl| sl.log_records.len())
                .sum();
            assert_eq!(total_rows, 2, "incremental rerun must add only the new row");
            Ok(())
        }

        #[tokio::test]
        async fn harvest_cayenne_vnext_rejects_missing_catalog_without_creating_anything()
        -> Result<()> {
            let tmp = tempfile::tempdir()?;
            let empty_state = tmp.path().join("empty-state");
            std::fs::create_dir_all(&empty_state)?;
            let corpus_dir = tmp.path().join("corpus");
            let opts = CayenneHarvestOptions {
                state_location: empty_state.to_string_lossy().into_owned(),
                dataset: "otel_logs".to_string(),
                s3_endpoint: None,
                s3_region: "us-east-1".to_string(),
                exclude_sources: Vec::new(),
                include_source: None,
                window_minutes: 10,
                safety_lag_seconds: 0,
            };
            let mut writer = ChunkWriter::new(&corpus_dir, "live_cluster", 2_000, 1024 * 1024)?;
            let err = harvest_cayenne_vnext(&corpus_dir, &opts, 0, &mut writer)
                .await
                .err()
                .context("expected error on missing catalog")?;
            assert!(
                err.to_string()
                    .contains("No object-native Cayenne catalog found"),
                "unexpected error: {err}"
            );
            assert!(
                std::fs::read_dir(&empty_state)?.next().is_none(),
                "missing catalog check must not create files in state directory"
            );
            Ok(())
        }
    }
}

#[cfg(feature = "cayenne")]
pub use imp::harvest_cayenne_vnext;
