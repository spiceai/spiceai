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

//! The dataset list `GET /v1/datasets` serves and the Cloud Connect
//! `GetDatasets` command answers with: each dataset's source, status,
//! freshness and writer.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::TableReference;
use redact::{redact_message_credentials, redact_source_credentials};
use runtime_api_types::v1::{ComponentError, ComponentErrorCategory, ComponentStatus, DatasetInfo};
use serde_json::Value;

use crate::{LogErrors, Runtime, component::dataset::Dataset, datafusion::DataFusion};

/// The `GET /v1/datasets?status=true` document for the app `rt` serves: every
/// valid dataset with its status.
///
/// Answers the Cloud Connect `GetDatasets` command, so the control plane reads
/// the same rows a local operator does. No loaded app is an empty list, not an
/// error: there is nothing to list.
pub async fn dataset_infos_with_status(rt: &Arc<Runtime>) -> Vec<DatasetInfo> {
    let Some(app) = rt.read_app().await else {
        return Vec::new();
    };
    let datasets = Arc::clone(rt).get_valid_datasets(&app, LogErrors(false));
    dataset_infos(&rt.datafusion(), &datasets, true)
}

/// The `GET /v1/datasets` document for `datasets`, with each one's status,
/// freshness and writer when `include_status` is set.
#[must_use]
pub fn dataset_infos(
    df: &DataFusion,
    datasets: &[Arc<Dataset>],
    include_status: bool,
) -> Vec<DatasetInfo> {
    let datasets_by_name = if include_status {
        let mut by_name = HashMap::with_capacity(datasets.len());
        for dataset in datasets {
            by_name
                .entry(dataset.name.clone())
                .or_insert(dataset.as_ref());
        }
        by_name
    } else {
        HashMap::new()
    };
    datasets
        .iter()
        .map(|d| {
            let status = if include_status {
                Some(dataset_status(df, d))
            } else {
                None
            };
            let error = status.as_ref().and_then(|s| {
                if s.is_error() {
                    Some(ComponentError::from_status_message(
                        ComponentErrorCategory::Dataset,
                        s.error_message(),
                    ))
                } else {
                    None
                }
            });
            let error_message = status
                .as_ref()
                .and_then(|s| s.error_message().map(redact_message_credentials))
                .or_else(|| {
                    include_status
                        .then(|| df.runtime_status().dataset_waiting_for_copy(&d.name))
                        .flatten()
                });
            let (last_refresh, next_refresh) = if include_status {
                dataset_freshness(df, d, &datasets_by_name)
            } else {
                (None, None)
            };
            let writer = if include_status {
                dataset_writer(df, d)
            } else {
                None
            };
            DatasetInfo {
                from: redact_source_credentials(&d.from),
                name: d.name.to_quoted_string(),
                replication_enabled: d.replication.as_ref().is_some_and(|f| f.enabled),
                acceleration_enabled: d.acceleration.as_ref().is_some_and(|f| f.enabled),
                properties: dataset_properties(d),
                status,
                error,
                error_message,
                last_refresh,
                next_refresh,
                writer,
            }
        })
        .collect()
}

/// The instance that writes `ds`'s acceleration, by instance ID: the one the
/// shared location names for an acceleration several instances share, and
/// this instance for one it alone writes. `None` for a dataset that is not
/// accelerated, whose acceleration is not built yet (so whether it is shared
/// is not known), or whose shared writer is not known yet.
fn dataset_writer(df: &DataFusion, ds: &Dataset) -> Option<String> {
    ds.acceleration.as_ref().filter(|a| a.enabled)?;
    match df.runtime_status().dataset_writer(&ds.name) {
        runtime_status::WriterKnown::Shared(writer) => writer,
        runtime_status::WriterKnown::ReadReplica(recorded_address) => Some(
            runtime_status::read_replica_status_message(&recorded_address),
        ),
        runtime_status::WriterKnown::NotShared => {
            Some(util::instance_id::instance_id().to_string())
        }
        runtime_status::WriterKnown::Unknown => None,
    }
}

/// `ds`'s last refresh and next scheduled refresh, as RFC 3339 timestamps, for an
/// accelerated dataset, following its active parent scheduler when synchronized.
/// Only a dataset with a schedule has a next refresh. For a
/// `refresh_cron` dataset it is the next cron time after now or, once a refresh
/// has been triggered, its recorded due time including jitter until completion,
/// whichever is earlier.
fn dataset_freshness(
    df: &DataFusion,
    ds: &Dataset,
    datasets: &HashMap<TableReference, &Dataset>,
) -> (Option<String>, Option<String>) {
    let Some(_) = ds.acceleration.as_ref().filter(|a| a.enabled) else {
        return (None, None);
    };
    let freshness = df.runtime_status().dataset_freshness(&ds.name);
    let next_refresh = df
        .runtime_status()
        .dataset_refresh_source(&ds.name)
        .and_then(|source| {
            let source_dataset = datasets.get(&source)?;
            let acceleration = source_dataset.acceleration.as_ref().filter(|a| a.enabled)?;
            let scheduled = acceleration.refresh_check_interval.is_some()
                || acceleration.refresh_cron.is_some();
            let recorded = df
                .runtime_status()
                .dataset_freshness(&source)
                .next_refresh
                .filter(|_| scheduled);
            let next_cron = acceleration.refresh_cron.as_deref().and_then(|cron| {
                scheduler::channel::cron::next_cron_time(cron, std::time::SystemTime::now()).ok()
            });
            match (recorded, next_cron) {
                (Some(recorded), Some(next_cron)) => Some(recorded.min(next_cron)),
                (recorded, next_cron) => recorded.or(next_cron),
            }
        });
    (
        freshness.last_refresh.map(rfc3339),
        next_refresh.map(rfc3339),
    )
}

fn rfc3339(time: std::time::SystemTime) -> String {
    chrono::DateTime::<chrono::Utc>::from(time).to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

fn dataset_properties(ds: &Dataset) -> HashMap<String, Value> {
    #[cfg_attr(not(feature = "models"), expect(unused_mut))]
    let mut properties = HashMap::new();

    #[cfg(not(feature = "models"))]
    let _ = ds;

    #[cfg(feature = "models")]
    properties.insert(
        "vector_search".to_string(),
        if ds.has_embeddings() {
            Value::String("supported".to_string())
        } else {
            Value::String("unsupported".to_string())
        },
    );
    #[cfg(feature = "models")]
    properties.insert(
        "search".to_string(),
        if ds.has_embeddings() || ds.has_full_text_column() {
            Value::String("supported".to_string())
        } else {
            Value::String("unsupported".to_string())
        },
    );

    properties
}

fn dataset_status(df: &DataFusion, ds: &Dataset) -> ComponentStatus {
    // First check the runtime status which tracks the actual component state
    // (Initializing, Refreshing, Ready, Error, etc.)
    let dataset_statuses = df.runtime_status().get_dataset_statuses();
    if let Some(status) = dataset_statuses.get(&ds.name) {
        return status.clone();
    }

    // Fallback: if not in runtime status, check if table exists
    if df.table_exists(&ds.name) {
        ComponentStatus::Ready
    } else {
        ComponentStatus::error()
    }
}
