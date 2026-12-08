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

use std::{collections::HashMap, sync::Arc};

use app::App;

use datafusion::{
    common::{ResolvedTableReference, TableReference},
    execution::TaskContext,
    logical_expr::Expr,
};
use datafusion_proto::bytes::Serializeable;
use runtime_datafusion::{SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA};

use runtime_proto::{
    AllocateInitialPartitionsRequest, cluster_service_client::ClusterServiceClient,
};
use runtime_query_engine::query_engine::QueryEngine;
use snafu::prelude::*;
use spicepod::partitioning::PartitionedBy;
use tonic::transport::Channel;

use super::Result;
use crate::{
    cluster::partition::{
        PartitionAllocationRequestSnafu, PartitionExpressionDeserializationSnafu,
        service::PartitionService,
    },
    datafusion::DataFusion,
};

/// Initialize acceleration partition metadata for all accelerated tables on scheduler startup.
///
/// Delegates to [`PartitionService::seed_table`] per table, which runs the
/// standard source-vs-store diff and writes new partitions as unassigned
/// (no assignment, no executor notification — executors typically haven't
/// connected yet at this point in startup).
///
/// Failures are logged per-table and do not abort the loop.
pub async fn initialize_partition_metadata(
    partition_service: &PartitionService,
    df: &Arc<DataFusion>,
    app: &Arc<App>,
) -> Result<()> {
    let tables = accelerated_tables(app);

    if tables.is_empty() {
        tracing::debug!("No accelerated tables with partitioning configured");
        return Ok(());
    }

    tracing::info!(
        table_count = tables.len(),
        "Initializing partition metadata for accelerated tables"
    );

    for (table, partitioning) in tables {
        if let Err(e) = partition_service
            .seed_table(&table, &partitioning, df.as_ref())
            .await
        {
            if e.is_dataset_not_loaded() {
                tracing::debug!(table = %table, error = %e, "Partition metadata not initialized");
                continue;
            }
            tracing::warn!(
                table = %table,
                error = %e,
                "Failed to initialize partition metadata"
            );
        }
    }

    Ok(())
}

/// Names of enabled accelerated datasets and views that have no `partition_by` keys.
///
/// Only accelerations with `partition_by` are partition-sharded across executors
/// (see [`accelerated_tables`]). Each executor loads an enabled acceleration
/// without it whole, and the scheduler, which loads none of it, reads it from one
/// executor for each query over `/v1/sql` and Flight SQL; the async queries API
/// rejects it. A disabled acceleration is not an acceleration at all. Neither is
/// an error, so scheduler startup does not gate on them.
#[must_use]
pub fn unpartitioned_accelerated_components(app: &App) -> Vec<String> {
    let datasets = app
        .datasets
        .iter()
        .filter(|ds| is_local_acceleration(ds.acceleration.as_ref()))
        .map(|ds| ds.name.clone());
    let views = app
        .views
        .iter()
        .filter(|view| is_local_acceleration(view.acceleration.as_ref()))
        .map(|view| view.name.clone());
    datasets.chain(views).collect()
}

fn is_local_acceleration(acc: Option<&spicepod::acceleration::Acceleration>) -> bool {
    acc.is_some_and(|acc| acc.enabled && acc.partition_by.is_empty())
}

/// Returns the first accelerated, partitioned table from `app` that isn't
/// yet registered in `df`'s `SessionContext`, or `None` if every such table
/// is ready.
///
/// Used as a readiness gate by scheduler paths whose partition-expression
/// serialization needs each accelerated table's schema to be in the catalog
/// — e.g. `allocate_initial_partitions` and `PartitionAssignmentTask::
/// run_assignment_cycle`. During the scheduler's own `load_datasets()`
/// startup window the answer is `Some(table)`; the caller should defer.
///
/// A dataset that failed to load (see [`dataset_failed_to_load`]) is not
/// waited for: it registers nothing until it loads, and waiting would keep
/// every other dataset's partitions unassigned. Each assignment cycle
/// discovers its partitions once it has loaded.
pub async fn first_unready_accelerated_table(
    app: &Arc<App>,
    df: &dyn QueryEngine,
    status: &crate::status::RuntimeStatus,
) -> Option<TableReference> {
    // Collect without holding any external lock — the caller is expected to
    // pass an already-snapshotted `Arc<App>` so we don't hold an async
    // RwLock guard across the get_table awaits.
    let table_refs: Vec<TableReference> = accelerated_tables(app).into_keys().collect();
    for table_ref in table_refs {
        if df.get_table(&table_ref).await.is_none()
            && !dataset_failed_to_load(status, df, &table_ref).await
        {
            return Some(table_ref);
        }
    }
    None
}

/// Whether `table`'s dataset failed to load: its status is `Error` and no
/// table is registered for it, for example a configuration the accelerator
/// refuses. Such a dataset's partitions can be neither loaded by an executor
/// nor encoded by the scheduler: the readiness gate does not wait for it,
/// discovery gives it no partitions, and initial allocation leaves out any it
/// was assigned before it failed.
///
/// `Error` alone is not enough: a dataset that loaded can report `Error` while
/// its table stays registered and serves queries (a failed refresh, a schema
/// change it could not apply, a change feed it could not decode). Its
/// partitions are assigned, discovered and allocated as usual. A dataset that
/// has not registered yet and has not failed is still loading, which the
/// readiness gate waits for.
pub async fn dataset_failed_to_load(
    status: &crate::status::RuntimeStatus,
    df: &dyn QueryEngine,
    table: &TableReference,
) -> bool {
    matches!(
        status.get_dataset_status(table),
        Some(crate::status::ComponentStatus::Error(_))
    ) && df.get_table(table).await.is_none()
}

/// Helper to find all tables with acceleration partitioning configured, along with their partitioning columns.
#[must_use]
pub fn accelerated_tables(app: &Arc<App>) -> HashMap<TableReference, Vec<PartitionedBy>> {
    let ds = app.datasets.iter().filter_map(|ds| {
        if let Some(acc) = &ds.acceleration
            && acc.enabled
            && !acc.partition_by.is_empty()
        {
            return Some((
                TableReference::parse_str(&ds.name),
                acc.partition_by.clone(),
            ));
        }

        None
    });
    let views = app.views.iter().filter_map(|view| {
        if let Some(acc) = &view.acceleration
            && acc.enabled
            && !acc.partition_by.is_empty()
        {
            return Some((
                TableReference::parse_str(&view.name),
                acc.partition_by.clone(),
            ));
        }

        None
    });
    ds.chain(views).collect()
}

/// Request initial partition allocations from a scheduler.
///
/// This is called by the executor on startup to get its assigned partitions.
pub async fn executor_request_initial_partitions(
    mut client: ClusterServiceClient<Channel>,
    executor_url: String,
    executor_id: String,
    process_id: String,
    task_ctx: &TaskContext,
) -> Result<HashMap<ResolvedTableReference, Vec<Expr>>> {
    let response = client
        .allocate_initial_partitions(AllocateInitialPartitionsRequest {
            executor_url,
            executor_id,
            process_id,
        })
        .await
        .context(PartitionAllocationRequestSnafu)?
        .into_inner();

    let mut result = HashMap::new();

    for (table_name, partitions) in response.table_partitions {
        let resolved = TableReference::parse_str(&table_name)
            .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA);
        let mut exprs = Vec::new();

        for item in partitions.items {
            let expr = Expr::from_bytes_with_ctx(&item, task_ctx)
                .context(PartitionExpressionDeserializationSnafu)?;
            exprs.push(expr);
        }

        result.insert(resolved, exprs);
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use app::AppBuilder;
    use spicepod::{
        acceleration::Acceleration,
        component::{dataset::Dataset, view::View},
    };

    use super::*;

    fn partitioned() -> Acceleration {
        Acceleration {
            enabled: true,
            partition_by: vec![PartitionedBy {
                name: "expr0".to_string(),
                expression: "bucket(4, id)".to_string(),
            }],
            ..Acceleration::default()
        }
    }

    fn unpartitioned(enabled: bool) -> Acceleration {
        Acceleration {
            enabled,
            ..Acceleration::default()
        }
    }

    fn dataset(name: &str, acc: Option<Acceleration>) -> Dataset {
        let mut ds = Dataset::new("memory:data", name);
        ds.acceleration = acc;
        ds
    }

    #[test]
    fn scheduler_start_accepts_unpartitioned_accelerated_dataset() {
        let app = AppBuilder::new("t")
            .with_dataset(dataset("orders", Some(unpartitioned(true))))
            .with_dataset(dataset("orders_fed", None))
            .build();
        assert_eq!(unpartitioned_accelerated_components(&app), vec!["orders"]);
        assert!(accelerated_tables(&Arc::new(app)).is_empty());
    }

    #[test]
    fn scheduler_start_accepts_unpartitioned_accelerated_view() {
        let app = AppBuilder::new("t")
            .with_view(View::new("v".to_string()).with_acceleration(unpartitioned(true)))
            .build();
        assert_eq!(unpartitioned_accelerated_components(&app), vec!["v"]);
    }

    #[test]
    fn scheduler_start_ignores_disabled_acceleration() {
        let app = AppBuilder::new("t")
            .with_dataset(dataset("orders", Some(unpartitioned(false))))
            .with_view(View::new("v".to_string()).with_acceleration(unpartitioned(false)))
            .build();
        assert_eq!(
            unpartitioned_accelerated_components(&app),
            Vec::<&str>::new()
        );
        assert!(accelerated_tables(&Arc::new(app)).is_empty());
    }

    #[test]
    fn only_enabled_partitioned_acceleration_is_distributed() {
        let app = Arc::new(
            AppBuilder::new("t")
                .with_dataset(dataset("sharded", Some(partitioned())))
                .with_dataset(dataset("local", Some(unpartitioned(true))))
                .with_dataset(dataset("off", Some(unpartitioned(false))))
                .with_dataset(dataset("plain", None))
                .with_view(View::new("sharded_view".to_string()).with_acceleration(partitioned()))
                .with_view(
                    View::new("local_view".to_string()).with_acceleration(unpartitioned(true)),
                )
                .build(),
        );
        let mut local = unpartitioned_accelerated_components(&app);
        local.sort();
        assert_eq!(local, vec!["local", "local_view"]);
        let mut names: Vec<String> = accelerated_tables(&app)
            .keys()
            .map(ToString::to_string)
            .collect();
        names.sort();
        assert_eq!(names, vec!["sharded", "sharded_view"]);
    }
}
