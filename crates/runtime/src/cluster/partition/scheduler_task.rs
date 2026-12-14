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

//! Periodic partition-assignment background task.
//!
//! Core partition-assignment logic lives in
//! [`crate::cluster::partition::service::PartitionService`]; this file only
//! contains the timer-driven driver that invokes the service on an interval
//! and reports status.

use std::sync::Arc;
use std::time::{Duration, Instant};

use snafu::prelude::*;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::CLUSTER_PARTITION_ASSIGNMENT_TASK;
use crate::datafusion::DataFusion;
use runtime_status::{ComponentStatus, RuntimeStatus};

pub use runtime_cluster::scheduler_task_config::{ConfigError, PartitionAssignmentConfig};
use runtime_cluster::service::ReconcileOutcome;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Partition assignment cycle failed: {source}"))]
    AssignmentCycle {
        source: runtime_cluster::service::Error,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Background task responsible for managing the assignment of accelerated table partitions to executors. Responsible for
/// 1. Discovering new partition values from tables that are accelerated (by querying the underlying source).
/// 2. Adding new partitions to the partition metadata (initially unassigned).
/// 3. Removing partitions that no longer exist in the source and notifying executors to unload them.
/// 4. Assigning unassigned partitions to executors.
pub struct PartitionAssignmentTask {
    df: Arc<DataFusion>,
    status: Arc<RuntimeStatus>,

    /// How often to run the assignment cycle
    interval: Duration,

    /// Cancellation token for graceful shutdown
    cancel: CancellationToken,
}

impl PartitionAssignmentTask {
    pub fn new(
        df: Arc<DataFusion>,
        status: Arc<RuntimeStatus>,
        interval: Duration,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            df,
            status,
            interval,
            cancel,
        }
    }

    pub async fn run(self) -> Result<()> {
        tracing::debug!("Starting {CLUSTER_PARTITION_ASSIGNMENT_TASK} in background");

        // Other schedulers judge which executors are still in the cluster from
        // this view, so it is published on its own schedule: a slow
        // discovery or assignment cycle must not make this scheduler's
        // executors look gone.
        tokio::spawn(publish_connected_executors(
            Arc::clone(&self.df),
            self.interval,
            self.cancel.clone(),
        ));

        // Seed partition metadata for tables that don't have it yet.
        // This runs once before the periodic loop and is cancellation-aware
        // so it can be interrupted during shutdown (the discovery query against
        // a large source table like S3 can take a long time).
        //
        // The scheduler's `/v1/ready` endpoint will report "not ready" until this completes
        tokio::select! {
            () = self.cancel.cancelled() => {
                tracing::info!("Partition metadata initialization cancelled during shutdown");
                self.status.update_component_status("partition_metadata", ComponentStatus::error_with_message("Cancelled during shutdown"));
                return Ok(());
            }
            result = self.initialize_metadata() => {
                match result {
                    Ok(()) => {
                        self.status.update_component_status("partition_metadata", ComponentStatus::Ready);
                        // Pick up executor acks that arrived before metadata
                        // seeding completed (e.g. replayed on control-stream
                        // connect during scheduler startup) — they couldn't
                        // flip their dataset to `Ready` at arrival time.
                        crate::cluster::service::evaluate_acked_tables_readiness(&self.df).await;
                    }
                    Err(err) => {
                        tracing::warn!("Failed to initialize partition metadata: {err}");
                        self.status.update_component_status("partition_metadata", ComponentStatus::error_with_message(format!("Failed to initialize: {err}")));
                    }
                }
            }
        }

        // Defer the *first* assignment cycle by one full interval so executors
        // have a window to connect before the scheduler distributes partitions.
        // Assignment is scheduler-controlled (executors no longer allocate on
        // connect via `allocate_initial_partitions`), so an executor that joins
        // late — but within this window — is included in the initial fair
        // distribution rather than being starved by peers that connected first.
        // `tokio::time::interval` otherwise fires its first tick immediately.
        tracing::info!(
            delay_ms = self.interval.as_millis(),
            "Deferring first partition assignment cycle to let executors connect"
        );
        let start = tokio::time::Instant::now() + self.interval;
        let mut interval = tokio::time::interval_at(start, self.interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tracing::debug!("Starting {CLUSTER_PARTITION_ASSIGNMENT_TASK} loop");
            tokio::select! {
                () = self.cancel.cancelled() => {
                    tracing::info!("Partition assignment task shutting down");
                    break;
                }
                _ = interval.tick() => {
                    let cycle_start = Instant::now();

                    match self.run_assignment_cycle().await {
                        Ok(()) => {
                            self.status.update_component_status("partition_metadata", ComponentStatus::Ready);
                        }
                        Err(e) => {
                            tracing::warn!(
                                error = %e,
                                "Partition assignment cycle failed"
                            );
                            self.status.update_component_status(
                                "partition_metadata",
                                ComponentStatus::error_with_message(format!(
                                    "Assignment cycle failed: {e}"
                                )),
                            );
                        }
                    }

                    // Re-evaluate acks recorded before their table's partition
                    // metadata existed; no-op for tables already `Ready`. Runs
                    // regardless of the cycle's outcome — readiness depends on
                    // recorded acks + stored metadata, not on this cycle
                    // having succeeded.
                    crate::cluster::service::evaluate_acked_tables_readiness(&self.df).await;

                    let cycle_duration = cycle_start.elapsed();
                    if cycle_duration > self.interval {
                        tracing::warn!(
                            duration_ms = cycle_duration.as_millis(),
                            interval_ms = self.interval.as_millis(),
                            "Partition assignment cycle took longer than interval"
                        );
                    }
                }
            }
        }

        Ok(())
    }

    /// Underlying logic for a single assignment cycle.
    /// Delegates to [`super::service::PartitionService::reconcile_all`].
    async fn run_assignment_cycle(&self) -> Result<()> {
        let Some(service) = &self.df.partition_service else {
            tracing::warn!("Partition service not initialized, skipping assignment cycle");
            return Ok(());
        };

        // Defer the cycle while any accelerated table is still loading — the
        // notify path inside reconcile_all calls partition_value_to_bytes,
        // which needs each table's schema in the SessionContext. Skipping is
        // safe: the next periodic tick will retry.
        let app_snapshot = service.app.read().await.clone();
        if let Some(app) = app_snapshot
            && let Some(not_ready) = super::first_unready_accelerated_table(
                &app,
                self.df.as_ref(),
                &self.df.runtime_status(),
            )
            .await
        {
            tracing::debug!(
                table = %not_ready,
                "Deferring partition assignment cycle: accelerated table not yet registered"
            );
            return Ok(());
        }

        // Give the partitions of executors that left the cluster to the ones
        // still in it: unassigned here, assigned by `reconcile_all` below.
        if let Some(live) = service.live_executors(self.interval).await
            && let Err(err) = service.reassign_departed(&live).await
        {
            tracing::warn!("Failed to reassign the partitions of departed executors: {err}");
        }

        let outcome = service
            .reconcile_all(self.df.as_ref())
            .await
            .map_err(|e| Error::AssignmentCycle { source: e })?;

        // Re-send assignment changes an executor has not applied, e.g. one
        // whose notification was lost.
        if let Some(tracker) = self.df.partition_load_tracker.as_ref()
            && let Err(err) = service.resync_executors(self.df.as_ref(), tracker).await
        {
            tracing::warn!("Failed to re-send partition assignments to executors: {err}");
        }

        // Only open the gate once a cycle has run its assignment pass with the
        // executors connected during the startup window. `reconcile_all` returns
        // `NoAssignment` when no executors were connected (or there were no
        // partitioned tables), i.e. before the scheduler could distribute to any
        // executor; opening the gate then would let a later-connecting executor
        // proceed with an empty initial share — the exact failure the gate
        // prevents. A subsequent cycle that runs the assignment pass will open it.
        //
        // Opening lets `allocate_initial_partitions` return each executor its
        // assigned share so its initial snapshot loads the right partitions.
        if outcome == ReconcileOutcome::Assigned {
            service.mark_first_assignment_complete();
        }
        Ok(())
    }

    /// Seed partition metadata for all accelerated tables that don't have metadata yet.
    ///
    /// Delegates to [`super::initialize_partition_metadata`], which loops over
    /// `app.datasets` + `app.views` and calls
    /// [`super::service::PartitionService::seed_table`] per table.
    async fn initialize_metadata(&self) -> std::result::Result<(), super::Error> {
        let Some(service) = &self.df.partition_service else {
            tracing::debug!("Partition service not initialized, skipping metadata seeding");
            return Ok(());
        };

        let Some(app) = service.app.read().await.clone() else {
            tracing::debug!("App not initialized, skipping partition metadata seeding");
            return Ok(());
        };

        super::initialize_partition_metadata(service, &self.df, &app).await
    }
}

/// Publishes the executors this scheduler has connected every `interval` until
/// `cancel` fires.
async fn publish_connected_executors(
    df: Arc<DataFusion>,
    interval: Duration,
    cancel: CancellationToken,
) {
    let Some(service) = df.partition_service.as_ref() else {
        return;
    };
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = ticks.tick() => service.publish_connected_executors().await,
        }
    }
}
