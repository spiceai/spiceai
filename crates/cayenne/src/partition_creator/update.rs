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

//! A partitioned `UPDATE` that assigns a primary-key column.
//!
//! Each partition's own `UPDATE` checks its new keys against that partition
//! alone, so a new key stored in another partition, or given to rows of two
//! partitions, would be written as a duplicate. This statement instead checks
//! the new keys of every partition against the keys every partition keeps,
//! while it holds every partition's write lock, and only then writes.

use std::sync::Arc;

use datafusion::execution::{SessionState, TaskContext};
use datafusion_common::{DataFusionError, Result};
use datafusion_expr::{Expr, LogicalPlanBuilder, col, lit};

use crate::provider::table::{CayenneTableProvider, update_plans};
use crate::provider::update_keys::UpdateKeyCheck;

/// A partitioned `UPDATE` that assigns a primary-key column, checked against
/// the whole table. See the module docs.
#[derive(Clone)]
pub(super) struct PartitionedKeyUpdate {
    pub dataset: String,
    pub primary_key: Vec<String>,
    pub state: SessionState,
    pub assignments: Vec<(String, Expr)>,
    pub filters: Vec<Expr>,
    pub context: runtime_table_partition::insert::PartitionContext,
    pub coordinator: Arc<tokio::sync::Mutex<()>>,
}

#[async_trait::async_trait]
impl data_components::delete::DeletionSink for PartitionedKeyUpdate {
    async fn delete_from(
        &self,
        context: Arc<TaskContext>,
    ) -> std::result::Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let update = self.clone();
        // A cancelled statement must not release the locks while a partition
        // is publishing, so the statement runs on a task of its own.
        Ok(
            tokio::spawn(crate::catalog::in_current_commit_scope(async move {
                update.apply(context).await
            }))
            .await??,
        )
    }
}

impl PartitionedKeyUpdate {
    /// Lock order: the table's write coordinator, then every partition's write
    /// lock in table-id order (as `CayenneTransaction` takes them), then the
    /// table's publication fence. A moving partition write takes the fence
    /// before the partition locks, but it also holds the coordinator, so the
    /// two never wait on each other.
    async fn apply(&self, context: Arc<TaskContext>) -> Result<u64> {
        use crate::provider::write_lock_held;
        use data_components::update::UpdateValidator;

        // The coordinator keeps every other writer to the table, including one
        // that creates a partition, out until this statement has written.
        let _coordinator = Arc::clone(&self.coordinator).lock_owned().await;
        // The check reads every partition, whatever the filters select.
        self.context.creator.validate_mutation(&[], &[]).await?;
        self.context
            .creator
            .validate_mutation(&self.filters, &self.assignments)
            .await?;
        let mut tables = self
            .context
            .partitions
            .read()
            .await
            .values()
            .map(|partition| {
                partition
                    .table_provider
                    .downcast_ref::<CayenneTableProvider>()
                    .map(CayenneTableProvider::clone_for_write_operations)
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "a Cayenne partition has a non-Cayenne provider".to_string(),
                        )
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        tables.sort_by(|a, b| a.table_id().cmp(b.table_id()));
        let mut held = Vec::with_capacity(tables.len());
        for table in &tables {
            // A partition's own planner refuses a key UPDATE inside a
            // transaction; plan it only for that refusal.
            drop(
                datafusion_catalog::TableProvider::update(
                    table,
                    &self.state,
                    self.assignments.clone(),
                    self.filters.clone(),
                )
                .await?,
            );
            // The delete leg writes key tombstones, which wait for the appends
            // staged before them, as a partition's own UPDATE does.
            let guard = table
                .lock_write_after_staged_appends("the delete or update")
                .await?;
            table.ensure_publication_outcome_known()?;
            held.push(Arc::new(guard));
        }

        let reservation =
            datafusion::execution::memory_pool::MemoryConsumer::new("Cayenne partitioned UPDATE")
                .register(context.memory_pool());
        let mut untouched = None;
        let mut updated = Vec::with_capacity(tables.len());
        for table in &tables {
            let plans = update_plans(table, &self.assignments, &self.filters)?;
            let rows = crate::provider::update_exec::materialize_from_logical(
                &plans.updated,
                &self.state,
                table,
                None,
                Arc::clone(&context),
            )
            .await?;
            reservation.try_grow(
                rows.iter()
                    .map(arrow::array::RecordBatch::get_array_memory_size)
                    .sum(),
            )?;
            // A row whose filter is NULL is not updated, so it keeps its key.
            let kept = LogicalPlanBuilder::from(plans.scan)
                .filter(plans.filter.unwrap_or_else(|| lit(true)).is_not_true())?
                .project(self.primary_key.iter().map(|key| col(key.as_str())))?
                .build()?;
            untouched = Some(match untouched {
                None => kept,
                Some(plan) => LogicalPlanBuilder::from(plan).union(kept)?.build()?,
            });
            updated.push(rows);
        }
        let Some(untouched) = untouched else {
            return Ok(0);
        };
        let rows: Vec<_> = updated.iter().flatten().cloned().collect();
        UpdateKeyCheck::for_untouched(
            self.dataset.clone(),
            self.primary_key.clone(),
            untouched,
            self.state.clone(),
        )
        .validate(&rows, Arc::clone(&context))
        .await?;
        drop(rows);

        // A reader of the table captures every partition on one side of these
        // writes, or it could see a key one partition gives up and another
        // takes in both partitions, or in neither.
        let _publication = self.context.publication_fence.write().await;
        let mut count = 0;
        for ((table, guard), rows) in tables.into_iter().zip(&held).zip(updated) {
            let batch = write_lock_held::scope(
                Arc::clone(guard),
                crate::provider::update_exec::apply_materialized_update(
                    table,
                    self.state.clone(),
                    self.filters.clone(),
                    false,
                    rows,
                    Arc::clone(&context),
                ),
            )
            .await?;
            let counts = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .ok_or_else(|| {
                    DataFusionError::Internal("an UPDATE returned a non-count column".to_string())
                })?;
            count += counts.iter().flatten().sum::<u64>();
        }
        Ok(count)
    }
}
