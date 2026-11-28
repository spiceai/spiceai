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

//! Cluster assignments select the logs an executor may write.

use std::sync::Arc;

use cayenne::metastore::object_native::LogShape;
use data_accelerator_api::{AccelerationSource, DataAccelerator};
use datafusion::{
    common::{
        DFSchema, ScalarValue,
        tree_node::{TreeNode, TreeNodeRecursion},
    },
    logical_expr::{ExprSchemable, Operator},
    prelude::Expr,
};
use runtime_acceleration::acceleration::{Mode, RefreshMode};
use runtime_component::ClusterRole;
use runtime_table_partition::{
    creator::filename::encode_key, expression::partition_by_expressions,
};

use crate::CayenneAccelerator;

impl CayenneAccelerator {
    pub(super) fn cluster_partition_logs(&self, source: &dyn AccelerationSource) -> bool {
        matches!(
            self.cluster_role,
            Some(ClusterRole::Executor | ClusterRole::Scheduler)
        ) && source.is_file_accelerated()
            && Self::vnext_enabled(source).is_ok_and(|enabled| enabled)
            && source.acceleration().is_some_and(|acceleration| {
                !acceleration.partition_by.is_empty()
                    && matches!(
                        runtime_acceleration::acceleration_source::resolved_refresh_mode(
                            source,
                            acceleration
                        ),
                        RefreshMode::Full | RefreshMode::Append
                    )
            })
    }

    /// `mode: file_create` for a cluster dataset kept in one shared dataset
    /// log, which other executors serve and which this executor cannot drop:
    /// at its first open in this process, the executor that writes the log
    /// recreates it empty, and the removal of its load state (checkpoint,
    /// append cursor, source positions) commits in the same record, so the
    /// refresh then loads it from its source as on a first start and no
    /// executor reads rows without the state that describes them. An executor
    /// that does not write the log at its first open leaves it alone, also
    /// when it takes the writing over later: that is a takeover, not a start.
    /// `tables` are the dataset's tables on the log (its partitions' tables
    /// with it, for a partitioned dataset).
    pub(super) async fn recreate_shared_log_once(
        &self,
        source: &dyn AccelerationSource,
        tables: &[&cayenne::CayenneTableProvider],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !matches!(self.cluster_role, Some(ClusterRole::Executor))
            || self.cluster_partition_logs(source)
            || source
                .acceleration()
                .is_none_or(|acceleration| acceleration.mode != Mode::FileCreate)
        {
            return Ok(());
        }
        let Some(native) = tables.first().and_then(|table| {
            table
                .catalog()
                .as_any()
                .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
        }) else {
            return Ok(());
        };
        let name = source.name().to_string();
        let once = Arc::clone(
            self.recreated_shared_logs
                .lock()
                .entry(name.clone())
                .or_default(),
        );
        once.get_or_try_init(|| async {
            if !native
                .writer_watch(&name)
                .is_some_and(|writes| *writes.borrow())
            {
                return Ok(());
            }
            cayenne::PreparedOverwrite::recreate_empty(tables, native, &name)
                .await
                .map_err(|source| Box::new(source) as Box<dyn std::error::Error + Send + Sync>)?;
            // The accelerator crate's own target is below the default log
            // level; this line is for the operator.
            tracing::info!(
                target: "spiced::acceleration::cayenne",
                "{}",
                shared_log_recreated_message(&name)
            );
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await?;
        Ok(())
    }

    pub(super) fn requested_log_shape(&self, source: &dyn AccelerationSource) -> LogShape {
        if self.cluster_partition_logs(source) {
            LogShape::Partition
        } else {
            LogShape::Dataset
        }
    }

    pub(super) async fn hold_cluster_partitions(
        &self,
        source: &dyn AccelerationSource,
        partitions: &[Expr],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !self.partitions_on_executor(source) {
            return Ok(());
        }
        let catalog = self.catalog_for_source(source).await?;
        let Some(native) = catalog
            .as_any()
            .downcast_ref::<cayenne::metastore::object_native::ObjectNativeCatalog>()
        else {
            return Ok(());
        };
        let table = catalog.get_table(&source.name().to_string()).await?;
        let schema = DFSchema::try_from(Arc::clone(&table.schema))?;
        if partitions.is_empty()
            || partitions
                .iter()
                .all(|partition| *partition == datafusion::logical_expr::lit(false))
        {
            native
                .hold_partitions(&source.name().to_string(), &[])
                .await?;
            return Ok(());
        }
        let ctx = util::session_state::session_context();
        // Assignments carry the same bound scalar functions used by the scheduler,
        // including Spice partition functions such as bucket.
        for partition in partitions {
            partition.apply(|expression| {
                if let Expr::ScalarFunction(function) = expression {
                    ctx.register_udf(function.func.as_ref().clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        let partitions =
            util::expr::coerce_and_simplify_exprs(partitions.iter().cloned(), &table.schema)?;
        let Some(acceleration) = source.acceleration() else {
            return Ok(());
        };
        let partition_by = partition_by_expressions(&acceleration.partition_by, &ctx, &schema)?;
        let mut assigned = Vec::new();
        for expression in &partitions {
            // Refresh filters may combine assignments with OR. FALSE denotes no assignment.
            let mut pending = vec![expression];
            while let Some(expression) = pending.pop() {
                if let Expr::BinaryExpr(binary) = expression
                    && binary.op == Operator::Or
                {
                    pending.push(binary.left.as_ref());
                    pending.push(binary.right.as_ref());
                    continue;
                }
                if *expression == datafusion::logical_expr::lit(false) {
                    continue;
                }
                let mut values = Vec::with_capacity(partition_by.len());
                for partition in &partition_by {
                    let value =
                        assignment_value(expression, &partition.expression).ok_or_else(|| {
                            datafusion::error::DataFusionError::Plan(assignment_refusal(
                                &source.name().to_string(),
                                expression,
                                &partition.expression,
                            ))
                        })?;
                    let data_type = partition.expression.get_type(&schema)?;
                    values.push(encode_key(&value.cast_to(&data_type)?)?);
                }
                assigned.push(values);
            }
        }
        let dataset = source.name().to_string();
        native.hold_partitions(&dataset, &assigned).await?;
        self.reopen_partitions_once_taken_over(native, &dataset, &assigned);
        Ok(())
    }

    /// A partition held but not taken over yet (its takeover failed, and its
    /// unit retries at a renewal of its lease) is served by a table opened as
    /// a replica, which refuses writes. Once this executor writes the
    /// partition, open the dataset's partitions again, so the reload its
    /// assignment owes writes it.
    fn reopen_partitions_once_taken_over(
        &self,
        native: &cayenne::metastore::object_native::ObjectNativeCatalog,
        dataset: &str,
        assigned: &[Vec<String>],
    ) {
        let Some(table) = self.cluster_partition_tables.lock().get(dataset).cloned() else {
            return;
        };
        for values in assigned {
            let Some(mut writes) = native.partition_writer_watch(dataset, values) else {
                continue;
            };
            if *writes.borrow_and_update() {
                continue;
            }
            let table = std::sync::Weak::clone(&table);
            let dataset = dataset.to_string();
            tokio::spawn(async move {
                while !*writes.borrow_and_update() {
                    if writes.changed().await.is_err() {
                        return;
                    }
                }
                let Some(table) = table.upgrade() else {
                    return;
                };
                if let Err(error) = table.reload_partitions().await {
                    tracing::warn!(
                        "Dataset '{dataset}' (cayenne) took over a partition assigned to this executor but could not open it again, so its refreshes fail until its assignment changes. Cause: {error}"
                    );
                }
            });
        }
    }
}

fn assignment_value(expression: &Expr, partition: &Expr) -> Option<ScalarValue> {
    match expression {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            assignment_value(&binary.left, partition)
                .or_else(|| assignment_value(&binary.right, partition))
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            match (binary.left.as_ref(), binary.right.as_ref()) {
                (left, Expr::Literal(value, _)) if left == partition => Some(value.clone()),
                (Expr::Literal(value, _), right) if right == partition => Some(value.clone()),
                _ => None,
            }
        }
        Expr::IsNull(inner) if inner.as_ref() == partition => Some(ScalarValue::Null),
        _ => None,
    }
}

/// What the executor that writes a shared dataset log reports after its
/// `mode: file_create` start recreated it.
fn shared_log_recreated_message(dataset: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) was recreated empty for `mode: file_create` by this executor, which writes it, and reloads from its source; the other executors serve it empty until that reload commits. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

fn assignment_refusal(dataset: &str, assignment: &Expr, partition: &Expr) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) cannot load partition assignment '{assignment}' because it does not specify '{partition}'. Give the dataset the same `partition_by` on the scheduler and on every executor. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};

    #[test]
    fn shared_log_recreated_message_names_the_dataset_and_what_the_others_serve() {
        assert_eq!(
            shared_log_recreated_message("orders"),
            "Dataset 'orders' (cayenne) was recreated empty for `mode: file_create` by this executor, which writes it, and reloads from its source; the other executors serve it empty until that reload commits. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn partition_assignment_refusal_names_the_dataset_and_fix() {
        assert_eq!(
            assignment_refusal("orders", &col("region").eq(lit("us")), &col("day")),
            r#"Dataset 'orders' (cayenne) cannot load partition assignment 'region = Utf8("us")' because it does not specify 'day'. Give the dataset the same `partition_by` on the scheduler and on every executor. See: https://spiceai.org/docs/components/data-accelerators/cayenne"#
        );
    }
}
