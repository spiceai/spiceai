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

//! The checks a partitioned table runs before it writes an `UPDATE`.
//!
//! A partitioned table runs an `UPDATE` as one `UPDATE` per partition, each of
//! which rewrites its rows in place. Two statements would therefore change rows
//! wrongly, and are refused instead:
//!
//! - one that changes a partition column, whose rows would stay in the partition
//!   of their old value, where a query filtering on the new value never looks;
//! - one that gives a row a primary key a row of another partition keeps, or
//!   gives rows of two partitions the same key, which each partition's own check
//!   (against its own rows only) cannot see, so the table would hold the key
//!   twice.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch};
use arrow::row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use data_components::update::key_collision_message;
use datafusion::datasource::provider_as_source;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SessionState, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, cast, col, lit};
use datafusion::physical_plan::execute_stream;
use futures::TryStreamExt;

use crate::Partition;
use crate::expression::PartitionedBy;

/// The partition column an `UPDATE` with `assignments` changes, if any. An
/// assignment of a column to itself (`SET region = region`) changes nothing.
pub(crate) fn changed_partition_column(
    partition_by: &[PartitionedBy],
    assignments: &[(String, Expr)],
) -> Option<String> {
    assignments
        .iter()
        .filter(|(name, expr)| !matches!(expr, Expr::Column(column) if column.name == *name))
        .find(|(name, _)| {
            partition_by.iter().any(|partition| {
                partition
                    .expression
                    .column_refs()
                    .iter()
                    .any(|column| column.name == *name)
            })
        })
        .map(|(name, _)| name.clone())
}

/// The refusal of an `UPDATE` of `dataset` that changes partition column
/// `column`, as Enhancement #16979 specifies it. Cayenne is the only engine
/// that partitions an acceleration, so the message names it.
pub(crate) fn partition_column_update_message(dataset: &str, column: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) cannot run an UPDATE that changes '{column}', because its rows would move to another partition. Delete the rows, then insert their replacements. See: https://spiceai.org/docs/features/data-acceleration/partitioning"
    )
}

/// Whether an `UPDATE` with `assignments` sets a column of `primary_key`.
pub(crate) fn assigns_key(primary_key: &[String], assignments: &[(String, Expr)]) -> bool {
    assignments
        .iter()
        .any(|(name, _)| primary_key.contains(name))
}

/// Checks the new keys of an `UPDATE` that assigns a primary-key column against
/// every partition of the table, as an unpartitioned table checks them against
/// itself: no new key is shared by two updated rows, or is the key of a row the
/// statement leaves in place. A NULL new key is left to each partition's own
/// check, which refuses it.
///
/// The caller holds the table's update lock exclusively and its write
/// coordinator from this check until every partition has written, so no other
/// `UPDATE` and no multi-partition write lands in between.
pub(crate) struct CrossPartitionKeyCheck<'a> {
    pub dataset: &'a str,
    pub primary_key: &'a [String],
    pub schema: &'a SchemaRef,
    pub partitions: &'a [Partition],
    pub assignments: &'a [(String, Expr)],
    pub filters: &'a [Expr],
    pub state: &'a SessionState,
}

impl CrossPartitionKeyCheck<'_> {
    pub(crate) async fn validate(&self, context: Arc<TaskContext>) -> Result<()> {
        let types = self
            .primary_key
            .iter()
            .map(|column| {
                self.schema
                    .field_with_name(column)
                    .map(|field| field.data_type().clone())
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let converter = RowConverter::new(types.iter().cloned().map(SortField::new).collect())?;
        let filter = self.filters.iter().cloned().reduce(Expr::and);
        let assigned: HashMap<&str, &Expr> = self
            .assignments
            .iter()
            .map(|(name, expr)| (name.as_str(), expr))
            .collect();
        // The new key of each updated row, cast to the key's type as the
        // partition writes it.
        let new_key: Vec<Expr> = self
            .primary_key
            .iter()
            .zip(&types)
            .map(|(column, data_type)| {
                let value = assigned
                    .get(column.as_str())
                    .map_or_else(|| col(column.as_str()), |expr| (*expr).clone());
                cast(value, data_type.clone()).alias(column.as_str())
            })
            .collect();
        // The kept rows' keys, cast as the new keys are, so both sides encode
        // alike whatever type a partition's scan returns.
        let key: Vec<Expr> = self
            .primary_key
            .iter()
            .zip(&types)
            .map(|(column, data_type)| {
                cast(col(column.as_str()), data_type.clone()).alias(column.as_str())
            })
            .collect();

        // The updated rows of every partition by new key.
        let mut copies: HashMap<Vec<u8>, u64> = HashMap::new();
        for partition in self.partitions {
            let mut updated = Self::scan(partition)?;
            if let Some(filter) = &filter {
                updated = updated.filter(filter.clone())?;
            }
            let mut rows = self
                .stream(updated.project(new_key.clone())?, &context)
                .await?;
            while let Some(batch) = rows.try_next().await? {
                count_keys(&converter, &batch, &mut copies)?;
            }
        }
        if copies.is_empty() {
            return Ok(());
        }

        // The rows every partition keeps: a row whose filter is NULL is not
        // updated, so it keeps its key.
        let mut stored = 0_u64;
        for partition in self.partitions {
            let kept = Self::scan(partition)?
                .filter(filter.clone().unwrap_or_else(|| lit(true)).is_not_true())?
                .project(key.clone())?;
            let mut rows = self.stream(kept, &context).await?;
            while let Some(batch) = rows.try_next().await? {
                let encoded = converter.convert_columns(batch.columns())?;
                for row in 0..batch.num_rows() {
                    if let Some(count) = copies.remove(encoded.row(row).as_ref()) {
                        stored += count;
                    }
                }
            }
        }
        let among = copies.values().filter(|&&count| count > 1).sum::<u64>();
        if stored > 0 || among > 0 {
            return Err(DataFusionError::Execution(key_collision_message(
                self.dataset,
                self.primary_key,
                stored,
                among,
            )));
        }
        Ok(())
    }

    fn scan(partition: &Partition) -> Result<LogicalPlanBuilder> {
        LogicalPlanBuilder::scan(
            "__update_source",
            provider_as_source(Arc::clone(&partition.table_provider)),
            None,
        )
    }

    async fn stream(
        &self,
        plan: LogicalPlanBuilder,
        context: &Arc<TaskContext>,
    ) -> Result<datafusion::execution::SendableRecordBatchStream> {
        let plan = self.state.create_physical_plan(&plan.build()?).await?;
        execute_stream(plan, Arc::clone(context))
    }
}

/// Count the non-NULL keys of `batch` (its columns are the key's, in order).
fn count_keys(
    converter: &RowConverter,
    batch: &RecordBatch,
    copies: &mut HashMap<Vec<u8>, u64>,
) -> Result<()> {
    let encoded = converter.convert_columns(batch.columns())?;
    for row in 0..batch.num_rows() {
        if batch.columns().iter().any(|key| key.is_null(row)) {
            continue;
        }
        *copies
            .entry(encoded.row(row).as_ref().to_vec())
            .or_default() += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partitioned_by(expression: Expr) -> Vec<PartitionedBy> {
        vec![PartitionedBy {
            name: "p".to_string(),
            expression,
        }]
    }

    /// Only an assignment that can change a column a partition expression reads
    /// is refused: the column itself, or one inside an expression of it.
    #[test]
    fn only_an_assignment_to_a_partitioned_column_changes_the_partition() {
        let by_region = partitioned_by(col("region"));
        let by_id_bucket = partitioned_by(col("id") + lit(1_i64));
        let set = |name: &str, expr: Expr| vec![(name.to_string(), expr)];
        assert_eq!(
            changed_partition_column(&by_region, &set("region", lit("eu"))),
            Some("region".to_string())
        );
        assert_eq!(
            changed_partition_column(&by_region, &set("region", col("region"))),
            None
        );
        assert_eq!(
            changed_partition_column(&by_region, &set("v", lit(1_i64))),
            None
        );
        assert_eq!(
            changed_partition_column(&by_id_bucket, &set("id", col("id") + lit(1_i64))),
            Some("id".to_string())
        );
        assert_eq!(
            changed_partition_column(
                &by_region,
                &[
                    ("v".to_string(), lit(1_i64)),
                    ("region".to_string(), col("v")),
                ]
            ),
            Some("region".to_string())
        );
    }

    #[test]
    fn the_message_names_the_dataset_the_column_and_the_fix() {
        assert_eq!(
            partition_column_update_message("ev", "region"),
            "Dataset 'ev' (cayenne) cannot run an UPDATE that changes 'region', because its rows would move to another partition. Delete the rows, then insert their replacements. See: https://spiceai.org/docs/features/data-acceleration/partitioning"
        );
    }
}
