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
//!
//! The second check computes the new keys apart from the partitions' writes, so
//! an `UPDATE` that assigns a key while its assignments or filters call a
//! volatile function (`random()`) or read a subquery is refused too: its writes
//! would compute other keys than the ones checked.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch};
use arrow::row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use data_components::update::key_collision_message;
use datafusion::common::tree_node::TreeNode;
use datafusion::datasource::provider_as_source;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SessionState, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, cast, ident, lit};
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

/// Whether `expr` can give another answer when it is evaluated again: it calls
/// a volatile function (`random()`), or reads a subquery, which is planned and
/// run again with each evaluation and may read a table that changed meanwhile.
fn evaluates_differently_again(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(node.is_volatile_node()
            || matches!(
                node,
                Expr::ScalarSubquery(_)
                    | Expr::InSubquery(_)
                    | Expr::Exists(_)
                    | Expr::SetComparison(_)
            ))
    })
    .unwrap_or(true)
}

/// The primary-key column an `UPDATE` with `assignments` and `filters` sets
/// while any value it sets, or a filter, calls a volatile function (`random()`)
/// or reads a subquery, if any. The cross-partition key check evaluates the
/// statement apart from the partitions' writes, which evaluate it again, so it
/// would check keys other than the ones written. A value of another column is
/// looked at too: the partitions write one after another, so one whose value
/// fails when evaluated again would stop the statement after an earlier
/// partition has moved its keys.
pub(crate) fn unrepeatable_key_assignment(
    primary_key: &[String],
    assignments: &[(String, Expr)],
    filters: &[Expr],
) -> Option<String> {
    let unrepeatable = assignments
        .iter()
        .any(|(_, expr)| evaluates_differently_again(expr))
        || filters.iter().any(evaluates_differently_again);
    if !unrepeatable {
        return None;
    }
    assignments
        .iter()
        .find(|(name, _)| primary_key.contains(name))
        .map(|(name, _)| name.clone())
}

/// The refusal of an `UPDATE` of `dataset` that sets primary-key column
/// `column` while it calls a volatile function or reads a subquery.
pub(crate) fn unrepeatable_key_update_message(dataset: &str, column: &str) -> String {
    format!(
        "Failed to update dataset '{dataset}' (cayenne): it sets '{column}' while a value it sets or its WHERE clause depends on a volatile function such as random() or on a subquery, so its partitions could write other keys than the ones checked for duplicates. Nothing was changed. Set '{column}' in a statement of its own whose values and WHERE clause use neither. See: https://spiceai.org/docs/features/data-acceleration/partitioning"
    )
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
                    .map_or_else(|| ident(column.as_str()), |expr| (*expr).clone());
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
                cast(ident(column.as_str()), data_type.clone()).alias(column.as_str())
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
    use datafusion::logical_expr::col;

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

    /// Only a statement that sets a key while a value it sets, or a filter,
    /// calls a volatile function or reads a subquery is refused; the same
    /// beside no key assignment is not.
    #[test]
    fn only_a_key_assignment_beside_an_unrepeatable_expression_is_refused() {
        use datafusion::functions::math::expr_fn::random;
        use datafusion::logical_expr::{exists, in_subquery, scalar_subquery};
        let subquery = || {
            Arc::new(
                LogicalPlanBuilder::empty(true)
                    .project(vec![lit(1_i64)])
                    .and_then(LogicalPlanBuilder::build)
                    .expect("a one-row subquery plan"),
            )
        };
        let key = ["id".to_string()];
        let set = |pairs: &[(&str, Expr)]| -> Vec<(String, Expr)> {
            pairs
                .iter()
                .map(|(name, expr)| ((*name).to_string(), expr.clone()))
                .collect()
        };
        let none: [Expr; 0] = [];
        assert_eq!(
            unrepeatable_key_assignment(&key, &set(&[("id", lit(100_i64) + random())]), &none),
            Some("id".to_string())
        );
        assert_eq!(
            unrepeatable_key_assignment(
                &key,
                &set(&[("id", lit(100_i64))]),
                &[random().lt(lit(0.5_f64))]
            ),
            Some("id".to_string())
        );
        assert_eq!(
            unrepeatable_key_assignment(
                &key,
                &set(&[("v", random()), ("id", col("id") + lit(1_i64))]),
                &none
            ),
            Some("id".to_string())
        );
        assert_eq!(
            unrepeatable_key_assignment(
                &key,
                &set(&[("id", lit(100_i64) + scalar_subquery(subquery()))]),
                &none
            ),
            Some("id".to_string())
        );
        assert_eq!(
            unrepeatable_key_assignment(
                &key,
                &set(&[("id", lit(100_i64))]),
                &[in_subquery(col("v"), subquery())]
            ),
            Some("id".to_string())
        );
        assert_eq!(
            unrepeatable_key_assignment(&key, &set(&[("id", lit(100_i64))]), &[exists(subquery())]),
            Some("id".to_string())
        );
        assert_eq!(
            unrepeatable_key_assignment(&key, &set(&[("v", scalar_subquery(subquery()))]), &none),
            None
        );
        assert_eq!(
            unrepeatable_key_assignment(
                &key,
                &set(&[("v", random())]),
                &[random().lt(lit(0.5_f64))]
            ),
            None
        );
        assert_eq!(
            unrepeatable_key_assignment(
                &key,
                &set(&[("id", col("id") + lit(1_i64))]),
                &[col("v").gt(lit(1_i64))]
            ),
            None
        );
    }

    #[test]
    fn the_unrepeatable_key_message_names_the_dataset_the_column_and_the_fix() {
        assert_eq!(
            unrepeatable_key_update_message("ev", "id"),
            "Failed to update dataset 'ev' (cayenne): it sets 'id' while a value it sets or its WHERE clause depends on a volatile function such as random() or on a subquery, so its partitions could write other keys than the ones checked for duplicates. Nothing was changed. Set 'id' in a statement of its own whose values and WHERE clause use neither. See: https://spiceai.org/docs/features/data-acceleration/partitioning"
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
