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
//! while it holds every partition's write lock, and only then writes. Every
//! partition's change commits in one [`CayenneTransaction`], so a statement
//! that fails changes no partition, and a reader sees all of it or none.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, RecordBatch};
use arrow::row::{RowConverter, SortField};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_common::{DataFusionError, Result};
use datafusion_expr::{Expr, LogicalPlanBuilder, col, lit};

use crate::provider::table::{CayenneTableProvider, update_plans};
use crate::provider::transaction::CayenneTransaction;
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
    /// lock in table-id order (as `CayenneTransaction` takes them), held while
    /// the statement checks its keys and stages its rows, then released for the
    /// commit, which takes the table's publication fence and the partition
    /// locks again in table-id order. The coordinator keeps every other writer
    /// to the table out throughout, and a partition written in between makes
    /// the commit fail, since its token no longer holds.
    async fn apply(&self, context: Arc<TaskContext>) -> Result<u64> {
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
        let mut tokens = Vec::with_capacity(tables.len());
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
            // The statement's deletions wait for the appends staged before
            // them, as a partition's own UPDATE does.
            let guard = table
                .lock_write_after_staged_appends("the delete or update")
                .await?;
            table.ensure_publication_outcome_known()?;
            tokens.push(table.transaction_write_token_while_locked().await);
            held.push(guard);
        }

        let reservation =
            datafusion::execution::memory_pool::MemoryConsumer::new("Cayenne partitioned UPDATE")
                .register(context.memory_pool());
        let mut untouched = None;
        let mut updated = Vec::with_capacity(tables.len());
        let mut replaced = Vec::with_capacity(tables.len());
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
            reservation.try_grow(batches_size(&rows))?;
            let filter = plans.filter.unwrap_or_else(|| lit(true));
            // The rows the statement replaces, as stored.
            let selected = LogicalPlanBuilder::from(plans.scan.clone())
                .filter(filter.clone().is_true())?
                .build()?;
            let stored = crate::provider::update_exec::materialize_from_logical(
                &selected,
                &self.state,
                table,
                None,
                Arc::clone(&context),
            )
            .await?;
            reservation.try_grow(batches_size(&stored))?;
            // A row whose filter is NULL is not updated, so it keeps its key.
            let kept = LogicalPlanBuilder::from(plans.scan)
                .filter(filter.is_not_true())?
                .project(self.primary_key.iter().map(|key| col(key.as_str())))?
                .build()?;
            untouched = Some(match untouched {
                None => kept,
                Some(plan) => LogicalPlanBuilder::from(plan).union(kept)?.build()?,
            });
            updated.push(rows);
            replaced.push(stored);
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

        // Each partition supersedes its replaced rows by key: its new rows
        // replace the stored rows of the keys they take, and the stored rows of
        // the keys they give up are deleted. The new keys were checked against
        // every key the statement does not replace, so they supersede nothing
        // else, and every partition commits in one transaction.
        let transaction = CayenneTransaction::new();
        let writers: Vec<_> = tables
            .iter()
            .map(|table| table.clone_for_write_operations().upserting_by_key())
            .collect();
        for (writer, token) in writers.iter().zip(tokens) {
            transaction.register(
                writer.table_id().to_string(),
                token,
                writer.clone_for_write_operations(),
            );
            // The check read the whole partition: any commit to it since is a
            // conflict.
            transaction.mark_footprint_incomplete(writer.table_id());
        }
        let target_partitions = context.session_config().target_partitions();
        let mut count = 0;
        for ((writer, rows), stored) in writers.iter().zip(updated).zip(replaced) {
            count += rows
                .iter()
                .map(|batch| batch.num_rows() as u64)
                .sum::<u64>();
            let given_up = match rows_with_keys_not_in(&stored, &rows, &self.primary_key) {
                Ok(given_up) => given_up,
                Err(error) => {
                    transaction.abort().await;
                    return Err(error);
                }
            };
            if rows.is_empty() && given_up.is_empty() {
                continue;
            }
            let Some(token) = transaction.take_token(writer.table_id()) else {
                transaction.abort().await;
                return Err(DataFusionError::Internal(format!(
                    "partition {} of a key UPDATE has no transaction token",
                    writer.table_id()
                )));
            };
            let schema = datafusion_catalog::TableProvider::schema(writer);
            match writer
                .begin_staged_partition_upsert_occ(
                    token,
                    stream(&schema, rows),
                    stream(&schema, given_up),
                    target_partitions,
                )
                .await
            {
                Ok(staged) => transaction.set_staged(writer.table_id(), staged),
                Err(error) => {
                    transaction.abort().await;
                    return Err(error.into());
                }
            }
        }
        // The commit takes the partitions' write locks itself.
        drop(held);
        // A reader of the table captures every partition on one side of the
        // commit, or it could see a key one partition gives up and another
        // takes in both partitions, or in neither.
        transaction
            .commit_with_partition_fence(Arc::clone(&self.context.publication_fence))
            .await?;
        Ok(count)
    }
}

fn batches_size(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::get_array_memory_size).sum()
}

fn stream(
    schema: &arrow_schema::SchemaRef,
    batches: Vec<RecordBatch>,
) -> SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(schema),
        futures::stream::iter(batches.into_iter().map(Ok)),
    ))
}

/// The rows of `rows` whose primary key no row of `keys_of` has.
fn rows_with_keys_not_in(
    rows: &[RecordBatch],
    keys_of: &[RecordBatch],
    primary_key: &[String],
) -> Result<Vec<RecordBatch>> {
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };
    let schema = first.schema();
    let fields = primary_key
        .iter()
        .map(|key| {
            schema
                .field_with_name(key)
                .map(|field| SortField::new(field.data_type().clone()))
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let converter = RowConverter::new(fields)?;
    let key_columns = |batch: &RecordBatch| -> Result<Vec<ArrayRef>> {
        primary_key
            .iter()
            .map(|key| {
                batch.column_by_name(key).cloned().ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "a key UPDATE's rows have no primary-key column '{key}'"
                    ))
                })
            })
            .collect()
    };
    let mut taken: HashSet<Box<[u8]>> = HashSet::new();
    for batch in keys_of {
        let keys = converter.convert_columns(&key_columns(batch)?)?;
        taken.extend(keys.iter().map(|key| Box::<[u8]>::from(key.as_ref())));
    }
    let mut kept = Vec::with_capacity(rows.len());
    for batch in rows {
        let keys = converter.convert_columns(&key_columns(batch)?)?;
        let keep: BooleanArray = keys
            .iter()
            .map(|key| Some(!taken.contains(key.as_ref())))
            .collect();
        let batch = arrow::compute::filter_record_batch(batch, &keep)?;
        if batch.num_rows() > 0 {
            kept.push(batch);
        }
    }
    Ok(kept)
}
