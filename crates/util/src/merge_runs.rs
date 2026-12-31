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

//! Merging rows already in order with rows that are not, in bounded memory.

use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::spill::get_record_batch_memory_size;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
};
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt, stream};

use crate::stream_utils::{
    ReservedMemoryPool, ReservedSort, context_with_pool, stream_plan, write_sort_bytes,
};

/// The batches of a run a merge holds at once: the one its scan decoded and the
/// one the merge reads rows from.
const RUN_BATCHES: usize = 2;

/// Runs whose first batch is read at once to learn how wide their rows are.
const FIRST_BATCH_READS: usize = 8;

/// Merges `runs`, each partition of which is in `ordering`, with `rest`, which
/// it sorts first, into one partition in `ordering`.
///
/// A merge holds a batch of every run and cannot spill, while a sort takes
/// whatever its pool has free, so under a bounded pool the two are given
/// memory of their own before a row is merged: the merge the measured size of
/// each run's first batch, [`RUN_BATCHES`] times over, and the sort a share of
/// what is left, past which it spills. When the pool has no room for both, all
/// the rows go through one spilling sort, which needs the least.
#[derive(Debug)]
pub struct MergeRunsExec {
    ordering: LexOrdering,
    runs: Arc<dyn ExecutionPlan>,
    rest: Option<Arc<dyn ExecutionPlan>>,
    properties: Arc<PlanProperties>,
}

impl MergeRunsExec {
    #[must_use]
    pub fn new(
        ordering: LexOrdering,
        runs: Arc<dyn ExecutionPlan>,
        rest: Option<Arc<dyn ExecutionPlan>>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(runs.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            ordering,
            runs,
            rest,
            properties,
        }
    }

    /// Whether some of the rows are not in order yet, so that this sorts them.
    #[must_use]
    pub fn sorts_rest(&self) -> bool {
        self.rest.is_some()
    }
}

impl DisplayAs for MergeRunsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MergeRunsExec: [{}], runs={}, sorts_rest={}",
            self.ordering,
            self.runs.output_partitioning().partition_count(),
            self.rest.is_some()
        )
    }
}

impl ExecutionPlan for MergeRunsExec {
    fn name(&self) -> &'static str {
        "MergeRunsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        std::iter::once(&self.runs).chain(&self.rest).collect()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false; self.children().len()]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let mut recursion = TreeNodeRecursion::Continue;
        for sort in &self.ordering {
            recursion = recursion.visit_sibling(|| f(&sort.expr))?;
        }
        Ok(recursion)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut children = children.into_iter();
        let (Some(runs), rest, None) = (children.next(), children.next(), children.next()) else {
            return Err(DataFusionError::Internal(
                "MergeRunsExec takes its runs and at most one other child".to_string(),
            ));
        };
        if rest.is_some() != self.rest.is_some() {
            return Err(DataFusionError::Internal(
                "MergeRunsExec cannot gain or lose the rows it sorts".to_string(),
            ));
        }
        Ok(Arc::new(Self::new(self.ordering.clone(), runs, rest)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "MergeRunsExec has one partition, not {partition}"
            )));
        }
        let execute_all = |plan: &Arc<dyn ExecutionPlan>| {
            (0..plan.output_partitioning().partition_count())
                .map(|run| plan.execute(run, Arc::clone(&context)))
                .collect::<Result<Vec<_>>>()
        };
        let runs = execute_all(&self.runs)?;
        let rest = self
            .rest
            .as_ref()
            .map(execute_all)
            .transpose()?
            .unwrap_or_default();
        let merged = merge(self.ordering.clone(), runs, rest, context);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream::once(merged).try_flatten(),
        )))
    }
}

async fn merge(
    ordering: LexOrdering,
    runs: Vec<SendableRecordBatchStream>,
    rest: Vec<SendableRecordBatchStream>,
    context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    if runs.len() == 1 && rest.is_empty() {
        return merge_in_order(&ordering, runs, None, context);
    }
    let MemoryLimit::Finite(limit) = context.memory_pool().memory_limit() else {
        let sorted = (!rest.is_empty()).then(|| one_sort(&ordering, rest, &context));
        return merge_in_order(&ordering, runs, sorted.transpose()?, context);
    };
    // Half of what is free, as every rewrite's merges and sorts take at most,
    // so that queries and other tables keep room.
    let free = limit.saturating_sub(context.memory_pool().reserved()) / 2;
    let sort_floor = if rest.is_empty() {
        0
    } else {
        write_sort_bytes(&context)
    };
    let merge_most = free.saturating_sub(sort_floor);

    let mut unread = runs.into_iter();
    let mut read = Vec::with_capacity(unread.len());
    let mut merge_bytes = 0_usize;
    while merge_bytes <= merge_most {
        let next: Vec<_> = unread.by_ref().take(FIRST_BATCH_READS).collect();
        if next.is_empty() {
            break;
        }
        let firsts = try_join_all(next.into_iter().map(with_first_batch)).await?;
        for (run, width) in firsts {
            merge_bytes = merge_bytes.saturating_add(width.saturating_mul(RUN_BATCHES));
            read.push(run);
        }
    }
    let read_all = unread.len() == 0;
    read.extend(unread);

    let reserved = if read_all && merge_bytes <= merge_most {
        reserve(&context, merge_bytes, free, sort_floor)
    } else {
        None
    };
    let Some((merge_context, sort)) = reserved else {
        tracing::debug!(
            runs = read.len(),
            merge_bytes,
            free,
            "Sorting sorted runs with the rows beside them, for want of memory to merge them"
        );
        read.extend(rest);
        return one_sort(&ordering, read, &context);
    };
    let sorted = match sort {
        Some(sort) => {
            let rest = coalesce(rest)?.execute(0, Arc::clone(&context))?;
            Some(sort.sort_stream_by(rest, ordering.clone())?)
        }
        None => None,
    };
    merge_in_order(&ordering, read, sorted, merge_context)
}

/// `run` from its start, and the size of its first batch.
async fn with_first_batch(
    mut run: SendableRecordBatchStream,
) -> Result<(SendableRecordBatchStream, usize)> {
    let schema = run.schema();
    let Some(first) = run.next().await.transpose()? else {
        let empty = datafusion::physical_plan::EmptyRecordBatchStream::new(schema);
        return Ok((Box::pin(empty), 0));
    };
    let width = get_record_batch_memory_size(&first);
    let run = stream::iter([Ok(first)]).chain(run);
    Ok((Box::pin(RecordBatchStreamAdapter::new(schema, run)), width))
}

/// The context a merge of `merge_bytes` runs in and the sort beside it, when
/// `sort_floor` is not zero, or `None` when the pool cannot spare both.
fn reserve(
    context: &Arc<TaskContext>,
    merge_bytes: usize,
    free: usize,
    sort_floor: usize,
) -> Option<(Arc<TaskContext>, Option<ReservedSort>)> {
    let pool =
        ReservedMemoryPool::try_new_within_parent(context.memory_pool(), "MergeRuns", merge_bytes)
            .ok()?;
    let sort = if sort_floor == 0 {
        None
    } else {
        let bytes = free.saturating_sub(merge_bytes).max(sort_floor);
        Some(ReservedSort::try_new(context, "MergeRunsSort", bytes).ok()?)
    };
    Some((context_with_pool(context, Arc::new(pool)).ok()?, sort))
}

fn coalesce(streams: Vec<SendableRecordBatchStream>) -> Result<Arc<dyn ExecutionPlan>> {
    let mut plans: Vec<_> = streams.into_iter().map(stream_plan).collect();
    if plans.len() == 1 {
        return Ok(plans.remove(0));
    }
    Ok(Arc::new(CoalescePartitionsExec::new(UnionExec::try_new(
        plans,
    )?)))
}

fn one_sort(
    ordering: &LexOrdering,
    streams: Vec<SendableRecordBatchStream>,
    context: &Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    SortExec::new(ordering.clone(), coalesce(streams)?).execute(0, Arc::clone(context))
}

fn merge_in_order(
    ordering: &LexOrdering,
    mut runs: Vec<SendableRecordBatchStream>,
    sorted: Option<SendableRecordBatchStream>,
    context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    runs.extend(sorted);
    if runs.len() == 1 {
        return Ok(runs.remove(0));
    }
    let runs = runs.into_iter().map(stream_plan).collect();
    SortPreservingMergeExec::new(ordering.clone(), UnionExec::try_new(runs)?).execute(0, context)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::TaskContext;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, UnboundedMemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::{ExecutionPlan, collect};

    use super::MergeRunsExec;

    const MIB: usize = 1024 * 1024;
    const BATCH_ROWS: usize = 1024;

    /// Rows holding `keys`, each about `width` bytes wide.
    fn partition(keys: &[i64], width: usize) -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("pad", DataType::Utf8, false),
        ]));
        keys.chunks(BATCH_ROWS)
            .map(|keys| {
                let pads: Vec<String> = keys.iter().map(|key| format!("{key:0width$}")).collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(keys.to_vec())),
                        Arc::new(StringArray::from(pads)),
                    ],
                )
                .expect("batch")
            })
            .collect()
    }

    fn source(partitions: &[Vec<RecordBatch>]) -> Arc<dyn ExecutionPlan> {
        let schema = partitions[0][0].schema();
        MemorySourceConfig::try_new_exec(partitions, schema, None).expect("source")
    }

    /// The rows come out in order, each once, whether the pool holds the merge
    /// and the sort, only one spilling sort, or has no limit. Under every
    /// bounded pool nothing stays reserved afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn runs_and_unsorted_rows_come_out_in_one_order() {
        let runs = 6_i64;
        let batch_rows = i64::try_from(BATCH_ROWS).expect("batch rows");
        let rows = 4 * batch_rows;
        for (width, pool_mib) in [
            (64, None),
            (64, Some(512)),
            (4096, Some(256)),
            (4096, Some(96)),
        ] {
            for unsorted_rows in [0, 8 * batch_rows] {
                let sorted: Vec<_> = (0..runs)
                    .map(|run| {
                        let keys: Vec<i64> = (0..rows).map(|i| i * runs + run).collect();
                        partition(&keys, width)
                    })
                    .collect();
                let mut expected: Vec<i64> = (0..rows * runs).collect();
                let rest = (unsorted_rows > 0).then(|| {
                    let keys: Vec<i64> = (0..unsorted_rows)
                        .map(|i| i * 7919 % unsorted_rows * 3)
                        .collect();
                    expected.extend(&keys);
                    let (left, right) = keys.split_at(keys.len() / 2);
                    source(&[partition(left, width), partition(right, width)])
                });
                expected.sort_unstable();

                let pool: Arc<dyn MemoryPool> = match pool_mib {
                    Some(mib) => Arc::new(GreedyMemoryPool::new(mib * MIB)),
                    None => Arc::new(UnboundedMemoryPool::default()),
                };
                let env = RuntimeEnvBuilder::new()
                    .with_memory_pool(Arc::clone(&pool))
                    .build_arc()
                    .expect("runtime");
                let context = Arc::new(TaskContext::default().with_runtime(env));
                let ordering = LexOrdering::from([PhysicalSortExpr {
                    expr: Arc::new(Column::new("k", 0)),
                    options: SortOptions {
                        descending: false,
                        nulls_first: false,
                    },
                }]);
                let plan = Arc::new(MergeRunsExec::new(ordering, source(&sorted), rest));
                let case = format!("width {width}, pool {pool_mib:?}, unsorted {unsorted_rows}");
                let out = collect(plan, context)
                    .await
                    .unwrap_or_else(|error| panic!("{case}: {error}"));
                let mut keys = Vec::new();
                for batch in &out {
                    let batch_keys = batch.column(0).as_primitive::<Int64Type>().values();
                    let pads = batch.column(1).as_string::<i32>();
                    for (row, key) in batch_keys.iter().enumerate() {
                        assert_eq!(
                            pads.value(row).parse::<i64>().expect("a number"),
                            *key,
                            "{case}: a row kept whole"
                        );
                    }
                    assert_eq!(pads.null_count(), 0, "{case}");
                    keys.extend_from_slice(batch_keys);
                }
                assert!(keys == expected, "{case}: every row once, in order");
                assert_eq!(pool.reserved(), 0, "{case}: nothing left reserved");
            }
        }
    }
}
