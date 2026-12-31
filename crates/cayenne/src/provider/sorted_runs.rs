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

//! Sorted runs: data files whose rows are in a table's configured
//! `cayenne_sort_columns` order.
//!
//! A write in that order records it in each file it writes, after checking
//! every row (see [`vortex_datafusion::SortedFileOrder`]). A file
//! that records the table's current order is a sorted run, and a reader puts
//! runs in partitions of their own and merges them, rather than sorting the
//! table again:
//!
//! * a whole-table rewrite merges the runs with a `SortPreservingMergeExec`,
//!   sorting only the rows not already in runs, so its memory is a batch per
//!   run plus that sort, not the table;
//! * a query's scan advertises each run's order, so an `ORDER BY` on the sort
//!   columns merges the runs rather than sorting the rows.
//!
//! Only the operator's own `cayenne_sort_columns` define runs: an inferred or
//! observed layout key can change between writes, and a run is only useful
//! while the table keeps its order.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion_execution::TaskContext;
use datafusion_physical_expr::LexOrdering;
use datafusion_physical_expr::expressions::Column;
use vortex_datafusion::{SortedColumn, SortedFileOrder};

/// The most sorted-run partitions a whole-table rewrite merges at once. The
/// merge holds a batch of each, and each reads its own file; with more runs
/// than this the rewrite sorts the rows instead.
pub(crate) const MAX_REWRITE_SORTED_RUNS: usize = 256;

/// The fewest sorted-run partitions a query's scan may advertise an order
/// over, whatever its `target_partitions`: enough for a table's compacted runs
/// plus the appends since its last compaction. A scan with more runs than this
/// and than its `target_partitions` advertises no order.
pub(crate) const MIN_QUERY_SORTED_RUNS: usize = 16;

/// Whether a file scan advertises the table's sort order, and on what proof.
#[derive(Debug, Clone)]
pub(crate) enum SortedScanOrdering {
    /// Advertise no order.
    None,
    /// The caller proved the snapshot was written as one globally sorted
    /// sequence of files, with no unsorted branch beside it.
    GlobalSnapshot,
    /// Advertise each partition's order when every listed file is a sorted run
    /// in `order`, over at most `max_partitions` partitions (or the scan's
    /// `target_partitions`, if more).
    Runs {
        order: SortedFileOrder,
        max_partitions: usize,
    },
}

/// Poll the footer check only if its answer can change the plan. With the
/// switch off, even the memory limit is sampled after attestation as before.
pub(super) async fn checked_runs(
    table: &str,
    max_partitions: usize,
    stats_first: bool,
    group: impl Fn() -> (Vec<FileGroup>, usize),
    attest: impl Future<Output = datafusion::common::Result<bool>>,
) -> datafusion::common::Result<Option<Vec<FileGroup>>> {
    let early = stats_first.then(&group);
    let skip = early
        .as_ref()
        .is_some_and(|(groups, limit)| groups.len() > *limit);
    if !skip && !attest.await? {
        telemetry::cayenne::track_sort_check(table, "not_attested");
        return Ok(None);
    }
    let (groups, most_runs) = early.unwrap_or_else(group);
    if groups.len() > most_runs {
        tracing::debug!(
            table,
            runs = groups.len(),
            max_partitions,
            "Sorted runs exceed the partitions an ordered scan may use; scanning unordered"
        );
        telemetry::cayenne::track_sort_check(
            table,
            if skip {
                "skipped_too_many_runs"
            } else {
                "too_many_runs_after_check"
            },
        );
        return Ok(None);
    }
    telemetry::cayenne::track_sort_check(table, "attested");
    Ok(Some(groups))
}

/// `files`, every one a sorted run, grouped so that each group reads its files
/// in `ordering`.
///
/// Files whose statistics show they do not overlap share a group, as
/// `DataFusion`'s statistics split groups them, but only when every file
/// reports no NULL in any sort column: the split compares the non-NULL bounds
/// alone, while a run's NULLs sort at one of its ends, so a run with NULLs
/// placed before another could put its NULLs among the other's rows. Otherwise,
/// and without usable statistics, each file is a group of its own, which is
/// always in order.
#[must_use]
pub(crate) fn group_sorted_runs(
    schema: &SchemaRef,
    files: &[FileGroup],
    ordering: &LexOrdering,
    target_partitions: usize,
) -> Vec<FileGroup> {
    let one_run_per_group = || {
        files
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| FileGroup::new(vec![file.clone()]))
            .collect()
    };
    let Some(sort_indices) = ordering
        .iter()
        .map(|expr| expr.expr.downcast_ref::<Column>().map(Column::index))
        .collect::<Option<Vec<_>>>()
    else {
        return one_run_per_group();
    };
    let no_nulls = files.iter().flat_map(FileGroup::iter).all(|file| {
        file.statistics.as_ref().is_some_and(|statistics| {
            sort_indices.iter().all(|&index| {
                statistics
                    .column_statistics
                    .get(index)
                    .is_some_and(|column| column.null_count == Precision::Exact(0))
            })
        })
    });
    if !no_nulls {
        return one_run_per_group();
    }
    match FileScanConfig::split_groups_by_statistics_with_target_partitions(
        schema,
        files,
        ordering,
        target_partitions.max(1),
    ) {
        Ok(groups) => groups,
        Err(error) => {
            tracing::debug!(%error, "No statistics to chain sorted runs; one run per partition");
            one_run_per_group()
        }
    }
}

/// The order `sort_columns` sorts a stream of `schema` into, as a file attests
/// it, or `None` when they do not sort it.
///
/// Mirrors how `util::stream_utils::sort_stream` resolves each entry, so a
/// write that sorts with it attests the order it wrote: an entry that is
/// itself a column name sorts that column ascending with NULLs last; otherwise
/// `column [ASC|DESC] [NULLS FIRST|LAST]`; an entry that is neither, or names
/// no column of `schema`, leaves the stream unsorted, and so attests nothing.
#[must_use]
pub(crate) fn sorted_file_order(
    sort_columns: &[String],
    schema: &Schema,
) -> Option<SortedFileOrder> {
    let mut columns = Vec::with_capacity(sort_columns.len());
    for entry in sort_columns {
        let (name, options) = if schema.field_with_name(entry.trim()).is_ok() {
            (
                entry.trim(),
                arrow::compute::SortOptions {
                    descending: false,
                    nulls_first: false,
                },
            )
        } else {
            let (name, options) = util::stream_utils::parse_sort_entry(entry)?;
            schema.field_with_name(name).ok()?;
            (name, options)
        };
        columns.push(SortedColumn {
            name: name.to_string(),
            options,
        });
    }
    SortedFileOrder::new(columns)
}

/// `plan`'s rows in `sort_columns` order, in one partition, merging the
/// partitions `plan` already delivers in that order rather than sorting them.
///
/// The partitions of a union whose branches are ordered are merged as they
/// are; a branch that is not ordered is sorted on its own (see
/// [`util::stream_utils::sort_plan`]) and merged with the rest. Any other plan
/// not already in order is sorted whole, as `sort_plan` sorts it. The order
/// equals a single sort of every row; only rows with equal keys may land in a
/// different relative order.
///
/// # Errors
///
/// Returns an error when the ordering or a sort cannot be built.
pub(crate) fn merge_sorted_runs(
    plan: Arc<dyn ExecutionPlan>,
    sort_columns: &[String],
    task_ctx: &TaskContext,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let Some(ordering) = util::stream_utils::build_lex_ordering(&plan.schema(), sort_columns)
    else {
        return util::stream_utils::sort_plan(plan, sort_columns, task_ctx);
    };
    let ordered = ordered_partitions(plan, &ordering, sort_columns, task_ctx)?;
    if ordered.output_partitioning().partition_count() <= 1 {
        return Ok(ordered);
    }
    Ok(Arc::new(SortPreservingMergeExec::new(ordering, ordered)))
}

/// `plan`, with every output partition in `ordering`.
fn ordered_partitions(
    plan: Arc<dyn ExecutionPlan>,
    ordering: &LexOrdering,
    sort_columns: &[String],
    task_ctx: &TaskContext,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if plan
        .equivalence_properties()
        .ordering_satisfy(ordering.clone())?
    {
        return Ok(plan);
    }
    if let Some(union) = plan.downcast_ref::<UnionExec>() {
        // The branches not in order are sorted together, by one `sort_plan`:
        // it sizes its sorts to the memory pool, which sorts planned for each
        // branch apart would each claim in full.
        let mut children = Vec::new();
        let mut unordered = Vec::new();
        for child in union.children() {
            if child
                .equivalence_properties()
                .ordering_satisfy(ordering.clone())?
            {
                children.push(Arc::clone(child));
            } else {
                unordered.push(Arc::clone(child));
            }
        }
        if !unordered.is_empty() {
            let unordered = if unordered.len() == 1 {
                unordered.swap_remove(0)
            } else {
                UnionExec::try_new(unordered)?
            };
            children.push(util::stream_utils::sort_plan(
                unordered,
                sort_columns,
                task_ctx,
            )?);
        }
        return UnionExec::try_new(children);
    }
    util::stream_utils::sort_plan(plan, sort_columns, task_ctx)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::FileGroup;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
    use datafusion::prelude::SessionContext;
    use datafusion_physical_expr::LexOrdering;

    use super::{merge_sorted_runs, sorted_file_order};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]))
    }

    fn batch(rows: &[(&str, i64)]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, i)| *i).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch")
    }

    fn sort_columns() -> Vec<String> {
        vec!["tenant".to_string(), "id".to_string()]
    }

    /// One partition per run, each advertising `ordering` when `sorted`.
    fn runs(partitions: &[Vec<(&str, i64)>], sorted: bool) -> Arc<dyn ExecutionPlan> {
        let partitions: Vec<Vec<RecordBatch>> =
            partitions.iter().map(|rows| vec![batch(rows)]).collect();
        let mut source =
            MemorySourceConfig::try_new(&partitions, schema(), None).expect("memory source");
        if sorted {
            let ordering: LexOrdering =
                util::stream_utils::build_lex_ordering(&schema(), &sort_columns())
                    .expect("ordering");
            source = source
                .try_with_sort_information(vec![ordering])
                .expect("sort information");
        }
        DataSourceExec::from_data_source(source)
    }

    async fn rows(plan: Arc<dyn ExecutionPlan>) -> Vec<(String, i64)> {
        let ctx = SessionContext::new();
        let batches = collect(plan, ctx.task_ctx()).await.expect("collect");
        let mut out = Vec::new();
        for batch in batches {
            let tenants = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("tenant");
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id");
            for row in 0..batch.num_rows() {
                out.push((tenants.value(row).to_string(), ids.value(row)));
            }
        }
        out
    }

    fn expected(mut all: Vec<(&str, i64)>) -> Vec<(String, i64)> {
        // The oracle: a plain sort of every row.
        all.sort_unstable();
        all.into_iter().map(|(t, i)| (t.to_string(), i)).collect()
    }

    #[tokio::test]
    async fn runs_are_merged_without_a_sort() {
        let a = vec![("a", 1), ("b", 5), ("c", 2)];
        let b = vec![("a", 0), ("a", 9), ("d", 1)];
        let ctx = SessionContext::new();
        let plan = merge_sorted_runs(
            runs(&[a.clone(), b.clone()], true),
            &sort_columns(),
            &ctx.task_ctx(),
        )
        .expect("merge");
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("SortPreservingMergeExec"), "{shown}");
        assert!(!shown.contains("SortExec"), "{shown}");
        assert_eq!(rows(plan).await, expected([a, b].concat()));
    }

    #[tokio::test]
    async fn a_union_sorts_only_its_unordered_branch() {
        let a = vec![("a", 1), ("c", 2)];
        let b = vec![("b", 0), ("d", 4)];
        let unsorted = vec![("c", 1), ("a", 7), ("b", 3)];
        let union = UnionExec::try_new(vec![
            runs(&[a.clone(), b.clone()], true),
            runs(std::slice::from_ref(&unsorted), false),
        ])
        .expect("union");
        let ctx = SessionContext::new();
        let plan = merge_sorted_runs(union, &sort_columns(), &ctx.task_ctx()).expect("merge");
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(shown.matches("SortExec").count(), 1, "{shown}");
        assert!(shown.starts_with("SortPreservingMergeExec"), "{shown}");
        assert_eq!(rows(plan).await, expected([a, b, unsorted].concat()));
    }

    #[tokio::test]
    async fn a_union_sorts_its_unordered_branches_together() {
        let a = vec![("a", 1), ("c", 2)];
        let first = vec![("c", 1), ("a", 7)];
        let second = vec![("d", 0), ("b", 3)];
        let union = UnionExec::try_new(vec![
            runs(std::slice::from_ref(&a), true),
            runs(std::slice::from_ref(&first), false),
            runs(std::slice::from_ref(&second), false),
        ])
        .expect("union");
        let ctx = SessionContext::new();
        let plan = merge_sorted_runs(union, &sort_columns(), &ctx.task_ctx()).expect("merge");
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(shown.matches("SortExec").count(), 1, "{shown}");
        assert_eq!(rows(plan).await, expected([a, first, second].concat()));
    }

    #[tokio::test]
    async fn an_unordered_plan_is_sorted_whole() {
        let a = vec![("b", 1), ("a", 2)];
        let b = vec![("c", 0), ("a", 1)];
        let ctx = SessionContext::new();
        let plan = merge_sorted_runs(
            runs(&[a.clone(), b.clone()], false),
            &sort_columns(),
            &ctx.task_ctx(),
        )
        .expect("sort");
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("SortExec"), "{shown}");
        assert_eq!(rows(plan).await, expected([a, b].concat()));
    }

    fn run_file(name: &str, min: i64, max: i64, nulls: usize) -> PartitionedFile {
        use datafusion::common::stats::Precision;
        use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
        let column = ColumnStatistics {
            null_count: Precision::Exact(nulls),
            min_value: Precision::Exact(ScalarValue::Int64(Some(min))),
            max_value: Precision::Exact(ScalarValue::Int64(Some(max))),
            ..ColumnStatistics::new_unknown()
        };
        PartitionedFile::new(name, 100).with_statistics(Arc::new(Statistics {
            num_rows: Precision::Exact(10),
            total_byte_size: Precision::Absent,
            column_statistics: vec![column],
        }))
    }

    fn run_groups(files: Vec<PartitionedFile>) -> Vec<FileGroup> {
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let ordering =
            util::stream_utils::build_lex_ordering(&schema, &["id".to_string()]).expect("ordering");
        super::group_sorted_runs(&schema, &[FileGroup::new(files)], &ordering, 1)
    }

    fn grouped(files: Vec<PartitionedFile>) -> Vec<Vec<String>> {
        run_groups(files)
            .iter()
            .map(|group| {
                group
                    .iter()
                    .map(|file| file.object_meta.location.to_string())
                    .collect()
            })
            .collect()
    }

    #[tokio::test]
    async fn too_many_sorted_runs_skip_attestation() {
        let group = || {
            let files = vec![run_file("a", 1, 5, 0), run_file("b", 3, 9, 0)];
            (run_groups(files), 1)
        };
        let runs = super::checked_runs("test", 1, true, group, async {
            panic!("two overlapping runs cannot fit in one partition")
        })
        .await
        .expect("unordered fallback");
        assert!(runs.is_none());
    }

    #[test]
    fn runs_that_do_not_overlap_share_a_partition_unless_one_has_nulls() {
        assert_eq!(
            grouped(vec![run_file("a", 1, 5, 0), run_file("b", 6, 9, 0)]),
            vec![vec!["a".to_string(), "b".to_string()]]
        );
        // Overlapping runs never share one.
        assert_eq!(
            grouped(vec![run_file("a", 1, 5, 0), run_file("b", 3, 9, 0)]).len(),
            2
        );
        // `a`'s NULLs sort after its 5, and so after `b`'s 6: reading `a` then
        // `b` in one partition would be out of order.
        assert_eq!(
            grouped(vec![run_file("a", 1, 5, 1), run_file("b", 6, 9, 0)]),
            vec![vec!["a".to_string()], vec!["b".to_string()]]
        );
    }

    #[test]
    fn the_attested_order_mirrors_how_the_sort_resolves_entries() {
        let schema = Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("emitted_at", DataType::Int64, false),
            Field::new("id DESC", DataType::Int64, false),
        ]);
        let order = sorted_file_order(
            &[
                " tenant ".to_string(),
                "emitted_at DESC".to_string(),
                "id DESC".to_string(),
            ],
            &schema,
        )
        .expect("order");
        let columns: Vec<_> = order
            .columns()
            .iter()
            .map(|c| (c.name.as_str(), c.options.descending, c.options.nulls_first))
            .collect();
        assert_eq!(
            columns,
            vec![
                ("tenant", false, false),
                // DESC puts NULLs first by default, as `parse_sort_entry` does.
                ("emitted_at", true, true),
                // A column whose name holds a direction keyword is that column.
                ("id DESC", false, false),
            ]
        );
        assert!(sorted_file_order(&["missing".to_string()], &schema).is_none());
        assert!(sorted_file_order(&["tenant sideways".to_string()], &schema).is_none());
        assert!(sorted_file_order(&[], &schema).is_none());
    }
}
