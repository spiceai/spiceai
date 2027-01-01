/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

//! Physical optimizer rules for Cayenne execution plans.
//!
//! # No-spill build-side memory strategy for wide multi-way joins
//!
//! `DataFusion`'s `HashJoinExec` build side is non-spillable. Under the runtime
//! memory pool (`GreedyMemoryPool` wrapped in `TrackConsumersPool`), wide
//! multi-way joins with correlated semi/anti subplans can exhaust the
//! `HashJoinInput[N]` reservations because each build-side hash table
//! independently materializes its full keyspace.
//!
//! The optimizer strategy is layered so each rule handles the part `DataFusion`
//! cannot currently spill or infer on its own:
//!
//! 1. **Logical predicate propagation.**
//!    [`crate::logical_optimizer::CayennePropagateFilterAcrossEquiJoinKeys`]
//!    introduces explicit `InSubquery` filters for equi-join keys when the
//!    selective predicate is on a non-key column. `DataFusion`'s stock
//!    `infer_join_predicates` only fires when the predicate already references
//!    a join key (`WHERE n_nationkey = 5` → `WHERE s_nationkey = 5`). When the
//!    selective filter is on a non-key dimension column, the Cayenne rule
//!    exposes the dimension-to-fact cardinality bound before `push_down_filter`
//!    plants it into scans.
//!
//! 2. **Cross-scan dynamic filter sharing.** When a join's
//!    `Arc<DynamicFilterPhysicalExpr>` is pushed into one
//!    `CayenneAccelerationExec`, [`CayenneDynamicFilterSharing`] installs the
//!    same `Arc` on sibling `CayenneAccelerationExec`s backed by the same
//!    underlying table and equi-joined column set. The shared `Arc` carries the
//!    same `Arc<RwLock<Inner>>` state, so all sibling scans observe the exact
//!    filter values as soon as the producing join accumulates them. Applies to
//!    `Inner`, `LeftSemi`, and `RightSemi` parent joins (anti joins are
//!    excluded — their semantics require the *absence* of a match, so sharing
//!    the filter would drop rows the anti-join is supposed to preserve).
//!
//! 3. **Oversized hash-join sort-merge rewrite.** Any `HashJoinExec` build side
//!    that is too big for the pool leaves a large non-spillable
//!    `HashJoinInput[N]` reservation behind, and dynamic-filter pushdown only
//!    shrinks the probe side, not that build-side table.
//!    [`CayenneAntiJoinSortMergeRewriter`] rewrites such joins to
//!    `SortMergeJoinExec` with explicit spillable `SortExec` inputs. When a
//!    query memory pool is wired through config (the runtime always does this),
//!    it covers any join type sort-merge supports — inner, outer, and semi/anti
//!    — from any source, gated on the estimated build side exceeding its share
//!    of the pool (the smaller of an absolute fraction and an even split across
//!    all hash joins in the plan). With no pool configured it falls back to the
//!    original conservative scope: same-source semi/anti joins above a 10M-row
//!    exact build-side threshold. An embedded `HashJoinExec` projection is
//!    rebuilt as a `ProjectionExec` from the stored indices so a self-join
//!    cannot swap same-named columns (TPC-DS Q75).
//!
//! The ordinary inner-join probe side is handled by `DataFusion`'s *native*
//! hash-join dynamic-filter pushdown. For inner joins (the only shape
//! `DataFusion` pushes join-derived dynamic filters through),
//! `HashJoinExec::gather_filters_for_pushdown` plants an
//! `Arc<DynamicFilterPhysicalExpr>` into the right-side scan during the
//! filter-pushdown phase, and `SharedBuildAccumulator` populates it at
//! execute-time with a combined predicate: min/max **bounds** (for
//! statistics-based row-group/file/segment skipping) *and* a **membership**
//! check — an `InList` for small build sides (within
//! `datafusion.optimizer.hash_join_inlist_pushdown_max_size`, which the Spice
//! runtime session builder sizes from `runtime.query.memory_limit` per
//! partition) or a hash-table lookup for larger ones. This natively supersedes
//! the previous forked
//! `ExactLeftAccumulator` seam (exact `InList` with min/max + bloom fallback),
//! so no Cayenne-specific accumulator swap is required. The
//! `CayenneAccelerationExec` scan already accepts the pushed filter via its
//! `gather_filters_for_pushdown`/`handle_child_pushdown_result` hooks, and
//! [`CayenneDynamicFilterSharing`] then fans it out to equi-joined same-source
//! sibling scans.
//!
//! ## Audit notes
//!
//! * **Cayenne table statistics are `Exact` at the physical-plan boundary.**
//!   The chain `CayenneTableProvider::statistics`
//!   → [`crate::stats::file_statistics_to_df`] returns
//!   `Precision::Exact(num_rows)` whenever the persisted `i64` row count is
//!   non-negative. Per-file `Statistics` are also `Exact` because
//!   `VortexFormat::infer_stats` reads `row_count` from the file footer, and
//!   `SessionConfig::default().collect_statistics()` is `true`, so
//!   `ListingTable::do_collect_statistics` is exercised for every scan.
//!   `CayenneAccelerationExec::partition_statistics` simply delegates to the
//!   inner `DataSourceExec`, so the value reaches `JoinSelection`. Representative
//!   explain plans confirm `should_swap_join_order` picks the smaller side as
//!   build at every level, so poor behavior on wide joins is *not* attributable
//!   to fuzzy stats — the logical optimizer must also avoid preserving SQL
//!   `FROM`-order cross joins when the parent join predicates can be evaluated
//!   inside a selective branch first.
//!
//! * **Build-side projections are minimal.** Every `CayenneAccelerationExec`
//!   in the snapshot terminates in a `DataSourceExec` whose `projection=[...]`
//!   lists only the join keys and the columns referenced above the join.
//!   `DataFusion`'s stock projection pushdown already prunes wider scans down to
//!   `[s_suppkey, s_name, s_nationkey]`, `[o_orderkey, o_orderstatus]`,
//!   `[l_orderkey, l_suppkey]`, etc. No additional `ProjectionExec` insertion
//!   above the build side is required.
//!
//! With these layers active, wide join and semi/anti-join workloads can stay on
//! spillable or pruned execution paths more often.

use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, IntervalUnit, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, NullEquality, extensions_options};
use datafusion::config::{ConfigExtension, ConfigOptions};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::tree_node::PlanContext;
use datafusion::physical_plan::union::InterleaveExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, Distribution, ExecutionPlan, ReplaceChildrenOptions, StatisticsArgs,
    StatisticsContext,
};
use datafusion_common::JoinSide;
use datafusion_common::stats::Precision;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_physical_expr::expressions::{Column, UnKnownColumn};
use datafusion_physical_expr::{AcrossPartitions, PhysicalExpr};
use datafusion_physical_plan::repartition::RepartitionExec;
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use runtime_datafusion::extension::bytes_processed::BytesProcessedExec;
use runtime_datafusion::join_accumulator::{
    DEFAULT_MAXIMUM_SHARED_INLIST_MEMORY_BYTES, ExactLeftAccumulator,
};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use vortex_datafusion::VortexSource;

use crate::maintained_aggregate::{
    MaintainedAggregateExec, MaintainedAggregateRegistry, PredicateConjuncts,
    aggregate_shape_is_maintainable,
};
use crate::provider::CayenneAccelerationExec;
use crate::provider::delete::{Int64PkDeletionFilterExec, KeyBasedDeletionFilterExec};
use crate::provider::scan::{ScanDynamicFilter, ScanIdentity};

/// Optimizer rule that rewrites `HashJoinExec` nodes to use `ExactLeftAccumulator`
/// when the probe side is a `CayenneAccelerationExec`.
///
/// Opt-in: this rule is only registered when the runtime
/// `cayenne_optimizer_rules.exact_join_filter` flag is enabled. By default the
/// ordinary inner-join probe filter is handled by `DataFusion`'s native
/// hash-join dynamic-filter pushdown (whose `InList` budget is raised in the
/// runtime session builder's `configure_hash_join_memory_limits`).
#[derive(Default)]
pub struct CayenneJoinRewriter;

impl CayenneJoinRewriter {
    /// Create a new `CayenneJoinRewriter` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

/// Shares already-pushed hash-join dynamic filters between same-source Cayenne
/// scans when the current hash join proves the relevant columns are equi-joined.
#[derive(Default)]
pub struct CayenneDynamicFilterSharing;

impl CayenneDynamicFilterSharing {
    /// Create a new `CayenneDynamicFilterSharing` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

/// Rewrites exact aggregate queries over Cayenne scans to a table-maintained
/// aggregate batch when the scan and registry epochs match.
#[derive(Default)]
pub struct CayenneMaintainedAggregateRewriter;

impl CayenneMaintainedAggregateRewriter {
    /// Create a new `CayenneMaintainedAggregateRewriter` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl std::fmt::Debug for CayenneMaintainedAggregateRewriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneMaintainedAggregateRewriter")
            .finish()
    }
}

/// Folds whole-table aggregates over an *unfiltered* Cayenne scan into a literal
/// one-row result computed from the scan's Vortex file statistics, avoiding the
/// scan entirely.
///
/// This complements `DataFusion`'s built-in `AggregateStatistics` rule, which only
/// covers `COUNT`/`MIN`/`MAX` (the aggregate UDFs that implement
/// `value_from_stats`). This rule additionally folds `SUM` and `AVG` — and, so
/// that mixed queries like `SELECT COUNT(*), SUM(v) FROM t` fold as a whole,
/// also handles `COUNT`/`MIN`/`MAX` when they appear alongside `SUM`/`AVG`.
///
/// Unlike [`CayenneMaintainedAggregateRewriter`], no registry or freshness epoch
/// is involved: the answer comes from the file footer surfaced through
/// [`crate::provider::CayenneAccelerationExec`]'s statistics. Soundness rests on
/// two guards in [`Self::optimize`]: the scan must carry no pushed-down filter,
/// and every statistic consumed must be `Precision::Exact` (see
/// [`crate::stats_aggregate`]).
#[derive(Default)]
pub struct CayenneStatsAggregateRewriter;

impl CayenneStatsAggregateRewriter {
    /// Create a new `CayenneStatsAggregateRewriter` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl std::fmt::Debug for CayenneStatsAggregateRewriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneStatsAggregateRewriter").finish()
    }
}

impl std::fmt::Debug for CayenneDynamicFilterSharing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneDynamicFilterSharing").finish()
    }
}

/// Lets a partial aggregate over a Cayenne table take the partial states of
/// data files it aggregated in earlier runs from the table's per-file aggregate
/// cache, and aggregate only the files that changed: new files, the file a
/// moving time window cuts through, and the unflushed in-memory rows. Wraps
/// each such partial `AggregateExec` in a `CayenneFileAggregateExec`; see
/// `crate::provider::file_aggregate_cache` for what is cached and why the
/// answer is exact.
#[derive(Default)]
pub struct CayenneFileAggregateCacheRewriter;

impl CayenneFileAggregateCacheRewriter {
    /// Create a new `CayenneFileAggregateCacheRewriter` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl std::fmt::Debug for CayenneFileAggregateCacheRewriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneFileAggregateCacheRewriter").finish()
    }
}

/// Has a top-K (`ORDER BY ... LIMIT`) read a Cayenne scan's files best first: the
/// newest first for `ORDER BY ts DESC`. The top-K's dynamic filter then skips the
/// files whose statistics cannot beat the rows it already holds.
///
/// The scan is found by the filter it holds, which names the sort column as the
/// scan's table does, so projections and unions may stand between the two. See
/// [`VortexSource::with_file_read_order`].
///
/// A small top-K also keeps one heap instead of one for each partition. Its filter
/// drops nothing until a heap is full, and when matches are rare no one partition
/// may read enough of them to fill its own.
#[derive(Default)]
pub struct CayenneTopKFileOrder;

/// The largest `LIMIT` whose top-K keeps one heap. A larger one would put more
/// rows through a single thread before its filter starts to drop them.
const ONE_HEAP_MAX_FETCH: usize = 1024;

impl CayenneTopKFileOrder {
    /// Create a new `CayenneTopKFileOrder` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl std::fmt::Debug for CayenneTopKFileOrder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneTopKFileOrder").finish()
    }
}

impl PhysicalOptimizerRule for CayenneTopKFileOrder {
    fn name(&self) -> &'static str {
        "CayenneTopKFileOrder"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_down(|node| {
            if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>() {
                let Some(sort) = top_k_of_each_partition(merge.input()) else {
                    return Ok(Transformed::no(node));
                };
                let one_heap = with_one_heap(merge.input())?;
                // The merge may also sort by a column that is constant in each
                // partition. The partitions' rows are then not comparable by what the
                // top-K sorts by, so neither one heap nor one file order fits them all.
                if !one_heap
                    .equivalence_properties()
                    .ordering_satisfy(merge.expr().clone())?
                {
                    return Ok(Transformed::no(node));
                }
                // Each partition's top-K returns up to its limit, so one may stand in for
                // them only where the merge keeps no more. Over an input with an order each
                // may stop early, which one over the coalesced partitions could not.
                let fits = sort
                    .fetch()
                    .is_some_and(|fetch| fetch <= ONE_HEAP_MAX_FETCH)
                    && sort.fetch() == merge.fetch()
                    && sort.input().output_ordering().is_none();
                if fits {
                    return with_child(node, one_heap).map(Transformed::yes);
                }
                let input = files_best_first(merge.input(), sort)?;
                return with_child_if_changed(node, input);
            }
            let Some(sort) = node.downcast_ref::<SortExec>() else {
                return Ok(Transformed::no(node));
            };
            // Partitions that each keep a top-K share its filter, which is right only
            // for the merge above, and that merge answers for them.
            if node.output_partitioning().partition_count() > 1 {
                return Ok(Transformed::no(node));
            }
            let input = files_best_first(sort.input(), sort)?;
            with_child_if_changed(node, input)
        })
        .data()
    }
}

fn with_child(
    plan: Arc<dyn ExecutionPlan>,
    child: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

fn with_child_if_changed(
    plan: Arc<dyn ExecutionPlan>,
    child: Transformed<Arc<dyn ExecutionPlan>>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if child.transformed {
        with_child(plan, child.data).map(Transformed::yes)
    } else {
        Ok(Transformed::no(plan))
    }
}

/// `plan` with every scan that holds the filter of the top-K `sort` reading its files
/// best first.
fn files_best_first(
    plan: &Arc<dyn ExecutionPlan>,
    sort: &SortExec,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(filter) = top_k_filter(sort) else {
        return Ok(Transformed::no(Arc::clone(plan)));
    };
    let descending = sort.expr().first().options.descending;
    Arc::clone(plan).transform_up(|scan| {
        Ok(match with_files_best_first(&scan, filter, descending) {
            Some(ordered) => Transformed::yes(ordered),
            None => Transformed::no(scan),
        })
    })
}

/// Whether a comparison orders the values of a type as a sort does. For floats it does
/// not, because -0.0 and 0.0 are equal to it, nor for a null inside a list.
fn compares_as_it_sorts(data_type: &DataType) -> bool {
    data_type.is_integer()
        || data_type.is_decimal()
        || data_type.is_temporal()
        || data_type.is_string()
}

/// The id of the dynamic filter a top-K produces. `None` for a full sort, and for one
/// whose filter may compare rows unlike the sort does: the rows it drops would then
/// depend on the order they arrive in.
fn top_k_filter(sort: &SortExec) -> Option<u64> {
    let schema = sort.input().schema();
    let types = sort.expr().iter().map(|by| by.expr.data_type(&schema));
    let types = types.collect::<Result<Vec<_>>>().ok()?;
    let produced = sort.dynamic_expressions_produced();
    let filter = produced.first()?.expression_id()?;
    let alike = types.iter().all(compares_as_it_sorts)
        && scans_compare_columns_of(sort.input(), filter, &types).ok()?;
    alike.then_some(filter)
}

/// Whether each scan in `plan` that holds the top-K filter `filter` compares columns of
/// its table that have the `types` the top-K sorts by. A scan that has to cast a column
/// may round the value it compares the column with, and skip a file that holds a result.
fn scans_compare_columns_of(
    plan: &Arc<dyn ExecutionPlan>,
    filter: u64,
    types: &[DataType],
) -> Result<bool> {
    let mut alike = true;
    plan.apply(|scan| {
        if !scan.children().is_empty() {
            return Ok(TreeNodeRecursion::Continue);
        }
        let table = vortex_scan(scan).map(|(_, source)| source.table_schema().table_schema());
        scan.apply_expressions(&mut |root| {
            root.apply(|expr| {
                if expr.expression_id() != Some(filter) {
                    return Ok(TreeNodeRecursion::Continue);
                }
                let compared = expr.children().into_iter().map(|child| {
                    let column = child.downcast_ref::<Column>()?;
                    Some(table?.fields().get(column.index())?.data_type())
                });
                alike &= compared.eq(types.iter().map(Some));
                Ok(TreeNodeRecursion::Jump)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(alike)
}

/// The top-K that `plan` runs in each of its partitions, when a Cayenne scan holds its
/// filter. Only nodes that return every row of their one input may stand above it.
fn top_k_of_each_partition(plan: &Arc<dyn ExecutionPlan>) -> Option<&SortExec> {
    if plan.is::<CayenneAccelerationExec>()
        || plan.is::<SchemaCastScanExec>()
        || plan.is::<ProjectionExec>()
    {
        let [child] = plan.children()[..] else {
            return None;
        };
        return top_k_of_each_partition(child);
    }
    let sort = plan.downcast_ref::<SortExec>()?;
    let filter = top_k_filter(sort)?;
    let held = sort
        .input()
        .exists(|scan| Ok(filter_column(scan, filter).is_some()));
    (sort.preserve_partitioning() && held.ok()?).then_some(sort)
}

/// `plan` with its [`top_k_of_each_partition`] keeping one heap over all of them.
fn with_one_heap(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(sort) = plan.downcast_ref::<SortExec>() else {
        return with_child(Arc::clone(plan), with_one_heap(plan.children()[0])?);
    };
    // Both steps keep the filter that the scans hold.
    let input = Arc::new(CoalescePartitionsExec::new(Arc::clone(sort.input())));
    let sort = sort.clone().with_preserve_partitioning(false);
    with_child(Arc::new(sort), input)
}

fn vortex_scan(scan: &Arc<dyn ExecutionPlan>) -> Option<(&FileScanConfig, &VortexSource)> {
    let config = scan
        .downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()?;
    let source = config.file_source().downcast_ref::<VortexSource>()?;
    Some((config, source))
}

/// The table column that the top-K filter `filter` compares first, or `None` when
/// `scan` is not a Vortex scan holding that filter on a column of its table.
fn filter_column(scan: &Arc<dyn ExecutionPlan>, filter: u64) -> Option<usize> {
    let (_, source) = vortex_scan(scan)?;
    let mut column = None;
    source
        .apply_expressions(&mut |root| {
            root.apply(|expr| {
                if expr.expression_id() != Some(filter) {
                    return Ok(TreeNodeRecursion::Continue);
                }
                // The filter's first child is the top-K's first sort column.
                column = expr
                    .children()
                    .first()
                    .and_then(|child| child.downcast_ref::<Column>())
                    .map(Column::index);
                Ok(TreeNodeRecursion::Stop)
            })
        })
        .ok()?;
    column
}

/// `scan` reading its files best first for the top-K whose dynamic filter is
/// `filter`, or `None` when it is not a Vortex scan holding that filter on a
/// column of its table.
fn with_files_best_first(
    scan: &Arc<dyn ExecutionPlan>,
    filter: u64,
    descending: bool,
) -> Option<Arc<dyn ExecutionPlan>> {
    let column = filter_column(scan, filter)?;
    let (config, source) = vortex_scan(scan)?;
    let mut config = config.clone();
    config.file_source = Arc::new(source.clone().with_file_read_order(column, descending));
    let exec = scan.downcast_ref::<DataSourceExec>()?.clone();
    Some(Arc::new(exec.with_data_source(Arc::new(config))))
}

impl PhysicalOptimizerRule for CayenneFileAggregateCacheRewriter {
    fn name(&self) -> &'static str {
        "CayenneFileAggregateCacheRewriter"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_down(|node| {
            // Already wrapped: never wrap the aggregate beneath again.
            if node.is::<crate::provider::file_aggregate_exec::CayenneFileAggregateExec>() {
                return Ok(Transformed::new(
                    node,
                    false,
                    datafusion::common::tree_node::TreeNodeRecursion::Jump,
                ));
            }
            match crate::provider::file_aggregate_exec::wrap_partial_aggregate(&node) {
                Some(wrapped) => Ok(Transformed::new(
                    wrapped,
                    true,
                    datafusion::common::tree_node::TreeNodeRecursion::Jump,
                )),
                None => Ok(Transformed::no(node)),
            }
        })
        .data()
    }
}

/// Rewrites large Cayenne hash joins to sort-merge joins when the build side is
/// large enough to risk exhausting the query memory pool.
///
/// `DataFusion`'s `HashJoinExec` always materializes its left input as a
/// non-spillable build-side hash table, regardless of join type, so a build
/// side too big for the pool fails the query outright. When a query memory pool
/// is wired through config (the runtime always does this), any join type that
/// sort-merge supports — inner, left/right/full outer, and semi/anti — whose
/// estimated build side would not fit its share of the pool is rewritten to a
/// `SortMergeJoinExec` with spillable `SortExec` inputs. A build side that
/// exceeds only the per-join fair share, rather than the absolute pool
/// fraction, must also clear `sort_merge_min_rows`, so a query holding many
/// joins open does not push mid-size ones onto the slower plan. Smaller joins, and
/// (when no pool is configured) everything but same-source semi/anti joins, are
/// left as hash joins because that is usually the faster plan. Joins that carry
/// an embedded output projection are also left alone — `HashJoinExec` exposes
/// no accessor to reconstruct the projection onto a sort-merge join — and fall
/// back to the deterministic `runtime.query.prefer_hash_join` knob.
#[derive(Default)]
pub struct CayenneAntiJoinSortMergeRewriter;

/// Build-side row floor below which the in-memory hash table is usually faster
/// than two explicit sort buffers. See `sort_merge_min_rows` for how each path
/// applies it — the no-pool path additionally scopes itself to same-source
/// semi/anti joins with a `Precision::Exact` count, so this is not the whole
/// test there.
const ANTI_JOIN_SORT_MERGE_MIN_ROWS: usize = 10_000_000;
const ANTI_JOIN_SORT_MERGE_MEMORY_POOL_FRACTION: f64 = 0.125;
const EXACT_JOIN_FILTER_MIN_PROBE_ROWS: usize = 100_000;
const EXACT_JOIN_FILTER_MIN_PROBE_TO_BUILD_RATIO: usize = 10;

extensions_options! {
    /// Cayenne optimizer configuration.
    pub struct CayenneOptimizerConfig {
        /// Minimum LEFT/build-side row count before rewriting a hash join to sort-merge. A build side estimated past `sort_merge_memory_pool_fraction` of the pool is rewritten whatever its row count; below that, a build side exceeding only its even share of the pool must also clear this floor.
        pub sort_merge_min_rows: usize, default = ANTI_JOIN_SORT_MERGE_MIN_ROWS

        /// Fraction of the query memory pool that the estimated hash-join build side must exceed before rewriting to sort-merge. Set to 0 to disable the memory gate.
        pub sort_merge_memory_pool_fraction: f64, default = ANTI_JOIN_SORT_MERGE_MEMORY_POOL_FRACTION

        /// Effective query memory pool size in bytes. Runtime wiring sets this from `runtime.query.memory_limit`; direct DataFusion users can leave it unset to use the row-count gate only.
        pub sort_merge_memory_pool_bytes: Option<usize>, default = None

        /// Maximum estimated LEFT/build-side join-key bytes before preserving DataFusion's default hash-join accumulator instead of using Cayenne's exact in-list accumulator.
        pub exact_join_filter_max_bytes: usize, default = DEFAULT_MAXIMUM_SHARED_INLIST_MEMORY_BYTES

        /// Minimum known RIGHT/probe-side row count before using Cayenne's exact in-list accumulator.
        pub exact_join_filter_min_probe_rows: usize, default = EXACT_JOIN_FILTER_MIN_PROBE_ROWS

        /// Minimum known RIGHT/probe-side to LEFT/build-side row-count ratio before using Cayenne's exact in-list accumulator. Set to 0 to disable the ratio gate.
        pub exact_join_filter_min_probe_to_build_ratio: usize, default = EXACT_JOIN_FILTER_MIN_PROBE_TO_BUILD_RATIO
    }
}

impl ConfigExtension for CayenneOptimizerConfig {
    const PREFIX: &'static str = "cayenne";
}

impl CayenneAntiJoinSortMergeRewriter {
    /// Create a new `CayenneAntiJoinSortMergeRewriter` optimizer rule.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl std::fmt::Debug for CayenneAntiJoinSortMergeRewriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneAntiJoinSortMergeRewriter").finish()
    }
}

impl PhysicalOptimizerRule for CayenneAntiJoinSortMergeRewriter {
    fn name(&self) -> &'static str {
        "CayenneAntiJoinSortMergeRewriter"
    }

    fn schema_check(&self) -> bool {
        false
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        // The fair-share memory gate divides the pool across every hash join in
        // the plan, so count them once up front (the original plan's join count
        // is the concurrency pressure we are budgeting against).
        let hash_join_count = count_hash_joins(&plan);
        // Each node's data says whether a plan above it relies on its partitioning.
        PlanContext::<bool>::new_default(plan)
            .transform_down(|mut node| {
                let rewritten = match node.plan.downcast_ref::<HashJoinExec>() {
                    Some(hash_join) => {
                        try_rewrite_oversized_join(hash_join, config, hash_join_count, node.data)?
                    }
                    None => None,
                };
                let transformed = rewritten.is_some();
                if let Some(plan) = rewritten {
                    let partitioning_used = node.data;
                    node = PlanContext::new_default(plan);
                    node.data = partitioning_used;
                }
                let used = child_partitioning_used(node.plan.as_ref(), node.data);
                for (child, used) in node.children.iter_mut().zip(used) {
                    child.data = used;
                }
                Ok(Transformed::new_transformed(node, transformed))
            })
            .data()
            .map(|root| root.plan)
    }
}

/// For each child of `plan`, whether `plan` or a node above it relies on how that
/// child partitions its rows. `used` is the answer for `plan` itself.
fn child_partitioning_used(plan: &dyn ExecutionPlan, used: bool) -> Vec<bool> {
    let replaces_partitioning = plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<SortPreservingMergeExec>();
    // `InterleaveExec` needs equally partitioned inputs but declares no distribution.
    let inherited = plan.is::<InterleaveExec>() || (used && !replaces_partitioning);
    plan.input_distribution_requirements()
        .per_child_distributions()
        .map(|distribution| {
            inherited
                || !matches!(
                    distribution,
                    Distribution::UnspecifiedDistribution | Distribution::SinglePartition
                )
        })
        .collect()
}

impl PhysicalOptimizerRule for CayenneDynamicFilterSharing {
    fn name(&self) -> &'static str {
        "CayenneDynamicFilterSharing"
    }

    fn schema_check(&self) -> bool {
        false
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_down(|node| {
            let Some(hash_join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };

            let (left_additions, right_additions) = filter_additions_for_join(hash_join);
            if left_additions.is_empty() && right_additions.is_empty() {
                return Ok(Transformed::no(node));
            }

            let (left, left_changed) =
                apply_filter_additions(Arc::clone(hash_join.left()), &left_additions, config)?;
            let (right, right_changed) =
                apply_filter_additions(Arc::clone(hash_join.right()), &right_additions, config)?;

            if !left_changed && !right_changed {
                return Ok(Transformed::no(node));
            }

            let new_node = node.replace_children(
                vec![left, right],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            Ok(Transformed::yes(new_node))
        })
        .data()
    }
}

impl PhysicalOptimizerRule for CayenneMaintainedAggregateRewriter {
    fn name(&self) -> &'static str {
        "CayenneMaintainedAggregateRewriter"
    }

    fn schema_check(&self) -> bool {
        false
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_down(|node| {
            let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some((source, scan_epoch, query_aggregate, filter)) =
                maintained_aggregate_source_for_aggregate(aggregate)
            else {
                return Ok(Transformed::no(node));
            };
            let Some(batch) = source.batch_for_aggregate_with_output(
                query_aggregate,
                aggregate,
                scan_epoch,
                filter,
            )?
            else {
                return Ok(Transformed::no(node));
            };

            Ok(Transformed::yes(
                Arc::new(MaintainedAggregateExec::try_new(batch)?) as Arc<dyn ExecutionPlan>,
            ))
        })
        .data()
    }
}

/// A Cayenne maintained-aggregate scan source reached during plan descent: the
/// registry, the scan's freshness epoch, and the predicate every row reaching the
/// aggregate satisfied (the query's `WHERE`, wherever planning put it).
type MaintainedAggregateSource<'a> = (
    &'a Arc<MaintainedAggregateRegistry>,
    u64,
    PredicateConjuncts,
);

type MaintainedAggregateMatch<'a> = (
    &'a Arc<MaintainedAggregateRegistry>,
    u64,
    &'a AggregateExec,
    PredicateConjuncts,
);

fn maintained_aggregate_source_for_aggregate(
    aggregate: &AggregateExec,
) -> Option<MaintainedAggregateMatch<'_>> {
    match aggregate.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => {
            maintained_aggregate_source(aggregate.input())
                .map(|(source, scan_epoch, filter)| (source, scan_epoch, aggregate, filter))
        }
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            let partial = maintained_aggregate_partial_input(aggregate.input())?;
            if !is_simple_partial_aggregate(partial) {
                return None;
            }
            maintained_aggregate_source(partial.input())
                .map(|(source, scan_epoch, filter)| (source, scan_epoch, partial, filter))
        }
        AggregateMode::Partial | AggregateMode::PartialReduce => None,
    }
}

#[expect(deprecated)]
fn maintained_aggregate_partial_input(plan: &Arc<dyn ExecutionPlan>) -> Option<&AggregateExec> {
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        return Some(aggregate);
    }

    if !plan.is::<RepartitionExec>()
        && !plan.is::<datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec>()
        && !plan.is::<datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec>()
    {
        return None;
    }

    let children = plan.children();
    if children.len() != 1 {
        return None;
    }
    maintained_aggregate_partial_input(children[0])
}

fn is_simple_partial_aggregate(aggregate: &AggregateExec) -> bool {
    matches!(aggregate.mode(), AggregateMode::Partial) && aggregate_shape_is_maintainable(aggregate)
}

#[expect(deprecated)]
fn maintained_aggregate_source(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<MaintainedAggregateSource<'_>> {
    if let Some(cayenne_scan) = plan.downcast_ref::<CayenneAccelerationExec>() {
        // Soundness guard. A maintained view answers for the live rows its filter
        // selects, so it may stand in for this scan only when the scan produces
        // exactly those rows. Reaching the bare scan says nothing about that:
        // physical `FilterPushdown` can move a `WHERE` into the scan (onto a Vortex
        // source, or into a `FilterExec` on a branch that cannot evaluate it) and
        // remove the `FilterExec` above, and a subquery `LIMIT` becomes a fetch
        // inside the scan. So the predicate is read off the scan's own subtree,
        // and a scan whose rows no predicate describes declines, leaving the real
        // scan and aggregate to run. The view also describes the stored values, so
        // a projection pushed into the scan that computes a column under a table
        // column's name declines it too.
        if !cayenne_scan.outputs_table_columns() {
            return None;
        }
        let predicate = cayenne_scan.relation_predicate()?;
        return cayenne_scan
            .maintained_aggregates()
            .map(|(registry, scan_epoch)| (registry, scan_epoch, predicate));
    }

    // A `FilterExec` between the aggregate and the Cayenne scan is a `WHERE` that
    // stayed above the scan (e.g. CH-benCH q1/q6 when its predicate is not pushed
    // down). Its conjuncts narrow the rows further, so they join the scan's.
    if let Some(filter_exec) = plan.downcast_ref::<datafusion_physical_plan::filter::FilterExec>() {
        let (registry, scan_epoch, mut predicate) =
            maintained_aggregate_source(filter_exec.input())?;
        predicate.try_add_predicate(filter_exec.predicate())?;
        return Some((registry, scan_epoch, predicate));
    }

    // Planning trims the scan's output to the columns the aggregate reads with a
    // projection that selects each one under its own name. That changes no value
    // the aggregate sees, and the aggregate's inputs are matched to the view by
    // name, so the view still applies. A projection that computes or renames a
    // column does not pass: the aggregate would see a different value under a
    // table column's name.
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let selects_own_columns = projection.expr().iter().all(|projected| {
            projected
                .expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column.name() == projected.alias)
        });
        if !selects_own_columns {
            return None;
        }
        return maintained_aggregate_source(projection.input());
    }

    if !plan.is::<RepartitionExec>()
        && !plan.is::<datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec>()
        && !plan.is::<SchemaCastScanExec>()
        && !plan.is::<datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec>()
    {
        return None;
    }

    let children = plan.children();
    if children.len() != 1 {
        return None;
    }
    maintained_aggregate_source(children[0])
}

impl PhysicalOptimizerRule for CayenneStatsAggregateRewriter {
    fn name(&self) -> &'static str {
        "CayenneStatsAggregateRewriter"
    }

    fn schema_check(&self) -> bool {
        false
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_down(|node| {
            let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some((query_aggregate, scan)) = stats_aggregate_source_for_aggregate(aggregate)
            else {
                return Ok(Transformed::no(node));
            };

            // Soundness guard #1: whole-file statistics describe the unfiltered
            // file. A scan evaluating a pushed-down predicate (or dynamic join
            // filter) returns a row subset whose aggregate the footer cannot
            // answer, so decline and leave the real scan+aggregate in place. A
            // scan restricted only by conjuncts its listed files prove reads
            // every row of those files, and its statistics are theirs.
            if scan.has_row_filter() {
                return Ok(Transformed::no(node));
            }

            // Statistics of the aggregate's input are aligned to the schema the
            // aggregate's column indices reference. Soundness guard #2 lives in
            // `stats_aggregate_batch`: every value consumed must be `Exact`.
            let Ok(input_stats) = StatisticsContext::new()
                .compute(query_aggregate.input().as_ref(), &StatisticsArgs::new())
            else {
                return Ok(Transformed::no(node));
            };
            let Some(batch) = crate::stats_aggregate::stats_aggregate_batch(
                query_aggregate,
                aggregate,
                &input_stats,
            )?
            else {
                return Ok(Transformed::no(node));
            };

            Ok(Transformed::yes(
                Arc::new(MaintainedAggregateExec::try_new(batch)?) as Arc<dyn ExecutionPlan>,
            ))
        })
        .data()
    }
}

/// Locate the aggregate that defines the stats-foldable shape and the Cayenne
/// scan beneath it, mirroring the partial/final handling of
/// [`maintained_aggregate_source_for_aggregate`]. Returns the *query* aggregate
/// (the `Partial` under a `Final`, or the `Single` node) paired with the scan.
fn stats_aggregate_source_for_aggregate(
    aggregate: &AggregateExec,
) -> Option<(&AggregateExec, &CayenneAccelerationExec)> {
    match aggregate.mode() {
        AggregateMode::Single | AggregateMode::SinglePartitioned => {
            cayenne_scan_input(aggregate.input()).map(|scan| (aggregate, scan))
        }
        AggregateMode::Final | AggregateMode::FinalPartitioned => {
            let partial = maintained_aggregate_partial_input(aggregate.input())?;
            if !matches!(partial.mode(), AggregateMode::Partial) {
                return None;
            }
            cayenne_scan_input(partial.input()).map(|scan| (partial, scan))
        }
        AggregateMode::Partial | AggregateMode::PartialReduce => None,
    }
}

/// Descend through statistics-preserving passthrough nodes to the
/// [`CayenneAccelerationExec`] beneath an aggregate's input, mirroring the
/// allowlist in [`maintained_aggregate_source`].
#[expect(deprecated)]
fn cayenne_scan_input(plan: &Arc<dyn ExecutionPlan>) -> Option<&CayenneAccelerationExec> {
    if let Some(cayenne_scan) = plan.downcast_ref::<CayenneAccelerationExec>() {
        return Some(cayenne_scan);
    }

    // A projection that selects columns under their own names, as planning
    // leaves to trim the scan's output, changes no value. The fold reads the
    // statistics of the aggregate's input through it.
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let selects_own_columns = projection.expr().iter().all(|projected| {
            projected
                .expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column.name() == projected.alias)
        });
        return if selects_own_columns {
            cayenne_scan_input(projection.input())
        } else {
            None
        };
    }

    if !plan.is::<RepartitionExec>()
        && !plan.is::<datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec>()
        && !plan.is::<SchemaCastScanExec>()
        && !plan.is::<datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec>()
    {
        return None;
    }

    let children = plan.children();
    if children.len() != 1 {
        return None;
    }
    cayenne_scan_input(children[0])
}

#[derive(Clone)]
struct CayenneScanSummary {
    identity: Arc<ScanIdentity>,
    columns: BTreeSet<String>,
    schema_fields: Vec<(String, DataType)>,
    dynamic_filters: Vec<ScanDynamicFilter>,
}

#[derive(Clone)]
struct FilterAddition {
    identity: Arc<ScanIdentity>,
    schema_fields: Vec<(String, DataType)>,
    filter: Arc<dyn PhysicalExpr>,
}

fn filter_additions_for_join(
    hash_join: &HashJoinExec,
) -> (Vec<FilterAddition>, Vec<FilterAddition>) {
    // `Inner`, `LeftSemi`, and `RightSemi` all preserve the equi-key domain:
    // a dynamic filter built from one side is also a valid filter for an
    // equi-joined same-source scan on the other side. `LeftAnti`/`RightAnti`
    // do not — their output requires the absence of a match, so propagating
    // the filter would drop rows that should be retained.
    if !matches!(
        *hash_join.join_type(),
        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi,
    ) {
        return (Vec::new(), Vec::new());
    }
    if hash_join.null_equality() != NullEquality::NullEqualsNothing {
        return (Vec::new(), Vec::new());
    }

    let left_scans = collect_cayenne_scans(hash_join.left());
    let right_scans = collect_cayenne_scans(hash_join.right());
    if left_scans.is_empty() || right_scans.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let right_scans_by_identity = scans_by_identity(&right_scans);

    let mut pair_columns: HashMap<(usize, usize), BTreeSet<String>> = HashMap::new();
    for (left_key, right_key) in hash_join.on() {
        let Some(left_key) = left_key.downcast_ref::<Column>() else {
            continue;
        };
        let Some(right_key) = right_key.downcast_ref::<Column>() else {
            continue;
        };

        // A dynamic filter on one scan constrains the other only if each join key
        // carries that scan column's values. A key with the right name can hold
        // anything else (`t.c + 1 AS c`, or a `UNION` of two tables), so resolve
        // each key to the scan column it actually reads.
        let (Some((left_identity, scan_column)), Some((right_identity, right_scan_column))) = (
            scan_column_lineage(hash_join.left(), left_key.index()),
            scan_column_lineage(hash_join.right(), right_key.index()),
        ) else {
            continue;
        };
        if left_identity != right_identity || scan_column != right_scan_column {
            continue;
        }

        let matching_pairs = same_source_pairs_for_column(
            &left_scans,
            &right_scans,
            &right_scans_by_identity,
            &scan_column,
            &scan_column,
        );
        let [(left_index, right_index)] = matching_pairs.as_slice() else {
            continue;
        };
        if left_scans[*left_index].identity != left_identity
            || left_scans[*left_index].schema_fields != right_scans[*right_index].schema_fields
        {
            continue;
        }

        pair_columns
            .entry((*left_index, *right_index))
            .or_default()
            .insert(scan_column);
    }

    let mut left_additions = Vec::new();
    let mut right_additions = Vec::new();

    for ((left_index, right_index), shared_columns) in pair_columns {
        let left_scan = &left_scans[left_index];
        let right_scan = &right_scans[right_index];

        for filter in &left_scan.dynamic_filters {
            if filter.columns().is_subset(&shared_columns) {
                push_filter_addition(
                    &mut right_additions,
                    Arc::clone(&right_scan.identity),
                    right_scan.schema_fields.clone(),
                    Arc::clone(filter.filter()),
                );
            }
        }

        for filter in &right_scan.dynamic_filters {
            if filter.columns().is_subset(&shared_columns) {
                push_filter_addition(
                    &mut left_additions,
                    Arc::clone(&left_scan.identity),
                    left_scan.schema_fields.clone(),
                    Arc::clone(filter.filter()),
                );
            }
        }
    }

    (left_additions, right_additions)
}

fn try_rewrite_oversized_join(
    hash_join: &HashJoinExec,
    config: &ConfigOptions,
    hash_join_count: usize,
    partitioning_used: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    // `SortMergeJoinExec` supports these join types with spillable, explicitly
    // sorted inputs. Inner and outer joins are included here (unlike the legacy
    // path below) because a large inner/outer build side is just as
    // non-spillable as a semi/anti one — `HashJoinExec`'s dynamic-filter
    // pushdown shrinks the *probe* side, not the build-side hash table that
    // actually exhausts the pool.
    if !matches!(
        hash_join.join_type(),
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::RightSemi
            | JoinType::LeftAnti
            | JoinType::RightAnti,
    ) {
        return Ok(None);
    }

    // Sorted-merge inputs rely on the default null-comparison semantics.
    if hash_join.null_equality() != NullEquality::NullEqualsNothing {
        return Ok(None);
    }

    // `x NOT IN (subquery)` plans as a null-aware anti join: a NULL among the
    // subquery's values leaves no row selected, and a NULL `x` is never selected.
    // `SortMergeJoinExec` has no null-aware mode, so the rewrite would answer as
    // the plain anti join `NOT EXISTS` plans and keep both kinds of row. This is
    // the same rule DataFusion's planner applies when it picks a join.
    if hash_join.null_aware {
        return Ok(None);
    }

    if hash_join.on().is_empty() {
        return Ok(None);
    }

    // This rule runs AFTER `EnforceDistribution`. A `mode=Partitioned`
    // `HashJoinExec` already has both inputs hash-partitioned into the same N.
    // `CollectLeft` (a 1-partition build against an N-partition probe) is
    // valid for hash join — it is how a materialized CTE (`CteScan`) joins a
    // Cayenne scan. `SortMergeJoinExec` requires equal partition counts and
    // fails at execute if they differ (TPC-DS Q31: left 1, right 20).
    let left_partitions = hash_join.left().output_partitioning().partition_count();
    let right_partitions = hash_join.right().output_partitioning().partition_count();
    if left_partitions != right_partitions {
        return Ok(None);
    }

    let optimizer_config = cayenne_optimizer_config(config);
    let memory_gate_bytes = sort_merge_memory_gate_bytes(&optimizer_config);

    let should_rewrite = if let Some(gate_bytes) = memory_gate_bytes {
        // General memory-gated path — the live path in production, where the
        // runtime always wires a pool. Any supported join type, from any source,
        // is eligible when its estimated build side would not fit its share of
        // the pool. Build-side row counts may be inexact here: a build side that
        // is itself a join result rarely carries exact statistics, and an
        // inexact estimate is enough to choose spilling over an OOM. Note that
        // inexactness now cuts both ways — the same count is weighed against
        // `sort_merge_min_rows` below, so an underestimate can hold a join to the
        // absolute gate instead of its fair share, where before it could only
        // make the rule more eager.
        // TPC-DS Q97: full-outer of two grouped (customer, item) bodies.
        // Exact aggregate stats can underestimate, so the byte gate keeps a
        // Partitioned `HashJoinExec` whose `HashJoinInput`s then exhaust the
        // pool (~20 GB each at SF-100). Full-outer + aggregate build always
        // coalesces to a spillable sort-merge — including plans that never
        // touch Cayenne. `testoperator --validate` runs the same SQL against
        // unaccelerated `__test_reference` file scans in this process; those
        // HashJoinInputs cannot spill and are what OOMed Q97 at SF-100 after
        // the Cayenne side had already become `SortMergeJoinExec`.
        if *hash_join.join_type() == JoinType::Full && input_is_aggregate(hash_join.left()) {
            if join_touches_cayenne(hash_join) {
                return partitioned_sort_merge_rewrite(hash_join);
            }
            return finish_sort_merge_rewrite(hash_join, true);
        }
        if !join_touches_cayenne(hash_join) {
            // CTE-auto Q78: `ss`/`ws`/`cs` are `CteScanExec` leaves, so the
            // join no longer touches Cayenne. EnforceDistribution then
            // hash-repartitions that 1-partition CTE onto N build sides.
            // CollectLeft keeps one hash-join copy of the already-materialized
            // buffer (a coalesced sort-merge of this shape changed LIMIT 100
            // at SF-1).
            if join_reads_materialized_cte(hash_join) {
                return rewrite_partitioned_hash_join_to_collect_left(hash_join, partitioning_used);
            }
            // `__test_reference` Q78: same `ss LEFT JOIN ws LEFT JOIN cs` over
            // file scans, no CTE. CollectLeft of that aggregate build is one
            // ~100 GB unspillable `HashJoinInput`. Inner stays a hash join:
            // SF-10 Q92's oracle `avg(ws_ext_discount_amt)` join emitted
            // Decimal128(30, 15) where HashJoinExec had Decimal128(7, 2).
            // Every oracle Left/Right join coalesces to one sorter per side.
            // N-way SMJ of the fact-return file scans *or* of the aggregated
            // `ss`/`ws`/`cs` bodies is 20 ExternalSorters per side and fills
            // the spillable cap at SF-100 so a new sorter with 0 bytes cannot
            // allocate (regression for #13918). A parent Inner hash join is
            // *not* rewritten, so restore after coalesce must be Hash on the
            // original join keys, not RoundRobin.
            //
            // The same memory gate the Cayenne path below is held to decides
            // this, because the rewrite is not free: it coalesces both sides to
            // one partition, so the join and both sorts give up every core but
            // one. That is worth paying to keep an unspillable build side out
            // of the pool, and is pure loss when the build side was never going
            // to fill it — a `customer` scan feeding TPC-H Q13's
            // `LEFT JOIN orders` is ~150k single-column rows and sorts 1.5M
            // probe rows on one thread to avoid a hash table it has room for
            // several thousand times over. An unknown or inexact build estimate
            // still counts as oversized (`unwrap_or(true)`), which is what the
            // aggregated Q78 bodies report.
            if matches!(*hash_join.join_type(), JoinType::Left | JoinType::Right)
                && should_spill_oracle_outer_join(hash_join)
                && build_side_outgrows_pool_share(
                    hash_join,
                    &optimizer_config,
                    gate_bytes,
                    hash_join_count,
                )
                .unwrap_or(true)
            {
                return finish_sort_merge_rewrite(hash_join, true);
            }
            return Ok(None);
        }
        // Aggregated CTE bodies (TPC-DS Q78/Q97) often report `Absent` row
        // counts. Skipping the rewrite then leaves a non-spillable hash table
        // that exhausts the pool. Treat unknown size as oversized — except a
        // same-schema self-join (TPC-DS Q4/Q11/Q74 `year_total` curr/prev).
        // Those joins are 1:1 on the grouping key; sort-merge was returning a
        // different LIMIT-100 customer set than hash join at SF-100.
        let Some(fire) = build_side_outgrows_pool_share(
            hash_join,
            &optimizer_config,
            gate_bytes,
            hash_join_count,
        ) else {
            if should_spill_unknown_size_join(hash_join) {
                return partitioned_sort_merge_rewrite(hash_join);
            }
            // TPC-H Q21 anti-joins against every late `lineitem` row. The filter
            // makes the estimate inexact, and the build does not fit the pool.
            if inexact_semi_anti_build_outgrows_pool_share(
                hash_join,
                &optimizer_config,
                gate_bytes,
                hash_join_count,
            ) {
                return finish_sort_merge_rewrite(hash_join, false);
            }
            return Ok(None);
        };
        fire
    } else {
        // Legacy row-count fallback for direct `DataFusion` users with no memory
        // pool wired through config. Preserve the original conservative scope:
        // same-source semi/anti joins with an exact, large build side.
        if !matches!(
            hash_join.join_type(),
            JoinType::LeftAnti | JoinType::RightAnti | JoinType::LeftSemi | JoinType::RightSemi,
        ) {
            return Ok(None);
        }
        if !has_single_same_source_pair_for_all_join_keys(hash_join) {
            return Ok(None);
        }
        let Some(build_row_count) = spillable_rewrite_build_input_exact_rows(hash_join) else {
            return Ok(None);
        };
        build_row_count > optimizer_config.sort_merge_min_rows
    };

    if !should_rewrite {
        return Ok(None);
    }

    finish_sort_merge_rewrite(hash_join, false)
}

/// Does `hash_join`'s build side outgrow the share of the query memory pool it
/// may claim? `None` means the build size is unknown, which each caller reads
/// against its own risk: a non-spillable `HashJoinInput` it cannot size is
/// treated as oversized.
fn build_side_outgrows_pool_share(
    hash_join: &HashJoinExec,
    optimizer_config: &CayenneOptimizerConfig,
    gate_bytes: usize,
    hash_join_count: usize,
) -> Option<bool> {
    let build_row_count = build_input_row_estimate(hash_join)?;
    build_rows_outgrow_pool_share(
        hash_join,
        build_row_count,
        optimizer_config,
        gate_bytes,
        hash_join_count,
    )
}

/// Does an inexact row estimate already put the build side of a semi or anti
/// join over its share of the pool?
///
/// The estimate of a filtered scan is often the row count of the whole table, so
/// on its own it says little. It decides only when the join builds on its larger
/// input: a sort-merge join then sorts a smaller input besides, which stays cheap
/// even if the build side would have fit. Building on the smaller input, an
/// overestimate would sort a much larger probe side to avoid a small hash table
/// (TPC-H Q4 estimates 150M `orders` rows, keeps 5.7M and probes `lineitem`).
///
/// `false` never means that the build side fits, only that the estimates give no
/// reason to spill. Semi and anti joins return rows of one input unchanged, so
/// unlike an inner self-join (see [`is_unknown_size_self_join`]) they need no
/// same-named-key exclusion.
fn inexact_semi_anti_build_outgrows_pool_share(
    hash_join: &HashJoinExec,
    optimizer_config: &CayenneOptimizerConfig,
    gate_bytes: usize,
    hash_join_count: usize,
) -> bool {
    if !matches!(
        hash_join.join_type(),
        JoinType::LeftSemi | JoinType::RightSemi | JoinType::LeftAnti | JoinType::RightAnti,
    ) {
        return false;
    }
    let row_estimate = |input: &Arc<dyn ExecutionPlan>| {
        StatisticsContext::new()
            .compute(input.as_ref(), &StatisticsArgs::new())
            .map_or(Precision::Absent, |statistics| statistics.num_rows)
    };
    let Precision::Inexact(build_row_count) = row_estimate(hash_join.left()) else {
        return false;
    };
    let builds_on_larger_input = row_estimate(hash_join.right())
        .get_value()
        .is_some_and(|probe_row_count| build_row_count > *probe_row_count);
    if !builds_on_larger_input {
        return false;
    }
    build_rows_outgrow_pool_share(
        hash_join,
        build_row_count,
        optimizer_config,
        gate_bytes,
        hash_join_count,
    )
    .unwrap_or(false)
}

/// Compares the estimated size of a build side of `build_row_count` rows with
/// the join's share of the pool. `None` when a column's width is unknown.
fn build_rows_outgrow_pool_share(
    hash_join: &HashJoinExec,
    build_row_count: usize,
    optimizer_config: &CayenneOptimizerConfig,
    gate_bytes: usize,
    hash_join_count: usize,
) -> Option<bool> {
    let estimated_build_bytes =
        build_side_memory_estimate(hash_join.left().as_ref(), build_row_count)?;

    // Per-join budget: the smaller of the absolute pool fraction and an even
    // share of the pool across every hash join in the plan. A wide query
    // such as TPC-DS q78 keeps many build sides alive at once, each below
    // the absolute fraction yet summing past the pool; the fair-share term
    // catches that, while a lone large join still gets the full fraction.
    let fair_share = optimizer_config
        .sort_merge_memory_pool_bytes
        .map_or(gate_bytes, |pool_bytes| pool_bytes / hash_join_count.max(1));
    let effective_gate = gate_bytes.min(fair_share);

    // Which of the two terms a join is held to depends on its row count.
    // Past `gate_bytes` a build side is oversized on the pool's own terms and
    // spills whatever its rows say — a short-but-wide build can exhaust the
    // non-spillable hash table well below any row floor. Only the fair-share
    // term, which tightens as `hash_join_count` grows, can single out a
    // mid-size join that would have finished comfortably in memory, so a
    // build side is held to it only once it also clears `sort_merge_min_rows`.
    //
    // That is a deliberate loosening of the fair-share bound: a plan wide
    // enough that `hash_join_count > 1 / sort_merge_memory_pool_fraction` can
    // now admit builds summing past the pool (at the 0.125 default, above
    // eight joins). Closing that back up belongs in the share itself, which
    // charges a 1,000-row build the same slice as a billion-row one and so
    // under-reports what is free: weighting it by estimated bytes is the fix
    // (#13155), not holding large builds back from spilling.
    let clears_row_floor = build_row_count > optimizer_config.sort_merge_min_rows;
    let applicable_gate = if clears_row_floor {
        effective_gate
    } else {
        gate_bytes
    };
    let fire = estimated_build_bytes > applicable_gate;

    tracing::debug!(
        join_type = ?hash_join.join_type(),
        build_row_count,
        estimated_build_bytes,
        gate_bytes,
        fair_share,
        effective_gate,
        clears_row_floor,
        applicable_gate,
        sort_merge_min_rows = optimizer_config.sort_merge_min_rows,
        hash_join_count,
        fire,
        "Evaluated Cayenne oversized-join memory gate"
    );
    Some(fire)
}

/// The input of `plan` if it is a sort whose order the join-key sort replaces.
/// A sort with a `fetch` also picks rows, so it stays, and so does one whose input
/// has more partitions than the sort reports.
fn without_sort(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    match plan.downcast_ref::<SortExec>() {
        Some(sort)
            if sort.fetch().is_none()
                && sort.input().output_partitioning().partition_count()
                    == plan.output_partitioning().partition_count() =>
        {
            Arc::clone(sort.input())
        }
        _ => Arc::clone(plan),
    }
}

/// Sort `join` as `hash_join` orders its output, unless it already is.
///
/// A hash join keeps the order of its probe side, and `DataFusion` pushes an
/// `ORDER BY` below the join because of it. This rule runs after the sorts are
/// placed, so nothing above the join would sort its rows again. `None` when the
/// output has several unrelated orderings, which one sort cannot restore.
fn restore_hash_join_ordering(
    join: Arc<dyn ExecutionPlan>,
    hash_join: &HashJoinExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    let orderings = hash_join.properties().equivalence_properties().oeq_class();
    let missing = |plan: &Arc<dyn ExecutionPlan>| -> Result<Option<LexOrdering>, DataFusionError> {
        for ordering in orderings.iter() {
            if !plan
                .properties()
                .equivalence_properties()
                .ordering_satisfy(ordering.clone())?
            {
                return Ok(Some(ordering.clone()));
            }
        }
        Ok(None)
    };
    let Some(ordering) = missing(&join)? else {
        return Ok(Some(join));
    };
    let sorted: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(ordering, join)
            .with_preserve_partitioning(true)
            // `TopK` panics on a fetch of 0. The caller's limit applies it instead.
            .with_fetch(hash_join.fetch().filter(|&fetch| fetch > 0)),
    );
    Ok(missing(&sorted)?.is_none().then_some(sorted))
}

/// Whether `SortMergeJoinExec` answers a join on these keys as `HashJoinExec`
/// does.
///
/// The sort orders `-0.0` before `0.0`, but the merge takes them as equal. When
/// more of the key follows, in another key or in the rest of a list or struct,
/// `(-0.0, 5), (0.0, 3)` is out of order for the merge and it can pass over
/// matching rows.
fn sort_merge_join_supports_keys(hash_join: &HashJoinExec) -> Result<bool, DataFusionError> {
    let (left_schema, right_schema) = (hash_join.left().schema(), hash_join.right().schema());
    let last = hash_join.on().len().saturating_sub(1);
    for (position, (left_key, right_key)) in hash_join.on().iter().enumerate() {
        for key_type in [
            left_key.data_type(&left_schema)?,
            right_key.data_type(&right_schema)?,
        ] {
            if contains_float(&key_type) && (position < last || key_type.is_nested()) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn contains_float(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value_type) => contains_float(value_type),
        DataType::RunEndEncoded(_, field)
        | DataType::List(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => contains_float(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| contains_float(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains_float(field.data_type())),
        _ => data_type.is_floating(),
    }
}

/// Replace `hash_join` with a spillable `SortMergeJoinExec`.
///
/// `coalesce_sorts` collapses each side to one partition before sorting.
/// Partitioned `SortExec` (one `ExternalSorter` per partition) exhausts a
/// greedy query pool: TPC-DS Q78 at SF-100 rewrote the 19 GB hash join to
/// sort-merge, then twenty `ExternalSorter`s each held 10–56 GB and a new
/// sorter with 0 bytes could not allocate.
fn finish_sort_merge_rewrite(
    hash_join: &HashJoinExec,
    coalesce_sorts: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    if !sort_merge_join_supports_keys(hash_join)? {
        return Ok(None);
    }

    let sort_options = vec![SortOptions::default(); hash_join.on().len()];
    let Some(left_ordering) = join_key_ordering(
        hash_join
            .on()
            .iter()
            .map(|(left_key, _)| Arc::clone(left_key)),
        &sort_options,
    ) else {
        return Ok(None);
    };
    let Some(right_ordering) = join_key_ordering(
        hash_join
            .on()
            .iter()
            .map(|(_, right_key)| Arc::clone(right_key)),
        &sort_options,
    ) else {
        return Ok(None);
    };

    // Preserve the input partitioning. This rule runs AFTER `EnforceDistribution`,
    // so a `mode=Partitioned` `HashJoinExec` already has both inputs hash-
    // partitioned on the join keys into N partitions. Unknown-size aggregate
    // joins coalesce first so a single spillable sorter runs instead of N,
    // then the original N is restored so a parent Partitioned hash join still
    // sees matching counts.
    let output_partitioning = hash_join.properties().output_partitioning().clone();
    let left: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(
            left_ordering,
            coalesce_for_spillable_sort(without_sort(hash_join.left()), coalesce_sorts),
        )
        .with_preserve_partitioning(true),
    );
    let right: Arc<dyn ExecutionPlan> = Arc::new(
        SortExec::new(
            right_ordering,
            coalesce_for_spillable_sort(without_sort(hash_join.right()), coalesce_sorts),
        )
        .with_preserve_partitioning(true),
    );

    let filter = match hash_join.filter() {
        None => None,
        Some(filter) => match left_first_join_filter(filter)? {
            Some(filter) => Some(filter),
            None => return Ok(None),
        },
    };
    let join = SortMergeJoinExec::try_new(
        left,
        right,
        hash_join.on().to_vec(),
        filter,
        *hash_join.join_type(),
        sort_options,
        hash_join.null_equality(),
    )?;
    let join: Arc<dyn ExecutionPlan> = Arc::new(join);
    let Some(join) = wrap_sort_merge_to_hash_join_schema(join, hash_join)? else {
        return Ok(None);
    };
    let join = if coalesce_sorts {
        // Coalescing mixes the rows of partitions that each hold one value of a
        // column, and a parent may rely on that value being constant.
        if output_partitioning.partition_count() > 1
            && hash_join
                .properties()
                .equivalence_properties()
                .constants()
                .iter()
                .any(|constant| constant.across_partitions == AcrossPartitions::Heterogeneous)
        {
            return Ok(None);
        }
        let Some(join) = restore_hash_join_partitioning(join, &output_partitioning, hash_join)?
        else {
            return Ok(None);
        };
        join
    } else {
        join
    };
    let Some(join) = restore_hash_join_ordering(join, hash_join)? else {
        return Ok(None);
    };
    // `LimitPushdown` folds a `LIMIT` above a hash join into the join's `fetch`,
    // and drops the limit node when nothing above the join merges partitions, so
    // that `fetch` can be the only thing enforcing the `LIMIT`. `SortMergeJoinExec`
    // has no `fetch`: cap each partition at the same count the hash join did, or
    // a `LIMIT n` query returns every joined row.
    let join = match hash_join.fetch() {
        Some(fetch) => Arc::new(LocalLimitExec::new(join, fetch)) as Arc<dyn ExecutionPlan>,
        None => join,
    };

    tracing::debug!(
        join_type = ?hash_join.join_type(),
        "Replaced large Cayenne HashJoinExec with spillable SortMergeJoinExec"
    );

    Ok(Some(join))
}

/// Sort-merge `hash_join` with each input partition sorted on its own thread,
/// for an aggregate build that reads Cayenne. Coalescing would sort each whole
/// side on one thread (TPC-DS Q51's `FULL JOIN` and Q78's `ss`/`ws` join, and
/// TPC-H Q18's `HAVING` build). Applies only where the coalesced rewrite does,
/// so the set of joins that spill is the same either way.
fn partitioned_sort_merge_rewrite(
    hash_join: &HashJoinExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    let coalesced = finish_sort_merge_rewrite(hash_join, true)?;
    if coalesced.is_none() {
        return Ok(None);
    }
    Ok(finish_sort_merge_rewrite(hash_join, false)?.or(coalesced))
}

/// `filter` with its columns reordered so every left-side column precedes every
/// right-side one, computing the same predicate.
///
/// `SortMergeJoinExec` assembles a filter's intermediate batch as all of its
/// left-side columns followed by all of its right-side ones
/// (`get_filter_columns`), whatever order the filter lists them in, while the
/// filter's schema and expression follow the listed order. A hash join whose
/// inputs were swapped lists them right first — `JoinFilter::swap` flips each
/// column's side but keeps its position — so rewriting it to sort-merge unchanged
/// puts the predicate's inputs in the wrong slots, and the query fails at
/// execution (CH-benCH q17: `column types must match schema types, expected
/// Int32 but found Float64 at column index 0`).
///
/// `None` when a column belongs to neither input (a mark join's), which a
/// sort-merge join cannot evaluate; the caller keeps the hash join.
fn left_first_join_filter(filter: &JoinFilter) -> Result<Option<JoinFilter>> {
    let indices = filter.column_indices();
    if indices
        .iter()
        .any(|column| !matches!(column.side, JoinSide::Left | JoinSide::Right))
    {
        return Ok(None);
    }
    let order: Vec<usize> = (0..indices.len())
        .filter(|&i| indices[i].side == JoinSide::Left)
        .chain((0..indices.len()).filter(|&i| indices[i].side == JoinSide::Right))
        .collect();
    if order
        .iter()
        .enumerate()
        .all(|(position, &listed)| position == listed)
    {
        return Ok(Some(filter.clone()));
    }
    let mut position_of = vec![0; order.len()];
    for (position, &listed) in order.iter().enumerate() {
        position_of[listed] = position;
    }
    let listed_schema = filter.schema();
    let fields: Vec<_> = order
        .iter()
        .map(|&listed| Arc::clone(&listed_schema.fields()[listed]))
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        listed_schema.metadata().clone(),
    ));
    let column_indices = order
        .iter()
        .map(|&listed| indices[listed].clone())
        .collect();
    let expression = Arc::clone(filter.expression())
        .transform(|expr| {
            let Some(column) = expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expr));
            };
            let Some(&position) = position_of.get(column.index()) else {
                return Err(DataFusionError::Internal(format!(
                    "join filter column {} (#{}) is outside its {}-column intermediate schema",
                    column.name(),
                    column.index(),
                    position_of.len()
                )));
            };
            Ok(Transformed::yes(
                Arc::new(Column::new(column.name(), position)) as Arc<dyn PhysicalExpr>,
            ))
        })
        .data()?;
    Ok(Some(JoinFilter::new(expression, column_indices, schema)))
}

/// `HashJoinExec` may embed a column projection that `SortMergeJoinExec` does
/// not. Rebuild it as a `ProjectionExec` using the hash join's projection
/// *indices* so the rewrite cannot change column identity.
///
/// Matching the target schema by field name is wrong for a self-join: both
/// sides reuse names (`d_year`, `sales_cnt`, …), and the first unused match
/// binds TPC-DS Q75's `prev_yr.d_year` to `curr_yr.d_year`. Returns `None`
/// when the stored indices do not apply to the sort-merge schema, in which
/// case the hash join is left in place.
fn wrap_sort_merge_to_hash_join_schema(
    sort_merge: Arc<dyn ExecutionPlan>,
    hash_join: &HashJoinExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    let source = sort_merge.schema();
    let target = hash_join.schema();
    let Some(indices) = hash_join.projection.as_ref() else {
        // No embedded projection: SMJ must still emit the hash join's types.
        // TPC-DS Q92 SF-10: N-way SMJ of an oracle aggregate join produced
        // Decimal128(30, 15) where HashJoinExec had Decimal128(7, 2).
        if source.fields().len() != target.fields().len() {
            return Ok(None);
        }
        for i in 0..target.fields().len() {
            if source.field(i).data_type() != target.field(i).data_type() {
                return Ok(None);
            }
        }
        return Ok(Some(sort_merge));
    };
    if indices.len() != target.fields().len() {
        return Ok(None);
    }
    let mut exprs = Vec::with_capacity(indices.len());
    for (out_index, &src_index) in indices.iter().enumerate() {
        let Some(src_field) = source.fields().get(src_index) else {
            return Ok(None);
        };
        // HashJoin projection indices are into `join_schema()`. If
        // `SortMergeJoinExec`'s unprojected schema does not line up (right
        // joins, swapped inputs), applying those indices yields
        // Decimal128 vs LargeUtf8 at TPC-DS Q13 and the query fails at
        // execute. Leave the hash join in place.
        if src_field.data_type() != target.field(out_index).data_type() {
            return Ok(None);
        }
        exprs.push((
            Arc::new(Column::new(src_field.name(), src_index)) as Arc<dyn PhysicalExpr>,
            target.field(out_index).name().clone(),
        ));
    }
    Ok(Some(Arc::new(ProjectionExec::try_new(exprs, sort_merge)?)))
}

/// Build-side (LEFT input) row count for the "small enough to stay a hash
/// join" decision. Only `Precision::Exact` is trusted: an `Inexact`
/// underestimate (TPC-DS Q78's aggregated `ss`/`ws`/`cs` bodies) would keep a
/// 19 GB non-spillable `HashJoinInput` that then exhausts the pool. `None`
/// means unknown → treat as oversized, except a same-schema self-join.
fn build_input_row_estimate(hash_join: &HashJoinExec) -> Option<usize> {
    match StatisticsContext::new()
        .compute(hash_join.left().as_ref(), &StatisticsArgs::new())
        .ok()?
        .num_rows
    {
        Precision::Exact(row_count) => Some(row_count),
        Precision::Inexact(_) | Precision::Absent => None,
    }
}

/// Whether either side of the join reads Cayenne-accelerated data. Keeps the
/// memory-gated rewrite scoped to Cayenne query plans without the restrictive
/// same-source join-key pairing required by the legacy semi/anti path.
fn join_touches_cayenne(hash_join: &HashJoinExec) -> bool {
    !collect_cayenne_scans(hash_join.left()).is_empty()
        || !collect_cayenne_scans(hash_join.right()).is_empty()
}

fn join_reads_materialized_cte(hash_join: &HashJoinExec) -> bool {
    plan_contains_cte_scan(hash_join.left()) || plan_contains_cte_scan(hash_join.right())
}

fn plan_contains_cte_scan(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.name() == "CteScanExec" {
        return true;
    }
    plan.children()
        .iter()
        .any(|child| plan_contains_cte_scan(child))
}

/// `CteScanExec` is one partition. A `Partitioned` hash join of two of them
/// hash-repartitions that single buffer onto N build sides. Collect the
/// build side to one partition instead.
///
/// `CollectLeft` emits the build rows of a left, semi or anti join from whichever
/// probe partition ends last, so its output is no longer partitioned on the join
/// keys. When `partitioning_used`, the output is repartitioned as it was before.
fn rewrite_partitioned_hash_join_to_collect_left(
    hash_join: &HashJoinExec,
    partitioning_used: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    if *hash_join.partition_mode() != PartitionMode::Partitioned {
        return Ok(None);
    }
    let left = if hash_join.left().output_partitioning().partition_count() == 1 {
        Arc::clone(hash_join.left())
    } else {
        Arc::new(CoalescePartitionsExec::new(Arc::clone(hash_join.left())))
    };
    let join = HashJoinExec::try_new(
        left,
        Arc::clone(hash_join.right()),
        hash_join.on().to_vec(),
        hash_join.filter().cloned(),
        hash_join.join_type(),
        hash_join
            .projection
            .as_ref()
            .map(|indices| indices.to_vec()),
        PartitionMode::CollectLeft,
        hash_join.null_equality(),
        hash_join.null_aware,
    )?
    // A `LIMIT` folded into the join's `fetch` may be the only limit in the plan.
    .builder()
    .with_fetch(hash_join.fetch())
    .build()?;
    let join: Arc<dyn ExecutionPlan> = Arc::new(join);
    let partitioning = hash_join.properties().output_partitioning();
    match partitioning {
        // A key the join projects away is an `UnKnownColumn`, which satisfies no
        // requirement and cannot be hashed.
        Partitioning::Hash(keys, n)
            if partitioning_used
                && *n > 1
                && join.output_partitioning() != partitioning
                && !keys.iter().any(|key| key.is::<UnKnownColumn>()) =>
        {
            Ok(Some(Arc::new(RepartitionExec::try_new(
                join,
                partitioning.clone(),
            )?)))
        }
        _ => Ok(Some(join)),
    }
}

/// Unknown-size self-join of one CTE (TPC-DS `year_total` Q4/Q11/Q74):
/// inner joins whose inputs share a schema or every equi-join key has the
/// same physical name (`customer_id = customer_id`).
///
/// Full-outer joins are not this case: TPC-DS Q97's `ssci` ⋈ `csci` projects
/// `customer_sk`/`item_sk` on both sides but must still spill. Treating those
/// as self-joins left a non-spillable `HashJoinInput` at SF-100.
fn is_unknown_size_self_join(hash_join: &HashJoinExec) -> bool {
    if *hash_join.join_type() == JoinType::Full {
        return false;
    }
    if hash_join.left().schema() == hash_join.right().schema() {
        return true;
    }
    !hash_join.on().is_empty()
        && hash_join.on().iter().all(|(left_key, right_key)| {
            match (
                physical_column_name(left_key),
                physical_column_name(right_key),
            ) {
                (Some(left_name), Some(right_name)) => left_name == right_name,
                _ => false,
            }
        })
}

fn coalesce_for_spillable_sort(
    plan: Arc<dyn ExecutionPlan>,
    coalesce: bool,
) -> Arc<dyn ExecutionPlan> {
    if coalesce && plan.output_partitioning().partition_count() > 1 {
        Arc::new(CoalescePartitionsExec::new(plan))
    } else {
        plan
    }
}

fn restore_hash_join_partitioning(
    plan: Arc<dyn ExecutionPlan>,
    partitioning: &Partitioning,
    hash_join: &HashJoinExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    let n = partitioning.partition_count();
    if n <= 1 || plan.output_partitioning().partition_count() == n {
        return Ok(Some(plan));
    }
    // This rule runs after `EnforceDistribution`. A parent `Partitioned`
    // `HashJoinExec` already expects Hash(join keys) on both children.
    // Round-robin restores the count but not the key distribution, so the
    // parent silently drops matches (inner join of a coalesced left-outer
    // child: 100 rows vs 24).
    let schema = plan.schema();
    let exprs = match partitioning {
        Partitioning::Hash(exprs, _) => remap_partition_hash_exprs(exprs, schema.as_ref()),
        _ => hash_exprs_from_join_keys(hash_join, schema.as_ref()),
    };
    let Some(exprs) = exprs else {
        return Ok(None);
    };
    Ok(Some(Arc::new(RepartitionExec::try_new(
        plan,
        Partitioning::Hash(exprs, n),
    )?)))
}

fn remap_partition_hash_exprs(
    exprs: &[Arc<dyn PhysicalExpr>],
    schema: &Schema,
) -> Option<Vec<Arc<dyn PhysicalExpr>>> {
    let mut remapped = Vec::with_capacity(exprs.len());
    for expr in exprs {
        remapped.push(column_expr_on_schema(
            expr.downcast_ref::<Column>()?,
            schema,
        )?);
    }
    Some(remapped)
}

fn hash_exprs_from_join_keys(
    hash_join: &HashJoinExec,
    schema: &Schema,
) -> Option<Vec<Arc<dyn PhysicalExpr>>> {
    let mut exprs = Vec::with_capacity(hash_join.on().len());
    for (left_key, _) in hash_join.on() {
        // Left-key indices are into the left *input* schema, not the join
        // output, so look up by name.
        exprs.push(column_expr_by_name(
            left_key.downcast_ref::<Column>()?.name(),
            schema,
        )?);
    }
    Some(exprs)
}

/// Prefer the original index when that slot still has the same name, so a
/// self-join with duplicate field names (TPC-DS Q75) does not bind the first
/// unused match. Fall back to lookup-by-name when the index is stale
/// (`UnKnownColumn` after an SMJ wrap).
fn column_expr_on_schema(column: &Column, schema: &Schema) -> Option<Arc<dyn PhysicalExpr>> {
    if schema
        .fields()
        .get(column.index())
        .is_some_and(|field| field.name() == column.name())
    {
        return Some(Arc::new(Column::new(column.name(), column.index())) as Arc<dyn PhysicalExpr>);
    }
    column_expr_by_name(column.name(), schema)
}

fn column_expr_by_name(name: &str, schema: &Schema) -> Option<Arc<dyn PhysicalExpr>> {
    let index = schema.index_of(name).ok()?;
    Some(Arc::new(Column::new(name, index)) as Arc<dyn PhysicalExpr>)
}

/// Whether an input is an `AggregateExec` (or a unary wrapper over one).
/// TPC-DS Q78's oversized hash tables sit on `ss`/`ws`/`cs` aggregate
/// results; fact–dimension joins (Q13) have Cayenne scans on a side and
/// must stay hash joins — sort-merge of those swapped Decimal/Utf8 columns.
fn input_is_aggregate(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.downcast_ref::<AggregateExec>().is_some() {
        return true;
    }
    let children = plan.children();
    children.len() == 1 && input_is_aggregate(children[0])
}

/// Spill an unknown-size join when the **build** side (left) is an
/// aggregate and this is not a CTE self-join. Used on the Cayenne path,
/// where fact–dimension joins (Q13) build a Cayenne scan, not an aggregate,
/// and must stay hash joins — sort-merge of those swapped Decimal/Utf8
/// columns. Oracle Left/Right joins use [`should_spill_oracle_outer_join`]
/// instead and are not gated on an aggregate build.
fn should_spill_unknown_size_join(hash_join: &HashJoinExec) -> bool {
    !is_unknown_size_self_join(hash_join) && input_is_aggregate(hash_join.left())
}

/// `__test_reference` Q78 Left-joins file scans inside each CTE body
/// (`store_sales LEFT JOIN store_returns`, and the ws/cs analogues). The
/// physical plan swaps those to Right hash joins of returns ⋈ sales. Any
/// Left or Right join that is not a `year_total` self-join must spill.
/// Inner oracle joins stay hash joins (Q92 Decimal128).
fn should_spill_oracle_outer_join(hash_join: &HashJoinExec) -> bool {
    !is_unknown_size_self_join(hash_join)
}

/// Count the `HashJoinExec` nodes in a plan. Used to size each join's fair
/// share of the query memory pool: many concurrent build sides, each within the
/// absolute fraction, can still sum past the pool.
fn count_hash_joins(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut count = 0;
    count_hash_joins_inner(plan, &mut count);
    count
}

fn count_hash_joins_inner(plan: &Arc<dyn ExecutionPlan>, count: &mut usize) {
    if plan.is::<HashJoinExec>() {
        *count += 1;
    }
    for child in plan.children() {
        count_hash_joins_inner(child, count);
    }
}

fn cayenne_optimizer_config(config: &ConfigOptions) -> CayenneOptimizerConfig {
    config
        .extensions
        .get::<CayenneOptimizerConfig>()
        .cloned()
        .unwrap_or_default()
}

/// The absolute byte gate: `sort_merge_memory_pool_fraction` of the pool.
///
/// This is the one place the fraction becomes bytes, so it is where the
/// fraction's bounds are enforced. Nothing upstream constrains it to `<= 1.0` —
/// `parse_f64_runtime_param` admits any finite value, and a direct `DataFusion`
/// user can set the field outright — and a gate above the pool would describe a
/// build side the pool cannot hold as fitting comfortably within it. Clamping
/// here rather than at the callers keeps every consumer, present and future, on
/// a gate that means what it says.
///
/// `None` disables the gate, which is strictly weaker than gating at the pool:
/// it drops the memory-gated path entirely and falls back to the same-source
/// semi/anti row-count rule, so an oversized inner or outer build stays a
/// non-spillable hash join. Only a fraction that cannot name a gate earns it —
/// `NaN`, which is uncomparable, and zero or negative, which ask for no gate.
/// Positive infinity does name one, the whole pool, so it clamps like any other
/// over-1.0 value rather than removing the protection it asked to maximise.
fn sort_merge_memory_gate_bytes(config: &CayenneOptimizerConfig) -> Option<usize> {
    let fraction = config.sort_merge_memory_pool_fraction;
    if fraction.is_nan() || fraction <= 0.0 {
        return None;
    }
    let fraction = fraction.min(1.0);

    config
        .sort_merge_memory_pool_bytes
        .map(|pool_bytes| fractional_bytes(pool_bytes, fraction))
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    reason = "DataFusion config exposes this memory gate as a fraction; saturating conversion is used for byte thresholds"
)]
fn fractional_bytes(bytes: usize, fraction: f64) -> usize {
    let scaled = bytes as f64 * fraction;
    if !scaled.is_finite() || scaled >= usize::MAX as f64 {
        usize::MAX
    } else if scaled <= 0.0 {
        0
    } else {
        scaled as usize
    }
}

/// Multiplier applied to the raw Arrow payload when estimating a `HashJoinExec`
/// build-side hash table's resident bytes.
///
/// The raw row-width × row-count estimate under-counts badly: `DataFusion`'s hash
/// table stores keys, values, and open-addressing slots at a load factor well
/// below 1.0, plus per-entry pointer/tag overhead. Empirically this lands in the
/// 2–3× range of the Arrow payload for typical fixed-width join keys; we use
/// **2.5×** (`5/2`) as a conservative middle — under-estimating leaves the
/// non-spillable hash join in place and can OOM, over-estimating over-fires the
/// sort-merge rewrite (slower but safe). Integer fraction avoids `f64` on the
/// planner hot path.
const HASH_JOIN_BUILD_SIDE_OVERHEAD_NUM: usize = 5;
const HASH_JOIN_BUILD_SIDE_OVERHEAD_DEN: usize = 2;

fn build_side_memory_estimate(plan: &dyn ExecutionPlan, build_rows: usize) -> Option<usize> {
    let row_width = plan
        .schema()
        .fields()
        .iter()
        .try_fold(0_usize, |acc, field| {
            Some(acc.saturating_add(estimated_arrow_width(field.data_type())?))
        })?;

    let payload_bytes = row_width.saturating_mul(build_rows);
    // (payload * 5) / 2 ≈ 2.5× payload, computed in u128 so a saturated payload
    // stays monotonic: a plain usize `* 5` would saturate to usize::MAX and then
    // HALVE on `/ 2`, dropping the estimate for extreme/unknown row counts. Clamp
    // back to usize::MAX. (`usize as u128` is always lossless; std has no
    // `From<usize>` for the platform-dependent usize.)
    let estimated = payload_bytes as u128 * HASH_JOIN_BUILD_SIDE_OVERHEAD_NUM as u128
        / HASH_JOIN_BUILD_SIDE_OVERHEAD_DEN as u128;
    Some(usize::try_from(estimated).unwrap_or(usize::MAX))
}

fn estimated_arrow_width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::Null => Some(0),
        DataType::Boolean | DataType::Int8 | DataType::UInt8 => Some(1),
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => Some(2),
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Interval(IntervalUnit::YearMonth)
        | DataType::Decimal32(_, _) => Some(4),
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Timestamp(_, _)
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Decimal64(_, _)
        | DataType::Interval(IntervalUnit::DayTime) => Some(8),
        DataType::Interval(IntervalUnit::MonthDayNano) | DataType::Decimal128(_, _) => Some(16),
        DataType::Decimal256(_, _) => Some(32),
        DataType::FixedSizeBinary(size) => usize::try_from(*size).ok(),
        DataType::Dictionary(_, value_type) => estimated_arrow_width(value_type)
            .map(|width| width.saturating_add(std::mem::size_of::<u64>())),
        DataType::FixedSizeList(field, length) => {
            let length = usize::try_from(*length).ok()?;
            estimated_arrow_width(field.data_type()).map(|width| width.saturating_mul(length))
        }
        DataType::Struct(fields) => fields.iter().try_fold(0_usize, |acc, field| {
            Some(acc.saturating_add(estimated_arrow_width(field.data_type())?))
        }),
        DataType::RunEndEncoded(_, value_field) => estimated_arrow_width(value_field.data_type())
            .map(|width| width.saturating_add(std::mem::size_of::<u64>())),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::List(_)
        | DataType::ListView(_)
        | DataType::LargeList(_)
        | DataType::LargeListView(_)
        | DataType::Map(_, _)
        | DataType::Union(_, _) => Some(64),
    }
}

fn spillable_rewrite_build_input_exact_rows(hash_join: &HashJoinExec) -> Option<usize> {
    // `HashJoinExec` materializes the LEFT input as the (non-spillable) build
    // hash table regardless of join type.
    let build_input = hash_join.left();

    match StatisticsContext::new()
        .compute(build_input.as_ref(), &StatisticsArgs::new())
        .ok()?
        .num_rows
    {
        Precision::Exact(row_count) => Some(row_count),
        Precision::Inexact(_) | Precision::Absent => None,
    }
}

fn exact_join_filter_build_key_bytes(
    hash_join: &HashJoinExec,
    build_row_count: usize,
    max_build_bytes: usize,
) -> Option<usize> {
    let build_schema = hash_join.left().schema();
    let mut estimated_build_bytes = 0_usize;

    for (left_key, _) in hash_join.on() {
        let data_type = left_key.data_type(build_schema.as_ref()).ok()?;
        if !supports_exact_join_filter_fallback(&data_type) {
            return None;
        }

        let key_width = estimated_arrow_width(&data_type)?;
        estimated_build_bytes =
            estimated_build_bytes.saturating_add(build_row_count.saturating_mul(key_width));
        if estimated_build_bytes > max_build_bytes {
            break;
        }
    }

    Some(estimated_build_bytes)
}

fn exact_join_filter_probe_rows(hash_join: &HashJoinExec) -> Option<usize> {
    match StatisticsContext::new()
        .compute(hash_join.right().as_ref(), &StatisticsArgs::new())
        .ok()?
        .num_rows
    {
        Precision::Exact(row_count) | Precision::Inexact(row_count) => Some(row_count),
        Precision::Absent => None,
    }
}

fn supports_exact_join_filter_fallback(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

fn should_rewrite_with_exact_accumulator(hash_join: &HashJoinExec, config: &ConfigOptions) -> bool {
    if *hash_join.join_type() != JoinType::Inner {
        tracing::debug!(
            join_type = ?hash_join.join_type(),
            "Keeping HashJoinExec default accumulator because DataFusion only pushes join dynamic filters through inner joins"
        );
        return false;
    }

    let optimizer_config = cayenne_optimizer_config(config);
    let max_build_bytes = optimizer_config.exact_join_filter_max_bytes;
    let Some(build_row_count) = spillable_rewrite_build_input_exact_rows(hash_join) else {
        tracing::debug!(
            "Keeping HashJoinExec default accumulator because exact build-side row statistics are unavailable"
        );
        return false;
    };

    let Some(probe_row_count) = exact_join_filter_probe_rows(hash_join) else {
        tracing::debug!(
            "Keeping HashJoinExec default accumulator because probe-side row statistics are unavailable"
        );
        return false;
    };

    if probe_row_count < optimizer_config.exact_join_filter_min_probe_rows {
        tracing::debug!(
            probe_row_count,
            min_probe_rows = optimizer_config.exact_join_filter_min_probe_rows,
            "Keeping HashJoinExec default accumulator because the Cayenne probe side is too small for exact join-filter collection to pay off"
        );
        return false;
    }

    let min_probe_to_build_ratio = optimizer_config.exact_join_filter_min_probe_to_build_ratio;
    if build_row_count > 0
        && min_probe_to_build_ratio > 0
        && probe_row_count < build_row_count.saturating_mul(min_probe_to_build_ratio)
    {
        tracing::debug!(
            build_row_count,
            probe_row_count,
            min_probe_to_build_ratio,
            "Keeping HashJoinExec default accumulator because the Cayenne probe side is not much larger than the build-side key domain"
        );
        return false;
    }

    let Some(estimated_build_bytes) =
        exact_join_filter_build_key_bytes(hash_join, build_row_count, max_build_bytes)
    else {
        tracing::debug!(
            "Keeping HashJoinExec default accumulator because fallback-compatible build-side join-key types are unavailable"
        );
        return false;
    };

    if estimated_build_bytes > max_build_bytes {
        tracing::debug!(
            build_row_count,
            estimated_build_bytes,
            max_build_bytes,
            "Keeping HashJoinExec default accumulator because estimated exact join-filter memory exceeds the configured budget"
        );
        return false;
    }

    true
}

fn join_key_ordering(
    keys: impl Iterator<Item = Arc<dyn PhysicalExpr>>,
    sort_options: &[SortOptions],
) -> Option<LexOrdering> {
    let sort_exprs = keys
        .zip(sort_options.iter().copied())
        .map(|(expr, options)| PhysicalSortExpr { expr, options })
        .collect::<Vec<_>>();

    LexOrdering::new(sort_exprs)
}

fn has_single_same_source_pair_for_all_join_keys(hash_join: &HashJoinExec) -> bool {
    let left_scans = collect_cayenne_scans(hash_join.left());
    let right_scans = collect_cayenne_scans(hash_join.right());
    if left_scans.is_empty() || right_scans.is_empty() {
        return false;
    }
    let right_scans_by_identity = scans_by_identity(&right_scans);

    let mut matched_pair = None;
    for (left_key, right_key) in hash_join.on() {
        let Some(left_column) = physical_column_name(left_key) else {
            return false;
        };
        let Some(right_column) = physical_column_name(right_key) else {
            return false;
        };

        if left_column != right_column {
            return false;
        }

        let pairs = same_source_pairs_for_column(
            &left_scans,
            &right_scans,
            &right_scans_by_identity,
            left_column,
            right_column,
        );
        let [(left_index, right_index)] = pairs.as_slice() else {
            return false;
        };
        let pair = (*left_index, *right_index);

        if matched_pair.is_some_and(|previous_pair| previous_pair != pair) {
            return false;
        }
        matched_pair = Some(pair);
    }

    matched_pair.is_some()
}

fn collect_cayenne_scans(plan: &Arc<dyn ExecutionPlan>) -> Vec<CayenneScanSummary> {
    let mut scans = Vec::new();
    collect_cayenne_scans_inner(plan, &mut scans);
    scans
}

fn collect_cayenne_scans_inner(plan: &Arc<dyn ExecutionPlan>, scans: &mut Vec<CayenneScanSummary>) {
    if let Some(cayenne) = plan.downcast_ref::<CayenneAccelerationExec>()
        && let Some(identity) = cayenne.scan_identity()
    {
        let schema_fields = plan_schema_fields(&cayenne.schema());
        let columns = schema_fields.iter().map(|(name, _)| name.clone()).collect();
        scans.push(CayenneScanSummary {
            identity,
            columns,
            schema_fields,
            dynamic_filters: cayenne.dynamic_filters(),
        });
        return;
    }

    for child in plan.children() {
        collect_cayenne_scans_inner(child, scans);
    }
}

/// The Cayenne scan and the column of it that produce output column `index` of
/// `plan`, found by following the column down through operators that pass it
/// through with its values unchanged: a projection of a bare column, a filter, a
/// group-by key, either input of a hash join, a schema cast that keeps the
/// column's type, and the order-, partitioning- and batching-only operators. Any
/// other operator ends the walk with `None`: a computed column (above the scan or
/// pushed into it), a `UNION` (its values come from several inputs), or an
/// operator not listed here. Filters and joins below the column only remove rows,
/// which does not change where the surviving values come from.
///
/// A limit ends the walk too. The walk proves which values a column holds, and a
/// filter shared into the scan below a limit changes which rows the limit keeps:
/// `ORDER BY c DESC LIMIT 1` over a scan filtered to `c = 1` returns 1, not the
/// largest `c`.
#[expect(deprecated)]
fn scan_column_lineage(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Option<(Arc<ScanIdentity>, String)> {
    if plan.fetch().is_some() {
        return None;
    }
    if let Some(cayenne) = plan.downcast_ref::<CayenneAccelerationExec>() {
        if !cayenne.outputs_table_columns() {
            return None;
        }
        let identity = cayenne.scan_identity()?;
        let name = cayenne.schema().fields().get(index)?.name().clone();
        return Some((identity, name));
    }
    if let Some(cast) = plan.downcast_ref::<SchemaCastScanExec>() {
        let input_index = cast.input_column(index)?;
        let children = plan.children();
        let [input] = children.as_slice() else {
            return None;
        };
        return scan_column_lineage(input, input_index);
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let column = projection
            .expr()
            .get(index)?
            .expr
            .downcast_ref::<Column>()?;
        return scan_column_lineage(projection.input(), column.index());
    }
    if let Some(filter) = plan.downcast_ref::<datafusion_physical_plan::filter::FilterExec>() {
        let input_index = match filter.projection() {
            Some(projection) => *projection.get(index)?,
            None => index,
        };
        return scan_column_lineage(filter.input(), input_index);
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        // A group limit keeps the first groups it sees, which is a limit too.
        if aggregate.limit_options().is_some() {
            return None;
        }
        let (group_key, _) = aggregate.group_expr().expr().get(index)?;
        let column = group_key.downcast_ref::<Column>()?;
        return scan_column_lineage(aggregate.input(), column.index());
    }
    if let Some(hash_join) = plan.downcast_ref::<HashJoinExec>() {
        let joined_index = match &hash_join.projection {
            Some(projection) => *projection.get(index)?,
            None => index,
        };
        let left_width = hash_join.left().schema().fields().len();
        return match hash_join.join_type() {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                if joined_index < left_width {
                    scan_column_lineage(hash_join.left(), joined_index)
                } else {
                    scan_column_lineage(hash_join.right(), joined_index - left_width)
                }
            }
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                scan_column_lineage(hash_join.left(), joined_index)
            }
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                scan_column_lineage(hash_join.right(), joined_index)
            }
        };
    }

    let passes_columns_through = plan.is::<RepartitionExec>()
        || plan.is::<datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec>()
        || plan.is::<datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec>()
        || plan.is::<datafusion_physical_plan::sorts::sort::SortExec>()
        || plan
            .is::<datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec>(
            )
        || plan.is::<datafusion_physical_plan::coop::CooperativeExec>()
        || plan.is::<BytesProcessedExec>()
        || plan.is::<Int64PkDeletionFilterExec>()
        || plan.is::<KeyBasedDeletionFilterExec>();
    if !passes_columns_through {
        return None;
    }
    let children = plan.children();
    let [child] = children.as_slice() else {
        return None;
    };
    scan_column_lineage(child, index)
}

fn physical_column_name(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    expr.downcast_ref::<Column>().map(Column::name)
}

fn scans_by_identity(scans: &[CayenneScanSummary]) -> HashMap<Arc<ScanIdentity>, Vec<usize>> {
    let mut by_identity: HashMap<Arc<ScanIdentity>, Vec<usize>> = HashMap::new();
    for (index, scan) in scans.iter().enumerate() {
        by_identity
            .entry(Arc::clone(&scan.identity))
            .or_default()
            .push(index);
    }
    by_identity
}

fn same_source_pairs_for_column(
    left_scans: &[CayenneScanSummary],
    right_scans: &[CayenneScanSummary],
    right_scans_by_identity: &HashMap<Arc<ScanIdentity>, Vec<usize>>,
    left_column: &str,
    right_column: &str,
) -> Vec<(usize, usize)> {
    let mut pairs = Vec::new();

    for (left_index, left_scan) in left_scans.iter().enumerate() {
        if !left_scan.columns.contains(left_column) {
            continue;
        }

        let Some(right_indices) = right_scans_by_identity.get(&left_scan.identity) else {
            continue;
        };

        for &right_index in right_indices {
            if right_scans[right_index].columns.contains(right_column) {
                pairs.push((left_index, right_index));
            }
        }
    }

    pairs
}

fn push_filter_addition(
    additions: &mut Vec<FilterAddition>,
    identity: Arc<ScanIdentity>,
    schema_fields: Vec<(String, DataType)>,
    filter: Arc<dyn PhysicalExpr>,
) {
    if additions.iter().any(|addition| {
        addition.identity == identity
            && addition.schema_fields == schema_fields
            && Arc::ptr_eq(&addition.filter, &filter)
    }) {
        return;
    }

    additions.push(FilterAddition {
        identity,
        schema_fields,
        filter,
    });
}

fn plan_schema_fields(schema: &SchemaRef) -> Vec<(String, DataType)> {
    schema
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect()
}

fn apply_filter_additions(
    plan: Arc<dyn ExecutionPlan>,
    additions: &[FilterAddition],
    config: &ConfigOptions,
) -> Result<(Arc<dyn ExecutionPlan>, bool), DataFusionError> {
    if additions.is_empty() {
        return Ok((plan, false));
    }

    if let Some(cayenne) = plan.downcast_ref::<CayenneAccelerationExec>() {
        let Some(identity) = cayenne.scan_identity() else {
            return Ok((plan, false));
        };
        let schema_fields = plan_schema_fields(&cayenne.schema());
        let existing = cayenne.dynamic_filters();
        let filters = additions
            .iter()
            .filter(|addition| addition.identity == identity)
            .filter(|addition| addition.schema_fields == schema_fields)
            .filter(|addition| {
                !existing
                    .iter()
                    .any(|filter| Arc::ptr_eq(filter.filter(), &addition.filter))
            })
            .map(|addition| Arc::clone(&addition.filter))
            .collect::<Vec<_>>();

        let Some(new_plan) = cayenne.with_additional_dynamic_filters(&filters, config)? else {
            return Ok((plan, false));
        };

        return Ok((new_plan, true));
    }

    let children = plan
        .children()
        .into_iter()
        .map(Arc::clone)
        .collect::<Vec<_>>();
    if children.is_empty() {
        return Ok((plan, false));
    }

    let mut changed = false;
    let mut new_children = Vec::with_capacity(children.len());
    for child in children {
        let (new_child, child_changed) = apply_filter_additions(child, additions, config)?;
        changed |= child_changed;
        new_children.push(new_child);
    }

    if !changed {
        return Ok((plan, false));
    }

    plan.replace_children(
        new_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
    .map(|plan| (plan, true))
}

impl std::fmt::Debug for CayenneJoinRewriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CayenneJoinRewriter").finish()
    }
}

/// Flatten transparent nodes (like `ProjectionExec` that just pass through columns)
/// to find the underlying plan node.
// `CoalesceBatchesExec` is deprecated in DF53 (superseded by arrow-rs
// `BatchCoalescer`) but the physical planner still emits it, so we keep seeing
// through it here — mirrors `provider::scan::is_identity_preserving_wrapper`.
#[expect(deprecated)]
fn flatten_transparent_nodes(plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    // ProjectionExec is transparent if it just passes through columns
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return flatten_transparent_nodes(projection.input());
    }

    if let Some(bytes_processed_exec) = plan.downcast_ref::<BytesProcessedExec>() {
        let children = bytes_processed_exec.children();
        let Some(input) = children.first() else {
            return plan;
        };

        return flatten_transparent_nodes(input);
    }

    if let Some(repartitioned) = plan.downcast_ref::<RepartitionExec>() {
        return flatten_transparent_nodes(repartitioned.input());
    }

    if let Some(coalesce) =
        plan.downcast_ref::<datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec>()
    {
        return flatten_transparent_nodes(coalesce.input());
    }

    // Deletion-filter execs sit directly above the Cayenne scan whenever
    // key-deletes are pending. They preserve the child's schema and
    // partitioning (they only remove deleted rows), so for the purpose of
    // identifying a Cayenne-backed scan on a join build/probe side they are
    // transparent — see through them so the dynamic-filter join rewrite still
    // fires on tables undergoing CDC deletes.
    if let Some(int64_delete) = plan.downcast_ref::<Int64PkDeletionFilterExec>() {
        let children = int64_delete.children();
        let Some(input) = children.first() else {
            return plan;
        };

        return flatten_transparent_nodes(input);
    }

    if let Some(key_delete) = plan.downcast_ref::<KeyBasedDeletionFilterExec>() {
        let children = key_delete.children();
        let Some(input) = children.first() else {
            return plan;
        };

        return flatten_transparent_nodes(input);
    }

    if let Some(schema_cast_scan) = plan.downcast_ref::<SchemaCastScanExec>() {
        let children = schema_cast_scan.children();
        let Some(input) = children.first() else {
            return plan;
        };

        return flatten_transparent_nodes(input);
    }

    plan
}

fn hash_join_build_side_is_cayenne(join: &HashJoinExec) -> bool {
    let build_side = flatten_transparent_nodes(join.left());

    if build_side.is::<CayenneAccelerationExec>() {
        true
    } else if let Some(nested_join) = build_side.downcast_ref::<HashJoinExec>() {
        // Recursively check the build side of the nested join
        hash_join_build_side_is_cayenne(nested_join)
    } else {
        false
    }
}

/// Check if the probe side of the first input `HashJoinExec` is either `CayenneAccelerationExec` or another `HashJoinExec`.
///
/// For nested hash joins, the build side of the join must also be a `CayenneAccelerationExec` as the dynamic filter from this `HashJoinExec` will push into the build side of the next join.
///
/// This handles nested join patterns like:
/// ```text
///      HashJoinExec (top)
///         | - DataSourceExec (build)
///         | - HashJoinExec (probe/nested)
///               | - DataSourceExec (build of nested)
///               | - DataSourceExec (probe of nested)
/// ```
fn is_cayenne_backed_join(hash_join: &HashJoinExec) -> bool {
    // Check the probe side first (right child)
    let probe_side = flatten_transparent_nodes(hash_join.right());

    if probe_side.is::<CayenneAccelerationExec>() {
        return true;
    }

    // If probe side is another `HashJoinExec`, check the build side of the nested join is Cayenne
    if let Some(nested_join) = probe_side.downcast_ref::<HashJoinExec>() {
        // The nested join's build side must also be Cayenne
        return hash_join_build_side_is_cayenne(nested_join);
    }

    // Unknown node type on probe side - not Cayenne-backed
    false
}

impl PhysicalOptimizerRule for CayenneJoinRewriter {
    fn name(&self) -> &'static str {
        "CayenneJoinRewriter"
    }

    fn schema_check(&self) -> bool {
        false
    }

    fn optimize(
        &self,
        plan: std::sync::Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        // For each `HashJoinExec`, determine if probe side is a `CayenneAccelerationExec` with a Cayenne accelerator
        // If so, that `HashJoinExec` can be replaced with one which uses a `ExactLeftAccumulator` so we can push down exact dynamic filter bounds into Cayenne
        // The build side is irrelevant for the collection, as we only push the filter down to the probe side
        //
        // This can become more complex for plans like:
        //      `HashJoinExec`
        //         | - `CayenneAccelerationExec`
        //         | - `HashJoinExec`
        //               | - `CayenneAccelerationExec`
        //               | - `CayenneAccelerationExec`
        //
        // In this scenario, the "build side" is the very first `CayenneAccelerationExec` - the probe side becomes the remaining `HashJoinExec`, which includes the other 2 `CayenneAccelerationExec`s.
        // The dynamic filter from the top `CayenneAccelerationExec` will push down into the build side of the second `HashJoinExec`.
        // After that, the dynamic filter from the second `HashJoinExec` will push down into its probe side `CayenneAccelerationExec` - sourced from its own build-side dynamic filter.
        //
        // Therefore, after we encounter a `HashJoinExec` we need to continue traversing down the build side of any subsequent `HashJoinExec`s to ensure it is a `CayenneAccelerationExec`.

        plan.transform_down(|node| {
            let Some(hash_join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };

            if *hash_join.join_type() != JoinType::Inner {
                return Ok(Transformed::no(node));
            }

            if hash_join.null_equality() != NullEquality::NullEqualsNothing {
                return Ok(Transformed::no(node));
            }

            if !is_cayenne_backed_join(hash_join) {
                return Ok(Transformed::no(node));
            }

            if !should_rewrite_with_exact_accumulator(hash_join, config) {
                return Ok(Transformed::no(node));
            }

            tracing::debug!(
                "Replacing HashJoinExec with ExactLeftAccumulator for Cayenne acceleration"
            );

            let new_join = hash_join.recreate_with_accumulator::<ExactLeftAccumulator>();

            Ok(Transformed::yes(Arc::new(new_join)))
        })
        .data()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ANTI_JOIN_SORT_MERGE_MIN_ROWS, CayenneAntiJoinSortMergeRewriter,
        CayenneDynamicFilterSharing, CayenneMaintainedAggregateRewriter, CayenneOptimizerConfig,
        CayenneStatsAggregateRewriter, FilterAddition, HASH_JOIN_BUILD_SIDE_OVERHEAD_DEN,
        HASH_JOIN_BUILD_SIDE_OVERHEAD_NUM, apply_filter_additions, build_side_memory_estimate,
        plan_schema_fields, sort_merge_memory_gate_bytes,
    };
    use crate::maintained_aggregate::{
        MaintainedAggregateExec, MaintainedAggregateExpr, MaintainedAggregateFunction,
        MaintainedAggregateRegistry, MaintainedAggregateSpec,
    };
    use crate::provider::CayenneAccelerationExec;
    use crate::provider::scan::ScanDynamicFilter;
    use arrow::array::{Decimal128Array, Int32Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
    use datafusion::physical_plan::limit::LocalLimitExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
    use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, displayable};
    use datafusion_common::stats::Precision;
    use datafusion_common::{ColumnStatistics, ScalarValue};
    use datafusion_common::{DataFusionError, Result as DFResult, Statistics};
    use datafusion_datasource::file::FileSource;
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::file_stream::FileOpener;
    use datafusion_datasource::source::DataSourceExec;
    use datafusion_datasource::{PartitionedFile, TableSchema};
    use datafusion_functions_aggregate::average::avg_udaf;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
    use datafusion_functions_aggregate::sum::sum_udaf;
    use datafusion_physical_expr::expressions::{
        Column, DynamicFilterPhysicalExpr, cast, col, lit,
    };
    use datafusion_physical_expr::projection::ProjectionExprs;
    use datafusion_physical_expr::{AcrossPartitions, PhysicalExpr, conjunction};
    use datafusion_physical_plan::DisplayFormatType;
    use datafusion_physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
    use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
    use object_store::ObjectMeta;
    use object_store::ObjectStore;
    use object_store::path::Path;
    use std::sync::Arc;

    fn maintained_aggregate_test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Int64, true),
        ]))
    }

    fn maintained_aggregate_test_batch() -> RecordBatch {
        RecordBatch::try_new(
            maintained_aggregate_test_schema(),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), Some("a"), Some("b")])),
                Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
            ],
        )
        .expect("test batch should be valid")
    }

    fn four_row_count_batch() -> RecordBatch {
        RecordBatch::try_new(
            maintained_aggregate_test_schema(),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    Some("c"),
                ])),
                Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3), Some(4)])),
            ],
        )
        .expect("four-row count batch should be valid")
    }

    fn maintained_global_count_aggregate(
        input: Arc<dyn ExecutionPlan>,
        schema: Arc<Schema>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let aggregate_expr = AggregateExprBuilder::new(count_udaf(), vec![lit(1_i8)])
            .schema(Arc::clone(&schema))
            .alias("count(*)".to_string())
            .build()?;
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new(vec![], vec![], vec![], false),
            vec![Arc::new(aggregate_expr)],
            vec![None],
            input,
            schema,
        )?))
    }

    fn maintained_count_aggregate(
        input: Arc<dyn ExecutionPlan>,
        schema: Arc<Schema>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("name", schema.as_ref())?, "name".to_string())]);
        let aggregate_expr = AggregateExprBuilder::new(count_udaf(), vec![lit(1_i8)])
            .schema(Arc::clone(&schema))
            .alias("count(*)".to_string())
            .build()?;
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![Arc::new(aggregate_expr)],
            vec![None],
            input,
            schema,
        )?))
    }

    /// `MIN(value)`, `MAX(value)` GROUP BY `name` over the `[name, value]` scan,
    /// `Single` mode — the grouped ordered-aggregate shape the maintained
    /// MIN/MAX view serves.
    fn maintained_minmax_aggregate(
        input: Arc<dyn ExecutionPlan>,
        schema: Arc<Schema>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("name", schema.as_ref())?, "name".to_string())]);
        let min_expr = AggregateExprBuilder::new(min_udaf(), vec![col("value", schema.as_ref())?])
            .schema(Arc::clone(&schema))
            .alias("min(value)".to_string())
            .build()?;
        let max_expr = AggregateExprBuilder::new(max_udaf(), vec![col("value", schema.as_ref())?])
            .schema(Arc::clone(&schema))
            .alias("max(value)".to_string())
            .build()?;
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            vec![Arc::new(min_expr), Arc::new(max_expr)],
            vec![None, None],
            input,
            schema,
        )?))
    }

    /// The frontier bet's real-path faithfulness precondition: a grouped
    /// `MIN`/`MAX` query is served from maintained state — the optimizer rewrites
    /// the `AggregateExec` to a `MaintainedAggregateExec`, so the answer is
    /// O(groups) maintained state, not an O(rows) re-scan. Pairs with the
    /// module's value-correctness tests (`maintains_min_max_with_retraction`), so
    /// together they prove the served path is both selected AND correct. MIN/MAX
    /// inherits the scan-predicate guard (`relation_predicate`) from the shared,
    /// function-agnostic `maintained_aggregate_source`.
    #[test]
    fn maintained_aggregate_rewriter_serves_min_max_group_by() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let batch = maintained_aggregate_test_batch();
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec!["name".to_string()],
                aggregates: vec![
                    MaintainedAggregateExpr {
                        function: MaintainedAggregateFunction::Min,
                        column: Some("value".to_string()),
                    },
                    MaintainedAggregateExpr {
                        function: MaintainedAggregateFunction::Max,
                        column: Some("value".to_string()),
                    },
                ],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&batch))?;
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let cayenne_scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 1,
        )) as Arc<dyn ExecutionPlan>;
        let aggregate = maintained_minmax_aggregate(cayenne_scan, schema)?;

        let optimized = CayenneMaintainedAggregateRewriter::new()
            .optimize(aggregate, &ConfigOptions::default())?;

        assert!(
            optimized
                .downcast_ref::<MaintainedAggregateExec>()
                .is_some(),
            "a grouped MIN/MAX query must be served from maintained state (precondition: rewrite fired)"
        );
        Ok(())
    }

    #[test]
    fn maintained_aggregate_rewriter_replaces_fresh_matching_aggregate() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let batch = maintained_aggregate_test_batch();
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Count,
                    column: None,
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&batch))?;
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let cayenne_scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 1,
        )) as Arc<dyn ExecutionPlan>;
        let aggregate = maintained_count_aggregate(cayenne_scan, schema)?;

        let optimized = CayenneMaintainedAggregateRewriter::new()
            .optimize(aggregate, &ConfigOptions::default())?;

        assert!(optimized.is::<MaintainedAggregateExec>());
        Ok(())
    }

    /// End-to-end rewrite for `AVG` over a narrow signed-integer column (Postgres
    /// `INTEGER` → arrow `Int32`, the common CDC case). `DataFusion` plans
    /// `AVG(Int32)` as `avg(CAST(v AS Float64))`, so this also guards the
    /// matcher's cast-see-through: the rewriter must resolve the underlying
    /// `Int32` column against the table schema, match the maintained `AVG` spec,
    /// and replace the `AggregateExec` with a `MaintainedAggregateExec`.
    #[test]
    fn maintained_aggregate_rewriter_replaces_avg_over_int32() -> DFResult<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("v", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), Some("a"), Some("b")])),
                Arc::new(Int32Array::from(vec![Some(10), Some(20), Some(5)])),
            ],
        )
        .expect("int32 test batch should be valid");

        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Avg,
                    column: Some("v".to_string()),
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&batch))?;
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let cayenne_scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 1,
        )) as Arc<dyn ExecutionPlan>;

        // Mirror DataFusion's coercion of `AVG(Int32)` -> `avg(CAST(v AS Float64))`.
        let avg_arg = cast(
            col("v", schema.as_ref())?,
            schema.as_ref(),
            DataType::Float64,
        )?;
        let avg_expr = AggregateExprBuilder::new(avg_udaf(), vec![avg_arg])
            .schema(Arc::clone(&schema))
            .alias("avg(v)".to_string())
            .build()?;
        let aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(col("name", schema.as_ref())?, "name".to_string())]),
            vec![Arc::new(avg_expr)],
            vec![None],
            cayenne_scan,
            Arc::clone(&schema),
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = CayenneMaintainedAggregateRewriter::new()
            .optimize(aggregate, &ConfigOptions::default())?;

        assert!(
            optimized
                .downcast_ref::<MaintainedAggregateExec>()
                .is_some(),
            "AVG over an Int32 column must rewrite to the maintained aggregate"
        );
        Ok(())
    }

    /// `SUM`/`AVG` over a `Decimal128` money column (the CH-benCH
    /// `SUM(ol_amount)` case, Postgres `NUMERIC(6, 2)`) must rewrite to the
    /// maintained aggregate. Unlike the integer case, `DataFusion`'s decimal
    /// coercion is exact (no cast over the input column), and the output types
    /// are the widened decimal `SUM`/`AVG` return types, which the maintained
    /// view must reproduce for the substitution to match.
    #[test]
    fn maintained_aggregate_rewriter_replaces_sum_avg_over_decimal128() -> DFResult<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("amt", DataType::Decimal128(6, 2), true),
        ]));
        let amounts = Decimal128Array::from(vec![Some(150_i128), Some(999), Some(-50)])
            .with_precision_and_scale(6, 2)
            .expect("valid decimal precision/scale");
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), Some("a"), Some("b")])),
                Arc::new(amounts),
            ],
        )
        .expect("decimal test batch should be valid");

        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec!["name".to_string()],
                aggregates: vec![
                    MaintainedAggregateExpr {
                        function: MaintainedAggregateFunction::Sum,
                        column: Some("amt".to_string()),
                    },
                    MaintainedAggregateExpr {
                        function: MaintainedAggregateFunction::Avg,
                        column: Some("amt".to_string()),
                    },
                ],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&batch))?;
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let cayenne_scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 1,
        )) as Arc<dyn ExecutionPlan>;

        // DataFusion's decimal SUM/AVG coercion is exact: the aggregate input
        // is the bare column, and the builder computes the widened decimal
        // output types.
        let aggregate_exprs = [("sum(amt)", sum_udaf()), ("avg(amt)", avg_udaf())]
            .into_iter()
            .map(|(alias, udaf)| {
                AggregateExprBuilder::new(udaf, vec![col("amt", schema.as_ref())?])
                    .schema(Arc::clone(&schema))
                    .alias(alias.to_string())
                    .build()
                    .map(Arc::new)
            })
            .collect::<DFResult<Vec<_>>>()?;
        let aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(col("name", schema.as_ref())?, "name".to_string())]),
            aggregate_exprs,
            vec![None, None],
            cayenne_scan,
            Arc::clone(&schema),
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = CayenneMaintainedAggregateRewriter::new()
            .optimize(aggregate, &ConfigOptions::default())?;

        assert!(
            optimized
                .downcast_ref::<MaintainedAggregateExec>()
                .is_some(),
            "SUM/AVG over a Decimal128 column must rewrite to the maintained aggregate"
        );
        Ok(())
    }

    #[test]
    fn maintained_aggregate_rewriter_preserves_stale_epoch_aggregate() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let batch = maintained_aggregate_test_batch();
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Count,
                    column: None,
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&batch))?;
        registry.mark_stale(2);
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let cayenne_scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 2,
        )) as Arc<dyn ExecutionPlan>;
        let aggregate = maintained_count_aggregate(cayenne_scan, schema)?;

        let optimized = CayenneMaintainedAggregateRewriter::new()
            .optimize(Arc::clone(&aggregate), &ConfigOptions::default())?;

        assert!(
            optimized.is::<AggregateExec>(),
            "stale maintained aggregate state must not rewrite"
        );
        Ok(())
    }

    /// `WHERE value > 1` over the maintained-aggregate test schema.
    fn value_gt_one(schema: &Arc<Schema>) -> DFResult<Arc<dyn PhysicalExpr>> {
        datafusion_physical_expr::expressions::binary(
            col("value", schema.as_ref())?,
            datafusion::logical_expr::Operator::Gt,
            lit(1_i64),
            schema.as_ref(),
        )
    }

    /// Whole-table `SUM(value)` over a `[name, value]` scan, `Single` mode.
    fn sum_value_aggregate(
        input: Arc<dyn ExecutionPlan>,
        schema: Arc<Schema>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let expr = AggregateExprBuilder::new(sum_udaf(), vec![col("value", schema.as_ref())?])
            .schema(Arc::clone(&schema))
            .alias("sum(value)".to_string())
            .build()?;
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![]),
            vec![Arc::new(expr)],
            vec![None],
            input,
            schema,
        )?))
    }

    /// Statistics for the `[name, value]` schema with the given `value`-column sum.
    fn value_sum_statistics(sum: Precision<ScalarValue>) -> Statistics {
        Statistics {
            num_rows: Precision::Exact(3),
            total_byte_size: Precision::Absent,
            column_statistics: vec![
                ColumnStatistics::new_unknown(), // name
                ColumnStatistics {
                    null_count: Precision::Exact(0),
                    min_value: Precision::Absent,
                    max_value: Precision::Absent,
                    sum_value: sum,
                    distinct_count: Precision::Absent,
                    byte_size: Precision::Absent,
                },
            ],
        }
    }

    // A FILTERED maintained view must serve a query that carries the SAME
    // predicate as a `FilterExec` between the aggregate and the scan — the q1/q6
    // shape every CH-benCH query has and the shipped rewrite missed. The rewrite
    // must descend through the `FilterExec`, match the predicate, and replace the
    // aggregate with the maintained batch.
    #[test]
    fn maintained_aggregate_rewriter_serves_through_matching_filter() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let batch = maintained_aggregate_test_batch();
        let filter = value_gt_one(&schema)?;
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: Some(Arc::clone(&filter)),
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Count,
                    column: None,
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&batch))?;
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let cayenne_scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 1,
        )) as Arc<dyn ExecutionPlan>;
        // AggregateExec -> FilterExec(value > 1) -> CayenneAccelerationExec.
        let filter_exec = Arc::new(datafusion_physical_plan::filter::FilterExec::try_new(
            filter,
            cayenne_scan,
        )?) as Arc<dyn ExecutionPlan>;
        let aggregate = maintained_count_aggregate(filter_exec, schema)?;

        let optimized = CayenneMaintainedAggregateRewriter::new()
            .optimize(aggregate, &ConfigOptions::default())?;

        assert!(
            optimized
                .downcast_ref::<MaintainedAggregateExec>()
                .is_some(),
            "a filtered query whose predicate matches the view must serve from maintained state"
        );
        Ok(())
    }

    // The dual guard: a FILTERED view must NOT answer an UNFILTERED query (it
    // would return only the filtered subset for a query wanting every row). The
    // rewrite must leave the plain aggregate untouched.
    #[test]
    fn maintained_aggregate_rewriter_preserves_unfiltered_query_over_filtered_view() -> DFResult<()>
    {
        let schema = maintained_aggregate_test_schema();
        let batch = maintained_aggregate_test_batch();
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: Some(value_gt_one(&schema)?),
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Count,
                    column: None,
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&batch))?;
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let cayenne_scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 1,
        )) as Arc<dyn ExecutionPlan>;
        // No FilterExec: an unfiltered aggregate directly over the scan.
        let aggregate = maintained_count_aggregate(cayenne_scan, schema)?;

        let optimized = CayenneMaintainedAggregateRewriter::new()
            .optimize(aggregate, &ConfigOptions::default())?;

        assert!(
            optimized.is::<AggregateExec>(),
            "a filtered view must not answer an unfiltered query"
        );
        Ok(())
    }

    /// `value > bound` over the maintained-aggregate test schema, with `value`
    /// referenced at `position` — the position differs between a scan's own
    /// output and a file source's schema.
    fn value_gt(position: usize, bound: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
            Arc::new(Column::new("value", position)),
            datafusion::logical_expr::Operator::Gt,
            lit(bound),
        ))
    }

    /// A registry with one `COUNT(*) GROUP BY name` view filtered on
    /// `value > 1`, fresh at epoch 1.
    fn filtered_count_registry(schema: &Arc<Schema>) -> DFResult<Arc<MaintainedAggregateRegistry>> {
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: Some(value_gt_one(schema)?),
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Count,
                    column: None,
                }],
            }],
            schema,
        )?);
        registry.apply_insert_batches(1, &[maintained_aggregate_test_batch()])?;
        Ok(registry)
    }

    /// The shape physical filter pushdown leaves a query's `WHERE` in: no
    /// `FilterExec` above the Cayenne scan, the predicate on the file source,
    /// and a `FilterExec` on the in-memory branch.
    fn scan_with_branch_filters(
        schema: &Arc<Schema>,
        registry: Arc<MaintainedAggregateRegistry>,
        file_predicate: Option<Arc<dyn PhysicalExpr>>,
        memory_predicate: Option<Arc<dyn PhysicalExpr>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let memory = inlined_exec(schema);
        let memory = match memory_predicate {
            Some(predicate) => Arc::new(datafusion_physical_plan::filter::FilterExec::try_new(
                predicate, memory,
            )?) as Arc<dyn ExecutionPlan>,
            None => memory,
        };
        let union =
            UnionExec::try_new(vec![file_exec(schema, "f.vortex", file_predicate), memory])?;
        Ok(Arc::new(
            CayenneAccelerationExec::new_with_maintained_aggregates(union, registry, 1),
        ))
    }

    fn rewrite(plan: Arc<dyn ExecutionPlan>) -> DFResult<Arc<dyn ExecutionPlan>> {
        CayenneMaintainedAggregateRewriter::new().optimize(plan, &ConfigOptions::default())
    }

    // An aggregate without `GROUP BY` is planned with no grouping at all, not one
    // empty grouping; it must still be answered by a view without `GROUP BY`.
    #[test]
    fn maintained_aggregate_rewriter_serves_an_aggregate_without_group_by() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec![],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Sum,
                    column: Some("value".to_string()),
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, &[maintained_aggregate_test_batch()])?;
        let memory = MemorySourceConfig::try_new_exec(
            &[vec![maintained_aggregate_test_batch()]],
            Arc::clone(&schema),
            None,
        )?;
        let scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            memory, registry, 1,
        )) as Arc<dyn ExecutionPlan>;
        let sum = AggregateExprBuilder::new(sum_udaf(), vec![col("value", schema.as_ref())?])
            .schema(Arc::clone(&schema))
            .alias("sum(value)".to_string())
            .build()?;
        let aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            // What the physical planner builds for an aggregate without GROUP BY.
            PhysicalGroupBy::new(vec![], vec![], vec![], false),
            vec![Arc::new(sum)],
            vec![None],
            scan,
            Arc::clone(&schema),
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = rewrite(aggregate)?;

        assert!(
            optimized.is::<MaintainedAggregateExec>(),
            "an aggregate without GROUP BY must be served from a view without one"
        );
        Ok(())
    }

    fn scan_with_maintained_count(
        registry: Arc<MaintainedAggregateRegistry>,
        batch: RecordBatch,
        epoch: u64,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let schema = batch.schema();
        let memory = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        Ok(Arc::new(
            CayenneAccelerationExec::new_with_maintained_aggregates(memory, registry, epoch),
        ))
    }

    fn count_values(batch: &RecordBatch) -> Vec<i64> {
        let counts = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) is Int64");
        let mut values = counts
            .iter()
            .map(|value| value.expect("COUNT(*) is non-null"))
            .collect::<Vec<_>>();
        values.sort_unstable();
        values
    }

    // A reused CDC scan view can trail the registry. Serving the newer view
    // would make COUNT(*) disagree with another scan of the same snapshot in
    // the same plan: the scan at epoch 1 holds 4 rows, the registry at epoch 2
    // holds 8. The rewrite must keep both arms on the scan snapshot.
    #[tokio::test]
    async fn maintained_aggregate_rewriter_does_not_serve_a_newer_registry_than_the_scan()
    -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let first = four_row_count_batch();
        let second = four_row_count_batch();
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec![],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Count,
                    column: None,
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, std::slice::from_ref(&first))?;
        registry.apply_insert_batches(2, std::slice::from_ref(&second))?;

        let matching = scan_with_maintained_count(Arc::clone(&registry), first.clone(), 2)?;
        // The matching-epoch scan still carries only the first batch so the
        // served 8 can only come from the registry, not from rescanning.
        let matching_count = maintained_global_count_aggregate(matching, Arc::clone(&schema))?;
        let matching_plan = rewrite(matching_count)?;
        assert!(
            matching_plan.is::<MaintainedAggregateExec>(),
            "a scan at the registry epoch must be served from the view"
        );
        let task = datafusion::execution::context::SessionContext::new().task_ctx();
        let matching_rows = collect_plan_rows(Arc::clone(&matching_plan), Arc::clone(&task)).await;
        assert_eq!(
            count_values(&matching_rows),
            vec![8],
            "maintained_count_at_epoch_2 must be 8"
        );

        let scan = scan_with_maintained_count(Arc::clone(&registry), first.clone(), 1)?;
        let unfiltered = maintained_global_count_aggregate(Arc::clone(&scan), Arc::clone(&schema))?;
        let filtered_scan = Arc::new(datafusion_physical_plan::filter::FilterExec::try_new(
            value_gt(1, -1_000),
            scan,
        )?) as Arc<dyn ExecutionPlan>;
        let filtered = maintained_global_count_aggregate(filtered_scan, schema)?;
        let mixed = UnionExec::try_new(vec![unfiltered, filtered])?;
        let optimized = rewrite(mixed)?;
        let plan = displayable(optimized.as_ref()).indent(true).to_string();
        assert!(
            !plan.contains("MaintainedAggregateExec"),
            "an epoch-1 scan must not be replaced by the epoch-2 view. Plan:\n{plan}"
        );

        let mixed_rows = collect_plan_rows(optimized, task).await;
        assert_eq!(
            count_values(&mixed_rows),
            vec![4, 4],
            "both COUNT(*) arms must see the scan snapshot (4 rows), not the newer registry (8 rows)"
        );
        Ok(())
    }

    // A `WHERE` pushed into the scan is still the query's `WHERE`: when every
    // branch applies the view's filter, the view answers. The file source names
    // `value` at a position of its own schema, so the match must go by name.
    #[test]
    fn maintained_aggregate_rewriter_serves_a_filter_pushed_into_the_scan() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let scan = scan_with_branch_filters(
            &schema,
            filtered_count_registry(&schema)?,
            Some(value_gt(7, 1)),
            Some(value_gt(1, 1)),
        )?;

        let optimized = rewrite(maintained_count_aggregate(scan, schema)?)?;

        assert!(
            optimized.is::<MaintainedAggregateExec>(),
            "a scan applying the view's filter on every branch must be served from the view"
        );
        Ok(())
    }

    // A branch that keeps rows the filter would drop makes the scan's rows a
    // superset of the view's, whatever the other branches do.
    #[test]
    fn maintained_aggregate_rewriter_declines_a_scan_whose_branches_filter_differently()
    -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        for (file_predicate, memory_predicate) in [
            (Some(value_gt(1, 1)), None),
            (None, Some(value_gt(1, 1))),
            (Some(value_gt(1, 1)), Some(value_gt(1, 2))),
        ] {
            let scan = scan_with_branch_filters(
                &schema,
                filtered_count_registry(&schema)?,
                file_predicate,
                memory_predicate,
            )?;

            let optimized = rewrite(maintained_count_aggregate(scan, Arc::clone(&schema))?)?;

            assert!(
                optimized.is::<AggregateExec>(),
                "branches that disagree on the predicate must not be served from the view"
            );
        }
        Ok(())
    }

    // The same conjunct with another literal selects other rows.
    #[test]
    fn maintained_aggregate_rewriter_declines_a_different_pushed_predicate() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let scan = scan_with_branch_filters(
            &schema,
            filtered_count_registry(&schema)?,
            Some(value_gt(1, 2)),
            Some(value_gt(1, 2)),
        )?;

        let optimized = rewrite(maintained_count_aggregate(scan, schema)?)?;

        assert!(
            optimized.is::<AggregateExec>(),
            "a pushed predicate other than the view's filter must not be served from the view"
        );
        Ok(())
    }

    // A filter split between the scan and a `FilterExec` that stayed above it is
    // one predicate: the rows reaching the aggregate satisfy both parts.
    #[test]
    fn maintained_aggregate_rewriter_joins_a_surviving_filter_to_the_pushed_one() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let name_not_null: Arc<dyn PhysicalExpr> =
            Arc::new(datafusion_physical_expr::expressions::IsNotNullExpr::new(
                col("name", schema.as_ref())?,
            ));
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: Some(conjunction([value_gt(1, 1), Arc::clone(&name_not_null)])),
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Count,
                    column: None,
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, &[maintained_aggregate_test_batch()])?;
        let scan = scan_with_branch_filters(
            &schema,
            registry,
            Some(value_gt(1, 1)),
            Some(value_gt(1, 1)),
        )?;
        let filter = Arc::new(datafusion_physical_plan::filter::FilterExec::try_new(
            name_not_null,
            scan,
        )?) as Arc<dyn ExecutionPlan>;

        let optimized = rewrite(maintained_count_aggregate(filter, schema)?)?;

        assert!(
            optimized.is::<MaintainedAggregateExec>(),
            "the pushed and surviving conjuncts together match the view's filter"
        );
        Ok(())
    }

    // An `EmptyExec` branch produces no rows, so it does not need the filter.
    #[test]
    fn maintained_aggregate_rewriter_serves_past_an_empty_branch() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let filtered_memory = Arc::new(datafusion_physical_plan::filter::FilterExec::try_new(
            value_gt(1, 1),
            inlined_exec(&schema),
        )?) as Arc<dyn ExecutionPlan>;
        let empty = Arc::new(datafusion_physical_plan::empty::EmptyExec::new(Arc::clone(
            &schema,
        ))) as Arc<dyn ExecutionPlan>;
        let scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
            UnionExec::try_new(vec![filtered_memory, empty])?,
            filtered_count_registry(&schema)?,
            1,
        )) as Arc<dyn ExecutionPlan>;

        let optimized = rewrite(maintained_count_aggregate(scan, schema)?)?;

        assert!(
            optimized.is::<MaintainedAggregateExec>(),
            "an empty branch must not stop the view from serving"
        );
        Ok(())
    }

    // Planning trims the scan's output with a projection of table columns under
    // their own names, which the view still describes. A projection that
    // computes a value under a table column's name hands the aggregate values
    // the view never saw.
    #[test]
    fn maintained_aggregate_rewriter_reads_through_projections_of_table_columns_only()
    -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let registry = Arc::new(MaintainedAggregateRegistry::try_new(
            &[MaintainedAggregateSpec {
                filter: None,
                group_by: vec!["name".to_string()],
                aggregates: vec![MaintainedAggregateExpr {
                    function: MaintainedAggregateFunction::Sum,
                    column: Some("value".to_string()),
                }],
            }],
            &schema,
        )?);
        registry.apply_insert_batches(1, &[maintained_aggregate_test_batch()])?;
        let value_plus_one = datafusion_physical_expr::expressions::binary(
            col("value", schema.as_ref())?,
            datafusion::logical_expr::Operator::Plus,
            lit(1_i64),
            schema.as_ref(),
        )?;
        for (value_expr, served) in [
            (col("value", schema.as_ref())?, true),
            (value_plus_one, false),
        ] {
            let memory = MemorySourceConfig::try_new_exec(
                &[vec![maintained_aggregate_test_batch()]],
                Arc::clone(&schema),
                None,
            )?;
            let scan = Arc::new(CayenneAccelerationExec::new_with_maintained_aggregates(
                memory,
                Arc::clone(&registry),
                1,
            )) as Arc<dyn ExecutionPlan>;
            let projection = Arc::new(ProjectionExec::try_new(
                vec![
                    (col("name", schema.as_ref())?, "name".to_string()),
                    (value_expr, "value".to_string()),
                ],
                scan,
            )?) as Arc<dyn ExecutionPlan>;
            let group_by = PhysicalGroupBy::new_single(vec![(
                col("name", schema.as_ref())?,
                "name".to_string(),
            )]);
            let sum = AggregateExprBuilder::new(sum_udaf(), vec![col("value", schema.as_ref())?])
                .schema(Arc::clone(&schema))
                .alias("sum(value)".to_string())
                .build()?;
            let aggregate = Arc::new(AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                vec![Arc::new(sum)],
                vec![None],
                projection,
                Arc::clone(&schema),
            )?) as Arc<dyn ExecutionPlan>;

            let optimized = rewrite(aggregate)?;

            assert_eq!(
                optimized.is::<MaintainedAggregateExec>(),
                served,
                "served through a projection of {}",
                if served {
                    "the stored column"
                } else {
                    "a computed column"
                }
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn stats_aggregate_rewriter_folds_sum_over_cayenne_scan() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let stats = value_sum_statistics(Precision::Exact(ScalarValue::Int64(Some(6))));
        let scan = Arc::new(CayenneAccelerationExec::new(file_exec_with_statistics(
            &schema, "f.vortex", None, stats,
        )));
        let aggregate = sum_value_aggregate(scan, schema)?;

        let optimized = CayenneStatsAggregateRewriter::new()
            .optimize(Arc::clone(&aggregate), &ConfigOptions::default())?;

        assert!(
            optimized
                .downcast_ref::<MaintainedAggregateExec>()
                .is_some(),
            "exact whole-file sum over an unfiltered Cayenne scan must fold"
        );
        // The fold serves the footer's exact sum under the aggregate's own schema,
        // in place of scanning the file.
        assert_eq!(optimized.schema(), aggregate.schema());
        let task = datafusion::execution::context::SessionContext::new().task_ctx();
        let batches = datafusion::physical_plan::collect(optimized, task).await?;
        let expected = [
            "+------------+",
            "| sum(value) |",
            "+------------+",
            "| 6          |",
            "+------------+",
        ]
        .join("\n");
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&batches)?.to_string(),
            expected
        );
        Ok(())
    }

    #[test]
    fn stats_aggregate_rewriter_does_not_fold_with_pushed_filter() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        let stats = value_sum_statistics(Precision::Exact(ScalarValue::Int64(Some(6))));
        // A pushed-down predicate means the scan returns a row subset; the
        // whole-file sum cannot answer it.
        let filter = col("value", schema.as_ref())?;
        let scan = Arc::new(CayenneAccelerationExec::new(file_exec_with_statistics(
            &schema,
            "f.vortex",
            Some(filter),
            stats,
        )));
        let aggregate = sum_value_aggregate(scan, schema)?;

        let optimized = CayenneStatsAggregateRewriter::new()
            .optimize(Arc::clone(&aggregate), &ConfigOptions::default())?;

        assert!(
            optimized.is::<AggregateExec>(),
            "a filtered scan must not fold from whole-file stats"
        );
        Ok(())
    }

    #[test]
    fn stats_aggregate_rewriter_does_not_fold_over_base_delta_union() -> DFResult<()> {
        let schema = maintained_aggregate_test_schema();
        // Base file has an exact sum, but the inlined (delta) branch has no
        // stats: the union's combined sum is Absent, so the fold must decline —
        // the per-table/per-scan soundness invariant for uncompacted deltas.
        let base = file_exec_with_statistics(
            &schema,
            "base.vortex",
            None,
            value_sum_statistics(Precision::Exact(ScalarValue::Int64(Some(6)))),
        );
        let delta = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let union = UnionExec::try_new(vec![base, delta])?;
        let scan = Arc::new(CayenneAccelerationExec::new(union));
        let aggregate = sum_value_aggregate(scan, schema)?;

        let optimized = CayenneStatsAggregateRewriter::new()
            .optimize(Arc::clone(&aggregate), &ConfigOptions::default())?;

        assert!(
            optimized.is::<AggregateExec>(),
            "a base+delta union with an unknown-stat delta must not fold"
        );
        Ok(())
    }

    #[derive(Clone)]
    struct TestFileSource {
        table_schema: TableSchema,
        filter: Option<Arc<dyn PhysicalExpr>>,
        metrics: ExecutionPlanMetricsSet,
    }

    impl TestFileSource {
        fn new(table_schema: TableSchema, filter: Option<Arc<dyn PhysicalExpr>>) -> Self {
            Self {
                table_schema,
                filter,
                metrics: ExecutionPlanMetricsSet::new(),
            }
        }
    }

    impl FileSource for TestFileSource {
        fn create_file_opener(
            &self,
            _object_store: Arc<dyn ObjectStore>,
            _base_config: &datafusion_datasource::file_scan_config::FileScanConfig,
            _partition: usize,
        ) -> DFResult<Arc<dyn FileOpener>> {
            Err(DataFusionError::NotImplemented(
                "test source cannot open files".to_string(),
            ))
        }

        fn table_schema(&self) -> &TableSchema {
            &self.table_schema
        }

        fn with_batch_size(&self, _batch_size: usize) -> Arc<dyn FileSource> {
            Arc::new(self.clone())
        }

        fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
            self.filter.clone()
        }

        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(
                &Arc<dyn PhysicalExpr>,
            )
                -> DFResult<datafusion::common::tree_node::TreeNodeRecursion>,
        ) -> DFResult<datafusion::common::tree_node::TreeNodeRecursion> {
            datafusion::physical_plan::apply_expression_roots(self.filter.iter(), f)
        }

        fn projection(&self) -> Option<&ProjectionExprs> {
            None
        }

        fn metrics(&self) -> &ExecutionPlanMetricsSet {
            &self.metrics
        }

        fn file_type(&self) -> &'static str {
            "test"
        }

        fn fmt_extra(
            &self,
            _t: DisplayFormatType,
            _f: &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result {
            Ok(())
        }

        fn try_pushdown_filters(
            &self,
            filters: Vec<Arc<dyn PhysicalExpr>>,
            _config: &ConfigOptions,
        ) -> DFResult<FilterPushdownPropagation<Arc<dyn FileSource>>> {
            let filter_count = filters.len();
            let filter = match &self.filter {
                Some(existing) => Some(conjunction(
                    std::iter::once(Arc::clone(existing)).chain(filters),
                )),
                None => Some(conjunction(filters)),
            };
            let source = Self {
                table_schema: self.table_schema.clone(),
                filter,
                metrics: ExecutionPlanMetricsSet::new(),
            };

            Ok(FilterPushdownPropagation::with_parent_pushdown_result(vec![
                PushedDown::Yes;
                filter_count
            ])
            .with_updated_node(Arc::new(source)))
        }
    }

    fn file_exec(
        schema: &Arc<Schema>,
        path: &str,
        filter: Option<Arc<dyn PhysicalExpr>>,
    ) -> Arc<dyn ExecutionPlan> {
        file_exec_with_statistics(schema, path, filter, Statistics::new_unknown(schema))
    }

    /// A build side the 107 GiB pool the oracle tests configure cannot hold:
    /// TPC-DS Q78's `--validate` oracle carries ~100 GB in one `HashJoinInput`
    /// at SF-100. Expressed as rows against the two-column test schemas, which
    /// `build_side_memory_estimate` charges at 40 bytes each.
    const OVERSIZED_ORACLE_BUILD_ROWS: usize = 2_500_000_000;
    /// TPC-H Q13's `customer` build side — ~6 MB against the same schemas, so
    /// it fits its share of any production pool many times over.
    const SMALL_ORACLE_BUILD_ROWS: usize = 150_000;

    /// A file scan reporting an exact row count, for the build-side size the
    /// memory gate reads.
    fn sized_file_exec(schema: &Arc<Schema>, path: &str, rows: usize) -> Arc<dyn ExecutionPlan> {
        file_exec_with_statistics(
            schema,
            path,
            None,
            Statistics::new_unknown(schema).with_num_rows(Precision::Exact(rows)),
        )
    }

    fn file_exec_with_statistics(
        schema: &Arc<Schema>,
        path: &str,
        filter: Option<Arc<dyn PhysicalExpr>>,
        statistics: Statistics,
    ) -> Arc<dyn ExecutionPlan> {
        let table_schema = TableSchema::from(Arc::clone(schema));
        let source = Arc::new(TestFileSource::new(table_schema, filter));
        let file = PartitionedFile::from(ObjectMeta {
            location: Path::from(path),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size: 1_024,
            e_tag: None,
            version: None,
        });
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("file:///").expect("object store url should parse"),
            source,
        )
        .with_file_group(FileGroup::new(vec![file]))
        .with_statistics(statistics)
        .build();

        DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>
    }

    fn cayenne_file_exec(
        schema: &Arc<Schema>,
        path: &str,
        filter: Option<Arc<dyn PhysicalExpr>>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CayenneAccelerationExec::new(file_exec(
            schema, path, filter,
        )))
    }

    fn inlined_exec(schema: &Arc<Schema>) -> Arc<dyn ExecutionPlan> {
        MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(schema), None)
            .expect("inlined memory exec should be valid")
    }

    fn cayenne_file_with_inlined_exec(
        schema: &Arc<Schema>,
        path: &str,
        filter: Option<Arc<dyn PhysicalExpr>>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CayenneAccelerationExec::new(
            UnionExec::try_new(vec![file_exec(schema, path, filter), inlined_exec(schema)])
                .expect("mixed file and inlined union should be valid"),
        ))
    }

    fn cayenne_file_exec_with_num_rows(
        schema: &Arc<Schema>,
        path: &str,
        row_count: Precision<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CayenneAccelerationExec::new(file_exec_with_statistics(
            schema,
            path,
            None,
            Statistics::new_unknown(schema).with_num_rows(row_count),
        )))
    }

    fn large_exact_cayenne_file_exec(schema: &Arc<Schema>, path: &str) -> Arc<dyn ExecutionPlan> {
        cayenne_file_exec_with_num_rows(
            schema,
            path,
            Precision::Exact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1),
        )
    }

    fn order_line_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("warehouse_id", DataType::Int64, false),
            Field::new("line_number", DataType::Int64, false),
        ]))
    }

    fn reordered_order_line_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("warehouse_id", DataType::Int64, false),
            Field::new("order_id", DataType::Int64, false),
            Field::new("line_number", DataType::Int64, false),
        ]))
    }

    fn order_line_schema_with_different_non_key_type() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("warehouse_id", DataType::Int64, false),
            Field::new("line_number", DataType::UInt64, false),
        ]))
    }

    fn dynamic_filter_for(column_name: &str, schema: &Schema) -> Arc<dyn PhysicalExpr> {
        Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col(column_name, schema).expect("filter column should exist")],
            lit(true),
        ))
    }

    fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        left_column: &str,
        right_column: &str,
    ) -> HashJoinExec {
        hash_join_with_null_equality(
            left,
            right,
            left_column,
            right_column,
            NullEquality::NullEqualsNothing,
        )
    }

    fn hash_join_with_null_equality(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        left_column: &str,
        right_column: &str,
        null_equality: NullEquality,
    ) -> HashJoinExec {
        hash_join_with_join_type(
            left,
            right,
            left_column,
            right_column,
            JoinType::Inner,
            null_equality,
        )
    }

    fn hash_join_with_join_type(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        left_column: &str,
        right_column: &str,
        join_type: JoinType,
        null_equality: NullEquality,
    ) -> HashJoinExec {
        hash_join_with_join_type_on(
            left,
            right,
            &[(left_column, right_column)],
            join_type,
            null_equality,
        )
    }

    fn hash_join_with_join_type_on(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        columns: &[(&str, &str)],
        join_type: JoinType,
        null_equality: NullEquality,
    ) -> HashJoinExec {
        let on = columns
            .iter()
            .map(|(left_column, right_column)| {
                let left_key =
                    col(left_column, &left.schema()).expect("left join key should exist");
                let right_key =
                    col(right_column, &right.schema()).expect("right join key should exist");
                (left_key, right_key)
            })
            .collect();

        HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &join_type,
            None,
            PartitionMode::Partitioned,
            null_equality,
            false,
        )
        .expect("hash join should be valid")
    }

    fn optimize_filter_sharing(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        CayenneDynamicFilterSharing::new()
            .optimize(plan, &ConfigOptions::default())
            .expect("filter sharing optimizer should succeed")
    }

    fn optimize_anti_join_sort_merge(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        optimize_anti_join_sort_merge_with_config(plan, &ConfigOptions::default())
    }

    fn optimize_anti_join_sort_merge_with_config(
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Arc<dyn ExecutionPlan> {
        CayenneAntiJoinSortMergeRewriter::new()
            .optimize(plan, config)
            .expect("anti join sort-merge optimizer should succeed")
    }

    fn config_with_cayenne_optimizer(
        sort_merge_min_rows: Option<usize>,
        sort_merge_memory_pool_fraction: Option<f64>,
        sort_merge_memory_pool_bytes: Option<usize>,
    ) -> ConfigOptions {
        let mut config = ConfigOptions::default();
        let mut cayenne_config = CayenneOptimizerConfig::default();
        if let Some(sort_merge_min_rows) = sort_merge_min_rows {
            cayenne_config.sort_merge_min_rows = sort_merge_min_rows;
        }
        if let Some(sort_merge_memory_pool_fraction) = sort_merge_memory_pool_fraction {
            cayenne_config.sort_merge_memory_pool_fraction = sort_merge_memory_pool_fraction;
        }
        cayenne_config.sort_merge_memory_pool_bytes = sort_merge_memory_pool_bytes;
        config.extensions.insert(cayenne_config);
        config
    }

    #[test]
    fn shares_dynamic_filter_across_same_source_equi_joined_cayenne_scans() {
        let schema = order_line_schema();
        let source_filter = dynamic_filter_for("order_id", &schema);
        let left = cayenne_file_exec(
            &schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_exec(&schema, "order_line.vortex", None);
        let join = Arc::new(hash_join(left, right, "order_id", "order_id"));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");
        let filters = right.dynamic_filters();

        assert_eq!(1, filters.len());
        assert!(Arc::ptr_eq(filters[0].filter(), &source_filter));
    }

    #[test]
    fn shares_dynamic_filter_with_vortex_branch_of_mixed_inlined_scan() {
        let schema = order_line_schema();
        let source_filter = dynamic_filter_for("order_id", &schema);
        let left = cayenne_file_with_inlined_exec(
            &schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_with_inlined_exec(&schema, "order_line.vortex", None);
        let join = Arc::new(hash_join(left, right, "order_id", "order_id"));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");
        let filters = right.dynamic_filters();

        assert_eq!(1, filters.len());
        assert!(Arc::ptr_eq(filters[0].filter(), &source_filter));
    }

    #[test]
    fn does_not_share_dynamic_filter_when_join_does_not_cover_filter_columns() {
        let schema = order_line_schema();
        let source_filter = dynamic_filter_for("line_number", &schema);
        let left = cayenne_file_exec(
            &schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_exec(&schema, "order_line.vortex", None);
        let join = Arc::new(hash_join(left, right, "order_id", "order_id"));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");

        assert!(right.dynamic_filters().is_empty());
    }

    #[test]
    fn does_not_share_dynamic_filter_across_different_projection_order() {
        let left_schema = order_line_schema();
        let right_schema = reordered_order_line_schema();
        let source_filter = dynamic_filter_for("order_id", &left_schema);
        let left = cayenne_file_exec(
            &left_schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_exec(&right_schema, "order_line.vortex", None);
        let join = Arc::new(hash_join(left, right, "order_id", "order_id"));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");

        assert!(right.dynamic_filters().is_empty());
    }

    #[test]
    fn does_not_share_dynamic_filter_across_different_schema_types() {
        let left_schema = order_line_schema();
        let right_schema = order_line_schema_with_different_non_key_type();
        let source_filter = dynamic_filter_for("order_id", &left_schema);
        let left = cayenne_file_exec(
            &left_schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_exec(&right_schema, "order_line.vortex", None);
        let join = Arc::new(hash_join(left, right, "order_id", "order_id"));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");

        assert!(right.dynamic_filters().is_empty());
    }

    #[test]
    fn does_not_apply_filter_addition_to_same_identity_different_projection_order() {
        // `apply_filter_additions` must not push a filter into a scan whose
        // schema fields don't match the source scan exactly (different column
        // ordering / types means the filter's column-by-position indices
        // would refer to wrong columns).
        let source_schema = order_line_schema();
        let target_schema = reordered_order_line_schema();
        let source_filter = dynamic_filter_for("order_id", &source_schema);
        let source = CayenneAccelerationExec::new(file_exec(
            &source_schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        ));
        let addition = FilterAddition {
            identity: source
                .scan_identity()
                .expect("source scan should have file identity"),
            schema_fields: plan_schema_fields(&source.schema()),
            filter: Arc::clone(&source_filter),
        };
        let target = cayenne_file_exec(&target_schema, "order_line.vortex", None);

        let (optimized, changed) =
            apply_filter_additions(Arc::clone(&target), &[addition], &ConfigOptions::default())
                .expect("filter addition should be evaluated");

        assert!(!changed);
        let target = optimized
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("target should remain Cayenne");
        assert!(target.dynamic_filters().is_empty());
    }

    #[test]
    fn does_not_share_dynamic_filter_for_anti_join() {
        // `*Anti` joins must not receive a shared dynamic filter: their
        // output requires the *absence* of a match, so filtering the probe
        // side would drop rows that the anti-join should preserve.
        let schema = order_line_schema();
        let source_filter = dynamic_filter_for("order_id", &schema);
        let left = cayenne_file_exec(
            &schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_exec(&schema, "order_line.vortex", None);
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::RightAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");

        assert!(right.dynamic_filters().is_empty());
    }

    #[test]
    fn does_not_share_dynamic_filter_for_null_equal_inner_join() {
        let schema = order_line_schema();
        let source_filter = dynamic_filter_for("order_id", &schema);
        let left = cayenne_file_exec(
            &schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_exec(&schema, "order_line.vortex", None);
        let join = Arc::new(hash_join_with_null_equality(
            left,
            right,
            "order_id",
            "order_id",
            NullEquality::NullEqualsNull,
        ));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");

        assert!(right.dynamic_filters().is_empty());
    }

    #[test]
    fn shares_dynamic_filter_for_left_semi_join() {
        // `LeftSemi` preserves the equi-key domain: a dynamic filter built
        // from the left side is also valid on a same-source equi-joined
        // right scan, since the semi join's output is a subset of the left.
        let schema = order_line_schema();
        let source_filter = dynamic_filter_for("order_id", &schema);
        let left = cayenne_file_exec(
            &schema,
            "order_line.vortex",
            Some(Arc::clone(&source_filter)),
        );
        let right = cayenne_file_exec(&schema, "order_line.vortex", None);
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftSemi,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_filter_sharing(join);
        let join = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("optimized plan should remain a hash join");
        let right = join
            .right()
            .downcast_ref::<CayenneAccelerationExec>()
            .expect("right side should remain Cayenne");
        let filters = right.dynamic_filters();

        assert_eq!(
            1,
            filters.len(),
            "semi join should propagate same-source filter"
        );
        assert!(Arc::ptr_eq(filters[0].filter(), &source_filter));
    }

    #[test]
    fn rewrites_same_source_left_semi_hash_join_to_sort_merge() {
        // Same memory concern as `LeftAnti`: `HashJoinExec` materializes the
        // LEFT input as a non-spillable hash table, and a large same-source
        // semi-join build side risks OOM.
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftSemi,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);
        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "same-source Cayenne LeftSemi join should use sort-merge join"
        );
    }

    #[test]
    fn rewrites_same_source_left_anti_hash_join_to_sort_merge() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);
        let sort_merge = optimized
            .downcast_ref::<SortMergeJoinExec>()
            .expect("same-source Cayenne anti join should use sort-merge join");

        assert_eq!(JoinType::LeftAnti, sort_merge.join_type());
        assert!(
            sort_merge.left().is::<SortExec>(),
            "left anti-join input should be explicitly sorted"
        );
        assert!(
            sort_merge.right().is::<SortExec>(),
            "right anti-join input should be explicitly sorted"
        );
    }

    fn hash_repartition(
        input: Arc<dyn ExecutionPlan>,
        column: &str,
        partitions: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let expr = col(column, input.schema().as_ref()).expect("repartition column should exist");
        Arc::new(
            RepartitionExec::try_new(input, Partitioning::Hash(vec![expr], partitions))
                .expect("repartition should be valid"),
        )
    }

    /// When the rewriter replaces an inner semi/anti join that sits
    /// under a `mode=Partitioned` `HashJoinExec`, the replacement must keep the
    /// same output partition count — otherwise the `SortExec`-coalesced
    /// `SortMergeJoinExec` (1 partition) feeds a parent that still expects N,
    /// and the join's runtime sanity check fails at `execute()`.
    #[test]
    fn rewrite_under_partitioned_parent_preserves_partition_count() {
        let schema = order_line_schema();
        let partitions = 4usize;

        // Inner `EXISTS` (LeftSemi) join over same-source large scans, hash-
        // partitioned to N — a valid `mode=Partitioned` join emitting N
        // partitions, mirroring the EnforceDistribution'd TPC-H q21 plan.
        let semi: Arc<dyn ExecutionPlan> = Arc::new(hash_join_with_join_type(
            hash_repartition(
                large_exact_cayenne_file_exec(&schema, "order_line.vortex"),
                "order_id",
                partitions,
            ),
            hash_repartition(
                large_exact_cayenne_file_exec(&schema, "order_line.vortex"),
                "order_id",
                partitions,
            ),
            "order_id",
            "order_id",
            JoinType::LeftSemi,
            NullEquality::NullEqualsNothing,
        ));

        // Parent `NOT EXISTS` (LeftAnti) join consuming the semi join on its
        // build side. Its build side is a join (no exact row stats), so the
        // rewriter leaves it a `HashJoinExec(mode=Partitioned)`.
        let probe = hash_repartition(
            large_exact_cayenne_file_exec(&schema, "order_line.vortex"),
            "order_id",
            partitions,
        );
        let parent: Arc<dyn ExecutionPlan> = Arc::new(hash_join_with_join_type(
            semi,
            probe,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));

        // Precondition: before the rewrite both parent inputs emit N partitions.
        let parent_hj = parent
            .downcast_ref::<HashJoinExec>()
            .expect("parent should be a hash join");
        assert_eq!(
            parent_hj.left().output_partitioning().partition_count(),
            partitions,
        );
        assert_eq!(
            parent_hj.right().output_partitioning().partition_count(),
            partitions,
        );

        let optimized = optimize_anti_join_sort_merge(parent);

        let parent_hj = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("parent NOT-EXISTS join must remain a HashJoinExec");
        assert!(
            parent_hj
                .left()
                .downcast_ref::<SortMergeJoinExec>()
                .is_some(),
            "inner EXISTS join should have been rewritten to a SortMergeJoinExec",
        );

        let left_partitions = parent_hj.left().output_partitioning().partition_count();
        let right_partitions = parent_hj.right().output_partitioning().partition_count();
        assert_eq!(
            left_partitions, right_partitions,
            "rewrite must preserve the build-side partition count under a mode=Partitioned parent \
             (got {left_partitions} != {right_partitions})",
        );
        assert!(
            matches!(
                parent_hj.left().output_partitioning(),
                Partitioning::Hash(_, n) if *n == partitions
            ),
            "rewritten child under a Partitioned parent must restore Hash distribution, not RoundRobin: {:?}",
            parent_hj.left().output_partitioning()
        );
    }

    fn keyed_schema(id: &str, val: &str) -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new(id, DataType::Int64, false),
            Field::new(val, DataType::Int64, false),
        ]))
    }

    fn keyed_memory_exec_partitioned(
        schema: &Arc<Schema>,
        ids: impl IntoIterator<Item = i64>,
        partitions: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let mut per_partition: Vec<Vec<i64>> = vec![Vec::new(); partitions];
        for id in ids {
            let slot = usize::try_from(id).expect("non-negative fixture key") % partitions;
            per_partition[slot].push(id);
        }
        let batches: Vec<Vec<RecordBatch>> = per_partition
            .into_iter()
            .map(|ids| {
                let vals = ids.clone();
                let batch = RecordBatch::try_new(
                    Arc::clone(schema),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(Int64Array::from(vals)),
                    ],
                )
                .expect("keyed batch should be valid");
                vec![batch]
            })
            .collect();
        MemorySourceConfig::try_new_exec(&batches, Arc::clone(schema), None)
            .expect("partitioned memory exec should be valid")
    }

    async fn collect_plan_rows(
        plan: Arc<dyn ExecutionPlan>,
        task: Arc<datafusion::execution::TaskContext>,
    ) -> RecordBatch {
        // Sequential per-partition execute, matching DataFusion's own
        // `HashJoinExec` tests. Concurrent `collect`/`collect_partitioned`
        // re-executes `RepartitionExec` partitions (`partition not used yet`).
        let n = plan.output_partitioning().partition_count();
        let mut batches = Vec::new();
        for i in 0..n {
            let stream = plan
                .execute(i, Arc::clone(&task))
                .expect("execute partition");
            let part = datafusion::physical_plan::common::collect(stream)
                .await
                .expect("collect partition stream");
            batches.extend(part);
        }
        let schema = batches
            .first()
            .map_or_else(|| Arc::new(Schema::empty()), RecordBatch::schema);
        arrow::compute::concat_batches(&schema, &batches).expect("concat collected batches")
    }

    /// A coalesced left-outer child under an unchanged Partitioned inner
    /// parent must keep Hash(join keys). `RoundRobin` of the child used to
    /// drop matches (100 vs 24) without error.
    #[tokio::test]
    async fn coalesced_outer_child_under_partitioned_inner_parent_preserves_rows() {
        let partitions = 4usize;
        let keys = 0_i64..100;
        let schema_a = keyed_schema("a_id", "a_val");
        let schema_b = keyed_schema("b_id", "b_val");
        let schema_c = keyed_schema("c_id", "c_val");
        let left_outer: Arc<dyn ExecutionPlan> = Arc::new(hash_join_with_join_type(
            hash_repartition(
                keyed_memory_exec_partitioned(&schema_a, keys.clone(), 1),
                "a_id",
                partitions,
            ),
            hash_repartition(
                keyed_memory_exec_partitioned(&schema_b, keys.clone().filter(|id| id % 2 == 0), 1),
                "b_id",
                partitions,
            ),
            "a_id",
            "b_id",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let probe = hash_repartition(
            keyed_memory_exec_partitioned(&schema_c, keys, 1),
            "c_id",
            partitions,
        );
        let parent: Arc<dyn ExecutionPlan> = Arc::new(hash_join_with_join_type(
            Arc::clone(&left_outer),
            probe,
            "a_id",
            "c_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        // A pool too small to hold even this 100-key build side, so the outer
        // child takes the coalesce-and-restore path whose row preservation is
        // what this test is about.
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(1_024));

        let task = datafusion::execution::context::SessionContext::new().task_ctx();
        let optimized = optimize_anti_join_sort_merge_with_config(Arc::clone(&parent), &config);
        let optimized_hj = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("inner parent must stay a hash join");
        assert_coalesced_oracle_file_scan_sort_merge(optimized_hj.left(), partitions);
        // Execute the restored child (Hash Repartition over coalesced SMJ),
        // not the nested parent: `HashJoinExec` of `RepartitionExec` inputs
        // panics `partition not used yet` in this unit-test TaskContext.
        let rewritten = collect_plan_rows(Arc::clone(optimized_hj.left()), task).await;
        assert_eq!(
            rewritten.num_rows(),
            100,
            "restored Hash child must emit every left-outer row"
        );
    }

    /// Regression test for CH-benCH q17 failing under load with `column types
    /// must match schema types, expected Int32 but found Float64 at column index
    /// 0`. Once the planner swaps a hash join's inputs, its residual filter lists
    /// the right input's column first; the sort-merge rewrite must hand
    /// `SortMergeJoinExec` a filter in the left-first layout it assembles, and the
    /// rewritten join must return the hash join's rows.
    #[tokio::test]
    async fn sort_merge_rewrite_keeps_a_right_first_join_filter_evaluable() {
        use arrow::array::Float64Array;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
        use datafusion_common::JoinSide;
        use datafusion_physical_expr::expressions::BinaryExpr;

        // Build side: q17's aggregated subquery `t(i_id, a)`.
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("i_id", DataType::Int64, false),
            Field::new("a", DataType::Float64, false),
        ]));
        let left_batch = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![5.0, 1.5])),
            ],
        )
        .expect("left batch");
        // Probe side: `order_line(ol_i_id, ol_quantity, ol_amount)`.
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("ol_i_id", DataType::Int64, false),
            Field::new("ol_quantity", DataType::Int32, false),
            Field::new("ol_amount", DataType::Int64, false),
        ]));
        let right_batch = RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 2, 2, 3])),
                Arc::new(Int32Array::from(vec![3, 7, 1, 2, 1])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
            ],
        )
        .expect("right batch");
        let left =
            MemorySourceConfig::try_new_exec(&[vec![left_batch]], Arc::clone(&left_schema), None)
                .expect("left exec");
        let right =
            MemorySourceConfig::try_new_exec(&[vec![right_batch]], Arc::clone(&right_schema), None)
                .expect("right exec");

        // `CAST(ol_quantity@0 AS Float64) < a@1`, listed right first: the layout
        // `JoinFilter::swap` leaves when the planner makes `t` the build side.
        let filter_schema = Arc::new(Schema::new(vec![
            Field::new("ol_quantity", DataType::Int32, false),
            Field::new("a", DataType::Float64, false),
        ]));
        let predicate = Arc::new(BinaryExpr::new(
            cast(
                Arc::new(Column::new("ol_quantity", 0)),
                filter_schema.as_ref(),
                DataType::Float64,
            )
            .expect("cast ol_quantity"),
            Operator::Lt,
            Arc::new(Column::new("a", 1)),
        )) as Arc<dyn PhysicalExpr>;
        let filter = JoinFilter::new(
            predicate,
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Right,
                },
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
            ],
            filter_schema,
        );
        let hash_join = HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("i_id", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("ol_i_id", 0)) as Arc<dyn PhysicalExpr>,
            )],
            Some(filter),
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .expect("hash join");

        let rewritten = super::finish_sort_merge_rewrite(&hash_join, false)
            .expect("the rewrite plans")
            .expect("an inner hash join with a residual filter is rewritten");
        assert!(
            rewritten.is::<SortMergeJoinExec>(),
            "the rewrite must produce the sort-merge join under test, got {}",
            displayable(rewritten.as_ref()).one_line()
        );

        let rows = |batch: &RecordBatch| -> Vec<(i64, i32, i64)> {
            let id = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i_id");
            let quantity = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("ol_quantity");
            let amount = batch
                .column(4)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ol_amount");
            let mut rows: Vec<_> = (0..batch.num_rows())
                .map(|i| (id.value(i), quantity.value(i), amount.value(i)))
                .collect();
            rows.sort_unstable();
            rows
        };
        let task = datafusion::execution::context::SessionContext::new().task_ctx();
        let expected = rows(&collect_plan_rows(Arc::new(hash_join), Arc::clone(&task)).await);
        assert_eq!(
            expected,
            vec![(1, 3, 10), (2, 1, 30)],
            "hash join oracle: each item keeps only the lines below its average"
        );
        assert_eq!(
            rows(&collect_plan_rows(rewritten, task).await),
            expected,
            "the sort-merge rewrite must return the hash join's rows"
        );
    }

    #[test]
    fn leaves_same_source_inner_hash_join_unchanged_even_when_build_side_is_large() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "inner joins should stay as hash joins unless a more targeted rule proves a win"
        );
    }

    #[test]
    fn leaves_same_source_left_hash_join_unchanged_even_when_build_side_is_large() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "outer joins should stay as hash joins unless a more targeted rule proves a win"
        );
    }

    #[test]
    fn rewrites_same_source_multi_key_left_anti_hash_join_to_sort_merge() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type_on(
            left,
            right,
            &[("order_id", "order_id"), ("warehouse_id", "warehouse_id")],
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "multi-key same-source Cayenne anti join should use sort-merge join"
        );
    }

    #[test]
    fn leaves_unrelated_left_anti_hash_join_unchanged() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "other_order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "anti joins over unrelated sources should stay as hash joins"
        );
    }

    #[test]
    fn leaves_unrelated_inner_hash_join_unchanged() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "other_order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "inner joins over unrelated sources should stay as hash joins"
        );
    }

    #[test]
    fn leaves_exact_small_same_source_left_anti_hash_join_unchanged() {
        let schema = order_line_schema();
        let left = cayenne_file_exec_with_num_rows(
            &schema,
            "order_line.vortex",
            Precision::Exact(ANTI_JOIN_SORT_MERGE_MIN_ROWS),
        );
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "same-source anti joins at or below the large-input threshold should stay as hash joins"
        );
    }

    #[test]
    fn leaves_null_equal_same_source_left_anti_hash_join_unchanged() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNull,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "null-equal anti joins should stay as hash joins"
        );
    }

    #[test]
    fn leaves_same_source_left_anti_hash_join_when_configured_min_rows_is_higher() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(Some(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 2), None, None);

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "configured min-row threshold should keep smaller build sides as hash joins"
        );
    }

    /// Wide-build regression: low row count but wide projection produces a
    /// build big enough to OOM `HashJoinExec`'s non-spillable hash table. The byte gate
    /// must catch this case even though the row count is below
    /// `sort_merge_min_rows`.
    /// Direct coverage of the 2.5× HT overhead in [`build_side_memory_estimate`].
    /// Schema is three Int64 columns (8 B each) so `row_width` is exactly 24.
    #[test]
    fn build_side_memory_estimate_applies_two_point_five_ht_overhead() {
        let schema = order_line_schema();
        let plan =
            cayenne_file_exec_with_num_rows(&schema, "order_line.vortex", Precision::Exact(1_000));
        let estimated = build_side_memory_estimate(plan.as_ref(), 1_000)
            .expect("known fixed-width schema must estimate");
        // payload = 1000 × 24 = 24_000; with 5/2 overhead → 60_000.
        assert_eq!(
            estimated, 60_000,
            "HT overhead must be exactly 2.5× the Arrow payload for Int64×3"
        );
        // Zero rows → zero estimate (and must not panic on divide path).
        let zero = build_side_memory_estimate(plan.as_ref(), 0).expect("zero rows");
        assert_eq!(zero, 0);
        // Saturating path: huge row count must not overflow to a tiny value.
        let huge_rows = usize::MAX / 16;
        let huge = build_side_memory_estimate(plan.as_ref(), huge_rows).expect("huge");
        assert!(huge > 0, "saturating estimate must stay positive");
        // Factor itself is the documented 5/2.
        assert_eq!(HASH_JOIN_BUILD_SIDE_OVERHEAD_NUM, 5);
        assert_eq!(HASH_JOIN_BUILD_SIDE_OVERHEAD_DEN, 2);
    }

    #[test]
    fn rewrites_low_row_count_wide_build_when_byte_estimate_exceeds_memory_gate() {
        let schema = order_line_schema();
        // 200K rows × ~24 bytes/row ≈ 4.8 MB payload; with the 2.5× hash-table
        // overhead factor in `build_side_memory_estimate` ≈ 12 MB. Well below
        // the 10M row threshold but well above the 64 KB byte gate below.
        let small_rows = Precision::Exact(200_000);
        let left = cayenne_file_exec_with_num_rows(&schema, "order_line.vortex", small_rows);
        let right = cayenne_file_exec_with_num_rows(&schema, "order_line.vortex", small_rows);
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));
        // 64 KB pool × 0.125 = 8 KB byte gate. The 200K-row build is enormously
        // above that, so the rewrite should fire despite row count below 10M.
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "low-row-count + wide-row build exceeding the byte gate should be rewritten to sort-merge"
        );
    }

    fn channel_schema(item_key: &str, qty_name: &str) -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new(item_key, DataType::Int64, false),
            Field::new(qty_name, DataType::Int64, false),
        ]))
    }

    fn grouped_count_over(input: Arc<dyn ExecutionPlan>, key: &str) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let group_by = PhysicalGroupBy::new_single(vec![(
            col(key, schema.as_ref()).expect("group key"),
            key.to_string(),
        )]);
        let expr = AggregateExprBuilder::new(count_udaf(), vec![lit(1_i8)])
            .schema(Arc::clone(&schema))
            .alias("cnt".to_string())
            .build()
            .expect("count aggregate");
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                vec![Arc::new(expr)],
                vec![None],
                input,
                schema,
            )
            .expect("aggregate exec"),
        )
    }

    #[test]
    fn rewrites_absent_stats_hash_join_when_memory_pool_configured() {
        // Distinct schemas, like TPC-DS Q78 `ss` ⋈ `ws`. A same-schema self-join
        // of one CTE is excluded (see
        // `does_not_rewrite_absent_stats_same_schema_self_join`).
        let left_schema = channel_schema("ss_item_sk", "ss_qty");
        let right_schema = channel_schema("ws_item_sk", "ws_qty");
        let left = grouped_count_over(
            cayenne_file_exec_with_num_rows(&left_schema, "ss.vortex", Precision::Absent),
            "ss_item_sk",
        );
        let right = grouped_count_over(
            cayenne_file_exec_with_num_rows(&right_schema, "ws.vortex", Precision::Absent),
            "ws_item_sk",
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_item_sk",
            "ws_item_sk",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "Absent build-side stats under a query memory pool must spill via sort-merge, not keep a non-spillable hash table"
        );
    }

    /// The `SortExec` inputs of the sort-merge join `plan` rewrote to, through
    /// the partition-restoring wrapper a coalesced rewrite adds.
    fn sort_merge_sort_inputs(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<dyn ExecutionPlan>> {
        let smj = if plan.is::<SortMergeJoinExec>() {
            Arc::clone(plan)
        } else {
            Arc::clone(plan.children().first().expect("wrapper must have a child"))
        };
        assert!(
            smj.is::<SortMergeJoinExec>(),
            "expected a sort-merge join, got:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        smj.children()
            .iter()
            .map(|sort| {
                assert!(sort.is::<SortExec>(), "sort-merge inputs must be SortExec");
                Arc::clone(
                    sort.children()
                        .first()
                        .expect("SortExec must have an input"),
                )
            })
            .collect()
    }

    /// TPC-H Q18's build side, hash-partitioned 8 ways: the `l_orderkey`
    /// groups, and the same groups under `HAVING sum(l_quantity) > 300`.
    fn q18_aggregate_builds() -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
        let lineitem_schema = channel_schema("l_orderkey", "l_quantity");
        let grouped = hash_repartition(
            grouped_count_over(
                cayenne_file_exec_with_num_rows(
                    &lineitem_schema,
                    "lineitem.vortex",
                    Precision::Absent,
                ),
                "l_orderkey",
            ),
            "l_orderkey",
            8,
        );
        let having = Arc::new(
            datafusion_physical_plan::filter::FilterExec::try_new(
                datafusion_physical_expr::expressions::binary(
                    col("cnt", grouped.schema().as_ref()).expect("count column"),
                    datafusion::logical_expr::Operator::Gt,
                    lit(300_i64),
                    grouped.schema().as_ref(),
                )
                .expect("having predicate"),
                Arc::clone(&grouped),
            )
            .expect("having filter"),
        ) as Arc<dyn ExecutionPlan>;
        (grouped, having)
    }

    /// `orders` RightSemi-joined to `build` on the order key, Partitioned 8 ways,
    /// with an optional embedded output projection.
    fn q18_semi_join(
        build: Arc<dyn ExecutionPlan>,
        projection: Option<Vec<usize>>,
    ) -> Arc<dyn ExecutionPlan> {
        let orders = hash_repartition(
            cayenne_file_exec_with_num_rows(
                &channel_schema("o_orderkey", "o_custkey"),
                "orders.vortex",
                Precision::Absent,
            ),
            "o_orderkey",
            8,
        );
        let on = vec![(
            col("l_orderkey", &build.schema()).expect("build key"),
            col("o_orderkey", &orders.schema()).expect("probe key"),
        )];
        Arc::new(
            HashJoinExec::try_new(
                build,
                orders,
                on,
                None,
                &JoinType::RightSemi,
                projection,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .expect("hash join should be valid"),
        )
    }

    #[test]
    fn aggregate_build_sort_merges_without_coalescing() {
        // The build can still be large, so it spills, but sorting each side on
        // one thread made TPC-H Q18 (HAVING build) and TPC-DS Q78 (unfiltered
        // build) slow.
        let (grouped, having) = q18_aggregate_builds();
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized =
            optimize_anti_join_sort_merge_with_config(q18_semi_join(having, None), &config);
        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "a HAVING-filtered aggregate build must sort-merge in place, got:\n{}",
            displayable(optimized.as_ref()).indent(true)
        );
        assert_eq!(optimized.output_partitioning().partition_count(), 8);
        for input in sort_merge_sort_inputs(&optimized) {
            assert!(
                input.is::<RepartitionExec>()
                    || input.is::<datafusion_physical_plan::filter::FilterExec>(),
                "a HAVING-filtered build must sort each partition, got:\n{}",
                displayable(optimized.as_ref()).indent(true)
            );
        }

        let optimized =
            optimize_anti_join_sort_merge_with_config(q18_semi_join(grouped, None), &config);
        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "an unfiltered aggregate build must sort-merge in place, got:\n{}",
            displayable(optimized.as_ref()).indent(true)
        );
        assert_eq!(optimized.output_partitioning().partition_count(), 8);
        for input in sort_merge_sort_inputs(&optimized) {
            assert!(
                input.is::<RepartitionExec>(),
                "an unfiltered aggregate build must sort each partition, got:\n{}",
                displayable(optimized.as_ref()).indent(true)
            );
        }
    }

    #[test]
    fn having_filtered_aggregate_build_stays_hash_join_where_coalesced_rewrite_declines() {
        // Projecting away the probe key leaves the coalesced rewrite no
        // partitioning to restore, so the join stays a hash join. Skipping the
        // coalesce for a HAVING build must not start spilling it (TPC-DS
        // Q23/Q34/Q47/Q57/Q73).
        let (_, having) = q18_aggregate_builds();
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(
            q18_semi_join(having, Some(vec![1])),
            &config,
        );
        assert!(
            optimized.is::<HashJoinExec>(),
            "got:\n{}",
            displayable(optimized.as_ref()).indent(true)
        );
    }

    #[test]
    fn does_not_rewrite_absent_stats_same_schema_self_join() {
        let schema = order_line_schema();
        let left = cayenne_file_exec_with_num_rows(&schema, "year_total.vortex", Precision::Absent);
        let right =
            cayenne_file_exec_with_num_rows(&schema, "year_total.vortex", Precision::Absent);
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "TPC-DS Q4/Q11/Q74 year_total self-joins must stay hash joins when stats are Absent"
        );
    }

    #[test]
    fn does_not_rewrite_absent_stats_same_named_join_keys() {
        // Q4 copies of year_total can differ in extra projected columns but
        // still join customer_id = customer_id.
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("customer_id", DataType::Int64, false),
            Field::new("year_total", DataType::Int64, false),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("customer_id", DataType::Int64, false),
            Field::new("year_total", DataType::Int64, false),
            Field::new("sale_type", DataType::Int64, false),
        ]));
        let left =
            cayenne_file_exec_with_num_rows(&left_schema, "year_total.vortex", Precision::Absent);
        let right =
            cayenne_file_exec_with_num_rows(&right_schema, "year_total.vortex", Precision::Absent);
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "customer_id",
            "customer_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "same-named equi-join keys must stay hash joins on the unknown-size path"
        );
    }

    #[test]
    fn does_not_rewrite_inexact_fact_dimension_scan_join() {
        // TPC-DS Q13: store_sales ⋈ date_dim, inexact stats, different key
        // names. Must stay a hash join — sort-merge swapped Decimal/Utf8.
        let left_schema = channel_schema("ss_sold_date_sk", "ss_ext_sales_price");
        let right_schema = channel_schema("d_date_sk", "d_year");
        let left = cayenne_file_exec_with_num_rows(
            &left_schema,
            "store_sales.vortex",
            Precision::Inexact(1_000),
        );
        let right = cayenne_file_exec_with_num_rows(
            &right_schema,
            "date_dim.vortex",
            Precision::Inexact(1_000),
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_sold_date_sk",
            "d_date_sk",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "inexact fact-dimension joins must stay hash joins"
        );
    }

    #[test]
    fn rewrites_inexact_aggregate_build_against_non_aggregate_probe() {
        // Q78 outer join: build = aggregated `cs`, probe = `ss ⋈ ws` (a join,
        // not an aggregate). Must still spill.
        let left_schema = channel_schema("cs_item_sk", "cs_qty");
        let right_schema = channel_schema("ss_item_sk", "ss_qty");
        let left = grouped_count_over(
            cayenne_file_exec_with_num_rows(&left_schema, "cs.vortex", Precision::Inexact(1_000)),
            "cs_item_sk",
        );
        let right =
            cayenne_file_exec_with_num_rows(&right_schema, "ss.vortex", Precision::Inexact(1_000));
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "cs_item_sk",
            "ss_item_sk",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "an aggregated build side against a non-aggregate probe must spill"
        );
    }

    #[test]
    fn rewrites_absent_stats_full_outer_same_named_keys() {
        // TPC-DS Q97 is a full-outer join on customer_sk/item_sk. Inner
        // year_total copies stay hash joins; full-outer must still spill.
        let schema = channel_schema("customer_sk", "item_sk");
        let left = grouped_count_over(
            cayenne_file_exec_with_num_rows(&schema, "year_total.vortex", Precision::Absent),
            "customer_sk",
        );
        let right = grouped_count_over(
            cayenne_file_exec_with_num_rows(&schema, "year_total.vortex", Precision::Absent),
            "customer_sk",
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "customer_sk",
            "customer_sk",
            JoinType::Full,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "full-outer same-named keys must spill (TPC-DS Q97)"
        );
    }

    #[test]
    fn rewrites_full_outer_aggregate_join_even_with_exact_small_stats() {
        // Q97 at SF-100: Exact grouped-body stats can look tiny and pass
        // the memory gate, then 20 HashJoinInputs each hold ~20 GB.
        let schema = channel_schema("customer_sk", "item_sk");
        let left = grouped_count_over(
            cayenne_file_exec_with_num_rows(&schema, "store_sales.vortex", Precision::Exact(100)),
            "customer_sk",
        );
        let right = grouped_count_over(
            cayenne_file_exec_with_num_rows(&schema, "catalog_sales.vortex", Precision::Exact(100)),
            "customer_sk",
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "customer_sk",
            "customer_sk",
            JoinType::Full,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "full-outer aggregate joins must spill even when Exact stats look small"
        );
    }

    #[test]
    fn rewrites_full_outer_aggregate_join_without_cayenne_scans() {
        // TPC-DS Q97 `--validate` oracle: `__test_reference` clones are
        // unaccelerated file scans, so the full-outer of `ssci`/`csci` never
        // touches Cayenne. Skipping the rewrite left non-spillable
        // `HashJoinInput`s that exhausted the 107.5 GB pool at SF-100 while
        // the Cayenne plan of the same query was already a sort-merge.
        let schema = channel_schema("customer_sk", "item_sk");
        let left = grouped_count_over(inlined_exec(&schema), "customer_sk");
        let right = grouped_count_over(inlined_exec(&schema), "customer_sk");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "customer_sk",
            "customer_sk",
            JoinType::Full,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "Q97 --validate oracle (no Cayenne scans) must still spill the full-outer aggregate join"
        );
    }

    #[test]
    fn rewrites_partitioned_oracle_aggregate_join_to_coalesced_sort_merge() {
        // TPC-DS Q78 `--validate` oracle: `ss LEFT JOIN ws` over file scans,
        // no Cayenne exec in the tree. Distinct schemas so this is not the
        // year_total self-join skip. CollectLeft of this join is one ~100 GB
        // unspillable `HashJoinInput`. N-way SMJ is 20 ExternalSorters per
        // side and fills the spillable cap at SF-100 (regression for #13918).
        let left_schema = channel_schema("ss_item_sk", "ss_qty");
        let right_schema = channel_schema("ws_item_sk", "ws_qty");
        let left = hash_repartition(
            grouped_count_over(
                sized_file_exec(
                    &left_schema,
                    "store_sales.parquet",
                    OVERSIZED_ORACLE_BUILD_ROWS,
                ),
                "ss_item_sk",
            ),
            "ss_item_sk",
            4,
        );
        let right = hash_repartition(
            grouped_count_over(
                sized_file_exec(
                    &right_schema,
                    "web_sales.parquet",
                    OVERSIZED_ORACLE_BUILD_ROWS,
                ),
                "ws_item_sk",
            ),
            "ws_item_sk",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_item_sk",
            "ws_item_sk",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);
        assert_coalesced_oracle_file_scan_sort_merge(&optimized, 4);
    }

    #[test]
    fn does_not_nway_sort_merge_oracle_inner_aggregate_join() {
        // TPC-DS Q92 `--validate` oracle: inner join of an aggregated
        // `avg(ws_ext_discount_amt)` over file scans. N-way SMJ of this
        // shape emitted Decimal128(30, 15) vs HashJoinExec Decimal128(7, 2)
        // at SF-10 (aef067). Keep the hash join.
        let left_schema = channel_schema("ws_item_sk", "ws_amt");
        let right_schema = channel_schema("i_item_sk", "i_id");
        let left = hash_repartition(
            grouped_count_over(inlined_exec(&left_schema), "ws_item_sk"),
            "ws_item_sk",
            4,
        );
        let right = hash_repartition(
            grouped_count_over(inlined_exec(&right_schema), "i_item_sk"),
            "i_item_sk",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ws_item_sk",
            "i_item_sk",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "Q92 --validate oracle inner aggregate joins must stay hash joins"
        );
    }

    #[test]
    fn rewrites_partitioned_oracle_outer_left_join_of_join_to_coalesced_sort_merge() {
        // TPC-DS Q78 `--validate` oracle outer join: `(ss ⋈ ws) LEFT JOIN cs`.
        // The left input is itself a join, not an AggregateExec. N-way SMJ of
        // this join is 20 ExternalSorters per side and fills the spillable
        // cap at SF-100 (regression for #13918).
        let ss_schema = channel_schema("ss_item_sk", "ss_qty");
        let ws_schema = channel_schema("ws_item_sk", "ws_qty");
        let cs_schema = channel_schema("cs_item_sk", "cs_qty");
        let ss_ws = Arc::new(hash_join_with_join_type(
            hash_repartition(
                grouped_count_over(inlined_exec(&ss_schema), "ss_item_sk"),
                "ss_item_sk",
                4,
            ),
            hash_repartition(
                grouped_count_over(inlined_exec(&ws_schema), "ws_item_sk"),
                "ws_item_sk",
                4,
            ),
            "ss_item_sk",
            "ws_item_sk",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let cs = hash_repartition(
            grouped_count_over(inlined_exec(&cs_schema), "cs_item_sk"),
            "cs_item_sk",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            ss_ws,
            cs,
            "ss_item_sk",
            "cs_item_sk",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);
        assert_coalesced_oracle_file_scan_sort_merge(&optimized, 4);
    }

    fn assert_coalesced_oracle_file_scan_sort_merge(
        optimized: &Arc<dyn ExecutionPlan>,
        partitions: usize,
    ) {
        assert_eq!(
            optimized.output_partitioning().partition_count(),
            partitions,
            "coalesced sort-merge must restore the original partition count"
        );
        assert!(
            matches!(
                optimized.output_partitioning(),
                Partitioning::Hash(_, n) if *n == partitions
            ),
            "restore must be Hash(join keys), not RoundRobin: {:?}",
            optimized.output_partitioning()
        );
        let wrapper_children = optimized.children();
        let smj_node = if optimized.is::<SortMergeJoinExec>() {
            Arc::clone(optimized)
        } else {
            Arc::clone(
                wrapper_children
                    .first()
                    .expect("repartition wrapper must have a child"),
            )
        };
        let smj = smj_node
            .downcast_ref::<SortMergeJoinExec>()
            .expect("Q78 oracle fact-return join must spill via coalesced sort-merge");
        for (side, child) in smj.children().iter().enumerate() {
            let sort = child
                .downcast_ref::<SortExec>()
                .unwrap_or_else(|| panic!("sort-merge input {side} must be SortExec"));
            let sort_children = sort.children();
            let sort_input = sort_children
                .first()
                .unwrap_or_else(|| panic!("SortExec {side} must have an input"));
            assert!(
                sort_input.is::<CoalescePartitionsExec>(),
                "file-scan oracle outer join must coalesce before sorting (N-way ExternalSorter OOM at SF-100)"
            );
        }
    }

    #[test]
    fn rewrites_partitioned_oracle_left_join_of_file_scans_to_coalesced_sort_merge() {
        // TPC-DS Q78 `--validate` oracle CTE body: `store_sales LEFT JOIN
        // store_returns` over file scans, then `GROUP BY`. Neither input is
        // an AggregateExec. N-way SMJ of these scans is 20 ExternalSorters
        // per side and fills the spillable cap at SF-100 (regression for #13918).
        let left_schema = channel_schema("ss_item_sk", "ss_ticket_number");
        let right_schema = channel_schema("sr_item_sk", "sr_ticket_number");
        let left = hash_repartition(
            sized_file_exec(
                &left_schema,
                "store_sales.parquet",
                OVERSIZED_ORACLE_BUILD_ROWS,
            ),
            "ss_item_sk",
            4,
        );
        let right = hash_repartition(
            sized_file_exec(
                &right_schema,
                "store_returns.parquet",
                OVERSIZED_ORACLE_BUILD_ROWS,
            ),
            "sr_item_sk",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_item_sk",
            "sr_item_sk",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);
        assert_coalesced_oracle_file_scan_sort_merge(&optimized, 4);
    }

    #[test]
    fn rewrites_partitioned_oracle_right_join_of_file_scans_to_coalesced_sort_merge() {
        // TPC-DS Q78 `--validate` oracle CTE body after join swap:
        // `store_returns RIGHT JOIN store_sales`. N-way SMJ of these file
        // scans fills the spillable cap at SF-100 so a new ExternalSorter
        // with 0 bytes cannot allocate (regression for #13918).
        let left_schema = channel_schema("sr_item_sk", "sr_ticket_number");
        let right_schema = channel_schema("ss_item_sk", "ss_ticket_number");
        let left = hash_repartition(
            sized_file_exec(
                &left_schema,
                "store_returns.parquet",
                OVERSIZED_ORACLE_BUILD_ROWS,
            ),
            "sr_item_sk",
            4,
        );
        let right = hash_repartition(
            sized_file_exec(
                &right_schema,
                "store_sales.parquet",
                OVERSIZED_ORACLE_BUILD_ROWS,
            ),
            "ss_item_sk",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "sr_item_sk",
            "ss_item_sk",
            JoinType::Right,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);
        assert_coalesced_oracle_file_scan_sort_merge(&optimized, 4);
    }

    #[test]
    fn keeps_small_oracle_left_join_of_file_scans_as_hash_join() {
        // TPC-H Q13 on a spicepod with no Cayenne: `customer LEFT JOIN orders`.
        // The build side is ~150k single-key rows, so there is no unspillable
        // `HashJoinInput` to trade for — and the rewrite would coalesce both
        // sides to one partition and sort 1.5M probe rows on one thread.
        let left_schema = channel_schema("c_custkey", "c_val");
        let right_schema = channel_schema("o_custkey", "o_orderkey");
        let left = hash_repartition(
            sized_file_exec(&left_schema, "customer.parquet", SMALL_ORACLE_BUILD_ROWS),
            "c_custkey",
            4,
        );
        let right = hash_repartition(
            sized_file_exec(&right_schema, "orders.parquet", 1_500_000),
            "o_custkey",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "c_custkey",
            "o_custkey",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "an outer join whose build side fits the pool must stay a hash join, not coalesce to one partition: {}",
            displayable(optimized.as_ref()).indent(false)
        );
    }

    #[test]
    fn rewrites_unknown_size_oracle_left_join_of_file_scans_to_coalesced_sort_merge() {
        // An outer join over a build side nothing can size is still treated as
        // oversized: `HashJoinInput` cannot spill, so an unknown build is the
        // case the pool cannot survive being wrong about.
        let left_schema = channel_schema("ss_item_sk", "ss_ticket_number");
        let right_schema = channel_schema("sr_item_sk", "sr_ticket_number");
        let left = hash_repartition(
            file_exec_with_statistics(
                &left_schema,
                "store_sales.parquet",
                None,
                Statistics::new_unknown(&left_schema),
            ),
            "ss_item_sk",
            4,
        );
        let right = hash_repartition(
            file_exec_with_statistics(
                &right_schema,
                "store_returns.parquet",
                None,
                Statistics::new_unknown(&right_schema),
            ),
            "sr_item_sk",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_item_sk",
            "sr_item_sk",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);
        assert_coalesced_oracle_file_scan_sort_merge(&optimized, 4);
    }

    #[test]
    fn rewrites_partitioned_cte_scan_join_to_collect_left() {
        // TPC-DS Q78 with `cte_materialization: auto`: `ss`/`ws` are
        // `CteScanExec`, so the join does not touch Cayenne.
        // Hash-repartitioning that 1-partition buffer onto N
        // `HashJoinInput`s exhausted the pool at SF-100 (regression for #13918).
        let left_schema = channel_schema("ss_item_sk", "ss_qty");
        let right_schema = channel_schema("ws_item_sk", "ws_qty");
        let left = hash_repartition(
            crate::cte_materialization::test_cte_scan_exec("ss", Arc::clone(&left_schema)),
            "ss_item_sk",
            4,
        );
        let right = hash_repartition(
            crate::cte_materialization::test_cte_scan_exec("ws", Arc::clone(&right_schema)),
            "ws_item_sk",
            4,
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_item_sk",
            "ws_item_sk",
            JoinType::Left,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        let rewritten = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("CTE-scan join must stay a hash join, not sort-merge");
        assert_eq!(
            *rewritten.partition_mode(),
            PartitionMode::CollectLeft,
            "must collapse N HashJoinInputs of a materialized CTE to one build"
        );
        assert_eq!(
            rewritten.left().output_partitioning().partition_count(),
            1,
            "CollectLeft build side must be one partition"
        );
    }

    /// `LimitPushdown` folds a `LIMIT` into a hash join's `fetch`. Where nothing
    /// above the join merges partitions that `fetch` is the plan's only limit, so
    /// a rewrite that drops it returns every joined row of a `LIMIT n` query.
    #[test]
    fn the_collect_left_rewrite_keeps_the_join_fetch() {
        let left_schema = channel_schema("ss_item_sk", "ss_qty");
        let right_schema = channel_schema("ws_item_sk", "ws_qty");
        let left = hash_repartition(
            crate::cte_materialization::test_cte_scan_exec("ss", Arc::clone(&left_schema)),
            "ss_item_sk",
            4,
        );
        let right = hash_repartition(
            crate::cte_materialization::test_cte_scan_exec("ws", Arc::clone(&right_schema)),
            "ws_item_sk",
            4,
        );
        let join = Arc::new(
            hash_join_with_join_type(
                left,
                right,
                "ss_item_sk",
                "ws_item_sk",
                JoinType::Left,
                NullEquality::NullEqualsNothing,
            )
            .builder()
            .with_fetch(Some(7))
            .build()
            .expect("a hash join with a fetch should be valid"),
        );
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        let rewritten = optimized
            .downcast_ref::<HashJoinExec>()
            .expect("CTE-scan join must stay a hash join, not sort-merge");
        assert_eq!(
            *rewritten.partition_mode(),
            PartitionMode::CollectLeft,
            "precondition: the join must be rewritten to CollectLeft"
        );
        assert_eq!(
            rewritten.fetch(),
            Some(7),
            "the rewritten join must keep the LIMIT folded into its fetch"
        );
    }

    /// The rewrite runs after the distribution requirements are enforced, so every
    /// plan above the join must still find its input partitioned as it needs, and
    /// a join whose partitioning nothing uses must not pay for a repartition.
    #[test]
    fn the_collect_left_rewrite_keeps_the_partitioning_a_parent_needs() {
        let left_schema = channel_schema("ss_item_sk", "ss_qty");
        let right_schema = channel_schema("ws_item_sk", "ws_qty");
        let item_schema = channel_schema("i_item_sk", "i_qty");
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        for join_type in [JoinType::Left, JoinType::LeftSemi, JoinType::LeftAnti] {
            // The projection moves the join key to another column index.
            let cte_join = || -> Arc<dyn ExecutionPlan> {
                Arc::new(
                    hash_join_with_join_type(
                        hash_repartition(
                            crate::cte_materialization::test_cte_scan_exec(
                                "ss",
                                Arc::clone(&left_schema),
                            ),
                            "ss_item_sk",
                            4,
                        ),
                        hash_repartition(
                            crate::cte_materialization::test_cte_scan_exec(
                                "ws",
                                Arc::clone(&right_schema),
                            ),
                            "ws_item_sk",
                            4,
                        ),
                        "ss_item_sk",
                        "ws_item_sk",
                        join_type,
                        NullEquality::NullEqualsNothing,
                    )
                    .with_projection(Some(vec![1, 0]))
                    .expect("the join projection should be valid"),
                )
            };
            let join_with_item = |left: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
                Arc::new(hash_join_with_join_type(
                    left,
                    hash_repartition(
                        cayenne_file_exec(&item_schema, "item.vortex", None),
                        "i_item_sk",
                        4,
                    ),
                    "ss_item_sk",
                    "i_item_sk",
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                ))
            };
            let interleaved: Arc<dyn ExecutionPlan> = Arc::new(
                InterleaveExec::try_new(vec![cte_join(), cte_join()])
                    .expect("equally partitioned joins should interleave"),
            );

            for (parent, added_repartitions) in [
                (join_with_item(cte_join()), 1),
                (interleaved, 2),
                (
                    join_with_item(hash_repartition(cte_join(), "ss_item_sk", 4)),
                    0,
                ),
            ] {
                check_plan_tree_sanity(&parent, &config.optimizer)
                    .expect("precondition: the plan should be valid before the rewrite");
                let display =
                    |plan: &dyn ExecutionPlan| displayable(plan).indent(false).to_string();
                let before = display(parent.as_ref());

                let optimized = optimize_anti_join_sort_merge_with_config(parent, &config);

                let after = display(optimized.as_ref());
                assert!(
                    after.contains(&format!("mode=CollectLeft, join_type={join_type}")),
                    "precondition: the {join_type} join must be rewritten to CollectLeft: {after}"
                );
                if let Err(error) = check_plan_tree_sanity(&optimized, &config.optimizer) {
                    panic!("the {join_type} rewrite must keep the plan valid: {error}\n{after}");
                }
                assert_eq!(
                    after.matches("RepartitionExec").count(),
                    before.matches("RepartitionExec").count() + added_repartitions,
                    "only a join whose partitioning is used must be repartitioned: {after}"
                );
            }
        }
    }

    /// The sort-merge rewrite has no `fetch` to carry the folded `LIMIT` in, so
    /// it must cap each partition with a `LocalLimitExec` instead.
    #[test]
    fn the_sort_merge_rewrite_keeps_the_join_fetch() {
        let left_schema = channel_schema("ss_item_sk", "ss_ticket_number");
        let right_schema = channel_schema("sr_item_sk", "sr_ticket_number");
        let left = hash_repartition(
            file_exec_with_statistics(
                &left_schema,
                "store_sales.parquet",
                None,
                Statistics::new_unknown(&left_schema),
            ),
            "ss_item_sk",
            4,
        );
        let right = hash_repartition(
            file_exec_with_statistics(
                &right_schema,
                "store_returns.parquet",
                None,
                Statistics::new_unknown(&right_schema),
            ),
            "sr_item_sk",
            4,
        );
        let join = Arc::new(
            hash_join_with_join_type(
                left,
                right,
                "ss_item_sk",
                "sr_item_sk",
                JoinType::Left,
                NullEquality::NullEqualsNothing,
            )
            .builder()
            .with_fetch(Some(7))
            .build()
            .expect("a hash join with a fetch should be valid"),
        );
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        let limit = optimized
            .downcast_ref::<LocalLimitExec>()
            .unwrap_or_else(|| {
                panic!(
                    "the rewrite must keep the join's fetch as a per-partition limit:\n{}",
                    displayable(optimized.as_ref()).indent(true)
                )
            });
        assert_eq!(limit.fetch(), 7, "the limit must be the join's fetch");
        assert_coalesced_oracle_file_scan_sort_merge(limit.input(), 4);
    }

    #[test]
    fn rewrites_absent_stats_same_named_keys_distinct_sources() {
        // TPC-DS Q97: ssci ⋈ csci full-outer join on customer_sk. Same
        // projected names, different Cayenne sources — must spill.
        let schema = channel_schema("customer_sk", "item_sk");
        let left = grouped_count_over(
            cayenne_file_exec_with_num_rows(&schema, "store_sales.vortex", Precision::Absent),
            "customer_sk",
        );
        let right = grouped_count_over(
            cayenne_file_exec_with_num_rows(&schema, "catalog_sales.vortex", Precision::Absent),
            "customer_sk",
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "customer_sk",
            "customer_sk",
            JoinType::Full,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "Q97-style same-named keys over distinct Cayenne sources must spill"
        );
    }

    /// TPC-DS Q51 shape: `FULL JOIN` of two aggregates over Cayenne,
    /// hash-partitioned 8 ways.
    fn q51_full_join(
        left_leaf: Arc<dyn ExecutionPlan>,
        right_leaf: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        let left = hash_repartition(grouped_count_over(left_leaf, "ws_item_sk"), "ws_item_sk", 8);
        let right = hash_repartition(
            grouped_count_over(right_leaf, "ss_item_sk"),
            "ss_item_sk",
            8,
        );
        Arc::new(hash_join_with_join_type(
            left,
            right,
            "ws_item_sk",
            "ss_item_sk",
            JoinType::Full,
            NullEquality::NullEqualsNothing,
        ))
    }

    #[test]
    fn full_outer_aggregate_join_sorts_each_partition_only_over_cayenne() {
        // Coalescing made TPC-DS Q51 sort both sides on one thread. The
        // `--validate` oracle of the same join reads no Cayenne and keeps
        // coalescing.
        let left_schema = channel_schema("ws_item_sk", "ws_qty");
        let right_schema = channel_schema("ss_item_sk", "ss_qty");
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(
            q51_full_join(
                cayenne_file_exec_with_num_rows(&left_schema, "ws.vortex", Precision::Absent),
                cayenne_file_exec_with_num_rows(&right_schema, "ss.vortex", Precision::Absent),
            ),
            &config,
        );
        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "got:\n{}",
            displayable(optimized.as_ref()).indent(true)
        );
        assert_eq!(optimized.output_partitioning().partition_count(), 8);
        for input in sort_merge_sort_inputs(&optimized) {
            assert!(
                input.is::<RepartitionExec>(),
                "a Cayenne full-outer aggregate join must sort each partition, got:\n{}",
                displayable(optimized.as_ref()).indent(true)
            );
        }

        let optimized = optimize_anti_join_sort_merge_with_config(
            q51_full_join(inlined_exec(&left_schema), inlined_exec(&right_schema)),
            &config,
        );
        for input in sort_merge_sort_inputs(&optimized) {
            assert!(
                input.is::<CoalescePartitionsExec>(),
                "the oracle full-outer aggregate join must coalesce, got:\n{}",
                displayable(optimized.as_ref()).indent(true)
            );
        }
    }

    #[test]
    fn rewrites_inexact_stats_distinct_schema_hash_join() {
        let left_schema = channel_schema("ss_item_sk", "ss_qty");
        let right_schema = channel_schema("ws_item_sk", "ws_qty");
        let left = grouped_count_over(
            cayenne_file_exec_with_num_rows(&left_schema, "ss.vortex", Precision::Inexact(1_000)),
            "ss_item_sk",
        );
        let right = grouped_count_over(
            cayenne_file_exec_with_num_rows(&right_schema, "ws.vortex", Precision::Inexact(1_000)),
            "ws_item_sk",
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_item_sk",
            "ws_item_sk",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config =
            config_with_cayenne_optimizer(None, Some(0.125), Some(107 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "Inexact stats must not keep a TPC-DS Q78-style join as a non-spillable hash table"
        );
    }

    /// TPC-DS Q75 self-joins `all_sales` curr/prev: both sides expose `d_year`.
    /// A hash-join projection that emits right then left must survive the
    /// sort-merge rewrite as those same indices, not as "first unused field
    /// named `d_year`" (which swapped `prev_year`/`year` on the lab SF-10 trunk arm).
    #[test]
    fn sort_merge_rewrite_keeps_self_join_projection_indices() {
        let schema = order_line_schema();
        // Known-large exact stats so the memory gate still rewrites a
        // same-schema self-join (the Absent path leaves those as hash joins).
        let left = cayenne_file_exec_with_num_rows(
            &schema,
            "order_line.vortex",
            Precision::Exact(200_000),
        );
        let right = cayenne_file_exec_with_num_rows(
            &schema,
            "order_line.vortex",
            Precision::Exact(200_000),
        );
        let n_left = schema.fields().len();
        // Concatenated join schema is [left..., right...]. Pick right.order_id
        // then left.order_id — two columns with the same name.
        let projection = Some(vec![n_left, 0]);
        let join = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                vec![(
                    col("order_id", schema.as_ref()).expect("left join key"),
                    col("order_id", schema.as_ref()).expect("right join key"),
                )],
                None,
                &JoinType::Inner,
                projection,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .expect("self-join hash join with swapped projection should be valid"),
        );
        assert!(join.contains_projection());
        let expected_schema = join.schema();
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        let projection = optimized
            .downcast_ref::<ProjectionExec>()
            .expect("self-join rewrite must wrap SortMergeJoinExec in the hash-join projection");
        assert_eq!(
            projection.schema().as_ref(),
            expected_schema.as_ref(),
            "rewritten output schema must match the hash join, including column order"
        );
        let exprs = projection.expr();
        let indices: Vec<usize> = exprs
            .iter()
            .map(|projection_expr| {
                projection_expr
                    .expr
                    .downcast_ref::<Column>()
                    .expect("projection expr should be a Column")
                    .index()
            })
            .collect();
        assert_eq!(
            indices,
            vec![n_left, 0],
            "must keep right.order_id then left.order_id, not the first unused name match"
        );
        assert!(
            projection.input().is::<SortMergeJoinExec>(),
            "projection input should be the spillable sort-merge join"
        );
    }

    /// `CollectLeft` hash join of a 1-partition build (a materialized CTE scan)
    /// against an N-partition Cayenne probe. The memory gate would otherwise
    /// rewrite this to `SortMergeJoinExec`, which then fails at execute with
    /// `partition count mismatch 1!=N`.
    #[test]
    fn does_not_rewrite_collect_left_hash_join_to_mismatched_sort_merge() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = hash_repartition(
            large_exact_cayenne_file_exec(&schema, "order_line.vortex"),
            "order_id",
            4,
        );
        assert_eq!(left.output_partitioning().partition_count(), 1);
        assert_eq!(right.output_partitioning().partition_count(), 4);

        let on = vec![(
            col("order_id", left.schema().as_ref()).expect("left join key should exist"),
            col("order_id", right.schema().as_ref()).expect("right join key should exist"),
        )];
        let join = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .expect("collect-left hash join should be valid"),
        );

        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024));
        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "CollectLeft 1-vs-N hash join must stay a hash join; SortMergeJoinExec requires equal partition counts"
        );
    }

    /// Plan holding `hash_join_count` `LeftAnti` joins over Cayenne scans, the
    /// first with a `build_rows`-row build side and the rest tiny. Only the
    /// count matters to the fair-share term, so the tiny joins just make the
    /// pool divide further; a union keeps them siblings, matching how
    /// `rewrites_concurrent_inner_hash_joins_exceeding_fair_share` builds its
    /// multi-join fixture. The join under test is child 0.
    fn plan_with_hash_joins(build_rows: usize, hash_join_count: usize) -> Arc<dyn ExecutionPlan> {
        let schema = order_line_schema();
        let anti_join = |rows: Precision<usize>| {
            Arc::new(hash_join_with_join_type(
                cayenne_file_exec_with_num_rows(&schema, "order_line.vortex", rows),
                cayenne_file_exec_with_num_rows(&schema, "order_line.vortex", TINY_BUILD),
                "order_id",
                "order_id",
                JoinType::LeftAnti,
                NullEquality::NullEqualsNothing,
            )) as Arc<dyn ExecutionPlan>
        };

        let mut children = vec![anti_join(Precision::Exact(build_rows))];
        children.extend((1..hash_join_count).map(|_| anti_join(TINY_BUILD)));
        UnionExec::try_new(children).expect("union of same-schema joins should be valid")
    }

    /// Assert the join under test (child 0 of [`plan_with_hash_joins`]) after the
    /// rewriter has run.
    fn assert_join_under_test(
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
        expect_sort_merge: bool,
        why: &str,
    ) {
        let optimized = optimize_anti_join_sort_merge_with_config(plan, config);
        let union = optimized
            .downcast_ref::<UnionExec>()
            .expect("top node should remain a union");
        let children = union.children();
        let join = children
            .first()
            .expect("union should keep the join under test");
        assert_eq!(join.is::<SortMergeJoinExec>(), expect_sort_merge, "{why}");
    }

    const TINY_BUILD: Precision<usize> = Precision::Exact(1_000);

    /// Shared arithmetic for the fair-share tests. `order_line_schema` is three
    /// `Int64`s, so a row estimates 24 B and a build side estimates
    /// `rows × 24 × 2.5` after the hash-table overhead factor. At a 144 MiB pool
    /// and fraction 0.5 over three joins the absolute gate is 72 MiB and the fair
    /// share is 48 MiB, so a 1M-row build (60 MB) falls between them — the band
    /// where the rewrite used to fire on a join that fits memory comfortably.
    const FAIR_SHARE_POOL_BYTES: usize = 144 * 1024 * 1024;
    const FAIR_SHARE_POOL_FRACTION: f64 = 0.5;
    const FAIR_SHARE_JOIN_COUNT: usize = 3;
    const BETWEEN_GATES_BUILD_ROWS: usize = 1_000_000;

    fn fair_share_config(min_rows: Option<usize>) -> ConfigOptions {
        config_with_cayenne_optimizer(
            min_rows,
            Some(FAIR_SHARE_POOL_FRACTION),
            Some(FAIR_SHARE_POOL_BYTES),
        )
    }

    #[test]
    fn leaves_mid_size_join_that_only_the_fair_share_gate_wants_rewritten() {
        assert_join_under_test(
            plan_with_hash_joins(BETWEEN_GATES_BUILD_ROWS, FAIR_SHARE_JOIN_COUNT),
            &fair_share_config(None),
            false,
            "a build side under the absolute pool fraction and under sort_merge_min_rows should stay a hash join even when the fair-share term is exceeded",
        );
    }

    /// Companion to the test above: same plan, same pool, only
    /// `sort_merge_min_rows` differs. Two outcomes from one knob is what proves
    /// it is read on the memory-gated path. Before this pair it was read only on
    /// the no-pool arm, which a runtime reaches solely by setting
    /// `cayenne_sort_merge_memory_pool_fraction` to 0 — never at the default.
    #[test]
    fn lowering_sort_merge_min_rows_rewrites_the_same_mid_size_join() {
        assert_join_under_test(
            plan_with_hash_joins(BETWEEN_GATES_BUILD_ROWS, FAIR_SHARE_JOIN_COUNT),
            &fair_share_config(Some(BETWEEN_GATES_BUILD_ROWS / 2)),
            true,
            "a build side clearing a lowered sort_merge_min_rows should be rewritten, otherwise the knob is inert on the pooled path",
        );
    }

    /// The row floor must never suppress the OOM safety net. A 2M-row build
    /// estimates 120 MB, past the 72 MiB absolute gate, so it spills even though
    /// 2M is far below the 10M default floor — the guarantee
    /// `rewrites_low_row_count_wide_build_when_byte_estimate_exceeds_memory_gate`
    /// makes for a lone join, held here with the fair-share term also active.
    #[test]
    fn rewrites_build_past_the_absolute_pool_fraction_below_the_row_floor() {
        assert_join_under_test(
            plan_with_hash_joins(2_000_000, FAIR_SHARE_JOIN_COUNT),
            &fair_share_config(None),
            true,
            "a build side past the absolute pool fraction must spill regardless of row count",
        );
    }

    /// A 2 GiB pool with twelve hash joins at the default 0.125 fraction: the
    /// absolute gate is 256 MiB and the fair share 2 GiB / 12 ≈ 170.7 MiB. A
    /// 3.5M-row build estimates 210 MB, between the two, and used to be rewritten
    /// at roughly a third of the intended floor.
    #[test]
    fn keeps_mid_size_build_as_hash_join_across_twelve_concurrent_joins() {
        assert_join_under_test(
            plan_with_hash_joins(3_500_000, 12),
            &config_with_cayenne_optimizer(None, Some(0.125), Some(2 * 1024 * 1024 * 1024)),
            false,
            "twelve joins dividing the pool should not drag a 3.5M-row build onto sort-merge",
        );
    }

    /// `sort_merge_memory_pool_fraction` is never validated against 1.0 upstream,
    /// so the gate clamps it: a gate above the pool would report a build side the
    /// pool cannot hold as fitting inside it.
    #[test]
    fn memory_gate_clamps_a_fraction_above_one_to_the_whole_pool() {
        let gate_for = |fraction: f64| {
            sort_merge_memory_gate_bytes(&CayenneOptimizerConfig {
                sort_merge_memory_pool_bytes: Some(1_024),
                sort_merge_memory_pool_fraction: fraction,
                ..CayenneOptimizerConfig::default()
            })
        };

        assert_eq!(
            gate_for(4.0),
            Some(1_024),
            "an over-1.0 fraction must not produce a gate larger than the pool"
        );
        assert_eq!(
            gate_for(0.25),
            Some(256),
            "a fraction below 1.0 is unaffected by the clamp"
        );
        assert_eq!(
            gate_for(0.0),
            None,
            "fraction 0 still disables the memory gate"
        );
        assert_eq!(
            gate_for(f64::INFINITY),
            Some(1_024),
            "an infinite fraction clamps to the pool rather than removing the gate"
        );
        assert_eq!(
            gate_for(f64::NAN),
            None,
            "a NaN fraction is uncomparable, so it disables the gate"
        );
        assert_eq!(
            gate_for(f64::NEG_INFINITY),
            None,
            "a negative-infinite fraction stays on the non-positive disabling path"
        );
    }

    /// An infinite `sort_merge_memory_pool_fraction` must clamp to the pool, not
    /// remove the gate. Removing it drops the whole memory-gated path, and the
    /// legacy fallback it lands on refuses inner joins outright — so the very
    /// build side the gate exists to spill stays a non-spillable hash join.
    #[test]
    fn rewrites_oversized_inner_join_when_the_pool_fraction_is_infinite() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join(left, right, "order_id", "order_id"));
        // 10M rows x ~24 B/row x 2.5 hash-table overhead ~ 600 MiB estimated,
        // against a 64 MiB pool the clamped fraction turns into a 64 MiB gate.
        let config =
            config_with_cayenne_optimizer(None, Some(f64::INFINITY), Some(64 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "an infinite pool fraction must clamp to the pool, leaving the oversized inner build spillable"
        );
    }

    #[test]
    fn leaves_same_source_left_anti_hash_join_when_build_estimate_fits_memory_gate() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));
        // 10M rows × ~24 B/row × 2.5 HT overhead ≈ 600 MiB estimated. Gate is
        // fraction 0.125 of the pool, so 8 GiB × 0.125 = 1 GiB keeps this a hash
        // join (was 4 GiB / 512 MiB gate before the overhead factor, which now
        // under-fires and rewrites).
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(8 * 1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "estimated build side within the configured memory fraction should stay a hash join"
        );
    }

    #[test]
    fn rewrites_same_source_left_anti_hash_join_when_build_estimate_exceeds_memory_gate() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "estimated build side above the configured memory fraction should use sort-merge"
        );
    }

    #[test]
    fn leaves_inexact_same_source_left_anti_hash_join_unchanged() {
        let schema = order_line_schema();
        let left = cayenne_file_exec_with_num_rows(
            &schema,
            "order_line.vortex",
            Precision::Inexact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1),
        );
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "same-source anti joins with inexact preserved-side stats should stay as hash joins"
        );
    }

    /// The build side of TPC-H Q21's anti join is a filtered `lineitem` scan
    /// joined on a same-named key. It spills only when the estimate is over the
    /// gate and the join builds on its larger input.
    #[test]
    fn inexact_semi_anti_build_spills_only_when_estimated_over_the_memory_gate() {
        let schema = order_line_schema();
        let optimize = |build_rows, probe_rows, join_type| {
            let join = Arc::new(hash_join_with_join_type(
                cayenne_file_exec_with_num_rows(&schema, "order_line.vortex", build_rows),
                cayenne_file_exec_with_num_rows(&schema, "order_line.vortex", probe_rows),
                "order_id",
                "order_id",
                join_type,
                NullEquality::NullEqualsNothing,
            ));
            let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));
            optimize_anti_join_sort_merge_with_config(join, &config)
        };
        let large = Precision::Inexact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1);
        let small = Precision::Inexact(1_000);
        for join_type in [
            JoinType::LeftAnti,
            JoinType::RightAnti,
            JoinType::LeftSemi,
            JoinType::RightSemi,
        ] {
            assert!(
                optimize(large, small, join_type).is::<SortMergeJoinExec>(),
                "{join_type}: a large build on the larger input should spill"
            );
            for (build, probe) in [
                (Precision::Inexact(1_001), small),
                (Precision::Absent, small),
                (large, large),
                (large, Precision::Inexact(ANTI_JOIN_SORT_MERGE_MIN_ROWS * 4)),
                (large, Precision::Absent),
            ] {
                assert!(
                    optimize(build, probe, join_type).is::<HashJoinExec>(),
                    "{join_type}: build {build:?} and probe {probe:?} give no reason to spill"
                );
            }
        }
        // TPC-DS Q4/Q11/Q74 `year_total` self-joins are inner joins.
        assert!(optimize(large, small, JoinType::Inner).is::<HashJoinExec>());
    }

    /// The sort that restores the hash join's order stops at the join's `fetch`,
    /// except at 0, which `TopK` cannot run with. The limit above it always stays.
    #[test]
    fn a_restored_order_keeps_the_fetch_of_the_hash_join() {
        let schema = order_line_schema();
        let rows = Precision::Exact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1);
        let probe = cayenne_file_exec_with_num_rows(&schema, "probe.vortex", rows);
        let last_column = schema.fields().len() - 1;
        let probe_order = datafusion::physical_expr::LexOrdering::new([
            datafusion::physical_expr::PhysicalSortExpr::new_default(Arc::new(Column::new(
                schema.field(last_column).name(),
                last_column,
            ))),
        ])
        .expect("one sort key");
        for (fetch, sort_fetch) in [(None, None), (Some(0), None), (Some(5), Some(5))] {
            let join = hash_join_with_join_type(
                cayenne_file_exec_with_num_rows(&schema, "build.vortex", rows),
                Arc::new(SortExec::new(probe_order.clone(), Arc::clone(&probe))),
                "order_id",
                "order_id",
                JoinType::RightSemi,
                NullEquality::NullEqualsNothing,
            )
            .with_fetch(fetch)
            .expect("a hash join takes a fetch");
            let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));
            let plan = optimize_anti_join_sort_merge_with_config(join, &config);
            let limit = plan.downcast_ref::<LocalLimitExec>();
            assert_eq!(limit.map(LocalLimitExec::fetch), fetch);
            let sort = limit.map_or(&plan, |limit| limit.input());
            let sort = sort.downcast_ref::<SortExec>().expect("a restored order");
            assert_eq!(sort.fetch(), sort_fetch, "join fetch {fetch:?}");
            assert_eq!(sort.expr(), &probe_order);
        }
    }

    /// A coalesced sort-merge join mixes partitions, so it is refused when a column
    /// is constant in each partition but differs between them.
    #[test]
    fn a_constant_that_differs_between_partitions_is_not_coalesced() {
        use datafusion::logical_expr::Operator;
        use datafusion_physical_expr::expressions::BinaryExpr;
        use datafusion_physical_plan::filter::FilterExec;

        let schema = order_line_schema();
        let side = |warehouses: [i64; 2]| -> Arc<dyn ExecutionPlan> {
            let inputs = warehouses
                .into_iter()
                .map(|warehouse| {
                    let predicate = Arc::new(BinaryExpr::new(
                        col("warehouse_id", &schema).expect("the column exists"),
                        Operator::Eq,
                        lit(warehouse),
                    ));
                    let scan = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
                    Arc::new(FilterExec::try_new(predicate, scan).expect("a filter"))
                        as Arc<dyn ExecutionPlan>
                })
                .collect();
            UnionExec::try_new(inputs).expect("a union")
        };
        for (left, right, coalesced) in [
            ([1, 1], [1, 1], true),
            ([1, 2], [1, 1], false),
            ([1, 1], [1, 2], false),
        ] {
            let join = hash_join_with_join_type(
                side(left),
                side(right),
                "order_id",
                "order_id",
                JoinType::Inner,
                NullEquality::NullEqualsNothing,
            );
            let constants = join.properties().equivalence_properties().constants();
            let differs = |index| {
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("warehouse_id", index));
                let constant = constants.iter().find(|constant| constant.expr.eq(&column));
                constant.expect("a constant").across_partitions == AcrossPartitions::Heterogeneous
            };
            let right_index = schema.fields().len() + 1;
            assert_eq!(differs(1), left[0] != left[1], "precondition: left");
            assert_eq!(
                differs(right_index),
                right[0] != right[1],
                "precondition: right"
            );
            let rewritten = super::finish_sort_merge_rewrite(&join, true).expect("it plans");
            assert_eq!(rewritten.is_some(), coalesced, "{left:?} {right:?}");
        }
    }

    /// Keys `SortMergeJoinExec` would answer differently from `HashJoinExec`, or
    /// fail on, keep the hash join however large the build side is.
    #[test]
    fn keys_sort_merge_cannot_compare_stay_hash_joins() {
        let timestamp =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
        let spills = |key: DataType, columns: &[(&str, &str)], join_type| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("key", key, true),
                Field::new("id", DataType::Int64, true),
            ]));
            let rows = Precision::Exact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1);
            let scan = |file| cayenne_file_exec_with_num_rows(&schema, file, rows);
            let join = Arc::new(hash_join_with_join_type_on(
                scan("a.vortex"),
                scan("b.vortex"),
                columns,
                join_type,
                NullEquality::NullEqualsNothing,
            ));
            let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));
            optimize_anti_join_sort_merge_with_config(join, &config).is::<SortMergeJoinExec>()
        };
        let one = [("key", "key")];
        let two = [("key", "key"), ("id", "id")];
        let key_last = [("id", "id"), ("key", "key")];
        for join_type in [JoinType::Inner, JoinType::RightAnti, JoinType::LeftSemi] {
            assert!(!spills(DataType::Float64, &two, join_type), "{join_type}");
            let float_dictionary =
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Float64));
            assert!(!spills(float_dictionary, &two, join_type), "{join_type}");
            let float_runs = DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Float64, true)),
            );
            assert!(!spills(float_runs, &two, join_type), "{join_type}");
            let floats = DataType::new_list(DataType::Float64, true);
            assert!(!spills(floats.clone(), &one, join_type), "{join_type}");
            let nested = DataType::Struct(vec![Field::new("floats", floats, true)].into());
            assert!(!spills(nested, &one, join_type), "{join_type}");
            let list = DataType::new_list(DataType::Int32, true);
            assert!(spills(list, &one, join_type), "{join_type}");
            assert!(spills(DataType::Float64, &one, join_type), "{join_type}");
            assert!(
                spills(DataType::Float64, &key_last, join_type),
                "{join_type}"
            );
            assert!(spills(DataType::Int32, &two, join_type), "{join_type}");
            assert!(spills(timestamp(None), &two, join_type), "{join_type}");
            assert!(
                spills(timestamp(Some("UTC")), &one, join_type),
                "{join_type}"
            );
        }
    }

    #[test]
    fn leaves_unknown_same_source_left_anti_hash_join_unchanged() {
        let schema = order_line_schema();
        let left = cayenne_file_exec(&schema, "order_line.vortex", None);
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::LeftAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "same-source anti joins with unknown preserved-side stats should stay as hash joins"
        );
    }

    #[test]
    fn rewrites_right_anti_hash_join_when_build_side_stats_are_exact_large() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = cayenne_file_exec(&schema, "order_line.vortex", None);
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::RightAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "RightAnti should gate on the left build side, not the right preserved side"
        );
    }

    #[test]
    fn leaves_right_anti_hash_join_when_build_side_stats_are_unknown() {
        let schema = order_line_schema();
        let left = cayenne_file_exec(&schema, "order_line.vortex", None);
        let right = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::RightAnti,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = optimize_anti_join_sort_merge(join);

        assert!(
            optimized.is::<HashJoinExec>(),
            "RightAnti should stay hash join when the left build side has unknown stats"
        );
    }

    /// Recursively find the first `CayenneAccelerationExec` in a plan tree.
    /// Collects the dynamic filters attached to the first `CayenneAccelerationExec`
    /// found anywhere in `plan` (depth-first). Returns an empty vec if there is no
    /// Cayenne scan or it carries no dynamic filters.
    fn cayenne_scan_dynamic_filters(plan: &Arc<dyn ExecutionPlan>) -> Vec<ScanDynamicFilter> {
        if let Some(cayenne) = plan.downcast_ref::<CayenneAccelerationExec>() {
            return cayenne.dynamic_filters();
        }
        for child in plan.children() {
            let filters = cayenne_scan_dynamic_filters(child);
            if !filters.is_empty() || child.is::<CayenneAccelerationExec>() {
                return filters;
            }
        }
        Vec::new()
    }

    /// Runs `DataFusion`'s Post-phase physical filter pushdown — the phase that
    /// plants hash-join dynamic filters into probe-side scans.
    fn push_down_filters(
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Arc<dyn ExecutionPlan> {
        use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
        FilterPushdown::new_post_optimization()
            .optimize(plan, config)
            .expect("post-optimization filter pushdown should succeed")
    }

    /// Regression test for `DataFusion`'s *native* hash-join dynamic-filter pushdown
    /// that replaced the forked `ExactLeftAccumulator` accumulator seam.
    ///
    /// For an inner join whose probe (right) side is a `CayenneAccelerationExec`,
    /// `DataFusion`'s Post-phase `FilterPushdown` must plant a
    /// `DynamicFilterPhysicalExpr` into the Cayenne scan's underlying file
    /// source. This is the effect the old `CayenneJoinRewriter` rule used to
    /// secure via a custom accumulator; the native path now provides it (with a
    /// min/max bounds + InList/hash-table membership filter) with no
    /// Cayenne-specific physical rule.
    #[test]
    fn native_inner_join_plants_dynamic_filter_into_cayenne_probe_scan() {
        let schema = order_line_schema();
        let build = file_exec(&schema, "build.vortex", None);
        let probe = cayenne_file_exec(&schema, "probe.vortex", None);
        let join: Arc<dyn ExecutionPlan> =
            Arc::new(hash_join(build, probe, "order_id", "order_id"));

        // Default config keeps `optimizer.enable_join_dynamic_filter_pushdown`
        // (and the umbrella `enable_dynamic_filter_pushdown`) enabled.
        let config = ConfigOptions::default();
        assert!(
            config.optimizer.enable_join_dynamic_filter_pushdown,
            "native join dynamic-filter pushdown is expected to default on"
        );

        let optimized = push_down_filters(join, &config);

        let filters = cayenne_scan_dynamic_filters(&optimized);

        assert!(
            !filters.is_empty(),
            "DataFusion's native inner-join dynamic filter should reach the Cayenne probe scan; \
             got plan: {}",
            displayable(optimized.as_ref()).indent(true)
        );
        assert!(
            filters.iter().any(|f| f.columns().contains("order_id")),
            "the planted dynamic filter should reference the equi-join key column"
        );
    }

    /// Companion to the inner-join regression. For a semi join whose probe
    /// (right) side is a `CayenneAccelerationExec`, `DataFusion`'s Post-phase
    /// `FilterPushdown` plants a `DynamicFilterPhysicalExpr` into the Cayenne
    /// scan's underlying file source — the same min/max bounds +
    /// InList/hash-table membership filter the inner-join path provides.
    ///
    /// This is new in `DataFusion` 54: `DataFusion` 53 pushed join-derived dynamic
    /// filters through **inner** joins only, whereas `DataFusion` 54 generalized
    /// `HashJoinExec::allow_join_dynamic_filter_pushdown` to gate on
    /// `join_type.on_lr_is_preserved().probe_preserved`, which is `true` for semi
    /// joins too. Cayenne benefits: a `RightSemi` join's output is the subset of
    /// probe rows with a build-side match, so the build-key filter only prunes
    /// probe rows that cannot match — a free extra prune that complements (does
    /// not replace) the `CayennePushDownSemiJoin` and
    /// `CayenneAntiJoinSortMergeRewriter` semi-join OOM mitigations.
    #[test]
    fn native_semi_join_plants_dynamic_filter_into_cayenne_probe_scan() {
        let schema = order_line_schema();
        let build = file_exec(&schema, "build.vortex", None);
        let probe = cayenne_file_exec(&schema, "probe.vortex", None);
        let join: Arc<dyn ExecutionPlan> = Arc::new(hash_join_with_join_type(
            build,
            probe,
            "order_id",
            "order_id",
            JoinType::RightSemi,
            NullEquality::NullEqualsNothing,
        ));

        let optimized = push_down_filters(join, &ConfigOptions::default());

        let filters = cayenne_scan_dynamic_filters(&optimized);
        assert!(
            !filters.is_empty(),
            "DataFusion pushes join dynamic filters through semi joins; \
             got plan: {}",
            displayable(optimized.as_ref()).indent(true)
        );
        assert!(
            filters.iter().any(|f| f.columns().contains("order_id")),
            "the planted dynamic filter should reference the equi-join key column"
        );
    }

    /// q78-style: a large *inner* hash join whose non-spillable build side would
    /// exhaust the pool is rewritten to a spillable sort-merge join. The legacy
    /// semi/anti gate skipped inner joins entirely.
    #[test]
    fn rewrites_large_inner_hash_join_under_memory_gate() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "store_sales.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        // 64 MiB pool × 0.125 = 8 MiB gate; the ~240 MB build is far above it.
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "a large inner hash join over the memory gate should become a sort-merge join"
        );
    }

    /// q97-style: a large *full outer* join is rewritten too.
    #[test]
    fn rewrites_large_full_outer_hash_join_under_memory_gate() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "store_sales.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "catalog_sales.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::Full,
            NullEquality::NullEqualsNothing,
        ));
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "a large full-outer hash join over the memory gate should become a sort-merge join"
        );
    }

    /// The build side of a deep join is rarely `Precision::Exact`; the memory
    /// gate must still fire on an inexact estimate (the legacy path requires
    /// exact rows and would skip this — the key q78 enabler).
    #[test]
    fn rewrites_inexact_build_inner_hash_join_under_memory_gate() {
        // Distinct schemas so this is not the Q4/Q11/Q74 year_total self-join
        // exclusion. Inexact stats on `ss` ⋈ `ws` (Q78) must still spill.
        let left_schema = channel_schema("ss_item_sk", "ss_qty");
        let right_schema = channel_schema("ws_item_sk", "ws_qty");
        let left = grouped_count_over(
            cayenne_file_exec_with_num_rows(
                &left_schema,
                "ss.vortex",
                Precision::Inexact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1),
            ),
            "ss_item_sk",
        );
        let right = grouped_count_over(
            cayenne_file_exec_with_num_rows(
                &right_schema,
                "ws.vortex",
                Precision::Exact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1),
            ),
            "ws_item_sk",
        );
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "ss_item_sk",
            "ws_item_sk",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "an inexact-but-large inner build side should still be rewritten under the memory gate"
        );
    }

    /// The memory-gated path no longer requires both sides to share a Cayenne
    /// source; cross-table joins (the common analytical case) are eligible.
    #[test]
    fn rewrites_unrelated_inner_hash_join_under_memory_gate() {
        let schema = order_line_schema();
        let left = large_exact_cayenne_file_exec(&schema, "order_line.vortex");
        let right = large_exact_cayenne_file_exec(&schema, "other_order_line.vortex");
        let join = Arc::new(hash_join_with_join_type(
            left,
            right,
            "order_id",
            "order_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<SortMergeJoinExec>(),
            "different-source inner joins are eligible under the memory gate"
        );
    }

    /// Stays scoped to Cayenne plans: a large join with no Cayenne scan on
    /// either side is left to the `prefer_hash_join` knob, not this rewriter.
    #[test]
    fn leaves_non_cayenne_inner_hash_join_under_memory_gate_unchanged() {
        let schema = order_line_schema();
        let big = || {
            file_exec_with_statistics(
                &schema,
                "external.parquet",
                None,
                Statistics::new_unknown(&schema)
                    .with_num_rows(Precision::Exact(ANTI_JOIN_SORT_MERGE_MIN_ROWS + 1)),
            )
        };
        let join = Arc::new(hash_join_with_join_type(
            big(),
            big(),
            "order_id",
            "order_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        let config = config_with_cayenne_optimizer(None, Some(0.125), Some(64 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "non-Cayenne joins are left to the prefer_hash_join knob, not the Cayenne rewriter"
        );
    }

    /// A single inner join whose build side fits the absolute pool fraction
    /// stays a hash join...
    #[test]
    fn leaves_single_inner_hash_join_within_pool_fraction() {
        let schema = order_line_schema();
        let join = Arc::new(hash_join_with_join_type(
            large_exact_cayenne_file_exec(&schema, "a.vortex"),
            large_exact_cayenne_file_exec(&schema, "b.vortex"),
            "order_id",
            "order_id",
            JoinType::Inner,
            NullEquality::NullEqualsNothing,
        ));
        // ~240 MB raw build → ~600 MB with the 2.5× HT overhead, still under the
        // 0.9 × 1 GiB ≈ 921 MiB absolute gate (and its full-pool fair share for a
        // lone join), so the join keeps its non-spillable hash join.
        let config = config_with_cayenne_optimizer(None, Some(0.9), Some(1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(join, &config);

        assert!(
            optimized.is::<HashJoinExec>(),
            "a lone inner join within the pool fraction should stay a hash join"
        );
    }

    /// ...but two such joins, each within the absolute fraction, exceed their
    /// fair share of the pool and are both rewritten (the q78 sum-of-build-sides
    /// failure mode that a single-join gate misses).
    #[test]
    fn rewrites_concurrent_inner_hash_joins_exceeding_fair_share() {
        let schema = order_line_schema();
        let make_join = |a: &str, b: &str| {
            Arc::new(hash_join_with_join_type(
                large_exact_cayenne_file_exec(&schema, a),
                large_exact_cayenne_file_exec(&schema, b),
                "order_id",
                "order_id",
                JoinType::Inner,
                NullEquality::NullEqualsNothing,
            )) as Arc<dyn ExecutionPlan>
        };
        let plan = UnionExec::try_new(vec![
            make_join("a.vortex", "b.vortex"),
            make_join("c.vortex", "d.vortex"),
        ])
        .expect("union of two same-schema joins should be valid");
        // Same 0.9 × 1 GiB config: each ~600 MB build (240 MB × 2.5 HT overhead)
        // is under the ~921 MiB absolute gate but over its 512 MiB fair share
        // (pool / 2 joins), so only the fair-share term fires.
        let config = config_with_cayenne_optimizer(None, Some(0.9), Some(1024 * 1024 * 1024));

        let optimized = optimize_anti_join_sort_merge_with_config(plan, &config);

        let union = optimized
            .downcast_ref::<UnionExec>()
            .expect("top node should remain a union");
        assert_eq!(union.children().len(), 2, "union should keep both joins");
        for child in union.children() {
            assert!(
                child.is::<SortMergeJoinExec>(),
                "each concurrent inner join should be rewritten to sort-merge under fair-share"
            );
        }
    }

    /// Guard for the fork patch that estimates an `IN` list or an
    /// OR-of-equalities from NDV (`docs/dev/fork_patches.md`).
    ///
    /// Without it neither spelling is analyzable by interval arithmetic, so both
    /// take `FilterExec`'s flat 20% default: a key lookup on a 150M-row
    /// accelerated table advertises 30M rows.
    ///
    /// The seam that matters to this crate is which input `JoinSelection`
    /// collects. The estimate exists so a key lookup over a large accelerated
    /// table reads as smaller than the table opposite it; when it does not, the
    /// unfiltered side is collected instead, and because that side is a scan
    /// with an *exact* row count it is what the oversized-join memory gate then
    /// reads before rewriting the join into a sort-merge.
    ///
    /// The gate cannot serve as the guard itself: `build_input_row_estimate`
    /// accepts only `Precision::Exact`, and a `FilterExec` is always `Inexact`,
    /// so the gate never reads this estimate directly. Hence the tests below
    /// run `JoinSelection` and assert which side it collects, with the row-count
    /// assertions kept only as fast diagnostics.
    mod in_list_row_estimate {
        use super::*;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_optimizer::join_selection::JoinSelection;
        use datafusion_physical_expr::expressions::{binary, in_list};
        use datafusion_physical_plan::filter::FilterExec;
        use datafusion_physical_plan::{StatisticsArgs, StatisticsContext};

        const ROWS: usize = 150_000_000;
        /// 20% of `ROWS` — where the estimate lands without the fork patch.
        const DEFAULT_SELECTIVITY_ROWS: usize = ROWS / 5;
        fn key_schema() -> Arc<Schema> {
            Arc::new(Schema::new(vec![
                Field::new("o_orderkey", DataType::Int64, false),
                Field::new("o_custkey", DataType::Int64, false),
            ]))
        }

        fn keys(n: usize) -> Vec<Arc<dyn PhysicalExpr>> {
            (0..n)
                .map(|i| lit(i64::try_from(i).expect("key index should fit in i64")))
                .collect()
        }

        /// `o_orderkey IN (0, .., n-1)`, the spelling the planner builds for
        /// n >= 4.
        fn key_in_list(n: usize) -> Arc<dyn PhysicalExpr> {
            let schema = key_schema();
            in_list(
                col("o_orderkey", schema.as_ref()).expect("key column"),
                keys(n),
                &false,
                schema.as_ref(),
            )
            .expect("IN list should build")
        }

        /// `o_orderkey = 0 OR .. OR o_orderkey = n-1`, the spelling the
        /// optimizer rewrites to below a list length of three.
        fn key_or_chain(n: usize) -> Arc<dyn PhysicalExpr> {
            let schema = key_schema();
            keys(n)
                .into_iter()
                .map(|key| {
                    binary(
                        col("o_orderkey", schema.as_ref()).expect("key column"),
                        Operator::Eq,
                        key,
                        schema.as_ref(),
                    )
                    .expect("equality should build")
                })
                .reduce(|left, right| {
                    binary(left, Operator::Or, right, schema.as_ref())
                        .expect("disjunction should build")
                })
                .expect("at least one key")
        }

        /// A scan of `ROWS` rows whose key column reports `ndv` distinct values.
        fn scan_with_key_ndv(ndv: Precision<usize>) -> Arc<dyn ExecutionPlan> {
            let schema = key_schema();
            let mut statistics =
                Statistics::new_unknown(&schema).with_num_rows(Precision::Exact(ROWS));
            statistics.total_byte_size = Precision::Exact(ROWS * 16);
            statistics.column_statistics[0].distinct_count = ndv;
            // Wrapped, because the gate declines any join that does not touch
            // Cayenne — an unwrapped scan would make the rewrite tests below
            // pass without ever reaching the code they exist to guard.
            Arc::new(CayenneAccelerationExec::new(file_exec_with_statistics(
                &schema,
                "orders.vortex",
                None,
                statistics,
            )))
        }

        fn rows_under(predicate: Arc<dyn PhysicalExpr>, ndv: Precision<usize>) -> Precision<usize> {
            let filter = FilterExec::try_new(predicate, scan_with_key_ndv(ndv))
                .expect("filter over a key predicate should build");
            StatisticsContext::new()
                .compute(&filter, &StatisticsArgs::new())
                .expect("filter statistics should be available")
                .num_rows
        }

        /// A smaller unfiltered table to join the key lookup against — the role
        /// `customer` plays opposite a filtered `orders`.
        fn other_side(rows: usize) -> Arc<dyn ExecutionPlan> {
            let schema = key_schema();
            let mut statistics =
                Statistics::new_unknown(&schema).with_num_rows(Precision::Exact(rows));
            statistics.total_byte_size = Precision::Exact(rows * 16);
            Arc::new(CayenneAccelerationExec::new(file_exec_with_statistics(
                &schema,
                "customer.vortex",
                None,
                statistics,
            )))
        }

        /// The smaller table on the build side and the key lookup on the probe
        /// side — the arrangement the row estimate has to overturn.
        fn lookup_join(ndv: Precision<usize>, other_rows: usize) -> Arc<dyn ExecutionPlan> {
            let lookup = Arc::new(
                FilterExec::try_new(key_in_list(128), scan_with_key_ndv(ndv))
                    .expect("filter over a key predicate should build"),
            ) as Arc<dyn ExecutionPlan>;
            Arc::new(hash_join_with_join_type(
                other_side(other_rows),
                lookup,
                "o_custkey",
                "o_custkey",
                JoinType::Inner,
                NullEquality::NullEqualsNothing,
            ))
        }

        /// The rows reported by the build side of the first hash join in `plan`.
        fn hash_join_build_rows(plan: &Arc<dyn ExecutionPlan>) -> Option<Precision<usize>> {
            if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
                return StatisticsContext::new()
                    .compute(join.left().as_ref(), &StatisticsArgs::new())
                    .ok()
                    .map(|statistics| statistics.num_rows);
            }
            plan.children().into_iter().find_map(hash_join_build_rows)
        }

        /// The number of rows the chosen build side of `plan` reports, after
        /// `JoinSelection` has had its say.
        fn build_side_rows(plan: Arc<dyn ExecutionPlan>) -> Precision<usize> {
            let optimized = JoinSelection::new()
                .optimize(plan, &ConfigOptions::default())
                .expect("join selection should succeed");
            // A swap re-orders the join's output, so `JoinSelection` puts a
            // projection over it to restore the original column order — the
            // hash join is no longer the root once the swap it exists to make
            // has happened.
            hash_join_build_rows(&optimized).expect("the plan contains a hash join")
        }

        // The seam. `JoinSelection` sizes the two inputs from their statistics,
        // and the key lookup only reads as the smaller one if the estimate
        // narrows it — otherwise a fifth of a 150M-row table looks bigger than
        // the 15M-row table opposite it, and the wrong side is collected.
        #[test]
        fn the_key_lookup_is_chosen_as_the_build_side() {
            assert_eq!(
                build_side_rows(lookup_join(Precision::Inexact(ROWS), 15_000_000)),
                Precision::Inexact(128),
                "the 128-row lookup is the smaller input and must be collected"
            );
        }

        // The control. Same plan, same rule, no NDV to estimate from — the
        // lookup reads as {DEFAULT_SELECTIVITY_ROWS} rows, the 15M-row table
        // looks smaller, and it is collected instead. Without this the test
        // above could pass because `JoinSelection` never swapped anything.
        #[test]
        fn without_the_estimate_the_larger_side_is_chosen_instead() {
            assert_eq!(
                build_side_rows(lookup_join(Precision::Absent, 15_000_000)),
                Precision::Exact(15_000_000),
                "with no NDV the lookup reads as a fifth of the table, so the \
                 unfiltered 15M-row side is mistaken for the smaller one"
            );
        }

        // A fast diagnostic for the two tests above: when one of them goes red,
        // this says whether the estimate or the gate moved.
        #[test]
        fn an_in_list_over_a_unique_key_estimates_the_list_length() {
            assert_eq!(
                rows_under(key_in_list(128), Precision::Inexact(ROWS)),
                Precision::Inexact(128),
                "128 keys over a unique column reach at most 128 rows; \
                 {DEFAULT_SELECTIVITY_ROWS} means the fork patch is missing"
            );
        }

        // Both spellings, separately: the optimizer rewrites between them around
        // a list length of three, so a re-cut carrying only one would leave the
        // other estimated at the default.
        #[test]
        fn an_or_chain_estimates_the_same_as_the_in_list_it_rewrites_to() {
            assert_eq!(
                rows_under(key_or_chain(2), Precision::Inexact(ROWS)),
                Precision::Inexact(2),
                "an OR chain of two equalities reaches at most two rows"
            );
            assert_eq!(
                rows_under(key_in_list(2), Precision::Inexact(ROWS)),
                Precision::Inexact(2),
                "and the IN list it rewrites to must agree"
            );
        }

        // The estimate is distinctness-driven, not a claim that the column is
        // unique: 150M rows over 1.5M values is 100 rows per value.
        #[test]
        fn a_non_unique_key_scales_by_rows_per_value() {
            assert_eq!(
                rows_under(key_in_list(4), Precision::Inexact(1_500_000)),
                Precision::Inexact(400)
            );
        }

        // The control against a re-cut that over-applies the estimate rather
        // than losing it: with no distinct count there is nothing to estimate
        // from, and the default has to stand.
        #[test]
        fn without_an_ndv_the_estimate_stays_at_the_default() {
            assert_eq!(
                rows_under(key_in_list(128), Precision::Absent),
                Precision::Inexact(DEFAULT_SELECTIVITY_ROWS)
            );
        }
    }

    /// Output column `index` of a schema cast is the input column of the same name,
    /// which need not sit at the same position; a column the cast retypes carries
    /// other values.
    #[test]
    fn lineage_follows_a_schema_cast_by_name_and_stops_at_a_retyped_column() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let reordered = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
        ]));
        let cast: Arc<dyn ExecutionPlan> = Arc::new(
            runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec::new(
                cayenne_file_exec(&schema, "t/file.vortex", None),
                reordered,
            ),
        );
        let (_, name) =
            super::scan_column_lineage(&cast, 0).expect("`b` carries over the cast unchanged");
        assert_eq!(name, "b");

        let retyped = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let cast: Arc<dyn ExecutionPlan> = Arc::new(
            runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec::new(
                cayenne_file_exec(&schema, "t/file.vortex", None),
                retyped,
            ),
        );
        assert!(
            super::scan_column_lineage(&cast, 0).is_none(),
            "a retyped column is a cast of the stored values"
        );
        assert_eq!(
            super::scan_column_lineage(&cast, 1).map(|(_, name)| name),
            Some("b".to_string())
        );
    }

    /// A filter shared below a limit changes which rows the limit keeps, so the
    /// walk ends at every kind of limit.
    #[test]
    fn lineage_stops_at_a_limit() {
        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, false)]));
        let scan = || cayenne_file_exec(&schema, "t/file.vortex", None);
        assert!(super::scan_column_lineage(&scan(), 0).is_some());

        let top_k: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                datafusion::physical_expr::LexOrdering::new(vec![
                    datafusion::physical_expr::PhysicalSortExpr::new_default(
                        col("c", &schema).expect("column c exists"),
                    ),
                ])
                .expect("non-empty ordering"),
                scan(),
            )
            .with_fetch(Some(1)),
        );
        let global: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::limit::GlobalLimitExec::new(scan(), 1, None),
        );
        let local: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::limit::LocalLimitExec::new(scan(), 1),
        );
        for limited in [top_k, global, local] {
            assert!(
                super::scan_column_lineage(&limited, 0).is_none(),
                "the walk must end at {}",
                limited.name()
            );
        }
    }
}
