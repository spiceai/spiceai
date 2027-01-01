/*
Copyright 2025 The Spice.ai OSS Authors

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

//! Utilities for working with `DataFusion` record batch streams.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, OrderingRequirements, PhysicalSortExpr};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execute_stream;
use datafusion::physical_plan::execution_plan::{
    Boundedness, CardinalityEffect, EmissionType, InvariantLevel, LimitBehavior,
    check_default_invariants,
};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    InputDistributionRequirements, Partitioning, PlanProperties, ReplaceChildrenOptions,
    StatisticsArgs,
};
use parking_lot::Mutex;

/// Sort a record batch stream using `DataFusion`'s `SortExec`.
///
/// This function sorts the incoming stream by the specified columns,
/// which can improve query performance through better data locality
/// and enable more efficient filter pushdown.
///
/// # Features
///
/// Uses `DataFusion`'s `SortExec` which provides:
/// - **Automatic disk spilling**: Handles datasets larger than available memory
/// - **Streaming external merge sort**: Processes data incrementally without loading all into RAM
/// - **SIMD-optimized kernels**: Hardware-accelerated sorting (NEON on arm64, AVX2 on amd64)
/// - **Configurable spill compression**: Supports zstd, `lz4_frame`, or uncompressed spill files
/// - **Memory management**: Integrates with `DataFusion`'s memory pool and reservation system
///
/// # Arguments
///
/// * `stream` - The input record batch stream to sort
/// * `sort_columns` - Sort specifications, in order of precedence. Each entry is
///   either a bare column name (ascending, NULLs last) or
///   `column [ASC|DESC] [NULLS FIRST|LAST]` (case-insensitive). When the NULLS
///   placement is omitted, `DESC` defaults to NULLs first and `ASC` to NULLs
///   last (the SQL/Postgres `ORDER BY` convention).
/// * `context` - Task context for memory management and spill configuration
///
/// # Returns
///
/// A sorted record batch stream, or the original stream if `sort_columns` is empty
/// or contains invalid column names.
///
/// # Errors
///
/// Returns an error if the sort execution fails.
pub fn sort_stream(
    stream: SendableRecordBatchStream,
    sort_columns: &[String],
    context: &Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    if sort_columns.is_empty() {
        return Ok(stream);
    }

    let schema = stream.schema();
    let input: Arc<dyn ExecutionPlan> = Arc::new(StreamingExec::new(&schema, stream));
    execute_stream(
        sort_plan(input, sort_columns, context)?,
        Arc::clone(context),
    )
}

/// [`sort_stream`] by an `ordering` the caller built, so its columns are
/// resolved by schema index rather than by name.
///
/// # Errors
///
/// Returns an error if the sort execution fails.
pub fn sort_stream_by(
    stream: SendableRecordBatchStream,
    ordering: LexOrdering,
    context: &Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    execute_stream(
        sort_plan_by(stream_plan(stream), ordering, context)?,
        Arc::clone(context),
    )
}

/// Wrap `stream` as a one-partition, bounded `ExecutionPlan` that yields it, so
/// plan operators (repartitioning, projection, [`sort_plan`]) can be layered on
/// top. The plan executes once.
#[must_use]
pub fn stream_plan(stream: SendableRecordBatchStream) -> Arc<dyn ExecutionPlan> {
    let schema = stream.schema();
    Arc::new(StreamingExec::new(&schema, stream))
}

/// Order `input` by `sort_columns` as a plan with one output partition.
///
/// When `context`'s memory pool can give every partition of `input` a sort of
/// its own (see [`max_sort_partitions`]), each partition is sorted by its own
/// spilling `SortExec` and a `SortPreservingMergeExec` combines them, under a
/// bounded pool in memory reserved before the sorts start
/// ([`ReservedMergeExec`]). The merge
/// polls each input partition from its own task, so everything below it — each
/// sort, and whatever `input` computes per partition — runs concurrently, not
/// on the one task that drains the result. Otherwise the partitions are
/// coalesced into one spilling `SortExec`, the plan a single sort always used.
///
/// It is all partitions or one, never a subset: sorts sharing a pool too small
/// for them fail ("Not enough memory to continue external sort") where one
/// sort spills and finishes, and re-partitioning the input down to fewer sorts
/// with a round-robin `RepartitionExec` can deadlock a spilling sort under
/// memory pressure.
///
/// Partitions `input` already delivers in this order (its advertised ordering
/// satisfies the sort) are merged without being sorted again. The order equals
/// a single sort of all of `input`'s rows; only the relative order of rows with
/// equal keys may differ.
///
/// `sort_columns` follows [`sort_stream`]: an empty list, or one that does not
/// resolve against `input`'s schema (logged), returns `input` unchanged, with
/// its partitions still apart.
///
/// # Errors
///
/// Returns an error if the ordering or the repartitioning cannot be built.
pub fn sort_plan(
    input: Arc<dyn ExecutionPlan>,
    sort_columns: &[String],
    context: &TaskContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(ordering) = build_lex_ordering(&input.schema(), sort_columns) else {
        return Ok(input);
    };
    sort_plan_by(input, ordering, context)
}

/// [`sort_plan`] by an `ordering` the caller built, so its columns are resolved
/// by schema index rather than by name.
///
/// # Errors
///
/// Returns an error if the repartitioning cannot be built.
pub fn sort_plan_by(
    input: Arc<dyn ExecutionPlan>,
    ordering: LexOrdering,
    context: &TaskContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let already_ordered = input
        .properties()
        .equivalence_properties()
        .ordering_satisfy(ordering.clone())?;
    let partitions = input.properties().output_partitioning().partition_count();
    if partitions == 0 {
        // No partitions, no rows: nothing to order, and a sort would execute a
        // partition the input does not have.
        return Ok(input);
    }
    let sorted: Arc<dyn ExecutionPlan> = if already_ordered {
        input
    } else if partitions > 1 && partitions <= max_sort_partitions(context) {
        tracing::debug!(
            partitions,
            "Sorting data by {ordering} using a DataFusion SortExec per partition and SortPreservingMergeExec"
        );
        Arc::new(SortExec::new(ordering.clone(), input).with_preserve_partitioning(true))
    } else {
        tracing::debug!(
            partitions,
            "Sorting data by {ordering} using one DataFusion SortExec"
        );
        let input: Arc<dyn ExecutionPlan> = if partitions > 1 {
            Arc::new(CoalescePartitionsExec::new(input))
        } else {
            input
        };
        Arc::new(SortExec::new(ordering.clone(), input))
    };
    if sorted.properties().output_partitioning().partition_count() <= 1 {
        return Ok(sorted);
    }
    if !already_ordered && matches!(context.memory_pool().memory_limit(), MemoryLimit::Finite(_)) {
        return Ok(Arc::new(ReservedMergeExec::new(ordering, sorted)));
    }
    Ok(Arc::new(SortPreservingMergeExec::new(ordering, sorted)))
}

/// Working memory [`sort_plan`] budgets for each partition it sorts, on top
/// of that partition's `sort_spill_reservation_bytes`.
///
/// A spilling `SortExec` must buffer at least one batch before it can spill,
/// and it fails ("Not enough memory to continue external sort") rather than
/// spilling when its pool refuses it while it holds nothing. Sorts sharing one
/// greedy pool with the scan feeding them can each be left holding nothing, so
/// each is budgeted room for several wide batches (a batch of wide rows runs
/// past 10 MiB).
pub const SORT_PARTITION_WORKING_BYTES: usize = 128 * 1024 * 1024;

/// The most partitions [`sort_plan`] sorts separately under `context`: as many
/// as half of what a bounded memory pool has free gives each its
/// `sort_spill_reservation_bytes` plus [`SORT_PARTITION_WORKING_BYTES`], and at
/// least one. The other half is left to the scan and the merge. An unbounded
/// pool imposes no cap. An input with more partitions than this is sorted as
/// one.
///
/// Free, not total: another consumer already holding the pool — a concurrent
/// rewrite of another table sharing a carved compaction pool, say — leaves
/// less for these sorts, and planning a full set of them anyway is how they
/// would run each other out of memory. Consumers that start after planning are
/// not seen; a sort they starve fails with `DataFusion`'s external-sort error,
/// as a lone sort starved by them would.
#[must_use]
pub fn max_sort_partitions(context: &TaskContext) -> usize {
    sort_partitions_beside(context, 0)
}

/// [`max_sort_partitions`], counting `own` bytes the sorts' own merge already
/// holds in the pool as free.
fn sort_partitions_beside(context: &TaskContext, own: usize) -> usize {
    let per_sort = context
        .session_config()
        .options()
        .execution
        .sort_spill_reservation_bytes
        .saturating_add(SORT_PARTITION_WORKING_BYTES);
    let pool = context.memory_pool();
    match pool.memory_limit() {
        MemoryLimit::Finite(limit) => {
            let held = pool.reserved().saturating_sub(own);
            (limit.saturating_sub(held) / 2 / per_sort).max(1)
        }
        MemoryLimit::Infinite | MemoryLimit::Unknown => usize::MAX,
    }
}

/// Working memory a merge of sorted runs budgets for each run: the batch its
/// scan holds and the batch the merge holds from it, neither of which can spill.
/// A batch of wide rows runs to a few MiB.
pub const MERGE_RUN_WORKING_BYTES: usize = 8 * 1024 * 1024;

/// The most sorted runs one `SortPreservingMergeExec` may merge under `pool`: as
/// many as half of what a bounded pool has free gives each
/// [`MERGE_RUN_WORKING_BYTES`], and at least one. A merge reads every run at
/// once and cannot spill, so more runs than this fail the merge where one
/// spilling sort of the same rows finishes. An unbounded pool imposes no cap.
#[must_use]
pub fn max_merge_runs(pool: &dyn datafusion::execution::memory_pool::MemoryPool) -> usize {
    match pool.memory_limit() {
        MemoryLimit::Finite(limit) => {
            (limit.saturating_sub(pool.reserved()) / 2 / MERGE_RUN_WORKING_BYTES).max(1)
        }
        MemoryLimit::Infinite | MemoryLimit::Unknown => usize::MAX,
    }
}

/// Working memory a write reserves for its sort, on top of the session's
/// `sort_spill_reservation_bytes`: room for a few wide batches, since a
/// spilling sort must buffer a batch before it can spill one. A write's rows
/// past this spill to disk; a batch wider than this still sorts, past the
/// reservation (see [`ReservedSort`]).
pub const WRITE_SORT_WORKING_BYTES: usize = 32 * 1024 * 1024;

/// The memory a write's [`sort_stream`] reserves under `context`: the
/// session's `sort_spill_reservation_bytes` plus [`WRITE_SORT_WORKING_BYTES`].
#[must_use]
pub fn write_sort_bytes(context: &TaskContext) -> usize {
    context
        .session_config()
        .options()
        .execution
        .sort_spill_reservation_bytes
        .saturating_add(WRITE_SORT_WORKING_BYTES)
}

/// The most a write's sort reserves for its measured input, on top of
/// [`write_sort_bytes`] (see [`write_sort_bytes_for`]): room to keep an input
/// of half this in memory. A larger input reserves [`write_sort_bytes`] and
/// spills past it.
pub const MAX_MEASURED_WRITE_SORT_BYTES: u64 = 512 * 1024 * 1024;

/// Whether [`write_sort_bytes_for`] reserves room to sort all of a measured
/// input of `input_bytes` in memory.
#[must_use]
pub fn write_sort_fits_in_memory(input_bytes: u64) -> bool {
    input_bytes.saturating_mul(2) <= MAX_MEASURED_WRITE_SORT_BYTES
}

/// The memory a write's sort reserves when its input is known to hold
/// `input_bytes` in memory: [`write_sort_bytes`] plus twice the input, since
/// the sort charges each batch it buffers at its size plus its sliced size
/// (`DataFusion`'s `get_reserved_bytes_for_record_batch`), so the sort keeps
/// all of it in memory instead of spilling it. An input past half of
/// [`MAX_MEASURED_WRITE_SORT_BYTES`], or of unknown size (`None`), reserves
/// [`write_sort_bytes`].
#[must_use]
pub fn write_sort_bytes_for(context: &TaskContext, input_bytes: Option<u64>) -> usize {
    let input = input_bytes
        .filter(|bytes| write_sort_fits_in_memory(*bytes))
        .map(|bytes| bytes.saturating_mul(2))
        .map_or(0, |bytes| usize::try_from(bytes).unwrap_or(0));
    write_sort_bytes(context).saturating_add(input)
}

/// How many of its widest input batch a sort needs to hold at once to make
/// progress: the batch and its sorted copy while sorting it, then the heads of
/// two runs while merging.
pub const SORT_PROGRESS_BATCHES: usize = 4;

/// A memory pool with a guaranteed floor reserved from a parent pool when the
/// pool is made, a ceiling it may grow to past that floor, and all of it
/// returned to the parent when the pool is dropped.
///
/// An operation run in it cannot be starved by the parent's other consumers
/// below the floor once it starts. Between the floor and the ceiling it takes
/// what it needs from the parent — the parent's free memory when there is
/// some, and otherwise past the parent's limit, charged all the same. Past the
/// ceiling, a reservation that already holds memory is refused, so a spilling
/// operator spills and a merge reads fewer runs at once; a reservation that
/// holds nothing is charged anyway, since it has nothing to spill and refusing
/// it could only fail the operation. The ceiling starts at the floor and is
/// raised by [`Self::raise_ceiling`]; a sort raises it to what its widest
/// batch needs (see [`ReservedSort`]). The ceiling is therefore not a cap on
/// what the pool's consumers hold in total: what bounds a sort is its
/// operators, each of which grows a reservation it already holds and so meets
/// the ceiling. What goes past the parent's limit is memory the operation has
/// allocated or is about to, so it is charged rather than hidden.
///
/// When the parent lacks the floor, making the pool fails before the operation
/// consumes anything, so the caller can fall back to a plan that needs less.
#[derive(Debug)]
pub struct ReservedMemoryPool {
    floor: usize,
    state: Mutex<ReservedState>,
}

#[derive(Debug)]
struct ReservedState {
    /// What the pool's own consumers hold.
    used: usize,
    /// Past this, a reservation already holding memory is refused: at least
    /// the floor. It is not a cap on the pool's total, since a reservation
    /// holding nothing is charged past it.
    ceiling: usize,
    /// The bytes held in the parent pool: the floor, or `used` past it.
    held: datafusion::execution::memory_pool::MemoryReservation,
    /// Holds the bytes past the floor instead of `held`, and only what the
    /// parent grants, whatever the ceiling. For an operation that cannot spill,
    /// so the parent does not count them as spillable.
    unspillable_excess: Option<datafusion::execution::memory_pool::MemoryReservation>,
}

impl ReservedState {
    /// Return to the parent what `used` no longer needs above the floor.
    fn release_excess(&mut self, floor: usize) {
        if let Some(excess) = &self.unspillable_excess {
            let keep = self.used.saturating_sub(floor);
            excess.shrink(excess.size().saturating_sub(keep));
            return;
        }
        let keep = self.used.max(floor);
        if self.held.size() > keep {
            self.held.shrink(self.held.size() - keep);
        }
    }
}

impl ReservedMemoryPool {
    /// Reserve a floor of `bytes` from `parent` under the consumer name `name`.
    ///
    /// # Errors
    ///
    /// Returns `DataFusionError::ResourcesExhausted` when `parent` cannot grant
    /// `bytes`.
    pub fn try_new(
        parent: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        name: impl Into<String>,
        bytes: usize,
    ) -> Result<Self> {
        // Spillable: what runs in the pool spills when it runs out, so the
        // parent may hold it to its spillable share, keeping its headroom for
        // consumers that cannot spill.
        let held = datafusion::execution::memory_pool::MemoryConsumer::new(name)
            .with_can_spill(true)
            .register(parent);
        held.try_grow(bytes)?;
        Ok(Self {
            floor: bytes,
            state: Mutex::new(ReservedState {
                used: 0,
                ceiling: bytes,
                held,
                unspillable_excess: None,
            }),
        })
    }

    /// [`Self::try_new`] for an operation that cannot spill: past the floor it
    /// takes only what `parent` grants, so it never takes `parent` past its limit.
    /// The floor still comes from `parent`'s spillable share: it is taken before
    /// it is needed, so it must not use up the headroom of consumers that need
    /// memory now.
    ///
    /// # Errors
    ///
    /// As [`Self::try_new`].
    pub(crate) fn try_new_within_parent(
        parent: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
        name: &str,
        bytes: usize,
    ) -> Result<Self> {
        let pool = Self::try_new(parent, name, bytes)?;
        pool.state.lock().unspillable_excess =
            Some(datafusion::execution::memory_pool::MemoryConsumer::new(name).register(parent));
        Ok(pool)
    }

    /// Let the pool's consumers hold up to `bytes`, if that is more than they
    /// may already.
    pub fn raise_ceiling(&self, bytes: usize) {
        let mut state = self.state.lock();
        state.ceiling = state.ceiling.max(bytes);
    }
}

impl fmt::Display for ReservedMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock();
        write!(
            f,
            "reserved(used: {}, floor: {}, ceiling: {}, held: {})",
            datafusion::execution::memory_pool::human_readable_size(state.used),
            datafusion::execution::memory_pool::human_readable_size(self.floor),
            datafusion::execution::memory_pool::human_readable_size(state.ceiling),
            datafusion::execution::memory_pool::human_readable_size(
                state.held.size()
                    + state.unspillable_excess.as_ref().map_or(
                        0,
                        datafusion::execution::memory_pool::MemoryReservation::size
                    )
            ),
        )
    }
}

impl datafusion::execution::memory_pool::MemoryPool for ReservedMemoryPool {
    fn name(&self) -> &'static str {
        "reserved"
    }

    fn grow(
        &self,
        _reservation: &datafusion::execution::memory_pool::MemoryReservation,
        additional: usize,
    ) {
        let mut state = self.state.lock();
        state.used = state.used.saturating_add(additional);
        if let Some(excess) = &state.unspillable_excess {
            let past_floor = state.used.saturating_sub(self.floor);
            excess.grow(past_floor.saturating_sub(excess.size()));
            return;
        }
        if state.used > state.held.size() {
            let extra = state.used - state.held.size();
            state.held.grow(extra);
        }
    }

    fn shrink(
        &self,
        _reservation: &datafusion::execution::memory_pool::MemoryReservation,
        shrink: usize,
    ) {
        let mut state = self.state.lock();
        state.used = state.used.saturating_sub(shrink);
        state.release_excess(self.floor);
    }

    /// The bytes only change their owner, and this pool counts them together. The
    /// default grows `to` before it shrinks `from`, and can charge the parent twice.
    fn transfer(
        &self,
        _from: &datafusion::execution::memory_pool::MemoryReservation,
        _to: &datafusion::execution::memory_pool::MemoryReservation,
        _bytes: usize,
    ) {
    }

    fn try_grow(
        &self,
        reservation: &datafusion::execution::memory_pool::MemoryReservation,
        additional: usize,
    ) -> Result<()> {
        let mut state = self.state.lock();
        let used = state.used.saturating_add(additional);
        if let Some(excess) = &state.unspillable_excess {
            let extra = used
                .saturating_sub(self.floor)
                .saturating_sub(excess.size());
            // A parent past its limit refuses even a request for nothing.
            if extra > 0 {
                excess.try_grow(extra)?;
            }
            state.used = used;
            return Ok(());
        }
        if used > state.ceiling && reservation.size() > 0 {
            let available = state.ceiling.saturating_sub(state.used);
            drop(state);
            return Err(DataFusionError::ResourcesExhausted(format!(
                "Failed to allocate additional {} for {} with {} already allocated for this reservation - {} remain available for the total memory pool: {self}",
                datafusion::execution::memory_pool::human_readable_size(additional),
                reservation.consumer().name(),
                datafusion::execution::memory_pool::human_readable_size(reservation.size()),
                datafusion::execution::memory_pool::human_readable_size(available),
            )));
        }
        if used > state.held.size() {
            let extra = used - state.held.size();
            // The operation needs these bytes to make progress; when the
            // parent cannot grant them, charge them anyway.
            if state.held.try_grow(extra).is_err() {
                state.held.grow(extra);
            }
        }
        state.used = used;
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.state.lock().used
    }

    /// The floor: what the pool guarantees, not what it may grow to.
    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.floor)
    }
}

/// `context` with `pool` as its memory pool.
pub(crate) fn context_with_pool(
    context: &TaskContext,
    pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
) -> Result<Arc<TaskContext>> {
    let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::from_runtime_env(
        &context.runtime_env(),
    )
    .with_memory_pool(pool)
    .build_arc()?;
    Ok(Arc::new(TaskContext::new(
        context.task_id(),
        context.session_id(),
        context.session_config().clone(),
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        runtime,
    )))
}

/// Merges the partitions its input sorts separately, in memory reserved before
/// any of them starts: [`MERGE_RUN_WORKING_BYTES`] for each.
///
/// The merge cannot spill and needs little memory, but only once the sorts have
/// read their input. By then other consumers of a shared pool can hold all of
/// it, and a merge refused a few megabytes wastes the work of every sort. Past
/// the reservation, the merge takes what the pool has free.
///
/// If the pool has filled since planning, so that [`max_sort_partitions`] no
/// longer allows a sort for each partition, the input is sorted as one.
#[derive(Debug)]
struct ReservedMergeExec {
    merge: SortPreservingMergeExec,
}

impl ReservedMergeExec {
    fn new(ordering: LexOrdering, sorted: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            merge: SortPreservingMergeExec::new(ordering, sorted),
        }
    }

    fn reserve(&self, context: &TaskContext) -> Option<ReservedMemoryPool> {
        let partitions = self
            .merge
            .input()
            .properties()
            .output_partitioning()
            .partition_count();
        if partitions > max_sort_partitions(context) {
            return None;
        }
        let floor = partitions.saturating_mul(MERGE_RUN_WORKING_BYTES);
        let pool =
            ReservedMemoryPool::try_new_within_parent(context.memory_pool(), "SortMerge", floor)
                .ok()?;
        // Again, now that the memory is held: another rewrite may have taken some.
        (partitions <= sort_partitions_beside(context, floor)).then_some(pool)
    }
}

impl DisplayAs for ReservedMergeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ReservedMergeExec: [{}]", self.merge.expr())
    }
}

impl ExecutionPlan for ReservedMergeExec {
    fn name(&self) -> &'static str {
        "ReservedMergeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.merge.properties()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.merge.input_distribution_requirements()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.merge.required_input_ordering()
    }

    /// False though it does: the optimizer would push a finer sort above this
    /// plan below it, and the merge would then order rows by its own keys only.
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.merge.benefits_from_input_partitioning()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.merge.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.merge.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [sorted]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|_| {
            DataFusionError::Internal("ReservedMergeExec takes one child".to_string())
        })?;
        Ok(Arc::new(Self::new(self.merge.expr().clone(), sorted)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (ordering, sorted) = (self.merge.expr(), self.merge.input());
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ReservedMergeExec has one partition, not {partition}"
            )));
        }
        if sorted.properties().output_partitioning().partition_count() == 1 {
            return sorted.execute(0, context);
        }
        let Some(pool) = self.reserve(&context) else {
            tracing::debug!("Sorting data by {ordering} using one DataFusion SortExec instead");
            let input = sorted
                .downcast_ref::<SortExec>()
                .filter(|sort| sort.fetch().is_none())
                .map_or(sorted, SortExec::input);
            let input = Arc::new(CoalescePartitionsExec::new(Arc::clone(input)));
            return SortExec::new(ordering.clone(), input).execute(0, context);
        };
        // Only the merge runs in the reserved pool: the sorts keep the context's.
        let runs = (0..sorted.properties().output_partitioning().partition_count())
            .map(|run| Ok(stream_plan(sorted.execute(run, Arc::clone(&context))?)))
            .collect::<Result<Vec<_>>>()?;
        SortPreservingMergeExec::new(ordering.clone(), UnionExec::try_new(runs)?)
            .execute(0, context_with_pool(&context, Arc::new(pool))?)
    }
}

/// A sort with its memory reserved before it reads a row: a floor from the
/// context's pool, so nothing else in that pool can starve it partway through,
/// and a ceiling raised to what each input batch needs to make progress
/// (see [`ReservedMemoryPool`]). Past the floor it spills, except to take a
/// batch, or a merge's rows, wider than the floor.
#[derive(Debug)]
pub struct ReservedSort {
    context: Arc<TaskContext>,
    /// `None` when the context's pool is unbounded: nothing to reserve from,
    /// and nothing to protect.
    pool: Option<Arc<ReservedMemoryPool>>,
}

impl ReservedSort {
    /// Reserve a floor of `bytes` from `context`'s pool under the consumer name
    /// `name`.
    ///
    /// # Errors
    ///
    /// Returns `DataFusionError::ResourcesExhausted` when `context`'s pool
    /// cannot grant `bytes`, and any error building the runtime environment.
    pub fn try_new(
        context: &Arc<TaskContext>,
        name: impl Into<String>,
        bytes: usize,
    ) -> Result<Self> {
        let parent = context.memory_pool();
        if !matches!(parent.memory_limit(), MemoryLimit::Finite(_)) {
            return Ok(Self {
                context: Arc::clone(context),
                pool: None,
            });
        }
        let pool = Arc::new(ReservedMemoryPool::try_new(parent, name, bytes)?);
        Ok(Self {
            context: context_with_pool(context, Arc::clone(&pool) as _)?,
            pool: Some(pool),
        })
    }

    /// [`sort_stream`] `stream` by `sort_columns` in the reserved memory.
    ///
    /// # Errors
    ///
    /// Returns an error if the sort cannot be planned.
    pub fn sort_stream(
        self,
        stream: SendableRecordBatchStream,
        sort_columns: &[String],
    ) -> Result<SendableRecordBatchStream> {
        let (stream, context) = self.watch(stream);
        sort_stream(stream, sort_columns, &context)
    }

    /// [`sort_stream_by`] `stream` by `ordering` in the reserved memory.
    ///
    /// # Errors
    ///
    /// Returns an error if the sort cannot be planned.
    pub fn sort_stream_by(
        self,
        stream: SendableRecordBatchStream,
        ordering: LexOrdering,
    ) -> Result<SendableRecordBatchStream> {
        let (stream, context) = self.watch(stream);
        sort_stream_by(stream, ordering, &context)
    }

    /// `stream`, raising the ceiling for each batch before a sort reads it, and
    /// the context to sort it in.
    fn watch(
        self,
        stream: SendableRecordBatchStream,
    ) -> (SendableRecordBatchStream, Arc<TaskContext>) {
        use futures::StreamExt;
        let Some(pool) = self.pool else {
            return (stream, self.context);
        };
        let merge_bytes = self
            .context
            .session_config()
            .options()
            .execution
            .sort_spill_reservation_bytes;
        let schema = stream.schema();
        let watched = stream.map(move |batch| {
            let batch = batch?;
            let width = datafusion::physical_plan::spill::get_record_batch_memory_size(&batch);
            pool.raise_ceiling(
                width
                    .saturating_mul(SORT_PROGRESS_BATCHES)
                    .saturating_add(merge_bytes),
            );
            Ok(batch)
        });
        (
            Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, watched),
            ),
            self.context,
        )
    }
}

/// The `LexOrdering` for `sort_columns` over `schema`, or `None` when the list
/// is empty or — after a warning — an entry is malformed or names a column
/// `schema` lacks.
pub fn build_lex_ordering(schema: &SchemaRef, sort_columns: &[String]) -> Option<LexOrdering> {
    // Build sort expressions from configured sort_columns
    let mut sort_exprs = Vec::with_capacity(sort_columns.len());
    for entry in sort_columns {
        // An entry that matches a column name exactly sorts ascending, NULLs
        // last — the historical behavior, preserved first so a column whose name
        // happens to contain whitespace or a direction keyword keeps working.
        let (col_name, options) = if schema.index_of(entry.trim()).is_ok() {
            (
                entry.trim(),
                arrow::compute::SortOptions {
                    descending: false,
                    nulls_first: false,
                },
            )
        } else if let Some(parsed) = parse_sort_entry(entry) {
            (parsed.0, parsed.1)
        } else {
            tracing::warn!(
                "Invalid sort column specification '{}', expected 'column [ASC|DESC] [NULLS FIRST|LAST]'. Skipping sort.",
                entry
            );
            return None;
        };

        // Validate column exists in schema and get its index
        let Ok(column_index) = schema.index_of(col_name) else {
            tracing::warn!(
                "Sort column '{}' not found in schema. Skipping sort.",
                col_name
            );
            return None;
        };

        sort_exprs.push(PhysicalSortExpr {
            expr: Arc::new(Column::new(col_name, column_index)),
            options,
        });
    }

    // Empty only for an empty list, which means "do not sort".
    LexOrdering::new(sort_exprs)
}

/// Parse one sort specification of the form
/// `column [ASC|DESC] [NULLS FIRST|LAST]` (case-insensitive) into the column
/// name and its Arrow [`SortOptions`](arrow::compute::SortOptions). When the
/// NULLS placement is omitted, it follows the SQL/Postgres `ORDER BY` default:
/// NULLs first for `DESC`, NULLs last for `ASC`. Returns `None` for an entry
/// that does not match the grammar (the caller decides how to degrade).
///
/// PUBLIC because any code that advertises a scan `output_ordering` derived from
/// these same sort columns (e.g. Cayenne's sorted-compaction ordering) MUST build
/// its `SortOptions` from THIS parser, so the advertised direction/nulls placement
/// is byte-identical to what `sort_stream` physically wrote. Re-deriving the
/// options separately risks a mismatch (advertise ASC while the file is DESC),
/// which would make sort-elimination / merge-join produce WRONG results.
#[must_use]
pub fn parse_sort_entry(entry: &str) -> Option<(&str, arrow::compute::SortOptions)> {
    let tokens: Vec<&str> = entry.split_whitespace().collect();
    let (&column, modifiers) = tokens.split_first()?;

    let mut descending = false;
    let mut nulls_first: Option<bool> = None;
    let mut rest = modifiers;
    if let Some((&dir, after_dir)) = rest.split_first() {
        if dir.eq_ignore_ascii_case("ASC") {
            rest = after_dir;
        } else if dir.eq_ignore_ascii_case("DESC") {
            descending = true;
            rest = after_dir;
        }
    }
    match rest {
        [] => {}
        [nulls, placement]
            if nulls.eq_ignore_ascii_case("NULLS")
                && (placement.eq_ignore_ascii_case("FIRST")
                    || placement.eq_ignore_ascii_case("LAST")) =>
        {
            nulls_first = Some(placement.eq_ignore_ascii_case("FIRST"));
        }
        _ => return None,
    }

    Some((
        column,
        arrow::compute::SortOptions {
            descending,
            // SQL/Postgres ORDER BY default: DESC puts NULLs first, ASC last.
            nulls_first: nulls_first.unwrap_or(descending),
        },
    ))
}

/// Streaming execution plan that forwards an existing `RecordBatchStream`.
///
/// This is a simple wrapper that allows integrating an existing stream
/// into `DataFusion`'s `ExecutionPlan` framework for operations like sorting.
struct StreamingExec {
    stream: Mutex<Option<SendableRecordBatchStream>>,
    properties: Arc<PlanProperties>,
}

impl StreamingExec {
    fn new(schema: &SchemaRef, stream: SendableRecordBatchStream) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            stream: Mutex::new(Some(stream)),
            properties: Arc::new(properties),
        }
    }
}

impl StreamingExec {
    /// Statistics are never known for a forwarded stream; validates `partition` like
    /// `DataFusion`'s default implementation does.
    fn unknown_statistics(
        &self,
        partition: Option<usize>,
    ) -> Result<Arc<datafusion::common::Statistics>> {
        if let Some(idx) = partition {
            let partition_count = self.properties.output_partitioning().partition_count();
            if idx >= partition_count {
                return Err(DataFusionError::Internal(format!(
                    "Invalid partition index: {idx}, the partition count is {partition_count}"
                )));
            }
        }
        Ok(Arc::new(datafusion::common::Statistics::new_unknown(
            &self.schema(),
        )))
    }
}

impl fmt::Debug for StreamingExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamingExec").finish()
    }
}

impl DisplayAs for StreamingExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StreamingExec")
    }
}

#[deny(clippy::missing_trait_methods)]
impl ExecutionPlan for StreamingExec {
    /// Not serializable: the plan wraps a live stream that exists only in this process.
    fn try_to_proto(
        &self,
        _ctx: &datafusion::physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> datafusion::common::Result<Option<datafusion_proto::protobuf::PhysicalPlanNode>> {
        Ok(None)
    }

    fn with_preserve_order(&self, _preserve_order: bool) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn name(&self) -> &'static str {
        "StreamingExec"
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        None
    }

    fn static_name() -> &'static str
    where
        Self: Sized,
    {
        "StreamingExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(self.properties().eq_properties.schema())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
        check_default_invariants(self, check)
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution; self.children().len()]
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![
            Distribution::UnspecifiedDistribution;
            self.children().len()
        ])
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![None; self.children().len()]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false; self.children().len()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.input_distribution_requirements()
            .per_child_distributions()
            .map(|dist| !matches!(dist, Distribution::SinglePartition))
            .collect()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // A leaf: there are no children to replace and no per-execution state to reset.
        Ok(self)
    }

    fn repartitioned(
        &self,
        _target_partitions: usize,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut guard = self.stream.try_lock().ok_or_else(|| {
            DataFusionError::Execution("Failed to acquire stream lock".to_string())
        })?;

        let stream = guard
            .take()
            .ok_or_else(|| DataFusionError::Execution("Stream already consumed".to_string()))?;

        Ok(stream)
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        None
    }

    fn partition_statistics(
        &self,
        partition: Option<usize>,
    ) -> Result<Arc<datafusion::common::Statistics>> {
        self.unknown_statistics(partition)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<datafusion::common::Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<datafusion::common::Statistics>> {
        self.unknown_statistics(args.partition())
    }

    fn child_stats_requests(&self, _partition: Option<usize>) -> Vec<ChildStats> {
        self.children().iter().map(|_| ChildStats::Skip).collect()
    }

    fn supports_limit_pushdown(&self) -> bool {
        false
    }

    fn limit_behavior(&self) -> LimitBehavior {
        LimitBehavior::Stops
    }

    fn with_fetch(&self, _limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn fetch(&self) -> Option<usize> {
        None
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Unknown
    }

    fn try_swapping_with_projection(
        &self,
        _projection: &datafusion::physical_plan::projection::ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<datafusion::physical_plan::filter_pushdown::FilterDescription> {
        Ok(
            datafusion::physical_plan::filter_pushdown::FilterDescription::all_unsupported(
                &parent_filters,
                &self.children(),
            ),
        )
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase,
        child_pushdown_result: datafusion::physical_plan::filter_pushdown::ChildPushdownResult,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<
        datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation<
            Arc<dyn ExecutionPlan>,
        >,
    > {
        Ok(
            datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation::if_all(
                child_pushdown_result,
            ),
        )
    }

    fn with_new_state(&self, _state: Arc<dyn Any + Send + Sync>) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn try_pushdown_sort(
        &self,
        _order: &[PhysicalSortExpr],
    ) -> Result<
        datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult<Arc<dyn ExecutionPlan>>,
    > {
        Ok(datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult::Unsupported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::stream;

    fn create_test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Int32, false),
        ]))
    }

    fn create_test_batch(ids: Vec<i32>, names: Vec<&str>, values: Vec<i32>) -> RecordBatch {
        let schema = create_test_schema();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .expect("create batch")
    }

    fn create_task_context() -> Arc<TaskContext> {
        Arc::new(TaskContext::default())
    }

    /// A measured input adds twice its size to the base reservation while
    /// that fits [`MAX_MEASURED_WRITE_SORT_BYTES`]; a larger or unmeasured one
    /// reserves the base, since part of the input would spill either way.
    #[test]
    fn a_measured_write_sort_reserves_twice_its_input_up_to_the_cap() {
        let context = create_task_context();
        let base = write_sort_bytes(&context);
        let cap = usize::try_from(MAX_MEASURED_WRITE_SORT_BYTES).expect("cap fits usize");
        let half = MAX_MEASURED_WRITE_SORT_BYTES / 2;
        assert_eq!(write_sort_bytes_for(&context, None), base);
        assert_eq!(write_sort_bytes_for(&context, Some(0)), base);
        assert_eq!(write_sort_bytes_for(&context, Some(1)), base + 2);
        assert_eq!(write_sort_bytes_for(&context, Some(half)), base + cap);
        assert_eq!(write_sort_bytes_for(&context, Some(half + 1)), base);
        assert_eq!(write_sort_bytes_for(&context, Some(u64::MAX)), base);
    }

    #[tokio::test]
    async fn test_sort_stream_single_column() {
        let schema = create_test_schema();

        // Create unsorted data
        let batch = create_test_batch(
            vec![3, 1, 4, 2],
            vec!["c", "a", "d", "b"],
            vec![30, 10, 40, 20],
        );

        let stream =
            RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::iter(vec![Ok(batch)]));

        let context = create_task_context();
        let sorted = sort_stream(Box::pin(stream), &["id".to_string()], &context)
            .expect("sort should succeed");

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(sorted)
            .await
            .expect("collect batches");

        assert_eq!(batches.len(), 1);
        let batch = &batches[0];

        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("ids column");

        assert_eq!(ids.values(), &[1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn test_sort_stream_multiple_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("category", DataType::Utf8, false),
            Field::new("value", DataType::Int32, false),
        ]));

        // Create data: same category should be sorted by value
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["B", "A", "B", "A"])),
                Arc::new(Int32Array::from(vec![2, 3, 1, 4])),
            ],
        )
        .expect("create batch");

        let stream =
            RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::iter(vec![Ok(batch)]));

        let context = create_task_context();
        let sorted = sort_stream(
            Box::pin(stream),
            &["category".to_string(), "value".to_string()],
            &context,
        )
        .expect("sort should succeed");

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(sorted)
            .await
            .expect("collect batches");

        assert_eq!(batches.len(), 1);
        let batch = &batches[0];

        let categories = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("category column");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("value column");

        // Expected: A,3 | A,4 | B,1 | B,2
        assert_eq!(categories.value(0), "A");
        assert_eq!(values.value(0), 3);
        assert_eq!(categories.value(1), "A");
        assert_eq!(values.value(1), 4);
        assert_eq!(categories.value(2), "B");
        assert_eq!(values.value(2), 1);
        assert_eq!(categories.value(3), "B");
        assert_eq!(values.value(3), 2);
    }

    #[tokio::test]
    async fn test_sort_stream_empty_columns_returns_original() {
        let schema = create_test_schema();
        let batch = create_test_batch(vec![3, 1, 2], vec!["c", "a", "b"], vec![30, 10, 20]);

        let stream = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::iter(vec![Ok(batch.clone())]),
        );

        let context = create_task_context();
        let result =
            sort_stream(Box::pin(stream), &[], &context).expect("should return original stream");

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(result)
            .await
            .expect("collect batches");

        assert_eq!(batches.len(), 1);
        // Data should be unchanged
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("ids");
        assert_eq!(ids.values(), &[3, 1, 2]);
    }

    #[tokio::test]
    async fn test_sort_stream_invalid_column_returns_original() {
        let schema = create_test_schema();
        let batch = create_test_batch(vec![3, 1, 2], vec!["c", "a", "b"], vec![30, 10, 20]);

        let stream = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::iter(vec![Ok(batch.clone())]),
        );

        let context = create_task_context();
        let result = sort_stream(
            Box::pin(stream),
            &["nonexistent_column".to_string()],
            &context,
        )
        .expect("should return original stream");

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(result)
            .await
            .expect("collect batches");

        assert_eq!(batches.len(), 1);
        // Data should be unchanged
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("ids");
        assert_eq!(ids.values(), &[3, 1, 2]);
    }

    #[tokio::test]
    async fn test_sort_stream_multiple_batches() {
        let schema = create_test_schema();

        let batch1 = create_test_batch(vec![3, 1], vec!["c", "a"], vec![30, 10]);
        let batch2 = create_test_batch(vec![4, 2], vec!["d", "b"], vec![40, 20]);

        let stream = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            stream::iter(vec![Ok(batch1), Ok(batch2)]),
        );

        let context = create_task_context();
        let sorted = sort_stream(Box::pin(stream), &["id".to_string()], &context)
            .expect("sort should succeed");

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(sorted)
            .await
            .expect("collect batches");

        // All data from both batches should be sorted together
        let mut all_ids = Vec::new();
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("ids");
            all_ids.extend_from_slice(ids.values());
        }

        assert_eq!(all_ids, vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn test_sort_stream_large_dataset() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]));

        // Create a large dataset (1000 rows) in reverse order
        let size = 1000;
        let ids: Vec<i32> = (0..size).rev().collect();
        let values: Vec<i32> = (0..size).rev().collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .expect("create batch");

        let stream =
            RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::iter(vec![Ok(batch)]));

        let context = create_task_context();
        let sorted = sort_stream(Box::pin(stream), &["id".to_string()], &context)
            .expect("sort should succeed");

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(sorted)
            .await
            .expect("collect batches");

        let mut all_ids = Vec::new();
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("ids");
            all_ids.extend_from_slice(ids.values());
        }

        // Should be sorted in ascending order
        let expected: Vec<i32> = (0..size).collect();
        assert_eq!(all_ids, expected);
    }

    #[test]
    fn test_parse_sort_entry_forms() {
        use arrow::compute::SortOptions;

        // Bare column: ascending, NULLs last.
        assert_eq!(
            parse_sort_entry("id"),
            Some((
                "id",
                SortOptions {
                    descending: false,
                    nulls_first: false
                }
            ))
        );
        // Direction only: DESC defaults to NULLs first (SQL ORDER BY convention).
        assert_eq!(
            parse_sort_entry("ts DESC"),
            Some((
                "ts",
                SortOptions {
                    descending: true,
                    nulls_first: true
                }
            ))
        );
        assert_eq!(
            parse_sort_entry("ts asc"),
            Some((
                "ts",
                SortOptions {
                    descending: false,
                    nulls_first: false
                }
            ))
        );
        // Explicit NULLS placement, with and without a direction.
        assert_eq!(
            parse_sort_entry("ts DESC NULLS LAST"),
            Some((
                "ts",
                SortOptions {
                    descending: true,
                    nulls_first: false
                }
            ))
        );
        assert_eq!(
            parse_sort_entry("ts nulls first"),
            Some((
                "ts",
                SortOptions {
                    descending: false,
                    nulls_first: true
                }
            ))
        );
        // Invalid trailing tokens are rejected.
        assert_eq!(parse_sort_entry("ts SIDEWAYS"), None);
        assert_eq!(parse_sort_entry("ts DESC NULLS"), None);
        assert_eq!(parse_sort_entry("ts DESC NULLS SOMETIMES"), None);
        assert_eq!(parse_sort_entry(""), None);
    }

    #[tokio::test]
    async fn test_sort_stream_with_direction_entries() {
        let schema = create_test_schema();
        let batch = create_test_batch(
            vec![3, 1, 4, 2],
            vec!["c", "a", "d", "b"],
            vec![30, 10, 40, 20],
        );

        let stream =
            RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::iter(vec![Ok(batch)]));

        let context = create_task_context();
        let sorted = sort_stream(
            Box::pin(stream),
            &["id DESC NULLS LAST".to_string()],
            &context,
        )
        .expect("sort should succeed");

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(sorted)
            .await
            .expect("collect batches");

        assert_eq!(batches.len(), 1);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("ids column");
        assert_eq!(ids.values(), &[4, 3, 2, 1]);
    }

    /// `batches` batches of 8,192 rows each, with ids out of order and a
    /// 100-byte payload per row.
    fn scrambled_batches(batches: i32) -> Vec<datafusion::error::Result<RecordBatch>> {
        const ROWS: i32 = 8_192;
        let total = batches * ROWS;
        let payload = "x".repeat(100);
        (0..batches)
            .map(|b| {
                let ids: Vec<i32> = (0..ROWS)
                    .map(|r| {
                        let scrambled =
                            (i64::from(b * ROWS + r) * 7_919).rem_euclid(i64::from(total));
                        i32::try_from(scrambled).expect("below total, an i32")
                    })
                    .collect();
                let names = vec![payload.as_str(); ids.len()];
                let values = ids.clone();
                Ok(create_test_batch(ids, names, values))
            })
            .collect()
    }

    fn task_context_with_pool(
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> Arc<TaskContext> {
        let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .expect("runtime");
        Arc::new(TaskContext::default().with_runtime(runtime))
    }

    /// Sort `batches` by id under `sort`, returning the ids in output order.
    async fn sorted_ids(
        sort: ReservedSort,
        batches: Vec<datafusion::error::Result<RecordBatch>>,
    ) -> datafusion::error::Result<Vec<i32>> {
        use futures::StreamExt;
        let input = RecordBatchStreamAdapter::new(create_test_schema(), stream::iter(batches));
        let mut sorted = sort.sort_stream(Box::pin(input), &["id".to_string()])?;
        let mut ids = Vec::new();
        while let Some(batch) = sorted.next().await {
            let batch = batch?;
            ids.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("ids column")
                    .values(),
            );
        }
        Ok(ids)
    }

    /// A write sort that reserved its memory finishes, in order and with every
    /// row, after the rest of the pool has been taken, by spilling within its
    /// reservation; the same sort on the bare pool fails. The reservation is
    /// returned when the sort is done.
    #[tokio::test]
    async fn a_reserved_write_sort_finishes_when_the_pool_is_otherwise_full() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
        use futures::StreamExt;

        const POOL: usize = 64 * 1024 * 1024;
        const BATCHES: i32 = 100; // about 90 MiB of rows, more than the reservation
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL));
        let context = task_context_with_pool(Arc::clone(&parent));
        let bytes = write_sort_bytes(&context);
        assert!(bytes < POOL, "the reservation must leave room for the hog");

        let sort = ReservedSort::try_new(&context, "WriteSort", bytes).expect("reserve");
        assert_eq!(parent.reserved(), bytes);
        // Concurrent queries take everything else.
        let hog = MemoryConsumer::new("Query").register(&parent);
        hog.try_grow(POOL - bytes).expect("hog takes the rest");

        // The input ids are a permutation of 0..rows, so sorted they are
        // exactly 0, 1, 2, ...: no row lost, duplicated or out of order.
        let ids = sorted_ids(sort, scrambled_batches(BATCHES))
            .await
            .expect("a reserved sort spills instead of failing");
        assert_eq!(ids, (0..BATCHES * 8_192).collect::<Vec<_>>());
        assert_eq!(
            parent.reserved(),
            POOL - bytes,
            "finishing the sort returns its reservation, and it never borrowed"
        );

        // The same sort on the bare pool the hog filled fails.
        let input = RecordBatchStreamAdapter::new(
            create_test_schema(),
            stream::iter(scrambled_batches(BATCHES)),
        );
        hog.try_grow(bytes).expect("hog takes the returned bytes");
        let mut unreserved =
            sort_stream(Box::pin(input), &["id".to_string()], &context).expect("plan the sort");
        let mut failure = None;
        while let Some(batch) = unreserved.next().await {
            if let Err(error) = batch {
                failure = Some(error);
                break;
            }
        }
        assert!(
            matches!(
                failure.as_ref().map(DataFusionError::find_root),
                Some(DataFusionError::ResourcesExhausted(_))
            ),
            "an unreserved sort in a full pool runs out of memory, got {failure:?}"
        );
    }

    /// A write sort whose batch is wider than its reservation still sorts it
    /// when the rest of the parent pool is taken, charging the parent past its
    /// limit for those rows, rather than failing a write the unsorted path would
    /// have finished. Everything is returned when the sort is done.
    #[tokio::test]
    async fn a_reserved_write_sort_takes_a_batch_wider_than_its_reservation() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

        const POOL: usize = 128 * 1024 * 1024;
        const ROWS: i32 = 8_192;
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL));
        let context = task_context_with_pool(Arc::clone(&parent));
        let bytes = write_sort_bytes(&context);

        // One 8,192-row batch of 4 KiB rows: 32 MiB of payload, which a sort
        // charges twice (the batch and its sorted copy).
        let payload = "x".repeat(4 * 1024);
        let ids: Vec<i32> = (0..ROWS).map(|r| (r * 7_919).rem_euclid(ROWS)).collect();
        let batch = create_test_batch(ids.clone(), vec![payload.as_str(); ids.len()], ids);
        assert!(
            batch.get_array_memory_size() > WRITE_SORT_WORKING_BYTES,
            "the batch must be wider than the reservation's working memory"
        );

        let sort = ReservedSort::try_new(&context, "WriteSort", bytes).expect("reserve");
        let hog = MemoryConsumer::new("Query").register(&parent);
        hog.try_grow(POOL - bytes).expect("hog takes the rest");
        let ids = sorted_ids(sort, vec![Ok(batch)])
            .await
            .expect("a wide batch sorts even when the parent is full");
        assert_eq!(ids, (0..ROWS).collect::<Vec<_>>());
        assert_eq!(
            parent.reserved(),
            POOL - bytes,
            "finishing the sort returns everything it held"
        );
    }

    /// Two runs of one wide row each merge, though the merge must hold both
    /// rows at once and they do not fit the reservation.
    #[tokio::test]
    async fn a_reserved_write_sort_merges_runs_of_rows_wider_than_its_reservation() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024 * 1024));
        let context = task_context_with_pool(Arc::clone(&parent));
        let bytes = write_sort_bytes(&context);
        let payload = "x".repeat(24 * 1024 * 1024);
        let batches = [1, 0]
            .into_iter()
            .map(|id| {
                Ok(create_test_batch(
                    vec![id],
                    vec![payload.as_str()],
                    vec![id],
                ))
            })
            .collect();

        let sort = ReservedSort::try_new(&context, "WriteSort", bytes).expect("reserve");
        let ids = sorted_ids(sort, batches)
            .await
            .expect("two wide runs merge when the parent has the memory");
        assert_eq!(ids, vec![0, 1]);
        assert_eq!(
            parent.reserved(),
            0,
            "finishing the sort returns everything"
        );
    }

    /// Sort `batches` by `keys` under a reservation from an otherwise empty
    /// 1 GiB pool, returning the sorted batches and what the pool holds after.
    async fn sort_reserved(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        keys: &[&str],
    ) -> datafusion::error::Result<(Vec<RecordBatch>, usize)> {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use futures::TryStreamExt;
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024 * 1024));
        let context = task_context_with_pool(Arc::clone(&parent));
        let sort = ReservedSort::try_new(&context, "WriteSort", write_sort_bytes(&context))?;
        let input =
            RecordBatchStreamAdapter::new(schema, stream::iter(batches.into_iter().map(Ok)));
        let keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
        let sorted: Vec<RecordBatch> = sort
            .sort_stream(Box::pin(input), &keys)?
            .try_collect()
            .await?;
        Ok((sorted, parent.reserved()))
    }

    fn int32_values(batch: &RecordBatch, column: usize) -> Vec<i32> {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("an Int32 column")
            .values()
            .to_vec()
    }

    /// A batch whose columns share one buffer is small in memory, but the sort
    /// charges a copy of every column, more than the reservation: the sorter,
    /// holding nothing yet, is charged rather than refused, and every row keeps
    /// its values.
    #[tokio::test]
    async fn a_reserved_write_sort_takes_a_batch_of_columns_sharing_a_buffer() {
        const ROWS: i32 = 1 << 20;
        const COLUMNS: usize = 32;
        let schema = Arc::new(Schema::new(
            (0..COLUMNS)
                .map(|c| Field::new(format!("c{c}"), DataType::Int32, false))
                .collect::<Vec<_>>(),
        ));
        let shared: arrow::array::ArrayRef =
            Arc::new(Int32Array::from_iter_values((0..ROWS).rev()));
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![shared; COLUMNS]).expect("batch");
        assert!(
            datafusion::physical_plan::spill::get_record_batch_memory_size(&batch)
                < WRITE_SORT_WORKING_BYTES,
            "the batch's buffers must fit the reservation"
        );

        let (sorted, held) = sort_reserved(schema, vec![batch], &["c0"])
            .await
            .expect("a batch of shared columns sorts");
        let mut next = 0;
        for batch in &sorted {
            let ids = int32_values(batch, 0);
            for column in 1..COLUMNS {
                assert_eq!(int32_values(batch, column), ids, "column c{column}");
            }
            for id in ids {
                assert_eq!(id, next);
                next += 1;
            }
        }
        assert_eq!(next, ROWS, "every row came out");
        assert_eq!(held, 0, "finishing the sort returns everything");
    }

    /// A sort hands its runs to their merge with `transfer`, which must not charge
    /// the parent for the same bytes twice.
    #[test]
    fn a_transfer_in_a_reserved_pool_takes_nothing_from_the_parent() {
        use datafusion::execution::memory_pool::{
            GreedyMemoryPool, MemoryConsumer, MemoryPool, PeakRecordingPool,
        };

        const MIB: usize = 1024 * 1024;
        let recorded = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(
            100 * MIB,
        ))));
        let parent: Arc<dyn MemoryPool> = Arc::clone(&recorded) as _;
        let pool: Arc<dyn MemoryPool> =
            Arc::new(ReservedMemoryPool::try_new(&parent, "WriteSort", 32 * MIB).expect("floor"));
        let run = MemoryConsumer::new("run").register(&pool);
        let merge = MemoryConsumer::new("merge").register(&pool);
        run.try_grow(30 * MIB).expect("within the floor");

        pool.transfer(&run, &merge, 8 * MIB);
        assert_eq!(pool.reserved(), 30 * MIB, "a transfer keeps the total");
        assert_eq!(recorded.max_reserved(), 32 * MIB, "only the floor is held");
    }

    /// A reserved pool holds its floor in the parent while idle; between the
    /// floor and its ceiling it takes from the parent, past the parent's limit
    /// when the parent is full; past the ceiling it refuses a reservation that
    /// holds memory but charges one that holds nothing; and it gives back what
    /// it took past the floor as soon as it shrinks.
    #[test]
    fn a_reserved_pool_grows_to_its_ceiling_and_gives_it_back() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

        const MIB: usize = 1024 * 1024;
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100 * MIB));
        let reserved =
            Arc::new(ReservedMemoryPool::try_new(&parent, "WriteSort", 10 * MIB).expect("floor"));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&reserved) as _;
        assert_eq!(parent.reserved(), 10 * MIB);

        let sorter = MemoryConsumer::new("ExternalSorter")
            .with_can_spill(true)
            .register(&pool);
        sorter.try_grow(8 * MIB).expect("within the floor");
        assert_eq!(
            parent.reserved(),
            10 * MIB,
            "within the floor takes nothing more"
        );
        let error = sorter
            .try_grow(30 * MIB)
            .expect_err("the ceiling starts at the floor");
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "got {error:?}"
        );
        assert_eq!((pool.reserved(), parent.reserved()), (8 * MIB, 10 * MIB));

        reserved.raise_ceiling(40 * MIB);
        reserved.raise_ceiling(20 * MIB); // never lowers it
        sorter
            .try_grow(30 * MIB)
            .expect("within the ceiling, from the parent");
        assert_eq!((pool.reserved(), parent.reserved()), (38 * MIB, 38 * MIB));

        let hog = MemoryConsumer::new("Query").register(&parent);
        hog.try_grow(62 * MIB).expect("hog takes the rest");
        let merge = MemoryConsumer::new("ExternalSorterMerge").register(&pool);
        merge
            .try_grow(2 * MIB)
            .expect("within the ceiling, though the parent is full");
        assert_eq!(
            (pool.reserved(), parent.reserved()),
            (40 * MIB, 102 * MIB),
            "charged to the parent past its limit"
        );
        let error = merge
            .try_grow(MIB)
            .expect_err("past the ceiling, a reservation holding memory is refused");
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "got {error:?}"
        );
        assert_eq!(parent.reserved(), 102 * MIB, "a refused grow takes nothing");
        // A reservation holding nothing has nothing to spill, so it is charged
        // past the ceiling too.
        let cursor = MemoryConsumer::new("RowCursor").register(&pool);
        cursor
            .try_grow(5 * MIB)
            .expect("an empty reservation is never refused");
        assert_eq!((pool.reserved(), parent.reserved()), (45 * MIB, 107 * MIB));

        sorter.shrink(35 * MIB);
        assert_eq!(
            (pool.reserved(), parent.reserved()),
            (10 * MIB, 72 * MIB),
            "shrinking gives back what it took and keeps the floor"
        );
        drop((sorter, merge, cursor));
        assert_eq!(parent.reserved(), 72 * MIB, "the live pool keeps its floor");
        drop((pool, reserved));
        assert_eq!(parent.reserved(), 62 * MIB, "dropping returns the floor");
    }

    /// Memory that a sort hands over to its merge is charged to the parent once.
    #[test]
    fn a_reserved_pool_charges_its_parent_once_for_a_transfer() {
        use datafusion::execution::memory_pool::{
            GreedyMemoryPool, MemoryConsumer, MemoryPool, PeakRecordingPool,
        };

        let recording = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(100))));
        let parent: Arc<dyn MemoryPool> = Arc::clone(&recording) as _;
        let pool: Arc<dyn MemoryPool> =
            Arc::new(ReservedMemoryPool::try_new(&parent, "WriteSort", 40).expect("floor"));
        let run = MemoryConsumer::new("run").register(&pool);
        let merge = MemoryConsumer::new("merge").register(&pool);
        run.try_grow(40).expect("the floor");

        pool.transfer(&run, &merge, 40);
        assert_eq!((pool.reserved(), recording.peak_reserved()), (40, 40));
    }

    /// One partition needs no merge: it is returned in the order it has, which
    /// can be by more columns than the merge's, also when the pool is full.
    #[tokio::test]
    async fn a_merge_of_one_partition_returns_it_as_it_is() {
        use arrow::array::Int64Array;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use futures::TryStreamExt;

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let column = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as _;
        let rows = vec![column(vec![0, 0, 0]), column(vec![3, 1, 2])];
        let batch = RecordBatch::try_new(Arc::clone(&schema), rows).expect("batch");
        let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[vec![batch]],
            Arc::clone(&schema),
            None,
        )
        .expect("source");
        let ordering = |columns: &[&str]| {
            let columns: Vec<String> = columns.iter().map(ToString::to_string).collect();
            build_lex_ordering(&schema, &columns).expect("ordering")
        };
        let finer = Arc::new(SortExec::new(ordering(&["k", "v"]), input));
        let plan = ReservedMergeExec::new(ordering(&["k"]), finer);

        // Room for the sort, not for a merge's reservation.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = context_with_pool(&TaskContext::default(), pool).expect("context");
        let mut config = context.session_config().clone();
        config.options_mut().execution.sort_spill_reservation_bytes = 0;
        let context = TaskContext::default()
            .with_session_config(config)
            .with_runtime(context.runtime_env());
        let stream = plan.execute(0, Arc::new(context)).expect("plan executes");
        let out: Vec<RecordBatch> = stream.try_collect().await.expect("stream succeeds");
        let values: Vec<i64> = out
            .iter()
            .filter_map(|b| b.column(1).as_any().downcast_ref::<Int64Array>())
            .flat_map(|v| v.values().to_vec())
            .collect();
        assert_eq!(values, [1, 2, 3]);
    }

    /// Sorting as one instead keeps a limit the separate sorts carry.
    #[tokio::test]
    async fn a_merge_that_sorts_as_one_keeps_its_sorts_limit() {
        use arrow::array::Int64Array;
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
        use futures::TryStreamExt;
        const POOL: usize = 1024 * 1024 * 1024;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = |keys: Vec<i64>| {
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(keys))])
                .expect("batch")
        };
        let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[vec![batch(vec![4, 1, 3])], vec![batch(vec![5, 2, 6])]],
            Arc::clone(&schema),
            None,
        )
        .expect("source");
        let ordering = build_lex_ordering(&schema, &["k".to_string()]).expect("ordering");
        for held_bytes in [0, POOL - 64 * 1024 * 1024] {
            let sorted = SortExec::new(ordering.clone(), Arc::clone(&input) as _)
                .with_preserve_partitioning(true)
                .with_fetch(Some(1));
            let plan = ReservedMergeExec::new(ordering.clone(), Arc::new(sorted));
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL));
            let context =
                context_with_pool(&TaskContext::default(), Arc::clone(&pool)).expect("context");
            let held = MemoryConsumer::new("held").register(&pool);
            held.try_grow(held_bytes).expect("room to hold");
            let stream = plan.execute(0, context).expect("plan executes");
            assert_eq!(
                pool.reserved() == held_bytes,
                held_bytes > 0,
                "which plan runs"
            );
            let out: Vec<RecordBatch> = stream.try_collect().await.expect("stream succeeds");
            let keys: Vec<i64> = out
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("i64")
                        .values()
                        .to_vec()
                })
                .collect();
            // The sorts share a filter, so the second may drop its own row.
            assert!(
                keys == [1] || keys == [1, 2],
                "{held_bytes} bytes held: {keys:?}"
            );
        }
    }

    /// A reservation the pool cannot grant fails with `ResourcesExhausted`
    /// before anything runs, and holds nothing.
    #[test]
    fn a_reservation_the_pool_cannot_grant_holds_nothing() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = task_context_with_pool(Arc::clone(&parent));
        let hog = MemoryConsumer::new("Query").register(&parent);
        hog.try_grow(1024 * 1024 - 10).expect("hog");
        let error = ReservedSort::try_new(&context, "WriteSort", 1024)
            .expect_err("10 bytes are free, 1024 asked");
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "got {error:?}"
        );
        assert_eq!(parent.reserved(), 1024 * 1024 - 10);
    }
}
