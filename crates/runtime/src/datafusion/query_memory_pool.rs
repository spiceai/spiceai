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

//! Query-operator memory pool: greedy, with a reserved slice that spillable
//! consumers (`ExternalSorter`, grouped hash aggregate) cannot take. Backs both
//! the query pool and the dedicated Cayenne compaction pool, whose sorted
//! rewrites hit the same sorter-starves-scan failure.
//!
//! `DataFusion`'s `GreedyMemoryPool` lets the first `try_grow` win. An
//! `ExternalSorter` (`can_spill: true`) only spills when that grow *fails*, so
//! a coalesced TPC-DS Q97 sort-merge held 103.6 GiB of a 107.50 GiB pool and
//! `cayenne_scan[store_sales, partition=2]` could not get 1 MiB (lab SF-100
//! `--validate`, 3d692f7d21). The cap is on *spillable* bytes, not total
//! used: capping total used let Q78 `HashJoinInput`s (unspillable) fill
//! `pool - headroom` and then starve `GroupedHashAggregateStream` (b51504b3bc).

use std::collections::HashSet;
use std::fmt::{Display, Formatter};
use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::common::{Result, resources_datafusion_err};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, TrackConsumersPool,
    human_readable_size,
};
use parking_lot::Mutex;

/// Spillable operators cannot consume this fraction of the pool, so a
/// `cayenne_scan` batch (1 MiB) can still allocate after a large sort.
const SPILLABLE_HEADROOM_DIVISOR: usize = 16;

/// An operator that holds no more than this frees too little by spilling to make
/// room for others. Pools under 64 MiB use a quarter of their headroom instead.
const SMALL_RESERVATION_BYTES: usize = 1024 * 1024;

/// Name `DataFusion`'s `ExternalSorter` gives the consumer that holds its merge
/// workspace and, while it spills, the rows handed over to the merge.
const SORT_MERGE_CONSUMER_PREFIX: &str = "ExternalSorterMerge[";

/// Name `DataFusion`'s `ExternalSorter` gives the consumer that holds its
/// buffered rows.
const SORTER_CONSUMER_PREFIX: &str = "ExternalSorter[";

/// How a consumer counts against the spillable cap.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ConsumerKind {
    /// A sort's buffered rows.
    Sorter,
    /// A sort's merge memory. It takes part of the cap although it cannot be
    /// spilled: every partition of every sort reserves a workspace (10 MB by
    /// default), and 16 partitions of two sorts would take 320 MB out of the
    /// scans' headroom. The other consumers make room by spilling sooner. The cap
    /// never refuses the merge, because a sort that cannot merge cannot spill.
    SortMerge,
    /// Any other operator that can spill, such as an aggregate.
    Spillable,
    /// Limited only by the pool.
    Unspillable,
}

impl ConsumerKind {
    fn of(consumer: &MemoryConsumer) -> Self {
        if consumer.name().starts_with(SORT_MERGE_CONSUMER_PREFIX) {
            Self::SortMerge
        } else if !consumer.can_spill() {
            Self::Unspillable
        } else if consumer.name().starts_with(SORTER_CONSUMER_PREFIX) {
            Self::Sorter
        } else {
            Self::Spillable
        }
    }
}

/// Query (and compaction) pool used by `RuntimeEnv`: tracked consumers,
/// spillable headroom.
#[must_use]
pub(crate) fn tracked_query_memory_pool(
    pool_size: usize,
    topn: NonZeroUsize,
) -> Arc<dyn MemoryPool> {
    Arc::new(TrackConsumersPool::new(
        GreedyPoolWithSpillHeadroom::new(pool_size),
        topn,
    ))
}

#[derive(Debug)]
struct PoolState {
    used: usize,
    /// Held by consumers that can spill.
    spillable_used: usize,
    /// Held by the merges of sorts, see [`ConsumerKind::SortMerge`].
    sort_merge_used: usize,
    /// Ids of sorts whose merge handed memory back after a spill, for the batch
    /// that made them spill, until they reserve more. When that memory covers the
    /// whole batch, the pool does not see it arrive, so the sort may reserve one
    /// more batch before it has to spill.
    spilled_sorters: HashSet<usize>,
}

impl PoolState {
    /// The counter that `kind` adds to besides `used`.
    fn counter(&mut self, kind: ConsumerKind) -> Option<&mut usize> {
        match kind {
            ConsumerKind::Sorter | ConsumerKind::Spillable => Some(&mut self.spillable_used),
            ConsumerKind::SortMerge => Some(&mut self.sort_merge_used),
            ConsumerKind::Unspillable => None,
        }
    }

    fn add(&mut self, kind: ConsumerKind, bytes: usize) {
        if let Some(counter) = self.counter(kind) {
            *counter = counter.saturating_add(bytes);
        }
    }

    fn remove(&mut self, kind: ConsumerKind, bytes: usize) {
        if let Some(counter) = self.counter(kind) {
            *counter = counter.saturating_sub(bytes);
        }
    }
}

#[derive(Debug)]
struct GreedyPoolWithSpillHeadroom {
    pool_size: usize,
    spillable_headroom: usize,
    state: Mutex<PoolState>,
}

impl GreedyPoolWithSpillHeadroom {
    fn new(pool_size: usize) -> Self {
        Self {
            pool_size,
            spillable_headroom: spillable_headroom_bytes(pool_size),
            state: Mutex::new(PoolState {
                used: 0,
                spillable_used: 0,
                sort_merge_used: 0,
                spilled_sorters: HashSet::new(),
            }),
        }
    }

    fn small_reservation_bytes(&self) -> usize {
        SMALL_RESERVATION_BYTES.min(self.spillable_headroom / 4)
    }

    fn small_reservation_cap(&self) -> usize {
        self.pool_size.saturating_sub(self.spillable_headroom / 2)
    }

    fn spillable_cap(&self) -> usize {
        self.pool_size.saturating_sub(self.spillable_headroom)
    }
}

fn spillable_headroom_bytes(pool_size: usize) -> usize {
    let headroom = pool_size / SPILLABLE_HEADROOM_DIVISOR;
    if headroom == 0 && pool_size > 1 {
        1
    } else {
        headroom.min(pool_size.saturating_sub(1))
    }
}

impl MemoryPool for GreedyPoolWithSpillHeadroom {
    fn name(&self) -> &'static str {
        "greedy_spill_headroom"
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.state.lock().spilled_sorters.remove(&consumer.id());
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        let mut state = self.state.lock();
        state.used = state.used.saturating_add(additional);
        state.add(ConsumerKind::of(reservation.consumer()), additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let mut state = self.state.lock();
        state.used = state.used.saturating_sub(shrink);
        state.remove(ConsumerKind::of(reservation.consumer()), shrink);
    }

    /// Moves the bytes in one step. The trait's default grows `to` before it
    /// shrinks `from`, so for a moment the pool would count them twice and refuse
    /// another consumer that fits.
    fn transfer(&self, from: &MemoryReservation, to: &MemoryReservation, bytes: usize) {
        let mut state = self.state.lock();
        state.remove(ConsumerKind::of(from.consumer()), bytes);
        let to_kind = ConsumerKind::of(to.consumer());
        state.add(to_kind, bytes);
        if to_kind == ConsumerKind::Sorter && to.size() == 0 {
            state.spilled_sorters.insert(to.consumer().id());
        }
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        if additional == 0 {
            return Ok(());
        }
        let remaining = {
            let mut state = self.state.lock();
            let kind = ConsumerKind::of(reservation.consumer());
            let new_used = state.used.saturating_add(additional);
            let shared_used = state.spillable_used.saturating_add(state.sort_merge_used);
            let below_cap = self.spillable_cap().saturating_sub(shared_used);
            let below_small_cap = self.small_reservation_cap().saturating_sub(shared_used);
            // What the cap leaves for this consumer.
            let available = match kind {
                // A sort that holds no rows, or only what a spill kept for its next
                // batch, has nothing to spill. Refusing that batch fails the query
                // instead of freeing memory, so it may use half of the headroom;
                // the other half stays for the scans.
                ConsumerKind::Sorter
                    if reservation.size() <= self.small_reservation_bytes()
                        || state.spilled_sorters.contains(&reservation.consumer().id()) =>
                {
                    below_small_cap
                }
                // Refusing a small aggregate because of the merges fails its query
                // and frees next to nothing. It leaves the scans the same half.
                ConsumerKind::Spillable
                    if reservation.size().saturating_add(additional)
                        <= self.small_reservation_bytes() =>
                {
                    self.spillable_cap()
                        .saturating_sub(state.spillable_used)
                        .min(below_small_cap)
                }
                ConsumerKind::Sorter | ConsumerKind::Spillable => below_cap,
                ConsumerKind::SortMerge | ConsumerKind::Unspillable => usize::MAX,
            };
            if new_used > self.pool_size {
                Some(self.pool_size.saturating_sub(state.used))
            } else if additional > available {
                Some(available)
            } else {
                state.used = new_used;
                state.add(kind, additional);
                state.spilled_sorters.remove(&reservation.consumer().id());
                None
            }
        };
        let Some(remaining) = remaining else {
            return Ok(());
        };
        // Format `self` only after dropping the state lock (`Display` re-locks).
        Err(resources_datafusion_err!(
            "Failed to allocate additional {} for {} with {} already allocated for this reservation - {} remain available for the total memory pool: {}",
            human_readable_size(additional),
            reservation.consumer().name(),
            human_readable_size(reservation.size()),
            human_readable_size(remaining),
            self
        ))
    }

    fn reserved(&self) -> usize {
        self.state.lock().used
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.pool_size)
    }
}

impl Display for GreedyPoolWithSpillHeadroom {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let state = self.state.lock();
        write!(
            f,
            "{}(used: {}, spillable_used: {}, pool_size: {}, spillable_cap: {})",
            self.name(),
            human_readable_size(state.used),
            human_readable_size(state.spillable_used),
            human_readable_size(self.pool_size),
            human_readable_size(self.spillable_cap()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::memory_pool::MergeMemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::StreamExt;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn pool(size: usize) -> Arc<dyn MemoryPool> {
        Arc::new(GreedyPoolWithSpillHeadroom::new(size))
    }

    #[test]
    fn spillable_cannot_consume_headroom() {
        let pool_size = 16 * 1024;
        let memory = pool(pool_size);
        let headroom = spillable_headroom_bytes(pool_size);
        let cap = pool_size - headroom;
        let spillable = MemoryConsumer::new("ExternalSorter[0]")
            .with_can_spill(true)
            .register(&memory);

        spillable
            .try_grow(cap)
            .expect("spillable should fill up to the cap");
        spillable
            .try_grow(1)
            .expect_err("spillable must not take the headroom (TPC-DS Q97 ExternalSorter)");
        assert_eq!(memory.reserved(), cap);
    }

    /// Sorts that hold 80 of 100 bytes keep moving them to their merges and back.
    /// The other 20 are free all the time, so a scan always gets them.
    #[test]
    fn memory_that_changes_its_owner_is_counted_once() {
        use std::sync::Barrier;

        const SORTS: usize = 8;
        let memory = tracked_query_memory_pool(100, NonZeroUsize::MIN);
        let sorts: Vec<_> = (0..SORTS)
            .map(|_| {
                let run = MemoryConsumer::new("ExternalSorter[0]")
                    .with_can_spill(true)
                    .register(&memory);
                let merge = MemoryConsumer::new("ExternalSorterMerge[0]").register(&memory);
                run.try_grow(80 / SORTS).expect("the sorts fit");
                (run, merge)
            })
            .collect();
        let scan = MemoryConsumer::new("cayenne_scan").register(&memory);
        let (stop, moved) = (AtomicBool::new(false), Barrier::new(SORTS + 1));
        let refused = std::thread::scope(|scope| {
            for (run, merge) in sorts {
                let (memory, stop, moved) = (&memory, &stop, &moved);
                scope.spawn(move || {
                    memory.transfer(&run, &merge, 80 / SORTS);
                    memory.transfer(&merge, &run, 80 / SORTS);
                    moved.wait();
                    while !stop.load(Ordering::Relaxed) {
                        memory.transfer(&run, &merge, 80 / SORTS);
                        memory.transfer(&merge, &run, 80 / SORTS);
                        for _ in 0..1000 {
                            std::hint::spin_loop();
                        }
                    }
                });
            }
            moved.wait();
            let refused = (0..200_000).find_map(|_| {
                let error = scan.try_grow(20).err();
                scan.free();
                error
            });
            stop.store(true, Ordering::Relaxed);
            refused
        });
        assert!(refused.is_none(), "20 bytes are free: {refused:?}");
        assert_eq!(memory.reserved(), 0);
    }

    #[test]
    fn a_transfer_moves_bytes_in_and_out_of_the_spillable_share() {
        let memory = pool(4096);
        let cap = 4096 - spillable_headroom_bytes(4096);
        let sorter = MemoryConsumer::new("sorter")
            .with_can_spill(true)
            .register(&memory);
        let scan = MemoryConsumer::new("cayenne_scan").register(&memory);
        sorter.try_grow(cap).expect("the spillable share");

        memory.transfer(&sorter, &scan, 1024);
        assert_eq!(memory.reserved(), cap);
        sorter
            .try_grow(1)
            .expect("the scan's bytes left the spillable share");
        sorter.shrink(1);

        memory.transfer(&scan, &sorter, 1024);
        assert_eq!(memory.reserved(), cap);
        sorter.try_grow(1).expect_err("the spillable share is full");
    }

    #[test]
    fn unspillable_can_use_headroom_after_spillable_cap() {
        // Lab SF-100 Q97: ExternalSorter at ~cap, cayenne_scan needs 1 MiB.
        let pool_size = 16 * 1024;
        let memory = pool(pool_size);
        let cap = pool_size - spillable_headroom_bytes(pool_size);
        let sorter = MemoryConsumer::new("ExternalSorter[0]")
            .with_can_spill(true)
            .register(&memory);
        sorter
            .try_grow(cap)
            .expect("sorter should take the spillable cap");

        let scan = MemoryConsumer::new("cayenne_scan[store_sales, partition=2]")
            .with_can_spill(false)
            .register(&memory);
        scan.try_grow(1024)
            .expect("cayenne scan must allocate from the spillable headroom");
        assert_eq!(memory.reserved(), cap + 1024);
    }

    /// Merge workspaces of a many-partition sort must come out of the sorts' own
    /// share, not out of the headroom scans need (TPC-H Q18 and Q21).
    #[test]
    fn sort_merge_memory_leaves_the_scans_their_headroom() {
        let pool_size = 16 * 1024;
        let concrete = Arc::new(GreedyPoolWithSpillHeadroom::new(pool_size));
        let memory: Arc<dyn MemoryPool> = Arc::clone(&concrete) as Arc<dyn MemoryPool>;
        let headroom = spillable_headroom_bytes(pool_size);
        let cap = pool_size - headroom;
        let register = |name: &str, can_spill| {
            MemoryConsumer::new(name)
                .with_can_spill(can_spill)
                .register(&memory)
        };
        let counters = || {
            let state = concrete.state.lock();
            (state.used, state.spillable_used, state.sort_merge_used)
        };
        let merge = register("ExternalSorterMerge[0]", false);
        let sorter = register("ExternalSorter[0]", true);
        let scan = register("cayenne_scan[lineitem, partition=0]", false);

        merge.try_grow(2 * headroom).expect("workspace");
        sorter
            .try_grow(cap - 2 * headroom)
            .expect("the sort takes the rest of the cap");
        sorter
            .try_grow(1)
            .expect_err("the merge workspace counts against the cap");
        scan.try_grow(headroom).expect("scans keep their headroom");
        scan.free();

        // The cap does not refuse the merge, only the pool's limit does.
        merge.try_grow(headroom).expect("the merge passes the cap");
        merge.try_grow(1).expect_err("the pool is full");
        merge.shrink(headroom);
        let rows = cap - 2 * headroom;
        assert_eq!(counters(), (cap, rows, 2 * headroom));

        // Handing rows to the merge frees nothing and lets no other sort in.
        // `MemoryReservation::transfer_to` is private to `DataFusion`, so this
        // moves the pool's counters and moves them back.
        memory.transfer(&sorter, &merge, headroom);
        assert_eq!(counters(), (cap, rows - headroom, 3 * headroom));
        sorter.try_grow(1).expect_err("the cap is still full");
        memory.transfer(&merge, &sorter, headroom);
        memory.transfer(&sorter, &scan, headroom);
        assert_eq!(counters(), (cap, rows - headroom, 2 * headroom));
        memory.transfer(&scan, &sorter, headroom);
        assert_eq!(counters(), (cap, rows, 2 * headroom));

        drop((merge, sorter, scan));
        assert_eq!(counters(), (0, 0, 0));
    }

    /// Merges at the cap must not fail a small `GROUP BY`, while a large one spills
    /// to make room for them (TPC-H Q18).
    #[test]
    fn merge_memory_limits_large_aggregates_only() {
        let pool_size = 64 * SMALL_RESERVATION_BYTES;
        let memory: Arc<dyn MemoryPool> = Arc::new(GreedyPoolWithSpillHeadroom::new(pool_size));
        let cap = pool_size - spillable_headroom_bytes(pool_size);
        let merge = MemoryConsumer::new("ExternalSorterMerge[0]").register(&memory);
        merge.try_grow(cap).expect("the merge fills the cap");

        let aggregate = MemoryConsumer::new("GroupedHashAggregateStream[0]")
            .with_can_spill(true)
            .register(&memory);
        aggregate
            .try_grow(SMALL_RESERVATION_BYTES)
            .expect("a small aggregate is not refused");
        aggregate
            .try_grow(1)
            .expect_err("a larger one has to spill");
        merge.shrink(SMALL_RESERVATION_BYTES + 1);
        aggregate.try_grow(1).expect("the merge made room");
    }

    /// Other sorts at the cap must not fail a sort that has nothing to spill.
    #[test]
    fn sorter_without_rows_may_use_half_the_headroom() {
        let pool_size = 64 * SMALL_RESERVATION_BYTES;
        let memory: Arc<dyn MemoryPool> = Arc::new(GreedyPoolWithSpillHeadroom::new(pool_size));
        let headroom = spillable_headroom_bytes(pool_size);
        assert_eq!(headroom, 4 * SMALL_RESERVATION_BYTES);
        let register = |name: &str| {
            MemoryConsumer::new(name)
                .with_can_spill(true)
                .register(&memory)
        };
        let first = register("ExternalSorter[0]");
        first.try_grow(pool_size - headroom).expect("up to the cap");
        first
            .try_grow(1)
            .expect_err("it has rows to spill, so the cap applies");

        // What a spill kept for the next batch, then the rest of that batch.
        let second = register("ExternalSorter[1]");
        second
            .try_grow(SMALL_RESERVATION_BYTES)
            .expect("part of a batch");
        second.try_grow(1).expect("the rest of the batch");
        second
            .try_grow(1)
            .expect_err("it has rows to spill, so the cap applies");
        register("RepartitionExec[0]")
            .try_grow(1)
            .expect_err("an operator that can spill its input is held to the cap");
        register("ExternalSorter[2]")
            .try_grow(SMALL_RESERVATION_BYTES)
            .expect_err("half of the headroom stays for the scans");
        MemoryConsumer::new("cayenne_scan[lineitem, partition=0]")
            .register(&memory)
            .try_grow(headroom / 2)
            .expect("scans get the other half");
    }

    /// What a sort keeps of its spilled rows for the next batch can be a few bytes
    /// short of it. Other sorts at the cap must not fail it for them.
    #[test]
    fn a_sorter_that_just_spilled_may_use_half_the_headroom() {
        let pool_size = 64 * SMALL_RESERVATION_BYTES;
        let concrete = Arc::new(GreedyPoolWithSpillHeadroom::new(pool_size));
        let memory: Arc<dyn MemoryPool> = Arc::clone(&concrete) as Arc<dyn MemoryPool>;
        let headroom = spillable_headroom_bytes(pool_size);
        let kept = 2 * SMALL_RESERVATION_BYTES;
        let register = |name: &str| {
            MemoryConsumer::new(name)
                .with_can_spill(true)
                .register(&memory)
        };
        let other = register("ExternalSorter[0]");
        other
            .try_grow(pool_size - headroom - kept)
            .expect("under the cap");
        let sorter = register("ExternalSorter[1]");
        let merge = Arc::new(MergeMemoryPool::new(
            Arc::clone(&memory),
            MemoryConsumer::new("ExternalSorterMerge[1]"),
        ));
        sorter.try_grow(kept).expect("up to the cap");
        sorter
            .try_grow(1)
            .expect_err("it has rows to spill, so the cap applies");

        // What `ExternalSorter` does when it spills.
        let spill = || {
            let hold = merge.hold_releases();
            hold.hand_off(&sorter, sorter.size()).expect("hand over");
            assert_eq!(hold.reclaim(&sorter, kept).expect("take back"), kept);
        };
        spill();
        other.try_grow(1).expect_err("the other sort has rows");
        sorter
            .try_grow(headroom / 2 + 1)
            .expect_err("half of the headroom stays for the scans");
        sorter.try_grow(1).expect("the rest of the next batch");
        sorter
            .try_grow(1)
            .expect_err("it has rows to spill again, so the cap applies");

        spill();
        drop(sorter);
        assert!(concrete.state.lock().spilled_sorters.is_empty());
    }

    /// Runs real sorts that cannot reserve their merge workspace or their first
    /// batch, so a consumer renamed in `DataFusion` fails here instead of quietly
    /// losing the accounting above.
    #[tokio::test]
    async fn sort_consumer_prefixes_match_datafusion() {
        refused_sort(2 * 1024 * 1024, 1000, SORT_MERGE_CONSUMER_PREFIX).await;
        refused_sort(0, 1_000_000, SORTER_CONSUMER_PREFIX).await;
    }

    /// Sorts `rows` rows as one batch in a 1 MiB pool, and expects that the
    /// consumer named `refused` cannot allocate.
    async fn refused_sort(merge_workspace: usize, rows: usize, refused: &str) {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(tracked_query_memory_pool(
                1024 * 1024,
                NonZeroUsize::new(5).expect("five is not zero"),
            ))
            .build_arc()
            .expect("runtime env");
        let config = SessionConfig::new()
            .with_batch_size(rows)
            .with_target_partitions(1)
            .with_sort_spill_reservation_bytes(merge_workspace);
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        let err = ctx
            .sql(&format!(
                "SELECT value FROM generate_series(1, {rows}) ORDER BY value DESC"
            ))
            .await
            .expect("plan the sort")
            .collect()
            .await
            .expect_err("the sort needs more than the 1 MiB pool")
            .to_string();
        assert!(
            err.contains(&format!("Additional allocation failed for {refused}")),
            "unexpected error: {err}"
        );
    }

    const MIB: usize = 1024 * 1024;

    fn sort_context(memory: &Arc<dyn MemoryPool>) -> Arc<datafusion::execution::TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(memory))
            .build_arc()
            .expect("runtime builds");
        let mut config = SessionConfig::new();
        config.options_mut().execution.sort_spill_reservation_bytes = MIB;
        Arc::new(
            datafusion::execution::TaskContext::default()
                .with_session_config(config)
                .with_runtime(runtime),
        )
    }

    /// A sort of `partitions` partitions, each holding the keys 2 and 1.
    fn parallel_sort(
        partitions: usize,
        context: &datafusion::execution::TaskContext,
    ) -> Arc<dyn datafusion::physical_plan::ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![2, 1]))],
        )
        .expect("batch");
        let input = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &vec![vec![batch]; partitions],
            schema,
            None,
        )
        .expect("source");
        util::stream_utils::sort_plan(input, &["k".to_string()], context).expect("plan builds")
    }

    /// Parallel sorts reserve memory for their merge from the share of the pool
    /// that spillable operators may use, so a scan still gets all the headroom.
    /// Regression test for #17602.
    #[tokio::test]
    async fn a_reserved_merge_leaves_the_headroom_to_scans() {
        let pool_size = 1032 * MIB;
        let memory = pool(pool_size);
        let context = sort_context(&memory);
        let merge = parallel_sort(4, &context)
            .execute(0, context)
            .expect("plan executes");
        assert_eq!(memory.reserved(), 32 * MIB, "the merge of four sorts");

        let sorter = MemoryConsumer::new("ExternalSorter[0]")
            .with_can_spill(true)
            .register(&memory);
        while sorter.try_grow(MIB / 2).is_ok() {}
        let scan = MemoryConsumer::new("cayenne_scan").register(&memory);
        scan.try_grow(spillable_headroom_bytes(pool_size))
            .expect("the scan gets the headroom");
        drop((merge, sorter, scan));
        assert_eq!(memory.reserved(), 0);
    }

    /// Each sort's workspace and the reserved merge of all the sorts are separate
    /// memory, and the pool counts each of them once.
    #[tokio::test]
    async fn a_reserved_merge_and_its_sorts_workspaces_are_counted_once() {
        const PARTITIONS: usize = 4;

        /// Yields the keys 2 and 1, then waits until every sort holds its rows.
        #[derive(Debug)]
        struct HeldInput {
            schema: Arc<Schema>,
            pool: Arc<GreedyPoolWithSpillHeadroom>,
            all_hold_rows: Arc<tokio::sync::Barrier>,
            counted: Arc<Mutex<Vec<(usize, usize, usize)>>>,
        }

        impl PartitionStream for HeldInput {
            fn schema(&self) -> &Arc<Schema> {
                &self.schema
            }

            fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
                let batch = RecordBatch::try_new(
                    Arc::clone(&self.schema),
                    vec![Arc::new(Int64Array::from(vec![2, 1]))],
                )
                .expect("batch");
                let (pool, counted) = (Arc::clone(&self.pool), Arc::clone(&self.counted));
                let all_hold_rows = Arc::clone(&self.all_hold_rows);
                let end = futures::stream::once(async move {
                    all_hold_rows.wait().await;
                    {
                        let state = pool.state.lock();
                        counted.lock().push((
                            state.used,
                            state.spillable_used,
                            state.sort_merge_used,
                        ));
                    }
                    all_hold_rows.wait().await;
                    None
                })
                .filter_map(|batch: Option<Result<RecordBatch>>| std::future::ready(batch));
                Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    futures::stream::iter([Ok(batch)]).chain(end),
                ))
            }
        }

        let concrete = Arc::new(GreedyPoolWithSpillHeadroom::new(1032 * MIB));
        let memory: Arc<dyn MemoryPool> = Arc::clone(&concrete) as Arc<dyn MemoryPool>;
        let context = sort_context(&memory);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let all_hold_rows = Arc::new(tokio::sync::Barrier::new(PARTITIONS));
        let counted = Arc::new(Mutex::new(Vec::new()));
        let inputs = (0..PARTITIONS)
            .map(|_| {
                Arc::new(HeldInput {
                    schema: Arc::clone(&schema),
                    pool: Arc::clone(&concrete),
                    all_hold_rows: Arc::clone(&all_hold_rows),
                    counted: Arc::clone(&counted),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        let input = StreamingTableExec::try_new(schema, inputs, None, [], false, None)
            .expect("streaming input");
        let plan = util::stream_utils::sort_plan(Arc::new(input), &["k".to_string()], &context)
            .expect("plan builds");
        let sorted = collect(plan, context).await.expect("the sort finishes");

        let counted = counted.lock().clone();
        assert_eq!(counted.len(), PARTITIONS);
        for (used, spillable, workspaces) in counted {
            assert_eq!(workspaces, PARTITIONS * MIB, "1 MiB for each sort");
            assert_eq!(used, spillable + workspaces, "nothing is counted twice");
            let rows = spillable - PARTITIONS * util::stream_utils::MERGE_RUN_WORKING_BYTES;
            assert!((1..MIB).contains(&rows), "rows of the sorts: {rows}");
        }
        let keys: Vec<i64> = sorted
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(keys, [1, 1, 1, 1, 2, 2, 2, 2]);
        let state = concrete.state.lock();
        assert_eq!(
            (state.used, state.spillable_used, state.sort_merge_used),
            (0, 0, 0)
        );
    }

    #[test]
    fn unspillable_can_fill_the_pool() {
        let pool_size = 4096;
        let memory = pool(pool_size);
        let scan = MemoryConsumer::new("cayenne_scan")
            .with_can_spill(false)
            .register(&memory);
        scan.try_grow(pool_size)
            .expect("unspillable consumers use the full pool");
        let err = scan
            .try_grow(1)
            .expect_err("unspillable still cannot exceed the pool");
        assert!(
            matches!(
                err,
                datafusion::error::DataFusionError::ResourcesExhausted(_)
            ),
            "expected ResourcesExhausted, got {err:?}"
        );
        let message = err.to_string();
        assert!(
            message.starts_with(
                "Resources exhausted: Failed to allocate additional 1.0 B for cayenne_scan \
                 with 4.0 KB already allocated for this reservation - 0.0 B remain available \
                 for the total memory pool: greedy_spill_headroom(used: 4.0 KB, \
                 spillable_used: 0.0 B, pool_size: 4.0 KB, "
            ),
            "unexpected error: {message}"
        );
        // The rejected grow leaves both the pool and the reservation unchanged.
        assert_eq!(memory.reserved(), pool_size);
        assert_eq!(scan.size(), pool_size);
    }

    /// A sort hands its runs to their merge with `transfer`. Another consumer
    /// that asks for the last free byte meanwhile has to get it.
    #[test]
    fn a_transfer_is_never_counted_twice() {
        let pool_size = 1024;
        let memory = pool(pool_size);
        let register = |name: &str| {
            MemoryConsumer::new(name)
                .with_can_spill(false)
                .register(&memory)
        };
        let (run, merge, scan) = (register("run"), register("merge"), register("scan"));
        run.try_grow(pool_size - 1).expect("the run fits the pool");

        let (started, done) = (AtomicBool::new(false), AtomicBool::new(false));
        let refused = std::thread::scope(|threads| {
            threads.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    memory.transfer(&run, &merge, pool_size - 1);
                    memory.transfer(&merge, &run, pool_size - 1);
                    started.store(true, Ordering::Release);
                }
            });
            while !started.load(Ordering::Acquire) {
                std::hint::spin_loop();
            }
            let refused = (0..200_000).find_map(|_| {
                let grown = scan.try_grow(1);
                if grown.is_ok() {
                    scan.shrink(1);
                }
                grown.err()
            });
            done.store(true, Ordering::Release);
            refused
        });
        assert!(
            refused.is_none(),
            "the last byte is free during a transfer: {refused:?}"
        );
        assert_eq!(memory.reserved(), pool_size - 1);
    }

    #[test]
    fn a_transfer_moves_the_spillable_count() {
        let pool_size = 16 * 1024;
        let memory = pool(pool_size);
        let cap = pool_size - spillable_headroom_bytes(pool_size);
        let sorter = MemoryConsumer::new("ExternalSorter[0]")
            .with_can_spill(true)
            .register(&memory);
        let merge = MemoryConsumer::new("merge")
            .with_can_spill(false)
            .register(&memory);
        sorter.try_grow(cap).expect("the sorter takes the cap");

        memory.transfer(&sorter, &merge, 512);
        assert_eq!(memory.reserved(), cap, "a transfer keeps the total");
        sorter
            .try_grow(512)
            .expect("the bytes moved no longer count as spillable");
        sorter
            .try_grow(1)
            .expect_err("the spillable cap still holds");

        memory.transfer(&merge, &sorter, 512);
        sorter.shrink(512);
        sorter
            .try_grow(1)
            .expect_err("the bytes moved back count as spillable again");
        assert_eq!(memory.reserved(), cap);
    }

    #[test]
    fn unspillable_hash_joins_do_not_starve_spillable_aggregates() {
        // Lab SF-100 Q78 on b51504b3bc: HashJoinInput (unspillable) filled
        // total used to the spillable cap, then GroupedHashAggregateStream
        // could not get 3.8 MiB. The cap is on spillable bytes only.
        let pool_size = 16 * 1024;
        let memory = pool(pool_size);
        let cap = pool_size - spillable_headroom_bytes(pool_size);
        let hash_join = MemoryConsumer::new("HashJoinInput[8]")
            .with_can_spill(false)
            .register(&memory);
        hash_join
            .try_grow(cap)
            .expect("unspillable hash join may fill up to the spillable cap of total used");

        let aggregate = MemoryConsumer::new("GroupedHashAggregateStream[12]")
            .with_can_spill(true)
            .register(&memory);
        aggregate
            .try_grow(1024)
            .expect("spillable aggregate must still grow while unspillable holds the cap");
        assert_eq!(memory.reserved(), cap + 1024);
    }

    /// A sort over a grouped aggregate's output fits a pool sized for its rows.
    /// The aggregate hands its groups on as slices of one batch, and the sort
    /// charged every slice for the whole batch until spiceai/datafusion#266, so
    /// sorting a million groups needed many times their 16 MiB. At 1000
    /// warehouses CH-benCHmark Q10 failed on every run that way, three of its
    /// sorters holding 12.9, 12.4 and 7.1 GB. With spilling disabled, a sort
    /// charged per batch runs out of this pool after a handful of slices.
    #[tokio::test]
    async fn a_sort_over_a_grouped_aggregate_is_charged_for_its_rows() {
        let groups: i64 = 1 << 20;
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..2 * groups))],
        )
        .expect("build the input batch");
        let table = MemTable::try_new(schema, vec![vec![batch]]).expect("build the table");
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(tracked_query_memory_pool(
                160 * 1024 * 1024,
                NonZeroUsize::new(5).expect("non-zero"),
            ))
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()
            .expect("build the runtime");
        // One partition: one aggregate emitting one batch, and one sort.
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new().with_target_partitions(1),
            runtime,
        );
        ctx.register_table("t", Arc::new(table))
            .expect("register the table");

        let sorted = ctx
            .sql(&format!(
                "SELECT v % {groups} AS g, sum(v) AS s FROM t GROUP BY g ORDER BY s DESC"
            ))
            .await
            .expect("plan the query")
            .collect()
            .await
            .expect("sort the groups without running out of memory");

        // Group g sums g and g + groups, so the sums run from 3·groups − 2
        // (the last group) down to groups (group 0), one per group.
        let mut expected = 3 * groups - 2;
        for batch in &sorted {
            for sum in batch.column(1).as_primitive::<Int64Type>().values() {
                assert_eq!(*sum, expected);
                expected -= 2;
            }
        }
        assert_eq!(expected, groups - 2, "every group's sum, in order");
    }

    /// Streams one batch through the results cache with a query pool of
    /// `pool_size`; returns whether the result was stored, the rows streamed
    /// and the bytes still reserved.
    async fn cache_one_batch(batch: RecordBatch, pool_size: usize) -> (bool, usize, usize) {
        use cache::QueryResultsCacheProvider;
        use cache::key::RawCacheKey;
        use datafusion::common::TableReference;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::TryStreamExt;
        use std::collections::HashSet;

        let memory = pool(pool_size);
        let provider = Arc::new(
            QueryResultsCacheProvider::try_new(
                &spicepod::component::caching::SQLResultsCacheConfig {
                    item_ttl: Some("10m".to_string()),
                    ..Default::default()
                },
                Box::new([]),
            )
            .expect("valid cache provider"),
        );
        let key = RawCacheKey::new(46);
        let schema = batch.schema();
        let rows = cache::to_cached_record_batch_stream(
            Arc::clone(&provider),
            Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter([Ok(batch)]),
            )),
            key,
            Arc::new(HashSet::from([TableReference::bare("t")])),
            std::time::Instant::now(),
            None,
            &memory,
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("the stream yields no errors")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
        let stored = provider
            .get_raw_key(&key)
            .await
            .expect("cache access should succeed")
            .is_some();
        (stored, rows, memory.reserved())
    }

    /// The results cache gives up a held result when refused, so it must not
    /// take the headroom kept for consumers that fail the query when refused.
    #[tokio::test]
    async fn a_held_results_cache_copy_cannot_take_the_unspillable_headroom() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..100_000))],
        )
        .expect("build the batch");
        let result_size = arrow_tools::record_batch::compacted_memory_size(&batch);
        // The result fits in this pool, but not under its spillable cap.
        let pool_size = result_size + spillable_headroom_bytes(result_size) / 2;
        assert!(pool_size - spillable_headroom_bytes(pool_size) < result_size);

        assert_eq!(
            cache_one_batch(batch.clone(), 2 * result_size).await,
            (true, 100_000, 0),
            "a result under the spillable cap is cached"
        );
        assert_eq!(
            cache_one_batch(batch, pool_size).await,
            (false, 100_000, 0),
            "a result over the spillable cap is not cached"
        );
    }

    /// A pool beside a scan, or another sort, that takes every byte its sorts free,
    /// and all that is left when it refuses one.
    #[derive(Debug)]
    struct ContendedPool {
        memory: Arc<dyn MemoryPool>,
        other: MemoryReservation,
        /// How much of the pool may be in use when `other` takes memory.
        limit: usize,
        contended: AtomicBool,
        taken: AtomicUsize,
    }

    impl ContendedPool {
        fn take_free_memory(&self) {
            if self.contended.load(Ordering::SeqCst) {
                let free = self.limit.saturating_sub(self.memory.reserved());
                if self.other.try_grow(free).is_ok() {
                    self.taken.fetch_add(free, Ordering::SeqCst);
                }
            }
        }
    }

    impl Display for ContendedPool {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            self.memory.fmt(f)
        }
    }

    impl MemoryPool for ContendedPool {
        fn name(&self) -> &str {
            self.memory.name()
        }

        fn register(&self, consumer: &MemoryConsumer) {
            self.memory.register(consumer);
        }

        fn unregister(&self, consumer: &MemoryConsumer) {
            self.memory.unregister(consumer);
        }

        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.memory.grow(reservation, additional);
        }

        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.memory.shrink(reservation, shrink);
            self.take_free_memory();
        }

        fn transfer(&self, from: &MemoryReservation, to: &MemoryReservation, bytes: usize) {
            self.memory.transfer(from, to, bytes);
        }

        fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
            self.memory
                .try_grow(reservation, additional)
                .inspect_err(|_| self.take_free_memory())
        }

        fn reserved(&self) -> usize {
            self.memory.reserved()
        }

        fn memory_limit(&self) -> MemoryLimit {
            self.memory.memory_limit()
        }
    }

    /// Guards the `DataFusion` patches that let a sort hand its memory to its merge
    /// and its spill files (spiceai/datafusion#366). A sort that frees memory and
    /// reserves it again loses it to the scan and fails.
    #[tokio::test]
    async fn a_sort_spills_beside_a_scan_that_takes_all_freed_memory() {
        let scan = MemoryConsumer::new("cayenne_scan");
        a_sort_spills_beside(scan, 4 * MIB, 0, 1024, 0).await;
    }

    /// The sort has room for one batch at a time, and each batch is a row larger
    /// than the one it spills.
    #[tokio::test]
    async fn a_sort_spills_beside_a_sort_that_takes_all_freed_memory() {
        let sort = MemoryConsumer::new("ExternalSorter[1]").with_can_spill(true);
        let cap = 4 * MIB - spillable_headroom_bytes(4 * MIB);
        // A batch and its sorted copy take 128 KiB or a little more.
        let room = SORT_WORKSPACE + 200 * 1024;
        a_sort_spills_beside(sort, cap, cap - room, 8 * 1024, 1).await;
    }

    const SORT_WORKSPACE: usize = 256 * 1024;

    /// Sorts batches of `batch_rows` rows, each `more_rows` larger than the one
    /// before, in a pool where `held` bytes are taken and `other` fills the rest up
    /// to `limit` whenever it can.
    async fn a_sort_spills_beside(
        other: MemoryConsumer,
        limit: usize,
        held: usize,
        batch_rows: usize,
        more_rows: usize,
    ) {
        const ROWS: i64 = 1 << 20;

        let memory = tracked_query_memory_pool(4 * MIB, NonZeroUsize::new(5).expect("not zero"));
        let holder = MemoryConsumer::new("ExternalSorter[2]")
            .with_can_spill(true)
            .register(&memory);
        holder.try_grow(held).expect("under the limit");
        let pool = Arc::new(ContendedPool {
            other: other.register(&memory),
            limit,
            memory,
            contended: AtomicBool::new(true),
            taken: AtomicUsize::new(0),
        });
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .build_arc()
            .expect("runtime env");
        let config = SessionConfig::new()
            .with_batch_size(batch_rows)
            .with_target_partitions(1)
            .with_sort_spill_reservation_bytes(SORT_WORKSPACE);
        let ctx = SessionContext::new_with_config_rt(config, runtime);

        // An odd factor visits every value below a power of two once.
        let values: Vec<i64> = (0..ROWS).map(|row| (row * 7919) % ROWS).collect();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let mut rest = values.as_slice();
        let mut batches = Vec::new();
        while !rest.is_empty() {
            let rows = batch_rows + batches.len() * more_rows;
            let (chunk, after) = rest.split_at(rows.min(rest.len()));
            let column = Arc::new(Int64Array::from(chunk.to_vec()));
            batches.push(RecordBatch::try_new(Arc::clone(&schema), vec![column]).expect("batch"));
            rest = after;
        }
        // `other` lets go whenever the sort reads, so it only competes with a spill.
        let (reading, done) = (Arc::clone(&pool), Arc::clone(&pool));
        let input = futures::stream::iter(batches)
            .map(move |batch| {
                reading.other.free();
                Ok(batch)
            })
            .chain(
                futures::stream::once(async move {
                    done.contended.store(false, Ordering::SeqCst);
                    done.other.free();
                    holder.free();
                })
                .filter_map(|()| async { None }),
            );
        let input = OnceStream {
            schema: Arc::clone(&schema),
            stream: Mutex::new(Some(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                input,
            )))),
        };
        let input = StreamingTableExec::try_new(
            Arc::clone(&schema),
            vec![Arc::new(input)],
            None,
            [],
            false,
            None,
        )
        .expect("input");
        let order = PhysicalSortExpr::new_default(Arc::new(Column::new("value", 0)));
        let sort = Arc::new(SortExec::new([order].into(), Arc::new(input)));

        let sorted = collect(Arc::clone(&sort) as Arc<dyn ExecutionPlan>, ctx.task_ctx())
            .await
            .expect("the sort keeps the memory it needs to spill");
        let sorted = sorted
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().values().iter());
        assert!(sorted.copied().eq(0..ROWS), "the rows are not in order");
        let spills = sort.metrics().and_then(|metrics| metrics.spill_count());
        assert!(spills.is_some_and(|spills| spills > 1), "{spills:?} spills");
        assert!(pool.taken.load(Ordering::SeqCst) > 0, "nothing competed");
    }

    /// Hands out one prepared stream.
    struct OnceStream {
        schema: Arc<Schema>,
        stream: Mutex<Option<SendableRecordBatchStream>>,
    }

    impl std::fmt::Debug for OnceStream {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str("OnceStream")
        }
    }

    impl PartitionStream for OnceStream {
        fn schema(&self) -> &Arc<Schema> {
            &self.schema
        }

        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.stream.lock().take().expect("executed once")
        }
    }
}
