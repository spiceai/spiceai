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

use std::{
    any::Any,
    collections::{BTreeSet, HashMap},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::maintained_aggregate::{MaintainedAggregateRegistry, PredicateConjuncts};
use crate::provider::lookup_index::LookupIndexExplain;
use arrow_schema::SchemaRef;
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_common::{DataFusionError, Statistics, stats::Precision};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion_physical_expr::{Distribution, OrderingRequirements, PhysicalExpr};
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;

use datafusion_physical_expr::Partitioning;
use datafusion_physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, ExecutionPlan, InputDistributionRequirements,
    PlanProperties, ReplaceChildrenOptions, SortOrderPushdownResult, StatisticsArgs,
    StatisticsContext,
    execution_plan::{CardinalityEffect, InvariantLevel, LimitBehavior, check_default_invariants},
    expressions::PhysicalSortExpr,
    filter_pushdown::{
        ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
    },
    metrics::MetricsSet,
    projection::ProjectionExec,
    repartition::RepartitionExec,
    union::UnionExec,
};
use vortex_datafusion::VortexSource;

/// Keeps a scan's snapshot directories alive for the FULL lifetime of the scan —
/// plan-build AND execution. Increments a per-snapshot in-flight-scan ref-count on
/// creation and decrements it on `Drop` (when the scan's `ExecutionPlan` and all its
/// output streams have been dropped). Snapshot GC/cleanup skips any dir with a live
/// ref, so a long-running query (e.g. a 139s analytical scan) cannot have its Vortex
/// segment files deleted out from under it by a concurrent compaction. This replaces
/// the brittle time-based grace, which a query slower than the grace would outlive.
///
/// Object-native data files instead use retention T; these references do not
/// hold back their retirement sweep.
///
/// Correctness of snapshot-folder cleanup rests on the listing-flip invariant:
/// a scan captures its snapshot ids under `listing_fence.read()`, and a compaction's flip takes `listing_fence.write()`,
/// so after the flip no NEW scan can reference the superseded snapshot — its ref-count
/// only decreases, and cleanup that observes count 0 can delete it safely.
#[derive(Debug)]
pub(crate) struct SnapshotScanRef {
    refs: Arc<Mutex<SnapshotScanRefs>>,
    snapshot_ids: Vec<String>,
    /// This guard's place in the order guards were taken in (see
    /// [`SnapshotScanRefs::pins`]).
    pin: u64,
    /// The latest time, in [`crate::boot_clock::now_ns`] nanoseconds, at which
    /// the captured files were known to be current (see
    /// [`Self::files_current_at`]); `0` when never. Only moves forward.
    current_at_boot_ns: AtomicU64,
    /// The inline rows a scan was planned from ([`Self::for_scan`]). Each
    /// entry holds its charge in the query memory pool, so the rows a plan or
    /// its streams copied out of them stay counted until the scan is done, as
    /// the files stay pinned. `None` for a guard that pins files only.
    _inline_rows: Option<InlineRows>,
}

/// The inline view entries a [`SnapshotScanRef`] holds.
struct InlineRows(Arc<Vec<Arc<super::inlined_cache::InlinedViewEntry>>>);

impl std::fmt::Debug for InlineRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "InlineRows({} entries)", self.0.len())
    }
}

/// When a scan of a table that serves another instance's writes must stop
/// reading: a file named by a view confirmed current at `X` stays in storage
/// until at least `X + retention`, because the commit that removes it comes
/// after `X` and the writer keeps a removed file for the data-file retention
/// after its sweep observes the removal (see
/// [`crate::metastore_layout::data_file_retention`]). A scan still reading
/// past the latest such `X` of its guard plus the retention stops with
/// [`crate::dataset_storage::QueryReadError::OutlivedFiles`] rather than read
/// a file that may be reclaimed.
///
/// Whether a scan is limited is decided when it is planned, and carried by
/// its plan ([`CayenneAccelerationExec::with_read_deadline`]): a view is
/// cached across a change of role, and a scan planned while this instance
/// writes the table is not limited by what an earlier scan of the same view
/// needed.
///
/// Time is read on [`crate::boot_clock::now_ns`], which counts host suspend
/// as the writer's reclaim does; `Instant` does not on Linux and macOS. A
/// guard never confirmed current, or a clock that cannot be read, counts as
/// past the deadline, as the writer's gate refuses writes then.
#[derive(Debug, Clone)]
pub(crate) struct ReadDeadline {
    retention: std::time::Duration,
    dataset: Arc<str>,
}

impl ReadDeadline {
    pub(crate) fn new(retention: std::time::Duration, dataset: Arc<str>) -> Self {
        Self { retention, dataset }
    }

    /// Whether a scan whose files were last known current at
    /// `current_at_boot_ns` (`0`: never) must stop.
    fn passed(&self, current_at_boot_ns: u64) -> bool {
        if current_at_boot_ns == 0 {
            return true;
        }
        let Some(now) = crate::boot_clock::now_ns() else {
            return true;
        };
        let retention = u64::try_from(self.retention.as_nanos()).unwrap_or(u64::MAX);
        now >= current_at_boot_ns.saturating_add(retention)
    }

    /// Whether a scan of the files `guard` names must stop now.
    pub(crate) fn passed_for(&self, guard: &SnapshotScanRef) -> bool {
        self.passed(guard.current_at_boot_ns())
    }

    fn outlived(&self) -> crate::dataset_storage::QueryReadError {
        crate::dataset_storage::QueryReadError::OutlivedFiles {
            dataset: self.dataset.to_string(),
            retention: self.retention,
        }
    }

    pub(crate) fn error(&self) -> DataFusionError {
        DataFusionError::External(Box::new(self.outlived()))
    }

    /// `inner` for the reads of a scan of the files `guard` names: a read
    /// that would start past this deadline fails instead, as
    /// [`ReadDeadlineStream`] stops, and so does a read that fails after it.
    pub(crate) fn limit_store(
        &self,
        inner: Arc<dyn object_store::ObjectStore>,
        guard: Arc<SnapshotScanRef>,
    ) -> Arc<dyn object_store::ObjectStore> {
        Arc::new(ReadDeadlineStore {
            inner,
            guard,
            deadline: self.clone(),
        })
    }
}

/// See [`ReadDeadline::limit_store`].
#[derive(Debug)]
struct ReadDeadlineStore {
    inner: Arc<dyn object_store::ObjectStore>,
    guard: Arc<SnapshotScanRef>,
    deadline: ReadDeadline,
}

impl ReadDeadlineStore {
    fn outlived(deadline: &ReadDeadline) -> object_store::Error {
        object_store::Error::Generic {
            store: "cayenne",
            source: Box::new(deadline.outlived()),
        }
    }

    fn check(&self) -> object_store::Result<()> {
        if self.deadline.passed_for(&self.guard) {
            return Err(Self::outlived(&self.deadline));
        }
        Ok(())
    }

    fn after(&self, error: object_store::Error) -> object_store::Error {
        if self.deadline.passed_for(&self.guard) {
            Self::outlived(&self.deadline)
        } else {
            error
        }
    }
}

impl std::fmt::Display for ReadDeadlineStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ReadDeadlineStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for ReadDeadlineStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.check()?;
        let object_store::GetResult {
            payload,
            meta,
            range,
            attributes,
            extensions,
        } = self
            .inner
            .get_opts(location, options)
            .await
            .map_err(|error| self.after(error))?;
        let payload = match payload {
            object_store::GetResultPayload::Stream(stream) => {
                let guard = Arc::clone(&self.guard);
                let deadline = self.deadline.clone();
                object_store::GetResultPayload::Stream(
                    stream
                        .map(move |chunk| {
                            if deadline.passed_for(&guard) {
                                return Err(Self::outlived(&deadline));
                            }
                            chunk
                        })
                        .boxed(),
                )
            }
            file @ object_store::GetResultPayload::File(..) => file,
        };
        Ok(object_store::GetResult {
            payload,
            meta,
            range,
            attributes,
            extensions,
        })
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.check()?;
        self.inner
            .get_ranges(location, ranges)
            .await
            .map_err(|error| self.after(error))
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A scan's output, stopped with [`ReadDeadline::error`] once its deadline
/// passes: checked before each read of the input, so no read starts after
/// it, and applied to an input error that arrives after it, which may be a
/// file reclaimed under a read that started just before. The deadline is
/// read from `guard` at each check, so a later confirmation of the same
/// files extends a scan already running.
struct ReadDeadlineStream {
    input: SendableRecordBatchStream,
    guard: Arc<SnapshotScanRef>,
    deadline: ReadDeadline,
    stopped: bool,
}

impl ReadDeadlineStream {
    fn passed(&self) -> bool {
        self.deadline.passed_for(&self.guard)
    }
}

impl futures::Stream for ReadDeadlineStream {
    type Item = Result<arrow::record_batch::RecordBatch>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.stopped {
            return std::task::Poll::Ready(None);
        }
        if self.passed() {
            self.stopped = true;
            return std::task::Poll::Ready(Some(Err(self.deadline.error())));
        }
        match self.input.poll_next_unpin(cx) {
            std::task::Poll::Ready(Some(Err(_))) if self.passed() => {
                self.stopped = true;
                std::task::Poll::Ready(Some(Err(self.deadline.error())))
            }
            other => other,
        }
    }
}

impl datafusion_execution::RecordBatchStream for ReadDeadlineStream {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

/// Per-snapshot scan refcounts for snapshot-folder cleanup.
#[derive(Debug, Default)]
pub(crate) struct SnapshotScanRefs {
    pub(crate) snapshots: HashMap<String, usize>,
    /// Each live guard, by the order the guards were taken in.
    pins: std::collections::BTreeMap<u64, ScanPin>,
    next_pin: u64,
}

/// A scan capture's pin, taken when the capture starts, before it chooses the
/// listings it reads, and unstamped until [`Self::pin`] records what it
/// listed: a capture in progress may yet list from an in-memory source below
/// any commit, so it holds every release of a retired file
/// ([`SnapshotScanRefs::oldest_listed_at`]). Dropped without [`Self::pin`]
/// (the capture failed), it removes its pin.
pub(crate) struct ScanCapture {
    refs: Arc<Mutex<SnapshotScanRefs>>,
    pin: Option<u64>,
}

impl ScanCapture {
    pub(crate) fn begin(refs: &Arc<Mutex<SnapshotScanRefs>>) -> Self {
        let pin = {
            let mut map = refs.lock();
            let pin = map.next_pin;
            map.next_pin += 1;
            map.pins.insert(
                pin,
                ScanPin {
                    snapshot_ids: Vec::new(),
                    listed_at: None,
                },
            );
            pin
        };
        Self {
            refs: Arc::clone(refs),
            pin: Some(pin),
        }
    }

    /// The capture's guard, holding the pin it took when it started, now
    /// naming `snapshot_ids` and stamped `listed_at`: the lowest catalog
    /// commit its files were listed at, `None` when some were listed from no
    /// catalog state. The guard also holds `inline_rows` for as long as it
    /// pins the files.
    pub(crate) fn pin(
        mut self,
        snapshot_ids: Vec<String>,
        inline_rows: Arc<Vec<Arc<super::inlined_cache::InlinedViewEntry>>>,
        listed_at: Option<u64>,
    ) -> Arc<SnapshotScanRef> {
        let pin = self.pin.take();
        SnapshotScanRef::pinned(
            Arc::clone(&self.refs),
            snapshot_ids,
            Some(InlineRows(inline_rows)),
            listed_at,
            pin,
        )
    }
}

impl Drop for ScanCapture {
    fn drop(&mut self) {
        if let Some(pin) = self.pin {
            self.refs.lock().pins.remove(&pin);
        }
    }
}

/// What a live [`SnapshotScanRef`] read its files from.
#[derive(Debug)]
struct ScanPin {
    snapshot_ids: Vec<String>,
    /// The lowest catalog commit its files were listed at, `None` when some
    /// were listed from no catalog state
    /// ([`crate::metastore::state_reader::DatasetStateReader::commit`]).
    listed_at: Option<u64>,
}

impl SnapshotScanRefs {
    /// The place the next guard taken will have: every live guard was taken
    /// before it.
    pub(crate) fn next_pin(&self) -> u64 {
        self.next_pin
    }

    /// Each live guard's place and snapshot ids, oldest first.
    pub(crate) fn pins(&self) -> impl Iterator<Item = (u64, &[String])> {
        self.pins
            .iter()
            .map(|(pin, held)| (*pin, held.snapshot_ids.as_slice()))
    }

    /// The lowest catalog commit a live guard's files were listed at, `0`
    /// while a guard of files listed from no catalog state, or a capture still
    /// in progress ([`ScanCapture`]), is live, and `None` while no guard is. A file retired by the state at commit `c` is
    /// in no listing read at `c` or later, so only a guard below `c` can read
    /// it.
    pub(crate) fn oldest_listed_at(&self) -> Option<u64> {
        self.pins
            .values()
            .map(|held| held.listed_at.unwrap_or(0))
            .min()
    }
}

impl SnapshotScanRef {
    /// Increment the in-flight-scan ref-count for each snapshot id and return
    /// a guard that releases the references on drop.
    /// A guard of files listed from no catalog state, which holds every
    /// release of a retired file while it lives
    /// ([`SnapshotScanRefs::oldest_listed_at`]), unless
    /// [`Self::record_compaction_listing`] stamps it.
    pub(crate) fn new(refs: Arc<Mutex<SnapshotScanRefs>>, snapshot_ids: Vec<String>) -> Arc<Self> {
        Self::pinned(refs, snapshot_ids, None, None, None)
    }

    /// Stamp the guard of a compaction, taken before it listed its files, with
    /// the catalog commit it listed them at. Only the commit read with the
    /// files will do: they name none retired at that commit or before.
    pub(super) fn record_compaction_listing(&self, commit: u64) {
        if let Some(held) = self.refs.lock().pins.get_mut(&self.pin) {
            held.listed_at = Some(held.listed_at.map_or(commit, |listed| listed.min(commit)));
        }
    }

    /// The guard of a pin taken now, or of `taken`, the pin a
    /// [`ScanCapture`] took when it started.
    fn pinned(
        refs: Arc<Mutex<SnapshotScanRefs>>,
        snapshot_ids: Vec<String>,
        inline_rows: Option<InlineRows>,
        listed_at: Option<u64>,
        taken: Option<u64>,
    ) -> Arc<Self> {
        let pin = {
            let mut map = refs.lock();
            for id in &snapshot_ids {
                *map.snapshots.entry(id.clone()).or_insert(0) += 1;
            }
            let pin = taken.unwrap_or_else(|| {
                let pin = map.next_pin;
                map.next_pin += 1;
                pin
            });
            map.pins.insert(
                pin,
                ScanPin {
                    snapshot_ids: snapshot_ids.clone(),
                    listed_at,
                },
            );
            pin
        };
        Arc::new(Self {
            refs,
            snapshot_ids,
            pin,
            current_at_boot_ns: AtomicU64::new(0),
            _inline_rows: inline_rows,
        })
    }

    /// Record that the captured files were current at `boot_ns`
    /// ([`crate::boot_clock::now_ns`]; `None` when the clock could not be
    /// read, which records nothing): when a read of the dataset head that
    /// found this guard's view current was sent, or when the instance that
    /// writes the table captured it. Keeps the latest time recorded: the
    /// guard is shared by every scan planned from its view, and a later
    /// confirmation keeps the same files for longer, including for a scan
    /// already running.
    pub(crate) fn files_current_at(&self, boot_ns: Option<u64>) {
        if let Some(boot_ns) = boot_ns {
            self.current_at_boot_ns
                .fetch_max(boot_ns.max(1), Ordering::AcqRel);
        }
    }

    /// When the captured files were last known current; `0` when never.
    pub(crate) fn current_at_boot_ns(&self) -> u64 {
        self.current_at_boot_ns.load(Ordering::Acquire)
    }
}

impl Drop for SnapshotScanRef {
    fn drop(&mut self) {
        let mut map = self.refs.lock();
        map.pins.remove(&self.pin);
        for id in &self.snapshot_ids {
            if let Some(count) = map.snapshots.get_mut(id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    map.snapshots.remove(id);
                }
            }
        }
    }
}

/// Wrapper for Cayenne acceleration execution plans.
/// This is used to identify Cayenne-specific table scans from within the physical plan, once references to the table is lost from the logical plan.
#[derive(Debug)]
pub struct CayenneAccelerationExec {
    inner: Arc<dyn ExecutionPlan>,
    scan_identity: OnceLock<Option<Arc<ScanIdentity>>>,
    /// Concurrent split decodes this plan runs, summed over the whole subtree —
    /// the quantity each output partition's scan charge takes a share of.
    /// Plan-time-stable, so it is computed once rather than re-walking the subtree
    /// on every partition's `execute` (a base+delta plan is `2N + 18` nodes for N
    /// protected snapshots). `None` when the plan reaches no file-backed source and
    /// the accounting does not apply.
    decode_concurrency: OnceLock<Option<usize>>,
    /// In-flight-scan ref-count guard for the snapshot dirs this scan reads. Held
    /// for the plan's lifetime AND injected into each output stream by `execute`,
    /// so the snapshots stay GC-protected until execution completes. `None` for the
    /// inner per-snapshot wrappers; set on the outermost wrapper `scan()` returns.
    /// MUST be carried through every plan-rewriting method (`with_new_children`,
    /// `with_fetch`, `try_swapping_with_projection`, `reset_state`) or a concurrent
    /// compaction could GC a snapshot mid-execution.
    scan_guard: Option<Arc<SnapshotScanRef>>,
    /// When this scan stops reading `scan_guard`'s files (see [`ReadDeadline`]):
    /// set when the scan is planned while its table serves another instance's
    /// writes, `None` otherwise. Carried through every plan-rewriting method
    /// with `scan_guard`.
    read_deadline: Option<ReadDeadline>,
    maintained_aggregates: Option<Arc<MaintainedAggregateRegistry>>,
    maintained_aggregate_epoch: u64,
    /// Column-statistics overlay sourced from the table's maintained optimizer
    /// aggregate (live min/max + integer NDV), aligned to the inner plan's
    /// output schema. Consumed in [`Self::statistics_with_overlay`] to refill
    /// column stats the Cayenne base+delta `UnionExec` drops to
    /// `Precision::Absent` via `DataFusion`'s generic `col_stats_union`
    optimizer_column_overlay: Option<Arc<Statistics>>,
    /// The dataset this scan reads, carried only so a query-pool refusal can
    /// name it (see [`scan_memory_refusal`]). `None` on plans built outside the
    /// table provider's `scan()`, which costs the message a name and nothing
    /// else — no execution behaviour reads this.
    table_name: Option<Arc<str>>,
    /// The point-lookup index decision made while planning this scan. This is
    /// stable plan metadata for `EXPLAIN`; execution does not consult it.
    lookup_index: Option<LookupIndexExplain>,
    /// The table's per-file aggregate cache, set only on a scan whose file rows
    /// no key deletion, protected snapshot or cold tier can change, so a partial
    /// aggregate above it may answer whole files from the cache (see
    /// [`super::file_aggregate_cache`]). `None` everywhere else.
    file_aggregate_cache: Option<Arc<super::file_aggregate_cache::FileAggregateCache>>,
    /// Whether the table's files are read over a network.
    remote_store: bool,
}

impl CayenneAccelerationExec {
    /// Creates a new `CayenneAccelerationExec` wrapping the given execution plan.
    #[must_use]
    pub fn new(inner: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            inner,
            scan_identity: OnceLock::new(),
            decode_concurrency: OnceLock::new(),
            scan_guard: None,
            read_deadline: None,
            maintained_aggregates: None,
            maintained_aggregate_epoch: 0,
            optimizer_column_overlay: None,
            table_name: None,
            lookup_index: None,
            file_aggregate_cache: None,
            remote_store: false,
        }
    }

    /// As [`Self::new`], but carries an in-flight-scan ref-count guard so the
    /// snapshot dirs this scan reads are not GC'd until execution completes.
    #[must_use]
    pub(crate) fn with_guard(inner: Arc<dyn ExecutionPlan>, guard: Arc<SnapshotScanRef>) -> Self {
        Self {
            inner,
            scan_identity: OnceLock::new(),
            decode_concurrency: OnceLock::new(),
            scan_guard: Some(guard),
            read_deadline: None,
            maintained_aggregates: None,
            maintained_aggregate_epoch: 0,
            optimizer_column_overlay: None,
            table_name: None,
            lookup_index: None,
            file_aggregate_cache: None,
            remote_store: false,
        }
    }

    /// Creates a new `CayenneAccelerationExec` carrying maintained aggregate
    /// state captured at the table scan visibility epoch.
    #[must_use]
    pub fn new_with_maintained_aggregates(
        inner: Arc<dyn ExecutionPlan>,
        maintained_aggregates: Arc<MaintainedAggregateRegistry>,
        maintained_aggregate_epoch: u64,
    ) -> Self {
        Self {
            inner,
            scan_identity: OnceLock::new(),
            decode_concurrency: OnceLock::new(),
            scan_guard: None,
            read_deadline: None,
            maintained_aggregates: Some(maintained_aggregates),
            maintained_aggregate_epoch,
            optimizer_column_overlay: None,
            table_name: None,
            lookup_index: None,
            file_aggregate_cache: None,
            remote_store: false,
        }
    }

    /// As [`Self::new_with_maintained_aggregates`], but also carries an in-flight-scan
    /// ref-count guard. Used for the outermost wrapper `scan()` returns when the table
    /// has maintained aggregates, so the result carries BOTH the GC-protection guard
    /// and the captured aggregate state.
    #[must_use]
    pub(crate) fn with_guard_and_maintained_aggregates(
        inner: Arc<dyn ExecutionPlan>,
        guard: Arc<SnapshotScanRef>,
        maintained_aggregates: Arc<MaintainedAggregateRegistry>,
        maintained_aggregate_epoch: u64,
    ) -> Self {
        Self {
            inner,
            scan_identity: OnceLock::new(),
            decode_concurrency: OnceLock::new(),
            scan_guard: Some(guard),
            read_deadline: None,
            maintained_aggregates: Some(maintained_aggregates),
            maintained_aggregate_epoch,
            optimizer_column_overlay: None,
            table_name: None,
            lookup_index: None,
            file_aggregate_cache: None,
            remote_store: false,
        }
    }

    /// Attaches a column-statistics overlay sourced from the table's maintained
    /// optimizer aggregate (live min/max + integer NDV). At
    /// [`Self::statistics_with_overlay`] this refills only the columns the Cayenne
    /// base+delta `UnionExec` wiped to `Precision::Absent`, restoring the
    /// join-key signal `JoinSelection` needs without overriding any surviving
    /// child statistic. A `None` overlay (cold aggregate) is a no-op.
    #[must_use]
    pub(crate) fn with_optimizer_column_overlay(
        mut self,
        overlay: Option<Arc<Statistics>>,
    ) -> Self {
        self.optimizer_column_overlay = overlay;
        self
    }

    /// Records the dataset this scan reads, so a query-pool refusal can name it
    /// rather than leaving an operator to work out which of their datasets ran
    /// out of memory. Diagnostic only — nothing on the execution path reads it.
    #[must_use]
    pub(crate) fn with_table_name(mut self, table_name: impl Into<Arc<str>>) -> Self {
        self.table_name = Some(table_name.into());
        self
    }

    /// Stop this scan at `read_deadline`, counted from when its guard's files
    /// were last known current (see [`ReadDeadline`]); `None` leaves it
    /// unlimited.
    #[must_use]
    pub(crate) fn with_read_deadline(mut self, read_deadline: Option<ReadDeadline>) -> Self {
        self.read_deadline = read_deadline;
        self
    }

    /// Attaches the scan-local lookup-index decision for `EXPLAIN`.
    #[must_use]
    pub(crate) fn with_lookup_index(mut self, lookup_index: Option<LookupIndexExplain>) -> Self {
        self.lookup_index = lookup_index;
        self
    }

    /// Lets a partial aggregate above this scan answer whole files from
    /// `cache`. Only for a scan whose file rows are exactly what its files and
    /// their position deletes hold.
    #[must_use]
    pub(crate) fn with_file_aggregate_cache(
        mut self,
        cache: Option<Arc<super::file_aggregate_cache::FileAggregateCache>>,
    ) -> Self {
        self.file_aggregate_cache = cache;
        self
    }

    /// The per-file aggregate cache a partial aggregate above this scan may use.
    pub(crate) fn file_aggregate_cache(
        &self,
    ) -> Option<&Arc<super::file_aggregate_cache::FileAggregateCache>> {
        self.file_aggregate_cache.as_ref()
    }

    /// Says whether the table's files are read over a network.
    #[must_use]
    pub(crate) fn with_remote_store(mut self, remote_store: bool) -> Self {
        self.remote_store = remote_store;
        self
    }

    pub(crate) fn reads_remote_store(&self) -> bool {
        self.remote_store
    }

    /// Returns the maintained aggregate registry and scan epoch captured for
    /// this table scan, if aggregate maintenance is enabled for the table.
    #[must_use]
    pub(crate) fn maintained_aggregates(&self) -> Option<(&Arc<MaintainedAggregateRegistry>, u64)> {
        self.maintained_aggregates
            .as_ref()
            .map(|registry| (registry, self.maintained_aggregate_epoch))
    }

    /// Rewrap `inner`, preserving this node's carry-through state — the in-flight
    /// scan guard AND any maintained-aggregate registry — so both survive the
    /// optimizer transforms applied by the plan-rewriting trait methods
    /// (`with_new_children`, `with_fetch`, `try_swapping_with_projection`).
    fn with_child(
        &self,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] =
            children
                .try_into()
                .map_err(|children: Vec<Arc<dyn ExecutionPlan>>| {
                    DataFusionError::External(
                        super::Error::InvalidChildrenCount {
                            children_count: children.len(),
                        }
                        .into(),
                    )
                })?;
        Ok(Arc::new(self.wrap_rewritten_child(input)))
    }

    /// The child's statistics, with column statistics the child left `Absent`
    /// refilled from the optimizer column overlay.
    ///
    /// The overlay is a per-table (global) aggregate: its min/max/NDV describe
    /// the whole table, not any single partition. Only the table-wide aggregate
    /// stats (`partition == None`) may be refilled from it. Per-partition stats
    /// (`partition == Some(_)`) pass through unchanged — filling them from the
    /// global aggregate would misstate a partition's statistics and mislead
    /// partition-level pruning/optimization.
    fn statistics_with_overlay(
        &self,
        child_stats: Arc<Statistics>,
        partition: Option<usize>,
    ) -> Arc<Statistics> {
        let Some(overlay) = self
            .optimizer_column_overlay
            .as_ref()
            .filter(|_| partition.is_none())
        else {
            return child_stats;
        };
        Arc::new(restore_absent_column_statistics(
            Arc::unwrap_or_clone(child_stats),
            overlay,
        ))
    }

    fn wrap_rewritten_child(&self, inner: Arc<dyn ExecutionPlan>) -> Self {
        // A rewrite that keeps the output schema (children, limit, sort, dynamic
        // filters) keeps the optimizer column overlay aligned with it. A
        // projection changes the columns, and `try_swapping_with_projection`
        // projects the overlay with them.
        Self {
            inner,
            scan_identity: OnceLock::new(),
            decode_concurrency: OnceLock::new(),
            scan_guard: self.scan_guard.clone(),
            read_deadline: self.read_deadline.clone(),
            maintained_aggregates: self.maintained_aggregates.clone(),
            maintained_aggregate_epoch: self.maintained_aggregate_epoch,
            optimizer_column_overlay: self.optimizer_column_overlay.clone(),
            table_name: self.table_name.clone(),
            lookup_index: self.lookup_index.clone(),
            file_aggregate_cache: self.file_aggregate_cache.clone(),
            remote_store: self.remote_store,
        }
    }

    /// `partition`'s share of the concurrent split decodes beneath this plan — or
    /// `None` when the plan decodes no file, which is also what keeps the
    /// accounting off it entirely.
    ///
    /// The division is what keeps the charge honest: [`plan_decode_concurrency`]
    /// returns a subtree TOTAL, and Cayenne's round-robin `RepartitionExec` sits
    /// beneath this wrapper, so one file scan's splits are commonly spread over
    /// many accounted output partitions. Charging each of them the full total
    /// would over-reserve the pool by that factor and refuse queries that fit.
    ///
    /// See [`partition_decode_share`] for how a total that does not divide evenly
    /// is split, and [`output_decode_share`] for when a share may be zero.
    pub(super) fn decode_fan_out(&self, partition: usize) -> Option<usize> {
        let total = (*self
            .decode_concurrency
            .get_or_init(|| plan_decode_concurrency(&self.inner)))?;
        let partitions = self
            .properties()
            .output_partitioning()
            .partition_count()
            .max(1);
        Some(output_decode_share(
            &self.inner,
            total,
            partitions,
            partition,
        ))
    }

    /// Returns a stable identity for the underlying scan source, derived from
    /// the `FileScanConfig`'s `object_store_url` plus the sorted set of file
    /// paths backing the inner `DataSourceExec`.
    ///
    /// Two `CayenneAccelerationExec` nodes that scan the same set of physical
    /// files return the same identity, which is the precondition for sharing a
    /// runtime dynamic filter across them (see the cross-scan filter sharing
    /// workstream documented in `crates/cayenne/src/optimizer_rules.rs`).
    ///
    /// Returns `None` if the inner plan does not contain a `DataSourceExec`
    /// whose `DataSource` is a `FileScanConfig` with at least one file. Mixed
    /// inlined-data scans use a `UnionExec`; their in-memory branch is ignored
    /// and the identity is derived from the file-backed branch. The identity
    /// intentionally ignores ordering of files within partitions and projection
    /// differences — it is purely a per-table fingerprint.
    ///
    /// The `object_store_url` is required to disambiguate two stores that
    /// happen to contain the same relative paths (e.g. two different S3
    /// buckets both with `part-000.vortex`). Without it the identity would
    /// silently collide when paths are stored as relative locations.
    #[must_use]
    pub(crate) fn scan_identity(&self) -> Option<Arc<ScanIdentity>> {
        self.scan_identity
            .get_or_init(|| compute_scan_identity(&self.inner))
            .as_ref()
            .map(Arc::clone)
    }

    /// Returns the dynamic filters currently pushed into this Cayenne scan.
    ///
    /// These filters originate from `DataFusion`'s hash-join dynamic-filter
    /// pass. They are safe to share only when an optimizer has proven the target
    /// scan is equi-joined on every referenced column.
    #[must_use]
    pub(crate) fn dynamic_filters(&self) -> Vec<ScanDynamicFilter> {
        let mut filters = Vec::new();
        for file_scan_config in file_scan_configs(&self.inner) {
            if let Some(filter) = file_scan_config.file_source().filter() {
                collect_dynamic_filters(&filter, &mut filters);
            }
        }
        filters
    }

    /// Whether any underlying file source evaluates a filter on its rows: a
    /// static predicate or a dynamic join filter.
    ///
    /// Whole-file statistics (`num_rows`, per-column `sum`/`min`/`max`) describe
    /// every row of a file, so a stats-based aggregate fold
    /// ([`crate::stats_aggregate`]) must decline when a filter is evaluated: the
    /// metadata cannot answer an aggregate over a row subset. A scan whose only
    /// restriction is the conjuncts its listed files prove reads every row of
    /// those files, so their statistics describe its rows. See
    /// [`plan_has_row_filter`].
    #[must_use]
    pub(crate) fn has_row_filter(&self) -> bool {
        plan_has_row_filter(&self.inner)
    }

    /// The predicate every row this scan produces satisfied: no conjuncts when it
    /// produces every live row of the table, or `None` when the wrapped plan does
    /// something to its rows that a predicate cannot describe. A maintained
    /// aggregate view describes the live rows its own filter selects, so the
    /// maintained-aggregate rewrite may substitute the view for this scan only
    /// when the two predicates are the same. See [`plan_relation_predicate`].
    #[must_use]
    pub(crate) fn relation_predicate(&self) -> Option<PredicateConjuncts> {
        plan_relation_predicate(&self.inner)
    }

    /// Whether every column this scan outputs is the stored table column of the
    /// same name. See [`plan_outputs_table_columns`].
    #[must_use]
    pub(crate) fn outputs_table_columns(&self) -> bool {
        plan_outputs_table_columns(&self.inner)
    }

    /// Push additional dynamic filters into the underlying file source.
    ///
    /// Returns `Ok(None)` when the scan source declined all filters or the inner
    /// plan is not a simple file scan.
    ///
    /// # Errors
    ///
    /// Returns an error when rebuilding the underlying `DataSourceExec` with the
    /// additional filters fails.
    pub(crate) fn with_additional_dynamic_filters(
        &self,
        filters: &[Arc<dyn PhysicalExpr>],
        config: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(inner) =
            push_dynamic_filters_to_data_source(Arc::clone(&self.inner), filters, config)?
        else {
            return Ok(None);
        };

        Ok(Some(Arc::new(self.wrap_rewritten_child(inner))))
    }
}

/// Refills the `Precision::Absent` `num_rows` and per-column `distinct_count`
/// (NDV) in `child` from `overlay`, restoring the table size and join-key NDV
/// that the Cayenne base+delta `UnionExec` drops. A stat-less branch (e.g. a
/// `collect_stats=false` scan during pending deletions) makes the union return
/// `num_rows = Absent` — the `(Absent, _) => Absent` rule discards the known
/// per-branch counts — and makes `col_stats_union` drop NDV.
///
/// `UnionExec` can't fix this itself: an `Absent` branch means *unknown*, not
/// *empty*, so it must drop the NDV, which isn't additive across branches of
/// unknown overlap. The repair belongs here because only the Cayenne scan owns
/// the out-of-band metadata the union can't see — the incrementally-maintained
/// per-table aggregate (HLL-derived integer NDV over base+delta).
///
/// Deliberately does NOT restore min/max. A range predicate against an exact
/// bound — an append-refresh `ts > watermark` (watermark == the column max) or
/// a retention `ts < cutoff` — makes `DataFusion`'s interval analysis build an
/// empty interval `[max+1, max]`; casting it back trips `Interval::try_new`'s
/// `lower <= upper` assertion (`Err`), failing the query. Build-side selection
/// reads only `total_byte_size`/`num_rows`, and join-cardinality estimation
/// prefers NDV when present, so the restored NDV is what carries the estimate —
/// min/max are not needed here and only re-introduce the assertion hazard.
///
/// The refilled NDV is capped at the child's `num_rows`: a column cannot have
/// more distinct values than it has rows. The overlay NDV is the whole-table HLL
/// aggregate, which only ever GROWS — it is never shrunk on a delete, an
/// upsert-supersede, or a retention drop, and is not filter-aware — so on a
/// churned or selectively-filtered scan it can exceed the child's live row count.
/// Without the cap that never-shrink over-count would inflate the per-key NDV and
/// mis-drive `estimate_inner_join_cardinality`.
fn restore_absent_column_statistics(mut child: Statistics, overlay: &Statistics) -> Statistics {
    if child.column_statistics.len() != overlay.column_statistics.len() {
        return child;
    }
    // Backfill an Absent num_rows from the overlay's maintained whole-table count
    if matches!(child.num_rows, Precision::Absent)
        && matches!(overlay.num_rows, Precision::Exact(n) | Precision::Inexact(n) if n > 0)
    {
        child.num_rows = overlay.num_rows;
    }
    let child_num_rows = child.num_rows;
    for (col, src) in child
        .column_statistics
        .iter_mut()
        .zip(overlay.column_statistics.iter())
    {
        if matches!(col.distinct_count, Precision::Absent) {
            col.distinct_count = cap_distinct_count_at_rows(src.distinct_count, child_num_rows);
        }
    }
    child
}

/// The optimizer column overlay of a scan whose output `projection` takes, from
/// `overlay`, the overlay of the scan beneath it: the statistics `DataFusion`'s
/// own projection derives for each expression (a column keeps its own, a cast
/// that only changes the encoding keeps the values' distinct count, anything
/// it cannot reason about is unknown), so the scan reports what the projection
/// above it would have. `None` when `overlay` is not aligned with the
/// projection's input, or the projection cannot be applied to it, which leaves
/// the projected scan without an overlay rather than with misattributed
/// statistics.
fn projected_column_overlay(
    overlay: &Statistics,
    projection: &ProjectionExec,
) -> Option<Statistics> {
    let input_schema = projection.input().schema();
    if overlay.column_statistics.len() != input_schema.fields().len() {
        return None;
    }
    projection
        .projection_expr()
        .project_statistics_with_input_schema(overlay.clone(), &input_schema, &projection.schema())
        .ok()
}

/// Clamp an NDV (`distinct_count`) to a row count — a column cannot have more
/// distinct values than it has rows. Returns the NDV unchanged when either side
/// is unknown or it is already within bounds; a clamped value is `Inexact`
/// (it is a derived bound, not a measured count).
fn cap_distinct_count_at_rows(
    distinct_count: Precision<usize>,
    num_rows: Precision<usize>,
) -> Precision<usize> {
    match (distinct_count.get_value(), num_rows.get_value()) {
        (Some(&ndv), Some(&rows)) if ndv > rows => Precision::Inexact(rows),
        _ => distinct_count,
    }
}

fn compute_scan_identity(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<ScanIdentity>> {
    let file_scan_configs = file_scan_configs(plan);
    let first_file_scan_config = file_scan_configs.first()?;
    let object_store_url = first_file_scan_config.object_store_url.as_str();
    if file_scan_configs
        .iter()
        .any(|file_scan_config| file_scan_config.object_store_url.as_str() != object_store_url)
    {
        return None;
    }

    let mut paths: Vec<String> = file_scan_configs
        .iter()
        .flat_map(|file_scan_config| file_scan_config.file_groups.iter())
        .flat_map(datafusion_datasource::file_groups::FileGroup::iter)
        .map(|pf| pf.object_meta.location.to_string())
        .collect();

    if paths.is_empty() {
        return None;
    }

    paths.sort();
    paths.dedup();
    Some(Arc::new(ScanIdentity {
        object_store_url: Arc::from(object_store_url),
        paths: Arc::from(paths),
    }))
}

/// Stable identifier for a Cayenne scan source, derived from the
/// `FileScanConfig`'s `object_store_url` plus the sorted set of file paths
/// backing the underlying `DataSourceExec`.
///
/// Equality and hashing are content-based on both the `object_store_url` and
/// the path set, so two `CayenneAccelerationExec` instances over the same
/// logical table compare equal regardless of projection, partitioning, or
/// wrapper-plan differences — and two scans over different stores that happen
/// to share a relative path (e.g. two S3 buckets each with `part-000.vortex`)
/// do *not* collide. The path set is reference-counted so copying a scan
/// identity during optimizer rewrites does not clone every file path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ScanIdentity {
    object_store_url: Arc<str>,
    paths: Arc<[String]>,
}

/// A dynamic filter currently attached to a Cayenne scan, plus the scan-local
/// column names the filter references.
#[derive(Clone)]
pub(crate) struct ScanDynamicFilter {
    filter: Arc<dyn PhysicalExpr>,
    columns: BTreeSet<String>,
}

impl ScanDynamicFilter {
    /// Returns the shared dynamic filter expression.
    #[must_use]
    pub(crate) fn filter(&self) -> &Arc<dyn PhysicalExpr> {
        &self.filter
    }

    /// Returns the scan-local column names referenced by this filter.
    #[must_use]
    pub(crate) fn columns(&self) -> &BTreeSet<String> {
        &self.columns
    }
}

fn file_scan_configs(plan: &Arc<dyn ExecutionPlan>) -> Vec<&FileScanConfig> {
    let mut configs = Vec::new();
    collect_file_scan_configs(plan, &mut configs);
    configs
}

/// Whether any file source reachable from `plan` carries a pushed-down filter (a
/// static predicate or a dynamic join filter). Reachability is exactly what
/// [`file_scan_configs`] walks — it descends only identity-preserving wrappers
/// and `UnionExec` (the Cayenne base+delta shape), not arbitrary intermediate
/// operators — so a filter buried under a non-passthrough node is not detected.
/// That matches the intended callers, whose `FileScanConfig`s sit directly under
/// such wrappers: the file-metadata `num_rows` describes the *unfiltered* file,
/// so a consumer reasoning about a scan's live row count — e.g. the deletion
/// filter's delete-aware `num_rows`, which subtracts a whole-table deletion count
/// — must not treat a filtered scan's (subset) count as the whole-table count.
/// A scan restricted by conjuncts its listed files prove reads a subset of the
/// table's files, so it counts as filtered here. Used by the deletion-filter
/// execs.
pub(crate) fn plan_has_pushed_filter(plan: &Arc<dyn ExecutionPlan>) -> bool {
    file_scan_configs(plan).iter().any(|config| {
        config.file_source().filter().is_some() || !proven_conjuncts(config).is_empty()
    })
}

/// Whether any file source under `plan` evaluates a filter on its rows. Unlike
/// [`plan_has_pushed_filter`], a scan restricted only by conjuncts its listed
/// files prove (see `VortexSource::proven_conjuncts`) has none: it reads every
/// row of each file it lists.
pub(crate) fn plan_has_row_filter(plan: &Arc<dyn ExecutionPlan>) -> bool {
    file_scan_configs(plan)
        .iter()
        .any(|config| config.file_source().filter().is_some())
}

/// The conjuncts a Vortex file source no longer evaluates because every file it
/// lists proves them; its rows still satisfy them.
fn proven_conjuncts(config: &FileScanConfig) -> &[Arc<dyn PhysicalExpr>] {
    config
        .file_source()
        .downcast_ref::<VortexSource>()
        .map_or(&[], VortexSource::proven_conjuncts)
}

/// The predicate `plan` applies to the live rows of the table it scans: no
/// conjuncts when it produces every live row, the conjuncts of `P` when it
/// produces exactly the live rows satisfying `P`, and `None` when it cannot be
/// established.
///
/// A query's `WHERE` or `LIMIT` does not have to stay above the scan. Physical
/// `FilterPushdown` hands a predicate to a Vortex source that accepts it, and to
/// a `FilterExec` inside the scan when a branch cannot evaluate it: the in-memory
/// branch that `scan()` already wraps in the query's filters absorbs it, and
/// `UnionExec` wraps each rejecting branch in its own `FilterExec`. Either way the
/// `FilterExec` above the scan is removed. A `LIMIT` in a subquery becomes a fetch
/// inside the scan. So the scan's own subtree is the only place to read either.
///
/// Every path from `plan` to a source that produces rows must apply the same
/// conjuncts, gathered from the `FilterExec`s on the path and the file source's
/// pushed predicate. A path ending in an `EmptyExec` produces no rows, so it
/// constrains nothing. The walk fails closed: only nodes known to pass every row
/// through count, so an operator added later is treated as changing the scan's
/// rows until it is listed here. The deletion-filter execs are listed because
/// they remove only rows that are no longer live, which is the relation a
/// maintained view describes. Any fetch, a volatile or dynamic predicate, paths
/// that disagree, or a plan in which no path produces rows yield `None`.
pub(crate) fn plan_relation_predicate(plan: &Arc<dyn ExecutionPlan>) -> Option<PredicateConjuncts> {
    match relation_rows(plan, &PredicateConjuncts::default())? {
        RelationRows::NoRows => None,
        RelationRows::Matching(predicate) => Some(predicate),
    }
}

/// The rows a path through a scan subtree produces, relative to the table's
/// live rows. See [`plan_relation_predicate`].
enum RelationRows {
    /// None at all: every path ends in an `EmptyExec`.
    NoRows,
    /// Exactly the live rows that satisfy every conjunct.
    Matching(PredicateConjuncts),
}

/// [`plan_relation_predicate`] for the subtree at `plan`, where `applied` holds
/// the conjuncts the `FilterExec`s above it on the path apply.
#[expect(deprecated)]
fn relation_rows(
    plan: &Arc<dyn ExecutionPlan>,
    applied: &PredicateConjuncts,
) -> Option<RelationRows> {
    if plan.fetch().is_some() {
        return None;
    }
    if let Some(data_source_exec) = plan.downcast_ref::<DataSourceExec>() {
        let source = data_source_exec.data_source();
        if let Some(config) = source.downcast_ref::<FileScanConfig>() {
            let mut applied = applied.clone();
            if let Some(predicate) = config.file_source().filter() {
                applied.try_add_predicate(&predicate)?;
            }
            for conjunct in proven_conjuncts(config) {
                applied.try_add_predicate(conjunct)?;
            }
            return Some(RelationRows::Matching(applied));
        }
        return crate::json_shred::reads_memory(source.as_ref())
            .then(|| RelationRows::Matching(applied.clone()));
    }
    if let Some(filter) = plan.downcast_ref::<datafusion_physical_plan::filter::FilterExec>() {
        let mut applied = applied.clone();
        applied.try_add_predicate(filter.predicate())?;
        return relation_rows(filter.input(), &applied);
    }
    if plan.is::<datafusion_physical_plan::empty::EmptyExec>() {
        return Some(RelationRows::NoRows);
    }
    let passes_every_row = plan.is::<CayenneAccelerationExec>()
        || plan.is::<UnionExec>()
        || plan.is::<ProjectionExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec>()
        || plan.is::<datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec>()
        || plan.is::<datafusion_physical_plan::coop::CooperativeExec>()
        || plan.is::<runtime_datafusion::extension::bytes_processed::BytesProcessedExec>()
        || plan.is::<crate::provider::delete::KeyBasedDeletionFilterExec>()
        || plan.is::<crate::provider::delete::Int64PkDeletionFilterExec>();
    if !passes_every_row {
        return None;
    }
    let mut rows = RelationRows::NoRows;
    for child in plan.children() {
        rows = match (rows, relation_rows(child, applied)?) {
            (RelationRows::NoRows, child_rows) => child_rows,
            (matching, RelationRows::NoRows) => matching,
            (RelationRows::Matching(predicate), RelationRows::Matching(child_predicate)) => {
                if predicate != child_predicate {
                    return None;
                }
                RelationRows::Matching(predicate)
            }
        };
    }
    Some(rows)
}

/// Whether every column `plan` outputs is the table column of the same name, with
/// its stored values: every projection in the subtree, a `ProjectionExec` or one
/// pushed into a file source, selects a column under that column's own name.
///
/// A projection pushed into the scan can compute a value and name it after a
/// table column (`c + 1 AS c`), and nothing above the scan can tell that column
/// from the stored one. A maintained view and a dynamic filter both describe the
/// stored values, so neither applies to such a column.
pub(crate) fn plan_outputs_table_columns(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let selects_own_column = |expr: &Arc<dyn PhysicalExpr>, alias: &str| {
        expr.downcast_ref::<Column>()
            .is_some_and(|column| column.name() == alias)
    };
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>()
        && !projection
            .expr()
            .iter()
            .all(|projected| selects_own_column(&projected.expr, &projected.alias))
    {
        return false;
    }
    if let Some(data_source_exec) = plan.downcast_ref::<DataSourceExec>()
        && let Some(config) = data_source_exec
            .data_source()
            .downcast_ref::<FileScanConfig>()
        && let Some(projection) = config.file_source().projection()
        && !projection
            .iter()
            .all(|projected| selects_own_column(&projected.expr, &projected.alias))
    {
        return false;
    }
    plan.children().into_iter().all(plan_outputs_table_columns)
}

/// Splits the file-backed scans under `plan` decode CONCURRENTLY, summed across the
/// whole subtree, or `None` when `plan` decodes no file at all.
///
/// This is the quantity the scan charge is sized from, and the one place the shape
/// of that charge is explained.
///
/// A Vortex file scan is not one decode at a time: it holds
/// `VortexSource::resolved_scan_concurrency` splits in flight per scan partition, so
/// that many canonicalized batches can be resident while the wrapper hands out one.
/// The per-source total is therefore `scan partitions x concurrency`, and summing it
/// over the subtree counts every branch of a base+delta plan rather than only the
/// widest. The concurrency is read off the source instead of recomputed here: it
/// depends on the pushed-down limit and the post-repartitioning target partitions,
/// and a second implementation of that arithmetic would drift from the one the scan
/// actually runs.
///
/// The total is a SUBTREE total, not a per-stream charge. The caller divides it over
/// its own output partitions ([`partition_decode_share`]), because Cayenne inserts a
/// round-robin `RepartitionExec` beneath the accounting wrapper — so a
/// single-partition file scan can sit under many accounted output partitions, and
/// charging each of them the whole subtree total would over-reserve by that factor.
///
/// `None` when nothing under `plan` decodes a file, which is also what gates the
/// accounting: a Cayenne scan unions its file branches with `MemorySourceConfig`
/// branches for the durable inline corpus and the in-RAM CDC tier, and those hand
/// out `RecordBatch` clones of buffers that are already resident and already
/// mirrored into this same pool by the `cayenne:mem_tier` consumer. Charging them
/// again reserves for memory no scan allocated, which can refuse a query on bytes
/// the pool has already been told about — and that is not a corner case, since a
/// `mode: memory` table (the default `mode`) keeps all of its data in the tier. A
/// MIXED plan contributes only its file branches, so the mem-tier half is not
/// multiplied by a file branch's fan-out. Sizing the charge and gating it come from
/// this one walk, so they cannot disagree about which branches decode.
///
/// A file-backed source with no files to read decodes nothing, so it contributes
/// nothing rather than a floor of one.
///
/// A file source that is not a `VortexSource` counts as one decode per partition —
/// its fan-out is unknown, and assuming serial matches the accounting that existed
/// before this scaled anything.
fn plan_decode_concurrency(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if let Some(data_source_exec) = plan.downcast_ref::<DataSourceExec>() {
        let config = data_source_exec
            .data_source()
            .downcast_ref::<FileScanConfig>()?;
        if config.file_groups.iter().map(FileGroup::len).sum::<usize>() == 0 {
            return None;
        }
        let partitions = data_source_exec
            .properties()
            .output_partitioning()
            .partition_count()
            .max(1);
        let concurrency = config
            .file_source()
            .downcast_ref::<VortexSource>()
            .map_or(1, |source| source.resolved_scan_concurrency(config));
        return Some(partitions.saturating_mul(concurrency).max(1));
    }
    plan.children()
        .into_iter()
        .filter_map(plan_decode_concurrency)
        .reduce(usize::saturating_add)
}

/// `partition`'s share of `total` concurrent split decodes spread over `partitions`
/// accounted output streams.
///
/// Every partition takes the quotient and the lowest-numbered ones take a remainder
/// batch each, so the shares sum to exactly `total`. Rounding each share up instead
/// would make the aggregate reservation `partitions * ceil(total / partitions)` —
/// over-reserving by up to `partitions - 1` batches whenever the total does not
/// divide evenly, which a mixed base+delta plan routinely does, and refusing queries
/// that fit.
///
/// With fewer decodes than partitions some streams take a zero share;
/// [`output_decode_share`] decides whether that zero stands.
fn partition_decode_share(total: usize, partitions: usize, partition: usize) -> usize {
    let partitions = partitions.max(1);
    let extra = usize::from(partition < total % partitions);
    (total / partitions) + extra
}

/// The decode share an accounted output stream of `inner` pre-charges.
///
/// Under a round-robin `RepartitionExec`, the repartition's input tasks run every
/// decode and its output streams only receive batches, so a zero share stands: that
/// stream charges nothing before a poll and only the batch it emits after one.
/// Flooring it at one would charge one estimated batch per output partition, so a
/// one-file scan fanned out to 64 partitions would hold 64 initial estimates for one
/// decode.
///
/// Anywhere else an output stream is the inner partition that decodes, and the
/// shares are spread by index rather than by which partition holds a file, so every
/// stream charges at least one batch.
fn output_decode_share(
    inner: &Arc<dyn ExecutionPlan>,
    total: usize,
    partitions: usize,
    partition: usize,
) -> usize {
    let share = partition_decode_share(total, partitions, partition);
    let receives_round_robin = inner
        .downcast_ref::<RepartitionExec>()
        .is_some_and(|repartition| {
            matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
        });
    if receives_round_robin {
        share
    } else {
        share.max(1)
    }
}

/// Counts file-backed scan sources (snapshot generations) and the total files
/// across them in `plan`, returning `(snapshots_scanned, files_scanned)`.
///
/// Unlike [`file_scan_configs`], this walks the WHOLE subtree and does not stop at
/// non-identity-preserving wrappers: for read-amplification reporting we want every
/// `DataSourceExec` that touches disk regardless of the per-snapshot deletion filter,
/// sort, or other operator sitting above it.
fn count_file_scan_sources(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize) {
    let mut snapshots = 0;
    let mut files = 0;
    accumulate_file_scan_sources(plan, &mut snapshots, &mut files);
    (snapshots, files)
}

fn accumulate_file_scan_sources(
    plan: &Arc<dyn ExecutionPlan>,
    snapshots: &mut usize,
    files: &mut usize,
) {
    if let Some(data_source_exec) = plan.downcast_ref::<DataSourceExec>() {
        if let Some(file_scan_config) = data_source_exec
            .data_source()
            .downcast_ref::<FileScanConfig>()
        {
            *snapshots += 1;
            *files += file_scan_config
                .file_groups
                .iter()
                .map(FileGroup::len)
                .sum::<usize>();
        }
        return;
    }
    for child in plan.children() {
        accumulate_file_scan_sources(child, snapshots, files);
    }
}

/// Walks `plan` looking for underlying file-backed `DataSourceExec` nodes,
/// descending only through a whitelist of operators that are known to preserve
/// scan identity, plus `UnionExec` for mixed file + inlined-memory scans.
///
/// Cayenne plans typically wrap the data source in transparent or
/// near-transparent operators: `ProjectionExec`, `RepartitionExec`,
/// `CoalesceBatchesExec`, `CoalescePartitionsExec`, plus the runtime's
/// `BytesProcessedExec` / `SchemaCastScanExec` and the cayenne-internal
/// `InexactStatsExec`. Any one of those may sit between
/// `CayenneAccelerationExec` and the `DataSourceExec`.
///
/// Cayenne tables with inlined rows add a `UnionExec` whose file-backed branch
/// should still participate in dynamic-filter sharing. Non-file children such
/// as `MemoryExec` are ignored; they stay unfiltered because inline batches are
/// intentionally small.
///
/// Anything else with a single child (e.g. `FilterExec`, `SortExec`,
/// `LimitExec`, an unfamiliar custom node) is *not* identity-preserving for
/// our purposes — it may change cardinality, ordering, or the file-set
/// semantics the identity relies on. Collecting no file scans is safer than
/// misattributing identity: the worst that happens is dynamic-filter sharing is
/// conservatively disabled.
fn collect_file_scan_configs<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    configs: &mut Vec<&'a FileScanConfig>,
) {
    if let Some(data_source_exec) = plan.downcast_ref::<DataSourceExec>() {
        if let Some(file_scan_config) = data_source_exec
            .data_source()
            .downcast_ref::<FileScanConfig>()
        {
            configs.push(file_scan_config);
        }
        return;
    }

    if plan.is::<UnionExec>() {
        for child in plan.children() {
            collect_file_scan_configs(child, configs);
        }
        return;
    }

    if !is_identity_preserving_wrapper(plan) {
        return;
    }

    let children = plan.children();
    if children.len() != 1 {
        return;
    }

    collect_file_scan_configs(children[0], configs);
}

/// Returns `true` if `plan` is a known transparent / near-transparent wrapper
/// that preserves the underlying scan's identity (same file set, same logical
/// rows, just resharded / renamed / instrumented).
///
/// The check is by-type for the wrappers we have in-scope, and by `name()` for
/// the ones that live in other crates or are crate-private. Adding a new
/// wrapper requires touching this function explicitly — that's intentional;
/// it stops a future operator from silently being treated as transparent.
#[expect(deprecated)]
fn is_identity_preserving_wrapper(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.is::<ProjectionExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<datafusion_physical_plan::coalesce_batches::CoalesceBatchesExec>()
        || plan.is::<datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec>()
        || plan.is::<CayenneAccelerationExec>()
    {
        return true;
    }

    // Cross-crate / crate-private wrappers we can't downcast to without
    // pulling in their concrete types: match by the stable `name()` string.
    matches!(
        plan.name(),
        "BytesProcessedExec" | "SchemaCastScanExec" | "InexactStatsExec"
    )
}

fn collect_dynamic_filters(expr: &Arc<dyn PhysicalExpr>, filters: &mut Vec<ScanDynamicFilter>) {
    if let Some(dynamic_filter) = expr.downcast_ref::<DynamicFilterPhysicalExpr>() {
        if let Some(columns) = dynamic_filter_column_names(dynamic_filter) {
            filters.push(ScanDynamicFilter {
                filter: Arc::clone(expr),
                columns,
            });
        }
        return;
    }

    for child in expr.children() {
        collect_dynamic_filters(child, filters);
    }
}

fn dynamic_filter_column_names(
    dynamic_filter: &DynamicFilterPhysicalExpr,
) -> Option<BTreeSet<String>> {
    let mut columns = BTreeSet::new();
    for child in dynamic_filter.children() {
        let column = child.downcast_ref::<Column>()?;
        columns.insert(column.name().to_string());
    }

    if columns.is_empty() {
        None
    } else {
        Some(columns)
    }
}

fn push_dynamic_filters_to_data_source(
    plan: Arc<dyn ExecutionPlan>,
    filters: &[Arc<dyn PhysicalExpr>],
    optimizer_config: &ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if filters.is_empty() {
        return Ok(None);
    }

    if let Some(data_source_exec) = plan.downcast_ref::<DataSourceExec>()
        && let Some(file_scan_config) = data_source_exec
            .data_source()
            .downcast_ref::<FileScanConfig>()
    {
        let filters = filters.iter().map(Arc::clone).collect();
        let propagation = file_scan_config
            .file_source()
            .try_pushdown_filters(filters, optimizer_config)?;

        let Some(updated_source) = propagation.updated_node else {
            return Ok(None);
        };

        let mut updated_config = file_scan_config.clone();
        updated_config.file_source = updated_source;
        let updated_exec = data_source_exec
            .clone()
            .with_data_source(Arc::new(updated_config));
        return Ok(Some(Arc::new(updated_exec)));
    }

    let children = plan
        .children()
        .into_iter()
        .map(Arc::clone)
        .collect::<Vec<_>>();
    if children.is_empty() {
        return Ok(None);
    }

    let is_union = plan.is::<UnionExec>();
    if !is_union && !is_identity_preserving_wrapper(&plan) {
        return Ok(None);
    }
    if !is_union && children.len() != 1 {
        return Ok(None);
    }

    let mut changed = false;
    let mut new_children = Vec::with_capacity(children.len());
    for child in children {
        match push_dynamic_filters_to_data_source(Arc::clone(&child), filters, optimizer_config)? {
            Some(updated_child) => {
                changed = true;
                new_children.push(updated_child);
            }
            None => new_children.push(child),
        }
    }

    if !changed {
        return Ok(None);
    }

    plan.replace_children(
        new_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
    .map(Some)
}

pub(crate) fn round_robin_repartition_if_needed(
    plan: Arc<dyn ExecutionPlan>,
    target_partitions: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let current_partitions = plan.properties().output_partitioning().partition_count();
    if target_partitions <= 1
        || current_partitions >= target_partitions
        || plan.properties().output_ordering().is_some()
    {
        return Ok(None);
    }

    Ok(Some(Arc::new(RepartitionExec::try_new(
        plan,
        Partitioning::RoundRobinBatch(target_partitions),
    )?)))
}

impl DisplayAs for CayenneAccelerationExec {
    fn fmt_as(
        &self,
        _t: datafusion_physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        // Surface read amplification: how many file-backed snapshots this scan unions
        // (base + un-compacted protected snapshots) and the total Vortex files across
        // them. Each query re-scans and merge-filters every generation, so a rising
        // `snapshots_scanned` is the signal that compaction is behind. This is the
        // structural read-tax that otherwise had to be hand-counted from the plan tree.
        //
        // NB: a full subtree walk, NOT `file_scan_configs` — the latter intentionally
        // stops at non-identity-preserving nodes (the per-snapshot deletion filter is
        // one), which would undercount the snapshots to zero on a real scan plan.
        let (snapshots_scanned, files_scanned) = count_file_scan_sources(&self.inner);
        write!(
            f,
            "CayenneAccelerationExec: snapshots_scanned={snapshots_scanned}, files_scanned={files_scanned}"
        )?;
        if let Some(lookup) = &self.lookup_index {
            // The index that served the lookup, or `none`; the counts say how
            // much of what it read the index covered.
            write!(f, ", lookup_index={}", lookup.served_by().unwrap_or("none"))?;
            if let Some(candidate_files) = lookup.candidate_files {
                write!(f, ", candidate_files={candidate_files}")?;
            }
            if let Some(uncovered_files) = lookup.uncovered_files {
                write!(f, ", uncovered_files={uncovered_files}")?;
            }
            if let Some(candidate_batches) = lookup.candidate_batches {
                write!(f, ", candidate_batches={candidate_batches}")?;
            }
            if let Some(uncovered_batches) = lookup.uncovered_batches {
                write!(f, ", uncovered_batches={uncovered_batches}")?;
            }
            if let Some(candidate_rows) = lookup.candidate_rows {
                write!(f, ", candidate_rows={candidate_rows}")?;
            }
            if let Some(reason) = lookup.reason {
                write!(f, ", lookup_index_reason={}", reason.as_str())?;
            }
        }
        Ok(())
    }
}

#[deny(clippy::missing_trait_methods)]
impl ExecutionPlan for CayenneAccelerationExec {
    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        None
    }

    fn with_preserve_order(&self, _preserve_order: bool) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn name(&self) -> &'static str {
        "CayenneAccelerationExec"
    }

    fn static_name() -> &'static str
    where
        Self: Sized,
    {
        "CayenneAccelerationExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(self.properties().eq_properties.schema())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
        check_default_invariants(self, check)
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

    /// Owns no dynamic filters; the scan's dynamic filters are produced by joins above it.
    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![None; self.children().len()]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true; self.children().len()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::error::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::error::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }

    /// `properties()` is read from the child, so there is nothing to keep or recompute.
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.with_child(children)
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.with_child(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.with_child(children)
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let children = self.children().into_iter().cloned().collect();
        self.with_child(children)
    }

    fn repartitioned(
        &self,
        _target_partitions: usize,
        _config: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(None)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        // Cloned rather than moved: the memory-accounted wrapper below needs the
        // pool from this same context. `Arc::clone` is a refcount bump.
        let stream = self.inner.execute(partition, Arc::clone(&context))?;
        let schema = stream.schema();
        let mapped = stream.map_err(|e| {
            let msg = e.to_string();
            if msg.contains("Too many open files") {
                // Extract the file path from messages like "Unable to open file /path/to/file.vortex: Too many ..."
                let file_path = msg
                    .find("Unable to open file ")
                    .and_then(|start| {
                        let after = &msg[start + "Unable to open file ".len()..];
                        after.find(':').map(|end| &after[..end])
                    })
                    .unwrap_or("unknown");
                DataFusionError::External(Box::new(super::Error::TooManyOpenFiles {
                    file_path: file_path.to_string(),
                    open_file_limit: open_file_limit(),
                    message: msg.clone(),
                }))
            } else {
                e
            }
        });
        // Hold the in-flight-scan guard for the stream's lifetime so the snapshot
        // dirs this scan reads are not GC'd mid-execution. The closure is a no-op
        // per batch; it drops (releasing the ref-count) when the stream is fully
        // consumed or dropped. `None` on the inner per-snapshot wrappers.
        let scan_guard = self.scan_guard.clone();
        let read_deadline = scan_guard.as_ref().and_then(|guard| {
            self.read_deadline
                .clone()
                .map(|deadline| (Arc::clone(guard), deadline))
        });
        let mapped = mapped.map(move |item| {
            let _hold = &scan_guard;
            item
        });
        // A scan of a dataset in the object-native location stops once the
        // files it reads may be reclaimed (see `ReadDeadline`).
        let mapped: futures::stream::BoxStream<'static, Result<arrow::record_batch::RecordBatch>> =
            match read_deadline {
                Some((guard, deadline)) => Box::pin(ReadDeadlineStream {
                    input: Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), mapped)),
                    guard,
                    deadline,
                    stopped: false,
                }),
                None => mapped.boxed(),
            };
        // Charge this scan's canonicalized batches against the query pool. Two
        // conditions gate it:
        //
        // - Only the outermost wrapper accounts (`scan_guard.is_some()`): the
        //   inner per-snapshot wrappers feed into this same stream, and
        //   registering a consumer at every layer would count one batch once per
        //   layer.
        // - Only a plan that decodes files accounts: a purely memory-backed scan
        //   yields already-resident bytes that `cayenne:mem_tier` has already
        //   mirrored into this pool, and `plan_decode_concurrency` is `None` for
        //   it. That same walk sizes the charge, so the gate and the multiplier
        //   cannot disagree about which branches decode.
        if self.scan_guard.is_some()
            && let Some(fan_out) = self.decode_fan_out(partition)
        {
            let accounted = MemoryAccountedScanStream::new(
                Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), mapped)),
                schema,
                self.table_name.clone(),
                partition,
                &context,
                fan_out,
            );
            return Ok(Box::pin(super::time_slice::TimeSliced::new(Box::pin(
                accounted,
            ))));
        }
        let stream: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, mapped));
        // The outermost wrapper gives the query runtime's worker back to other
        // queries every time slice; the inner per-snapshot wrappers feed it.
        if self.scan_guard.is_some() {
            return Ok(Box::pin(super::time_slice::TimeSliced::new(stream)));
        }
        Ok(stream)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.inner.metrics()
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        StatisticsContext::new().compute(self, &StatisticsArgs::new().with_partition(partition))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let [child_stats] = input_stats else {
            return Err(DataFusionError::External(
                super::Error::InvalidChildrenCount {
                    children_count: input_stats.len(),
                }
                .into(),
            ));
        };
        Ok(self.statistics_with_overlay(Arc::clone(child_stats), args.partition()))
    }

    #[expect(deprecated)]
    fn supports_limit_pushdown(&self) -> bool {
        self.inner.supports_limit_pushdown()
    }

    // Allow optimizer to push limits through to inputs
    fn limit_behavior(&self) -> LimitBehavior {
        util::execution_plan::wrapper_limit_behavior(&self.inner)
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        self.inner
            .with_fetch(limit)
            .map(|plan| Arc::new(self.wrap_rewritten_child(plan)) as Arc<dyn ExecutionPlan>)
    }

    fn fetch(&self) -> Option<usize> {
        self.inner.fetch()
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // `try_swapping_with_projection` is called with a projection whose input is
        // the receiver, and implementations read that input: `ProjectionExec`
        // collapses the chain starting at `projection.input()`. Handing the inner
        // plan a projection whose input is this wrapper would make an inner
        // `ProjectionExec` find no chain and return the projection unchanged, still
        // above this wrapper; rewrapping that nests a copy of this node on every
        // step of the pushdown's descent, without bound. So the projection is
        // re-rooted on the inner plan first. The wrapper's schema is the inner
        // plan's, so the expressions and output schema carry over unchanged.
        let projection = ProjectionExec::try_new_with_schema_metadata(
            projection.expr().iter().cloned(),
            Arc::clone(&self.inner),
            projection.schema().as_ref(),
        )?;
        let Some(plan) = self.inner.try_swapping_with_projection(&projection)? else {
            return Ok(None);
        };
        let mut swapped = self.wrap_rewritten_child(plan);
        swapped.optimizer_column_overlay = self
            .optimizer_column_overlay
            .as_ref()
            .and_then(|overlay| projected_column_overlay(overlay, &projection))
            .map(Arc::new);
        Ok(Some(Arc::new(swapped)))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(child_pushdown_result))
    }

    fn with_new_state(&self, _state: Arc<dyn Any + Send + Sync>) -> Option<Arc<dyn ExecutionPlan>> {
        None
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let result = self.inner.try_pushdown_sort(order)?;
        Ok(result.map(|plan| Arc::new(self.wrap_rewritten_child(plan)) as Arc<dyn ExecutionPlan>))
    }

    /// Not serializable. Forwarding to the child would ship a scan without this
    /// node's snapshot guard, memory accounting and statistics overlay.
    fn try_to_proto(
        &self,
        _ctx: &datafusion::physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto::protobuf::PhysicalPlanNode>> {
        Ok(None)
    }
}

/// Charges a scan's materialized batches against the `DataFusion` memory pool.
///
/// Reading Cayenne means canonicalizing Vortex's compressed encodings (`RunEnd`,
/// Constant, dictionary) into flat Arrow, and that expansion is the single
/// largest allocator in the process at scale: a SF-1000 heap profile put ~50 GiB
/// under `vortex_buffer::BufferMut::with_capacity_preferred_aligned`, reached
/// through `to_arrow_struct`, `canonical::execute`, `to_arrow_primitive`,
/// `runend_decode_primitive` and friends.
///
/// None of it was accounted. `DataFusion`'s operators reserve for what they hold
/// and Cayenne's `memory_account` covers long-lived resident state (the PK keyset
/// and deletion indexes, explicitly *outside* query execution), but the
/// materialization in between reserved from nothing. So the query pool could sit
/// at its limit and spill while the scan beneath it kept allocating, and
/// `runtime.query.memory_limit` did not bound the process: measured peak RSS
/// tracked the cgroup cap (95.8 GiB at 96G, 109.8 GiB at 110G) and was unmoved by
/// concurrency or by the tuning mode.
///
/// The charge is taken **before** each poll and held across it, then settled to
/// the measured size once the batch exists. Charging afterwards would be a
/// detector rather than a bound: the decode has already run, so a refusal could
/// only reject the *next* batch, never the one that exceeded the budget. Holding
/// it across a `Pending` matters for the same reason — that is the window the
/// buffers are being expanded in.
///
/// The reservation then covers the batches **in flight** until the next poll,
/// rather than their whole downstream lifetime, which this stream cannot observe.
/// Whatever an operator above retains, it reserves for itself.
///
/// "Batches", plural, because a Vortex file scan decodes several splits at once:
/// the charge is `estimate * fan_out`, the concurrent decodes this stream's share
/// of the plan runs. See [`plan_decode_concurrency`] for how that number is
/// derived and [`CayenneAccelerationExec::decode_fan_out`] for why it is divided
/// across output partitions.
///
/// Over budget returns `ResourcesExhausted` before the decode runs, so a scan
/// that cannot fit fails without allocating. That is a deliberate behaviour
/// change: a query that used to drift toward an OOM kill now errors — so the
/// refusal has to say which dataset it was, what it needed, and which of the
/// two remedies applies (raise the limit, or run against less concurrent work).
/// [`scan_memory_refusal`] builds that message and logs it.
///
/// # What this does NOT bound
///
/// **A batch bigger than the running estimate is allocated before it can be
/// refused.** What is charged pre-poll is the estimate, not the batch: the first
/// batch of every partition is charged at `INITIAL_BATCH_ESTIMATE_BYTES`, and
/// any later batch that decodes larger than the high-water estimate is fully
/// materialized by `inner.poll_next` before `try_resize` measures it — the
/// refusal then drops the batch that already exists (which is the path
/// `a_failed_settle_releases_the_charge_and_recharges_next_poll` exercises).
/// So the bound is one batch behind on the way up: a single decode far larger
/// than anything seen before can still exhaust the host. The estimate ratchets
/// (`self.estimate.max(actual)`), so it is only the *growing* edge that is
/// unbounded, not the steady state. Charging a defensible upper bound instead
/// would mean knowing the decoded size before decoding it, which is what moving
/// the reservation into the materializing leaf below would buy.
///
/// **The charge is spread evenly, not per branch.** Accounting attaches to the
/// outermost wrapper only (`scan_guard.is_some()`), so the concurrent decodes
/// beneath it — the inner per-snapshot wrappers and the Vortex `DataSourceExec`
/// under them — are counted in aggregate and split equally, to within the one
/// remainder batch [`partition_decode_share`] hands the lowest-numbered
/// partitions. The subtree total is right, but a plan whose branches are lopsided
/// — one wide file scan beside several narrow ones — charges each stream the
/// average rather than what its own branch runs, so an individual partition can be
/// over- or under-reserved.
///
/// **A mixed plan over-counts its memory branches.** The gate that installs this
/// stream is whole-plan, so a union that decodes files AND serves the RAM tier
/// accounts for both: memory branches no longer inflate the multiplier
/// ([`plan_decode_concurrency`] ignores them), but the batches they emit still flow
/// through this stream and are charged at the prevailing rate, on top of the
/// `cayenne:mem_tier` reservation that already covers them. The overlap is the
/// in-flight batches of one partition against the tier's whole resident size, so it
/// is small next to the mirror it doubles — but it is an over-charge, and an
/// over-charge fails a query that would have fit.
///
/// Both want charging at each materializing leaf, where the branch and its decoded
/// size are known together — a larger change than this, and one that should not be
/// inferred from the presence of this type.
struct MemoryAccountedScanStream<S> {
    inner: S,
    schema: SchemaRef,
    /// Always `Some` in practice — `MemoryConsumer::register` is infallible, so
    /// there is no unaccounted path. `Option` only so the accounting can be
    /// skipped wholesale in a future caller (or a test) without threading a
    /// second flag through the poll loop.
    reservation: Option<MemoryReservation>,
    /// What to charge BEFORE a poll, since the batch's real size is unknowable
    /// until the decode that allocates it has already run. Adapted upward to the
    /// largest batch this stream has produced.
    ///
    /// A running max, not the last size: under-reserving is the failure this
    /// exists to prevent, and batch widths vary run to run, so the estimate
    /// converges upward and stays there. Over-reserving costs pool headroom;
    /// under-reserving costs the guarantee.
    estimate: usize,
    /// Concurrent split decodes running beneath this stream, from
    /// [`CayenneAccelerationExec::decode_fan_out`]. The charge is
    /// `estimate * fan_out`, because a Vortex file scan holds that many
    /// canonicalized batches at once while emitting one. Zero for a stream with no
    /// decode share, which charges as one batch except before its first
    /// ([`Self::charge_before_poll`]).
    fan_out: usize,
    /// True once this stream has emitted a batch.
    emitted: bool,
    /// True while the reservation covers an in-progress decode rather than a
    /// batch already handed downstream. Keeps the charge in place across a
    /// `Pending`, which is exactly when Vortex is expanding buffers.
    decode_charged: bool,
    /// The dataset being scanned, and which of its output partitions this
    /// stream is. Diagnostic only: a refusal that cannot name the dataset
    /// leaves an operator to guess which one exhausted the pool.
    table_name: Option<Arc<str>>,
    partition: usize,
    /// The pool this stream reserves from, kept so a refusal can read back the
    /// limit and what else is holding it. `MemoryReservation` does not expose
    /// its pool, and those two numbers are what separate "this scan can never
    /// fit" from "this scan cannot fit right now".
    pool: Arc<dyn MemoryPool>,
}

/// The soft open file limit this process runs under, for the `TooManyOpenFiles`
/// message. `None` where it cannot be read.
fn open_file_limit() -> Option<u64> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `limit` is a valid, writable `rlimit` that outlives the call.
        let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) };
        (rc == 0).then_some(limit.rlim_cur)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

/// Explains a query-pool refusal in terms an operator can act on, and logs it.
///
/// The pool's own error reports the reservation name and the byte counts, but
/// not which dataset asked for them and not what to change. The two ways a scan
/// can be refused also want opposite advice, and the pool's limit is what
/// separates them:
///
/// - `needed > limit` — the batch does not fit even an empty pool, so waiting or
///   shedding concurrent queries changes nothing; the limit itself has to move,
///   or the query has to read narrower batches.
/// - `needed <= limit` — it fits on its own but not beside what is reserved right
///   now, so draining concurrent work is a real remedy.
///
/// The pool counters are read after the failure, so they are a snapshot of a
/// moving value rather than the exact state at the moment of refusal — close
/// enough to tell an operator which of the two situations they are in, which is
/// all they are used for.
///
/// Call this only once the caller's own reservation has been released, so
/// `pool.reserved()` is exactly what OTHER work holds. Both call sites free
/// before returning the error, which is also what makes `needed` the whole charge
/// rather than a delta over a charge still standing.
///
/// `needed` covers every batch this stream's share of the scan holds at once, so
/// `fan_out` is named in the message: an operator told a single batch needs 4 GiB
/// would go looking for a batch that does not exist, and would miss that
/// `cayenne_scan_concurrency` is a lever on the number they were given.
fn scan_memory_refusal(
    table_name: Option<&str>,
    partition: usize,
    needed: usize,
    fan_out: usize,
    pool: &Arc<dyn MemoryPool>,
    source: &DataFusionError,
) -> DataFusionError {
    // What a retry against a quieter runtime would get back.
    let others = pool.reserved();
    let needed_h = util::human_readable_bytes(needed);
    let others_h = util::human_readable_bytes(others);

    let reading = if fan_out > 1 {
        format!("Reading the {fan_out} batches it decodes at once needs {needed_h}")
    } else {
        format!("Reading one batch of it needs {needed_h}")
    };
    // Only worth naming when it is actually scaling the charge; at a fan-out of
    // one there is no concurrency to lower.
    let narrower = if fan_out > 1 {
        "lower cayenne_scan_concurrency so it decodes fewer splits at once, or read narrower batches by selecting fewer columns or filtering more selectively"
    } else {
        "or read narrower batches by selecting fewer columns or filtering more selectively"
    };

    let detail = match pool.memory_limit() {
        MemoryLimit::Finite(limit) if needed > limit => {
            let limit_h = util::human_readable_bytes(limit);
            format!(
                "{reading}, more than the entire {limit_h} query memory pool, so this scan cannot run at this limit however idle the runtime is. \
                 Raise runtime.query.memory_limit above {needed_h}, {narrower}."
            )
        }
        MemoryLimit::Finite(limit) => {
            let limit_h = util::human_readable_bytes(limit);
            let available_h = util::human_readable_bytes(limit.saturating_sub(others));
            format!(
                "{reading}, which fits the {limit_h} query memory pool on its own but not alongside the {others_h} other queries are holding right now ({available_h} free). \
                 Retry when the runtime is less busy, lower the query concurrency, or raise runtime.query.memory_limit."
            )
        }
        MemoryLimit::Infinite | MemoryLimit::Unknown => format!(
            "{reading}, and the query memory pool refused it with {others_h} held by other queries running now. \
             Retry when the runtime is less busy, lower the query concurrency, or raise runtime.query.memory_limit."
        ),
    };

    let message = match table_name {
        Some(name) => format!(
            "Failed to scan dataset {name} (cayenne): Out of query memory. {detail} For details, visit: https://spiceai.org/docs/reference/memory"
        ),
        None => format!(
            "Failed to scan a Cayenne-accelerated dataset: Out of query memory. {detail} For details, visit: https://spiceai.org/docs/reference/memory"
        ),
    };

    // The error reaches whoever ran the query; this reaches whoever operates the
    // runtime, who is the one who can act on the limit. `source` carries the
    // pool's own byte-level accounting and stays out of the user-facing text.
    tracing::warn!(
        table = table_name.unwrap_or("unknown"),
        partition,
        needed_bytes = needed,
        fan_out,
        held_by_others_bytes = others,
        error = %source,
        "{message}"
    );

    DataFusionError::ResourcesExhausted(message)
}

/// First-poll charge, before any batch has been measured.
///
/// Deliberately small. The charge has to be paid before the first batch's size
/// can be known, so an estimate that is too large refuses scans that would have
/// fit — a pool sized for a handful of narrow batches should not be rejected
/// because the guess was megabytes. It is equally deliberately not zero: a zero
/// first charge would reopen, for one batch per partition, exactly the hole this
/// type exists to close.
///
/// So the exposure is bounded and explicit: until the running max converges
/// (from the second batch on), a scan can decode one batch per partition against
/// this charge rather than its true size. At 1 MiB x 20 partitions that is ~20
/// MiB of slack, against the tens of GiB this bounds in steady state.
pub(super) const INITIAL_BATCH_ESTIMATE_BYTES: usize = 1024 * 1024;

impl<S> MemoryAccountedScanStream<S> {
    fn new(
        inner: S,
        schema: SchemaRef,
        table_name: Option<Arc<str>>,
        partition: usize,
        context: &Arc<TaskContext>,
        fan_out: usize,
    ) -> Self {
        let consumer_name = match table_name.as_deref() {
            Some(table) => format!("cayenne_scan[{table}, partition={partition}]"),
            None => format!("cayenne_scan[partition={partition}]"),
        };
        let pool = Arc::clone(context.memory_pool());
        // Infallible: `register` hands back a zero-sized reservation and the
        // pool only refuses later, at `try_grow`.
        let reservation = Some(MemoryConsumer::new(consumer_name).register(&pool));
        Self {
            inner,
            schema,
            reservation,
            estimate: INITIAL_BATCH_ESTIMATE_BYTES,
            fan_out,
            emitted: false,
            decode_charged: false,
            table_name,
            partition,
            pool,
        }
    }

    /// Bytes to hold for `per_batch` across every concurrently decoding split, and
    /// never less than one batch.
    ///
    /// Saturating: a pathological fan-out must degrade into "charge everything and
    /// let the pool refuse", never wrap into a small charge.
    fn charge_for(&self, per_batch: usize) -> usize {
        per_batch.saturating_mul(self.fan_out.max(1))
    }

    /// Bytes to hold before the next poll.
    ///
    /// A stream with no decode share charges nothing before its first batch: it
    /// starts no decode, and an initial estimate on every such stream is what a
    /// round-robin fan-out over few decodes would otherwise multiply. After its
    /// first batch it charges one batch at its running estimate, as a decoding
    /// stream does, which covers what it can still materialize itself, such as a
    /// batch a repartition reads back from a spill file.
    fn charge_before_poll(&self) -> usize {
        if self.fan_out == 0 && !self.emitted {
            0
        } else {
            self.charge_for(self.estimate)
        }
    }
}

impl<S> futures::Stream for MemoryAccountedScanStream<S>
where
    S: futures::Stream<Item = Result<arrow::record_batch::RecordBatch>> + Unpin,
{
    type Item = Result<arrow::record_batch::RecordBatch>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        // Charge BEFORE polling. The inner poll is where Vortex canonicalizes
        // into Arrow, so charging after it would mean the allocation has already
        // happened and a refusal could only reject the NEXT batch, never the one
        // that broke the budget — a detector, not a bound.
        if !self.decode_charged {
            // The previous batch has been handed downstream; whatever holds it
            // now reserves for itself, so keeping its bytes here would
            // double-count them.
            let estimate = self.charge_before_poll();
            let mut refused = None;
            if let Some(reservation) = self.reservation.as_mut() {
                reservation.free();
                if let Err(e) = reservation.try_grow(estimate) {
                    // Refused before the decode runs, so this returns without
                    // having allocated the batch. `free()` above means this
                    // stream now holds nothing, so everything reserved belongs
                    // to other work.
                    refused = Some(e);
                }
            }
            if let Some(e) = refused {
                return std::task::Poll::Ready(Some(Err(scan_memory_refusal(
                    self.table_name.as_deref(),
                    self.partition,
                    estimate,
                    self.fan_out,
                    &self.pool,
                    &e,
                ))));
            }
            self.decode_charged = true;
        }

        let polled = std::pin::Pin::new(&mut self.inner).poll_next(cx);
        match &polled {
            // Decode still in progress: hold the charge across it. This is the
            // window the buffers are actually being expanded in.
            std::task::Poll::Pending => {}
            std::task::Poll::Ready(Some(Ok(batch))) => {
                // `get_array_memory_size` counts the buffers this batch actually
                // holds — the expanded Arrow form, not the compressed on-disk
                // size. Settle the estimate to the truth now that it is known.
                let actual = batch.get_array_memory_size();
                self.estimate = self.estimate.max(actual);
                // Settle to the measured size, still scaled: the emitted batch is
                // one of `fan_out` in flight, and the others stay resident while
                // this one is handed downstream.
                self.emitted = true;
                let settled = self.charge_for(actual);
                let mut refused = None;
                if let Some(reservation) = self.reservation.as_mut()
                    && let Err(e) = reservation.try_resize(settled)
                {
                    // Settling failed, so this batch is dropped with the error.
                    // Release its charge and clear the flag: leaving the flag set
                    // would make the next poll skip both the free and the
                    // pre-charge, so a stream that is polled again after an error
                    // would decode against a reservation held for a batch that no
                    // longer exists. Most consumers abort on first error, but the
                    // accounting must not depend on that. Freeing first is also
                    // what lets the refusal below attribute the whole remaining
                    // reservation to other work.
                    reservation.free();
                    self.decode_charged = false;
                    refused = Some(e);
                }
                if let Some(e) = refused {
                    return std::task::Poll::Ready(Some(Err(scan_memory_refusal(
                        self.table_name.as_deref(),
                        self.partition,
                        settled,
                        self.fan_out,
                        &self.pool,
                        &e,
                    ))));
                }
                // The charge now covers the in-flight batch; the next poll
                // releases it and re-charges for the following decode.
                self.decode_charged = false;
            }
            std::task::Poll::Ready(Some(Err(_)) | None) => {
                if let Some(reservation) = self.reservation.as_mut() {
                    reservation.free();
                }
                self.decode_charged = false;
            }
        }
        polled
    }
}

impl<S> datafusion::physical_plan::RecordBatchStream for MemoryAccountedScanStream<S>
where
    S: futures::Stream<Item = Result<arrow::record_batch::RecordBatch>> + Unpin,
{
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::record_batch::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_plan::expressions::col;
    use datafusion_execution::memory_pool::GreedyMemoryPool;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;

    /// A task context whose query pool holds exactly `bytes`.
    fn pool_context(bytes: usize) -> Arc<TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(bytes)))
            .build_arc()
            .expect("runtime env");
        Arc::new(TaskContext::default().with_runtime(runtime))
    }

    /// A wholly memory-backed plan must not be charged at all.
    ///
    /// Its batches are clones of buffers already resident and already reserved in
    /// this same pool by the `cayenne:mem_tier` consumer, so charging them here
    /// bills the same bytes twice — and once the charge is scaled by a decode
    /// fan-out, bills them N times. `decode_fan_out` returning `None` is what keeps
    /// the mem-tier and inline branches out of the accounting entirely.
    #[test]
    fn a_memory_backed_plan_is_not_charged_for_decodes_it_never_runs() {
        let exec = CayenneAccelerationExec::new(one_partition_plan());
        assert_eq!(
            exec.decode_fan_out(0),
            None,
            "a MemorySourceConfig plan decodes nothing and must not be accounted"
        );
    }

    /// The per-partition shares must sum to the subtree total, not to a rounded-up
    /// multiple of it.
    ///
    /// Rounding each share up charges `partitions * ceil(total / partitions)` in
    /// aggregate — up to `partitions - 1` batches more than the plan can ever have
    /// in flight, which refuses queries that fit. A mixed base+delta plan is where
    /// this bites: its total is a sum over branches and rarely divides evenly by the
    /// wrapper's output partition count.
    #[test]
    fn partition_shares_sum_to_the_subtree_decode_total() {
        for partitions in 1_usize..=16 {
            for total in 1_usize..=64 {
                let shares: Vec<usize> = (0..partitions)
                    .map(|partition| partition_decode_share(total, partitions, partition))
                    .collect();
                let charged: usize = shares.iter().sum();
                assert_eq!(
                    charged, total,
                    "total={total} over {partitions} partitions charged {charged} \
                     (shares {shares:?})"
                );
            }
        }
    }

    /// Only the outputs of a round-robin repartition, which decode nothing, may take a
    /// zero share; a stream that is itself a decoding partition charges at least one
    /// batch however the shares fall by index.
    #[test]
    fn only_round_robin_outputs_take_a_zero_decode_share() {
        let direct = one_partition_plan();
        let round_robin = round_robin_repartition_if_needed(Arc::clone(&direct), 64)
            .expect("repartition")
            .expect("one partition fans out to 64");
        assert_eq!(output_decode_share(&round_robin, 1, 64, 0), 1);
        assert_eq!(output_decode_share(&round_robin, 1, 64, 63), 0);
        assert_eq!(output_decode_share(&direct, 1, 2, 0), 1);
        assert_eq!(output_decode_share(&direct, 1, 2, 1), 1);
    }

    /// The remainder must land on distinct partitions, so no stream is charged two
    /// extra batches while another is charged none.
    #[test]
    fn partition_shares_differ_by_at_most_one_batch() {
        let (total, partitions) = (10_usize, 4_usize);
        let shares: Vec<usize> = (0..partitions)
            .map(|partition| partition_decode_share(total, partitions, partition))
            .collect();
        assert_eq!(shares, vec![3, 3, 2, 2], "quotient 2 with a remainder of 2");
    }

    /// A scan must charge its canonicalized batches to the query pool, and must
    /// fail rather than exceed it.
    ///
    /// Before this, `runtime.query.memory_limit` did not bound the process:
    /// `DataFusion` operators reserved for what they held and Cayenne's
    /// `memory_account` covered long-lived resident state, but the Vortex ->
    /// Arrow materialization between them reserved from nothing. At SF-1000 that
    /// was ~50 GiB of the heap, and peak RSS tracked the cgroup cap rather than
    /// the configured limit.
    #[tokio::test]
    async fn a_scan_over_its_pool_budget_fails_instead_of_allocating() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        // Comfortably smaller than one batch's Arrow footprint, so the very
        // first `try_grow` is refused.
        let context = pool_context(64);

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(
                (0..4096_i64).collect::<Vec<_>>(),
            ))],
        )
        .expect("batch");
        let inner = futures::stream::iter(vec![Ok(batch)]);

        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(inner),
            Arc::clone(&schema),
            Some(Arc::from("test_table")),
            0,
            &context,
            1,
        );

        let first = stream.next().await.expect("one item");
        let err = first.expect_err("a batch larger than the pool must be refused");
        assert!(
            err.to_string().contains("Resources exhausted"),
            "expected a pool refusal, got: {err}"
        );
    }

    /// A stream with no decode share pre-charges nothing before its first batch, so
    /// the output partitions of a round-robin fan-out over fewer decodes do not each
    /// hold an initial estimate. From its second poll on it pre-charges one batch,
    /// because it can still materialize one itself, as a spill read-back does.
    #[tokio::test]
    async fn a_stream_with_no_decode_share_pre_charges_only_after_its_first_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from((0..16_i64).collect::<Vec<_>>()))],
        )
        .expect("batch");
        let batch_bytes = batch.get_array_memory_size();
        let context = pool_context(INITIAL_BATCH_ESTIMATE_BYTES * 2);
        let pool = Arc::clone(context.memory_pool());

        // Records what the pool holds each time the stream polls its input, which is
        // after the pre-charge for that poll.
        let reserved_at_poll = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut batches = vec![batch.clone(), batch].into_iter();
        let inner = futures::stream::poll_fn({
            let pool = Arc::clone(&pool);
            let reserved_at_poll = Arc::clone(&reserved_at_poll);
            move |_| {
                reserved_at_poll.lock().expect("lock").push(pool.reserved());
                std::task::Poll::Ready(batches.next().map(Ok))
            }
        });
        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(inner),
            Arc::clone(&schema),
            Some(Arc::from("test_table")),
            63,
            &context,
            0,
        );
        stream.next().await.expect("first").expect("first batch");
        assert_eq!(pool.reserved(), batch_bytes, "the emitted batch is charged");
        stream.next().await.expect("second").expect("second batch");
        assert!(stream.next().await.is_none());
        assert_eq!(
            *reserved_at_poll.lock().expect("lock"),
            vec![
                0,
                INITIAL_BATCH_ESTIMATE_BYTES,
                INITIAL_BATCH_ESTIMATE_BYTES
            ],
            "no charge before the first batch, one estimated batch before each later poll"
        );
        assert_eq!(pool.reserved(), 0, "the charge is released at the end");
    }

    /// The charge must cover every split a Vortex scan decodes concurrently, not
    /// just the one batch the stream emits.
    ///
    /// A Vortex file scan runs `scan_concurrency` split decodes at once, so N
    /// canonicalized batches are resident while the wrapper hands out one. Charging
    /// a single batch under-counts by exactly N — and under the default `auto` mode
    /// N is `target_partitions / planned_file_count`, so it is LARGEST for a table
    /// small enough to live in one file. A pool sized to hold one batch but not
    /// four must refuse a scan whose fan-out is four.
    #[tokio::test]
    async fn a_scan_charges_for_every_concurrently_decoding_split() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(
                (0..4096_i64).collect::<Vec<_>>(),
            ))],
        )
        .expect("batch");
        // Room for one batch's initial charge and change, but nowhere near four.
        let pool_bytes = INITIAL_BATCH_ESTIMATE_BYTES * 2;

        // Serial: the same batch through the same pool must succeed, so the
        // refusal below is attributable to the fan-out and not to a pool that was
        // simply too small.
        let serial_context = pool_context(pool_bytes);
        let mut serial = MemoryAccountedScanStream::new(
            Box::pin(futures::stream::iter(vec![Ok(batch.clone())])),
            Arc::clone(&schema),
            Some(Arc::from("test_table")),
            0,
            &serial_context,
            1,
        );
        serial
            .next()
            .await
            .expect("one item")
            .expect("a serial scan must fit a pool sized for one batch");

        // Fanned out four ways over the SAME pool: four in-flight decodes do not
        // fit, and the refusal must arrive before the decode rather than after.
        let fanned_context = pool_context(pool_bytes);
        let mut fanned = MemoryAccountedScanStream::new(
            Box::pin(futures::stream::iter(vec![Ok(batch)])),
            Arc::clone(&schema),
            Some(Arc::from("test_table")),
            0,
            &fanned_context,
            4,
        );
        let err = fanned
            .next()
            .await
            .expect("one item")
            .expect_err("four concurrent decodes must not fit a pool sized for one");
        assert!(
            err.to_string().contains("Resources exhausted"),
            "expected a pool refusal, got: {err}"
        );
    }

    /// A failed settle must not leave the charge stuck.
    ///
    /// `try_resize` failing means the batch is dropped with the error. If the
    /// `decode_charged` flag stayed set, the next poll would skip BOTH the free
    /// and the pre-charge, so the following decode would run against a
    /// reservation still held for a batch that no longer exists — accounting
    /// drift in the direction that under-charges. Most consumers abort on the
    /// first error, but the accounting must not rely on that.
    #[tokio::test]
    async fn a_failed_settle_releases_the_charge_and_recharges_next_poll() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let wide = || {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(
                    (0..262_144_i64).collect::<Vec<_>>(),
                ))],
            )
            .expect("batch")
        };
        // Pool fits the 1 MiB pre-charge but not the settled size of this batch,
        // so `try_grow` succeeds and `try_resize` is what fails.
        let batch_bytes = wide().get_array_memory_size();
        assert!(
            batch_bytes > INITIAL_BATCH_ESTIMATE_BYTES,
            "the batch must settle larger than the pre-charge for this to exercise try_resize"
        );
        let pool: Arc<dyn datafusion_execution::memory_pool::MemoryPool> = Arc::new(
            GreedyMemoryPool::new(INITIAL_BATCH_ESTIMATE_BYTES + (batch_bytes / 2)),
        );
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .expect("runtime env");
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        let inner = futures::stream::iter(vec![Ok(wide()), Ok(wide())]);
        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(inner),
            Arc::clone(&schema),
            Some(Arc::from("test_table")),
            0,
            &context,
            1,
        );

        let first = stream.next().await.expect("one item");
        assert!(
            first.is_err(),
            "a batch larger than the pool must fail to settle"
        );
        assert!(
            !stream.decode_charged,
            "a failed settle must clear the charge flag, or the next poll skips its pre-charge"
        );
        assert_eq!(
            pool.reserved(),
            0,
            "a failed settle must release the charge for the batch it dropped"
        );
    }

    /// The charge must land BEFORE the decode, not after it.
    ///
    /// Charging afterwards makes the guard a detector rather than a bound: the
    /// batch has already been materialized, so a refusal can only reject the
    /// next one. This asserts the inner stream is never polled when the pool
    /// cannot fit the charge — i.e. that no allocation happened.
    #[tokio::test]
    async fn an_over_budget_scan_is_refused_without_polling_the_decode() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let polls = Arc::new(AtomicUsize::new(0));

        // A stream that records every poll. If the charge is taken first and
        // refused, this must never be polled at all.
        let counted = {
            let polls = Arc::clone(&polls);
            let schema = Arc::clone(&schema);
            futures::stream::poll_fn(move |_cx| {
                polls.fetch_add(1, Ordering::SeqCst);
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![1_i64]))],
                )
                .expect("batch");
                std::task::Poll::Ready(Some(Ok(batch)))
            })
        };

        // Smaller than INITIAL_BATCH_ESTIMATE_BYTES, so the pre-poll charge is
        // refused on the very first poll.
        let context = pool_context(1024);

        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(counted),
            Arc::clone(&schema),
            Some(Arc::from("test_table")),
            0,
            &context,
            1,
        );

        let err = stream
            .next()
            .await
            .expect("one item")
            .expect_err("the pre-poll charge must be refused");
        assert!(
            err.to_string().contains("Resources exhausted"),
            "expected a pool refusal, got: {err}"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            0,
            "the decode must not run when the pool refused the charge - charging \
             after the poll would mean the batch was already materialized"
        );
    }

    /// The reservation covers the batch in flight only. Holding every batch for
    /// the stream's lifetime would double-count against whichever operator above
    /// now owns it, and would make a long scan look like a leak.
    #[tokio::test]
    async fn a_scan_releases_each_batch_before_taking_the_next() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = || {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(
                    (0..1024_i64).collect::<Vec<_>>(),
                ))],
            )
            .expect("batch")
        };
        let one_batch_bytes = batch().get_array_memory_size();

        // Sized for the pre-poll charge plus a batch, and no more. Ten batches
        // are streamed through it: an in-flight-only reservation fits, a
        // cumulative one is refused partway through. The pre-charge is the floor
        // here, not the batch size — these batches are far smaller than it.
        let pool: Arc<dyn datafusion_execution::memory_pool::MemoryPool> = Arc::new(
            GreedyMemoryPool::new(INITIAL_BATCH_ESTIMATE_BYTES + one_batch_bytes),
        );
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .expect("runtime env");
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        let inner = futures::stream::iter((0..10).map(|_| Ok(batch())));
        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(inner),
            Arc::clone(&schema),
            Some(Arc::from("test_table")),
            0,
            &context,
            1,
        );

        let mut seen = 0;
        while let Some(item) = stream.next().await {
            item.expect("an in-flight-only reservation fits a pool sized for two batches");
            seen += 1;
        }
        assert_eq!(seen, 10, "every batch should stream through");

        drop(stream);
        assert_eq!(
            pool.reserved(),
            0,
            "dropping the stream must return its bytes to the pool"
        );
    }

    /// A purely memory-backed scan must not be charged at all.
    ///
    /// The RAM CDC tier and the durable inline corpus reach a scan as
    /// `MemorySourceConfig` branches, and their batches are already resident:
    /// `mem_tier_budget` mirrors the tier's bytes into this same query pool under
    /// the `cayenne:mem_tier` consumer. Charging them here as well reserves for
    /// memory that no scan allocated — and unlike the under-count beneath the
    /// outermost wrapper, an over-charge refuses a query that would have fit.
    ///
    /// The pool here is smaller than the pre-poll charge, so any accounting at
    /// all fails the scan.
    #[tokio::test]
    async fn a_memory_only_scan_is_not_charged_to_the_query_pool() {
        use datafusion_execution::memory_pool::GreedyMemoryPool;
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        const POOL_BYTES: usize = 1024;
        const {
            assert!(
                INITIAL_BATCH_ESTIMATE_BYTES > POOL_BYTES,
                "the pool must be smaller than the pre-poll charge for this to prove anything"
            );
        }
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL_BYTES));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .expect("runtime env");
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        // `with_guard` marks this the outermost wrapper, so only the file-backed
        // gate can hold the accounting off.
        let guard = SnapshotScanRef::new(
            Arc::new(Mutex::new(SnapshotScanRefs::default())),
            Vec::new(),
        );
        let exec = CayenneAccelerationExec::with_guard(one_partition_plan(), guard);

        let mut stream = exec
            .execute(0, context)
            .expect("a memory-only scan should execute");
        let mut rows = 0;
        while let Some(item) = stream.next().await {
            rows += item
                .expect("a memory-only scan must not be refused by the pool")
                .num_rows();
        }

        assert_eq!(rows, 3, "every row should stream through");
        assert_eq!(
            pool.reserved(),
            0,
            "a memory-only scan must not reserve - cayenne:mem_tier already mirrors those bytes"
        );
    }

    /// A refusal must name the dataset and tell the operator which remedy
    /// applies. "Resources exhausted" alone leaves them with neither: not which
    /// of their datasets ran out, and not whether raising
    /// `runtime.query.memory_limit` or shedding concurrent queries is the fix.
    ///
    /// This is the batch-does-not-fit-at-all case: nothing else holds the pool,
    /// so no amount of waiting helps and the message must not suggest it.
    #[tokio::test]
    async fn a_batch_larger_than_the_whole_pool_says_the_limit_must_move() {
        use datafusion_execution::memory_pool::GreedyMemoryPool;
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .expect("runtime env");
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(
                (0..4096_i64).collect::<Vec<_>>(),
            ))],
        )
        .expect("batch");
        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(futures::stream::iter(vec![Ok(batch)])),
            Arc::clone(&schema),
            Some(Arc::from("orders")),
            3,
            &context,
            1,
        );

        let err = stream
            .next()
            .await
            .expect("one item")
            .expect_err("a batch larger than the pool must be refused")
            .to_string();

        assert!(
            err.contains("dataset orders"),
            "the refusal must name the dataset that ran out, got: {err}"
        );
        assert!(
            err.contains("runtime.query.memory_limit"),
            "the refusal must name the knob that fixes it, got: {err}"
        );
        assert!(
            err.contains("however idle the runtime is"),
            "a batch bigger than the whole pool must not be blamed on concurrent queries, got: {err}"
        );
        assert!(
            !err.contains("Retry when the runtime is less busy"),
            "retrying cannot help when the batch exceeds the whole pool, got: {err}"
        );
    }

    /// A refusal whose charge covers several concurrent decodes must say so, and
    /// name the knob that narrows it.
    ///
    /// The bytes reported are the whole in-flight charge, not one batch. Reporting
    /// them as one batch would send an operator looking for a batch that does not
    /// exist — and would hide that `cayenne_scan_concurrency` is a lever on the
    /// number they were just given.
    #[tokio::test]
    async fn a_fanned_out_refusal_reports_the_batches_in_flight() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        // Smaller than even a single pre-poll charge, so the fan-out scaling is
        // not what decides the refusal — only what the message must describe.
        let context = pool_context(1024);

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64]))],
        )
        .expect("batch");
        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(futures::stream::iter(vec![Ok(batch)])),
            Arc::clone(&schema),
            Some(Arc::from("orders")),
            0,
            &context,
            4,
        );

        let err = stream
            .next()
            .await
            .expect("one item")
            .expect_err("the pre-poll charge must be refused")
            .to_string();

        assert!(
            err.contains("the 4 batches it decodes at once"),
            "the refusal must report the in-flight batches, not one of them, got: {err}"
        );
        assert!(
            err.contains("cayenne_scan_concurrency"),
            "a fanned-out refusal must name the knob that narrows the fan-out, got: {err}"
        );
    }

    /// The other refusal: the batch would fit an empty pool, so what is missing
    /// is not headroom in the config but headroom right now. Waiting or reducing
    /// concurrency IS the fix here, and the message must say so — the same
    /// `ResourcesExhausted` with the opposite remedy.
    #[tokio::test]
    async fn a_batch_that_fits_alone_blames_the_concurrent_queries() {
        use datafusion_execution::memory_pool::GreedyMemoryPool;
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        // Twice the pre-poll charge, so the estimate fits the empty pool...
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(INITIAL_BATCH_ESTIMATE_BYTES * 2));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .expect("runtime env");
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        // ...but another consumer holds all but a sliver of it, so the scan's
        // charge is refused for lack of room rather than lack of limit.
        let squatter = MemoryConsumer::new("another_query").register(&pool);
        squatter
            .try_grow(INITIAL_BATCH_ESTIMATE_BYTES + (INITIAL_BATCH_ESTIMATE_BYTES / 2))
            .expect("the squatter must fit, or this tests the wrong branch");

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64]))],
        )
        .expect("batch");
        let mut stream = MemoryAccountedScanStream::new(
            Box::pin(futures::stream::iter(vec![Ok(batch)])),
            Arc::clone(&schema),
            Some(Arc::from("orders")),
            3,
            &context,
            1,
        );

        let err = stream
            .next()
            .await
            .expect("one item")
            .expect_err("a full pool must refuse the charge")
            .to_string();

        assert!(
            err.contains("dataset orders"),
            "the refusal must name the dataset that ran out, got: {err}"
        );
        assert!(
            err.contains("Retry when the runtime is less busy"),
            "a batch that fits the pool alone must point at the concurrent load, got: {err}"
        );
        assert!(
            !err.contains("however idle the runtime is"),
            "this batch does fit an idle runtime, so the message must not claim otherwise: {err}"
        );
    }

    fn one_partition_plan() -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
        )
        .expect("test batch should be valid");

        MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)
            .expect("memory exec should be created")
    }

    #[test]
    fn repartitions_unordered_plan_to_target_partitions() {
        let plan = one_partition_plan();
        let repartitioned_plan = round_robin_repartition_if_needed(plan, 4)
            .expect("repartition check should succeed")
            .expect("plan should be repartitioned");

        assert_eq!(
            repartitioned_plan
                .properties()
                .output_partitioning()
                .partition_count(),
            4
        );
        assert!(repartitioned_plan.is::<RepartitionExec>());
    }

    #[test]
    fn cayenne_exec_does_not_request_input_repartitioning() {
        let exec = CayenneAccelerationExec::new(one_partition_plan());

        assert_eq!(exec.benefits_from_input_partitioning(), vec![false]);
        assert!(
            exec.repartitioned(4, &ConfigOptions::default())
                .expect("repartition check should succeed")
                .is_none()
        );
    }

    #[test]
    fn cayenne_exec_delegates_projection_swapping_to_inner_plan() {
        let plan = one_partition_plan();
        let projection_expr = col("id", &plan.schema()).expect("id column should exist");
        let projection =
            ProjectionExec::try_new(vec![(projection_expr, "id".to_string())], Arc::clone(&plan))
                .expect("projection exec should be created");
        let exec = CayenneAccelerationExec::new(plan);

        let swapped = exec
            .try_swapping_with_projection(&projection)
            .expect("projection swap should be attempted")
            .expect("inner plan should support projection swapping");

        assert!(
            swapped.is::<CayenneAccelerationExec>(),
            "projection-swapped Cayenne plan should stay wrapped for optimizer identification"
        );
    }

    /// A projection above the wrapper, over a projection the wrapper holds, must
    /// collapse into one projection beneath the wrapper. If the outer projection is
    /// delegated without re-rooting it, the inner `ProjectionExec` hands it back
    /// still above the wrapper and the projection pushdown nests wrappers without
    /// bound.
    #[test]
    fn projection_over_wrapped_projection_collapses_beneath_the_wrapper() {
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;

        let scan = one_partition_plan();
        let id = col("id", &scan.schema()).expect("id column should exist");
        let inner = Arc::new(
            ProjectionExec::try_new(
                vec![(Arc::clone(&id), "a".to_string()), (id, "b".to_string())],
                scan,
            )
            .expect("inner projection should be created"),
        );
        let exec: Arc<dyn ExecutionPlan> = Arc::new(CayenneAccelerationExec::new(inner));
        let exec_schema = exec.schema();
        let outer = ProjectionExec::try_new(
            vec![
                (col("b", &exec_schema).expect("b column"), "x".to_string()),
                (col("a", &exec_schema).expect("a column"), "y".to_string()),
            ],
            Arc::clone(&exec),
        )
        .expect("outer projection should be created");

        let swapped = exec
            .try_swapping_with_projection(&outer)
            .expect("projection swap should be attempted")
            .expect("the projections should collapse");
        let child = swapped.children()[0];
        assert!(
            swapped.is::<CayenneAccelerationExec>()
                && child.is::<ProjectionExec>()
                && child.children()[0].is::<DataSourceExec>(),
            "expected one projection beneath the wrapper, got:\n{}",
            datafusion::physical_plan::displayable(swapped.as_ref()).indent(true)
        );
        assert_eq!(swapped.schema(), outer.schema());

        let optimized = ProjectionPushdown::new()
            .optimize(Arc::new(outer), &ConfigOptions::default())
            .expect("projection pushdown should succeed");
        let rendered = datafusion::physical_plan::displayable(optimized.as_ref())
            .indent(true)
            .to_string();
        assert_eq!(
            rendered.matches("CayenneAccelerationExec").count(),
            1,
            "{rendered}"
        );
        assert_eq!(rendered.matches("ProjectionExec").count(), 1, "{rendered}");
    }

    /// A projection pushed into the wrapper changes its columns, so the optimizer
    /// column overlay must follow them: each selected column keeps its own NDV,
    /// in the projection's order, and nothing describes a column it no longer
    /// outputs.
    #[test]
    fn a_projection_pushed_into_the_wrapper_projects_its_column_overlay() {
        use datafusion_common::ColumnStatistics;

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4])),
                Arc::new(Int64Array::from(vec![5_i64, 6, 7, 8])),
                Arc::new(Int64Array::from(vec![9_i64, 10, 11, 12])),
            ],
        )
        .expect("test batch should be valid");
        let scan = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)
            .expect("memory exec should be created");
        let ndv = |distinct: usize| ColumnStatistics {
            distinct_count: Precision::Inexact(distinct),
            ..ColumnStatistics::new_unknown()
        };
        let overlay = Arc::new(Statistics {
            num_rows: Precision::Inexact(4),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ndv(1), ndv(2), ndv(3)],
        });
        let exec: Arc<dyn ExecutionPlan> = Arc::new(
            CayenneAccelerationExec::new(scan).with_optimizer_column_overlay(Some(overlay)),
        );
        let projection = ProjectionExec::try_new(
            vec![
                (col("c", &schema).expect("c column"), "c".to_string()),
                (col("a", &schema).expect("a column"), "a".to_string()),
            ],
            Arc::clone(&exec),
        )
        .expect("projection exec should be created");

        let swapped = exec
            .try_swapping_with_projection(&projection)
            .expect("projection swap should be attempted")
            .expect("the memory scan should take the projection");
        assert!(swapped.is::<CayenneAccelerationExec>());
        assert_eq!(swapped.schema(), projection.schema());
        let stats = StatisticsContext::new()
            .compute(swapped.as_ref(), &StatisticsArgs::new())
            .expect("statistics should be available");
        let distinct: Vec<_> = stats
            .column_statistics
            .iter()
            .map(|column| column.distinct_count)
            .collect();
        assert_eq!(
            distinct,
            vec![Precision::Inexact(3), Precision::Inexact(1)],
            "the NDVs of `c` then `a`, in the projection's order"
        );
    }

    #[test]
    fn scan_identity_returns_none_for_non_file_data_source() {
        // MemorySourceConfig is not a FileScanConfig, so scan_identity must
        // return None rather than misattributing identity.
        let exec = CayenneAccelerationExec::new(one_partition_plan());
        assert!(exec.scan_identity().is_none());
    }

    /// Frozen/clean partition: a scan with no deletion filter (the wrapper is
    /// applied directly over the file scan) must surface the inner plan's
    /// `Exact` per-partition statistics unchanged — this is the join-side
    /// selection / pruning signal that the deletion-filter path deliberately
    /// relaxes to `Inexact` only when deletions are present.
    #[test]
    fn cayenne_exec_passes_through_exact_partition_statistics() {
        use datafusion_common::stats::Precision;

        let exec = CayenneAccelerationExec::new(one_partition_plan());
        let stats = StatisticsContext::new()
            .compute(&exec, &StatisticsArgs::new().with_partition(Some(0)))
            .expect("partition statistics should be available");
        assert_eq!(
            stats.num_rows,
            Precision::Exact(3),
            "clean scan must keep the inner plan's exact row count"
        );
        // Aggregate over all partitions must likewise stay exact.
        let agg = StatisticsContext::new()
            .compute(&exec, &StatisticsArgs::new())
            .expect("aggregate statistics should be available");
        assert_eq!(agg.num_rows, Precision::Exact(3));
    }

    #[test]
    fn scan_identity_returns_none_when_inner_wraps_unknown_multi_child_plan() {
        // A plan with multiple children (e.g. a join) cannot have a single
        // unambiguous scan identity; find_data_source_exec must bail.
        let left = one_partition_plan();
        let right = one_partition_plan();
        let schema = left.schema();
        let projection_expr = col("id", &schema).expect("id column should exist");

        // Construct a 2-child wrapper via UnionExec to exercise the
        // `children.len() != 1` early return without depending on join wiring.
        let union = datafusion::physical_plan::union::UnionExec::try_new(vec![left, right])
            .expect("union exec should be created");

        // Wrap in a projection so the top isn't a DataSourceExec.
        let projection = ProjectionExec::try_new(vec![(projection_expr, "id".to_string())], union)
            .expect("projection exec should be created");
        let exec = CayenneAccelerationExec::new(Arc::new(projection));
        assert!(exec.scan_identity().is_none());
    }

    #[test]
    fn scan_identity_equality_and_hashing_are_path_based() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let a = ScanIdentity {
            object_store_url: Arc::from("s3://bucket/"),
            paths: Arc::from(vec!["a.parquet".to_string(), "b.parquet".to_string()]),
        };
        let b = ScanIdentity {
            object_store_url: Arc::from("s3://bucket/"),
            paths: Arc::from(vec!["a.parquet".to_string(), "b.parquet".to_string()]),
        };
        let c = ScanIdentity {
            object_store_url: Arc::from("s3://bucket/"),
            paths: Arc::from(vec!["a.parquet".to_string()]),
        };

        assert_eq!(a, b, "same path set must compare equal");
        assert_ne!(a, c, "different path sets must not compare equal");

        let mut ha = DefaultHasher::new();
        a.hash(&mut ha);
        let mut hb = DefaultHasher::new();
        b.hash(&mut hb);
        // Verify Hash compiles and is content-based (we don't assert exact
        // equality of finish() between distinct hashers, but both use the
        // same content; the trait must be derivable from the inner fields).
        let _ = (ha.finish(), hb.finish());

        assert_eq!(a.object_store_url.as_ref(), "s3://bucket/");
        assert_eq!(a.paths.as_ref(), &["a.parquet", "b.parquet"]);
    }

    #[test]
    fn scan_identity_does_not_collide_across_object_stores() {
        // Same relative paths across two different stores must produce
        // distinct identities — otherwise cross-scan dynamic filters could
        // mistakenly share state across unrelated tables.
        let bucket_a = ScanIdentity {
            object_store_url: Arc::from("s3://bucket-a/"),
            paths: Arc::from(vec!["part-000.vortex".to_string()]),
        };
        let bucket_b = ScanIdentity {
            object_store_url: Arc::from("s3://bucket-b/"),
            paths: Arc::from(vec!["part-000.vortex".to_string()]),
        };
        assert_ne!(bucket_a, bucket_b);
    }

    /// The base+delta `UnionExec` wipes a join key's `distinct_count` to
    /// `Precision::Absent` (an empty delta branch poisons `col_stats_union`).
    /// With an optimizer overlay attached, the wrapper refills the Absent NDV
    /// while preserving the child's (filter-aware) `num_rows`; min/max are
    /// intentionally left Absent (they trip `DataFusion`'s empty-interval assertion
    /// on range filters and aren't needed by build-side selection / cardinality).
    #[test]
    fn overlay_refills_union_wiped_join_key_statistics() {
        use datafusion_common::{ColumnStatistics, ScalarValue};
        use datafusion_physical_plan::empty::EmptyExec;

        let memory = one_partition_plan();
        let schema = memory.schema();
        let empty = Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;
        let union: Arc<dyn ExecutionPlan> =
            UnionExec::try_new(vec![memory, empty]).expect("union exec should be created");

        // Sanity: the union poisons min/max + distinct_count to Absent.
        let poisoned = StatisticsContext::new()
            .compute(union.as_ref(), &StatisticsArgs::new())
            .expect("union statistics should be available");
        assert!(matches!(
            poisoned.column_statistics[0].min_value,
            Precision::Absent
        ));
        assert!(matches!(
            poisoned.column_statistics[0].max_value,
            Precision::Absent
        ));
        assert!(matches!(
            poisoned.column_statistics[0].distinct_count,
            Precision::Absent
        ));

        let overlay = Arc::new(Statistics {
            num_rows: Precision::Absent,
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                max_value: Precision::Inexact(ScalarValue::Int64(Some(9999))),
                min_value: Precision::Inexact(ScalarValue::Int64(Some(1))),
                sum_value: Precision::Absent,
                // <= the 3-row union count, so the row-count cap is a no-op here;
                // the cap has its own tests (`overlay_refilled_ndv_*`).
                distinct_count: Precision::Inexact(2),
                byte_size: Precision::Absent,
            }],
        });

        // Without an overlay: poisoned stats pass through unchanged.
        let plain = CayenneAccelerationExec::new(Arc::clone(&union));
        let plain_stats = StatisticsContext::new()
            .compute(&plain, &StatisticsArgs::new())
            .expect("statistics should be available");
        assert!(matches!(
            plain_stats.column_statistics[0].min_value,
            Precision::Absent
        ));
        assert!(matches!(
            plain_stats.column_statistics[0].distinct_count,
            Precision::Absent
        ));

        // With an overlay: the Absent NDV is refilled, num_rows kept. min/max
        // are NOT restored (they trip DataFusion's empty-interval assertion on a
        // `col > max` range filter and aren't needed downstream).
        let restored_exec = CayenneAccelerationExec::new(Arc::clone(&union))
            .with_optimizer_column_overlay(Some(overlay));
        let restored = StatisticsContext::new()
            .compute(&restored_exec, &StatisticsArgs::new())
            .expect("statistics should be available");
        let col = &restored.column_statistics[0];
        assert!(matches!(col.min_value, Precision::Absent));
        assert!(matches!(col.max_value, Precision::Absent));
        assert_eq!(col.distinct_count, Precision::Inexact(2));
        assert_eq!(
            restored.num_rows, poisoned.num_rows,
            "overlay must not override the child's filter-aware num_rows"
        );

        // The overlay is a per-table (global) aggregate, so it must NOT be
        // applied to per-partition stats: `partition_statistics(Some(_))` must
        // return the child's partition stats untouched.
        let per_partition = StatisticsContext::new()
            .compute(
                &restored_exec,
                &StatisticsArgs::new().with_partition(Some(0)),
            )
            .expect("per-partition statistics should be available");
        let child_partition = StatisticsContext::new()
            .compute(
                union.as_ref(),
                &StatisticsArgs::new().with_partition(Some(0)),
            )
            .expect("child per-partition statistics should be available");
        assert_eq!(
            per_partition.column_statistics[0].min_value,
            child_partition.column_statistics[0].min_value,
            "overlay must not leak into per-partition min_value"
        );
        assert_eq!(
            per_partition.column_statistics[0].max_value,
            child_partition.column_statistics[0].max_value,
            "overlay must not leak into per-partition max_value"
        );
        assert_eq!(
            per_partition.column_statistics[0].distinct_count,
            child_partition.column_statistics[0].distinct_count,
            "overlay must not leak into per-partition distinct_count"
        );
    }

    /// The restore must never override a statistic the child already provides —
    /// only `Precision::Absent` fields are filled from the overlay.
    #[test]
    fn restore_preserves_present_child_statistics() {
        use datafusion_common::{ColumnStatistics, ScalarValue};

        let child = Statistics {
            num_rows: Precision::Exact(100),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(ScalarValue::Int64(Some(7))),
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };
        let overlay = Statistics {
            num_rows: Precision::Absent,
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                max_value: Precision::Inexact(ScalarValue::Int64(Some(999))),
                min_value: Precision::Inexact(ScalarValue::Int64(Some(-5))),
                sum_value: Precision::Absent,
                distinct_count: Precision::Inexact(50),
                byte_size: Precision::Absent,
            }],
        };

        let restored = restore_absent_column_statistics(child, &overlay);
        let col = &restored.column_statistics[0];
        // Present max_value must be kept (not overwritten by the overlay).
        assert_eq!(col.max_value, Precision::Exact(ScalarValue::Int64(Some(7))));
        // min/max are never restored (only NDV); the Absent min stays Absent.
        assert!(matches!(col.min_value, Precision::Absent));
        // Absent distinct_count is filled from the overlay.
        assert_eq!(col.distinct_count, Precision::Inexact(50));
        assert_eq!(restored.num_rows, Precision::Exact(100));
    }

    /// The base+delta `UnionExec` collapses `num_rows` to `Absent` when a branch
    /// is stat-less (e.g. `collect_stats=false` during pending deletions). The
    /// overlay's maintained whole-table count backfills it.
    #[test]
    fn restore_backfills_absent_num_rows_from_overlay() {
        use datafusion_common::ColumnStatistics;

        let child = Statistics {
            num_rows: Precision::Absent, // union collapsed the per-branch counts
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::new_unknown()],
        };
        let overlay = Statistics {
            num_rows: Precision::Inexact(21_420_000), // maintained table count
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::new_unknown()],
        };

        let restored = restore_absent_column_statistics(child, &overlay);
        assert_eq!(restored.num_rows, Precision::Inexact(21_420_000));
    }

    /// A non-positive overlay count (cold/un-seeded aggregate, or the window
    /// before the first checkpoint seeds a `cdc_durability: memory` table) carries
    /// no information and must NOT be restored: doing so mis-sizes the join and,
    /// via the NDV cap, would zero every refilled `distinct_count`. The child stays
    /// Absent — better than reporting an invalid 0.
    #[test]
    fn restore_does_not_backfill_num_rows_from_zero_overlay() {
        use datafusion_common::ColumnStatistics;

        let child = Statistics {
            num_rows: Precision::Absent,
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                max_value: Precision::Absent,
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };
        let overlay = Statistics {
            num_rows: Precision::Inexact(0), // un-seeded maintained count
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                max_value: Precision::Absent,
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                distinct_count: Precision::Inexact(98_421), // good HLL NDV
                byte_size: Precision::Absent,
            }],
        };

        let restored = restore_absent_column_statistics(child, &overlay);
        // num_rows left Absent (not restored to 0)...
        assert_eq!(restored.num_rows, Precision::Absent);
        // ...so the NDV cap does not collapse the refilled distinct_count to 0:
        // with an Absent row count the cap is a no-op and the good NDV survives.
        assert_eq!(
            restored.column_statistics[0].distinct_count,
            Precision::Inexact(98_421),
        );
    }

    /// A present (filter-aware) child `num_rows` must win over the whole-table
    /// overlay count — the overlay is only a fallback for an `Absent` count.
    #[test]
    fn restore_preserves_present_num_rows_over_overlay() {
        use datafusion_common::ColumnStatistics;

        let child = Statistics {
            num_rows: Precision::Inexact(500),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::new_unknown()],
        };
        let overlay = Statistics {
            num_rows: Precision::Inexact(21_420_000),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics::new_unknown()],
        };

        let restored = restore_absent_column_statistics(child, &overlay);
        assert_eq!(restored.num_rows, Precision::Inexact(500));
    }

    /// The refilled NDV is capped at the child's `num_rows`: a column cannot have
    /// more distinct values than it has rows. The whole-table overlay NDV is an
    /// HLL union that only grows (never shrinks on delete/upsert-supersede), so it
    /// can exceed the live row count; the cap keeps it from inflating the join
    /// cardinality estimate.
    #[test]
    fn overlay_refilled_ndv_is_capped_at_num_rows() {
        use datafusion_common::ColumnStatistics;

        let child = Statistics {
            num_rows: Precision::Exact(3),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                max_value: Precision::Absent,
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            }],
        };
        let overlay = Statistics {
            num_rows: Precision::Absent,
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Absent,
                max_value: Precision::Absent,
                min_value: Precision::Absent,
                sum_value: Precision::Absent,
                // Over-counts the live 3 rows (HLL never-shrink drift).
                distinct_count: Precision::Inexact(42),
                byte_size: Precision::Absent,
            }],
        };

        let restored = restore_absent_column_statistics(child, &overlay);
        // Capped at num_rows (3), not the inflated overlay NDV (42).
        assert_eq!(
            restored.column_statistics[0].distinct_count,
            Precision::Inexact(3)
        );
    }

    /// The NDV cap clamps only when the NDV strictly exceeds the row count, and is
    /// a no-op when either side is unknown.
    #[test]
    fn cap_distinct_count_at_rows_clamps_only_when_exceeding() {
        // Exceeds rows -> clamped to rows (Inexact).
        assert_eq!(
            cap_distinct_count_at_rows(Precision::Inexact(42), Precision::Exact(3)),
            Precision::Inexact(3)
        );
        // Within bounds -> unchanged.
        assert_eq!(
            cap_distinct_count_at_rows(Precision::Inexact(2), Precision::Exact(3)),
            Precision::Inexact(2)
        );
        // Equal -> unchanged.
        assert_eq!(
            cap_distinct_count_at_rows(Precision::Exact(3), Precision::Exact(3)),
            Precision::Exact(3)
        );
        // Unknown NDV or unknown rows -> unchanged.
        assert_eq!(
            cap_distinct_count_at_rows(Precision::Absent, Precision::Exact(3)),
            Precision::Absent
        );
        assert_eq!(
            cap_distinct_count_at_rows(Precision::Inexact(5), Precision::Absent),
            Precision::Inexact(5)
        );
    }

    #[test]
    fn too_many_open_files_message_keeps_the_cause_and_the_limit() {
        let cause = "External error: Unable to open file /data/t/a.vortex: Too many open files (os error 24)";
        let error = super::super::Error::TooManyOpenFiles {
            file_path: "/data/t/a.vortex".to_string(),
            open_file_limit: Some(1024),
            message: cause.to_string(),
        };
        assert_eq!(
            error.to_string(),
            "Failed to open Cayenne acceleration file '/data/t/a.vortex' because the process reached its open file limit of 1024, which client connections and all other open files also count against. Raise the limit where spiced is started (`ulimit -n`, or the container's `nofile` limit), or write fewer, larger acceleration files with `cayenne_target_file_size_mb`. See: https://spiceai.org/docs/components/data-accelerators/cayenne#params. Cause: External error: Unable to open file /data/t/a.vortex: Too many open files (os error 24)"
        );

        let unknown_limit = super::super::Error::TooManyOpenFiles {
            file_path: "/data/t/a.vortex".to_string(),
            open_file_limit: None,
            message: cause.to_string(),
        };
        assert!(
            unknown_limit
                .to_string()
                .contains("reached its open file limit, which client connections"),
            "{unknown_limit}"
        );
    }
}
