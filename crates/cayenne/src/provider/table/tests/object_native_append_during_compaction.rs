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

//! In the object-native location an append writes each file once, at its final
//! key, while the snapshot it started against is current. On a
//! `deletion_mode: key` table neither rewrite holds writers off, so one can
//! commit while such an append is still writing (regression tests for #16957).
//! The full rewrite replaces the current snapshot; the subset rewrite changes
//! its files in place, and also commits beside an append that finished while it
//! encoded (#17176). Compaction must not wait for appends, nor appends for
//! compaction: in these tests a write starts while each rewrite encodes and is
//! still in flight when the rewrite commits; the rewrite commits, then the write
//! commits into the snapshot the rewrite left current, and every row is there,
//! now and after the table is reopened from the store.

use super::*;
use crate::maintained_aggregate::{
    MaintainedAggregateExpr, MaintainedAggregateFunction, MaintainedAggregateSpec,
};
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::uncommitted_files::FinalKeyTarget;
use arrow::array::Int64Array;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, UnboundedMemoryPool,
};
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const ROWS_PER_WRITE: i64 = 100;
const SEEDED_WRITES: i64 = 3;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn rows(start: i64, n: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + n).collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch")
}

/// The rows of the write that races each rewrite.
fn racing_rows() -> RecordBatch {
    rows(SEEDED_WRITES * ROWS_PER_WRITE, ROWS_PER_WRITE)
}

/// A keyed table (`deletion_mode: key`, no `on_conflict`) in the object-native
/// location of an in-memory store, with one file per append, no compaction it
/// did not ask for, and one append per statement, seeded with
/// [`SEEDED_WRITES`] appends.
struct Placed {
    name: &'static str,
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
    provider: CayenneTableProvider,
    /// The query memory pool the table runs on.
    pool: Arc<LimitSetByTest>,
    /// The local directory of the table's datalake tier, if it has one.
    _datalake: Option<tempfile::TempDir>,
}

/// What a [`Placed`] table has besides what [`Placed::seeded`] gives it.
#[derive(Clone, Copy, Debug, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each field is an independent property of the fixture's table"
)]
struct Shape {
    /// A datalake tier in a local directory that one warm file fills, moved
    /// to only when a test asks.
    datalake: bool,
    /// Upserts on its key, so an `INSERT` is a resolved append, which commits
    /// a protected snapshot of its own. The seed is compacted into the current
    /// snapshot.
    upsert: bool,
    /// Keeps small writes inline. The seed is flushed into the current
    /// snapshot.
    inline: bool,
    /// A compaction pass picks at most two files, so a pick over the seed
    /// leaves some of its files.
    picks_two: bool,
    /// Maintains [`count_and_sum_spec`], current once the seed is written.
    aggregate: bool,
    /// Has a secondary index on its key, which upserts validate through.
    indexed: bool,
    /// Its catalog uploads each record as an object of its own before the
    /// head that names it, retrying a failed upload twice.
    spills_records: bool,
}

/// `COUNT(*), SUM(v)` over the whole table.
fn count_and_sum_spec() -> MaintainedAggregateSpec {
    MaintainedAggregateSpec {
        group_by: Vec::new(),
        aggregates: vec![
            MaintainedAggregateExpr {
                function: MaintainedAggregateFunction::Count,
                column: None,
            },
            MaintainedAggregateExpr {
                function: MaintainedAggregateFunction::Sum,
                column: Some("v".to_string()),
            },
        ],
        filter: None,
    }
}

/// `(count(*), sum(v))` as the table's maintained aggregate answers it, or
/// `None` if a query has to scan.
fn maintained_count_and_sum(provider: &CayenneTableProvider) -> Option<(i64, i64)> {
    let output = Arc::new(Schema::new(vec![
        Field::new("count", DataType::Int64, false),
        Field::new("sum", DataType::Int64, true),
    ]));
    let epoch = provider.maintained_aggregate_epoch.load(Ordering::Acquire);
    let served = provider
        .maintained_aggregates
        .batch_for_spec(&count_and_sum_spec(), epoch, output)
        .expect("read the maintained aggregate")?;
    let column = |i: usize| {
        served
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an Int64 column")
            .value(0)
    };
    Some((column(0), column(1)))
}

/// A memory pool that grants every request and reports the limit a test sets,
/// none until then.
#[derive(Debug, Default)]
struct LimitSetByTest {
    inner: UnboundedMemoryPool,
    limit: ParkingMutex<Option<usize>>,
}

impl std::fmt::Display for LimitSetByTest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LimitSetByTest({:?})", *self.limit.lock())
    }
}

impl MemoryPool for LimitSetByTest {
    fn name(&self) -> &'static str {
        "LimitSetByTest"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::error::Result<()> {
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.limit
            .lock()
            .map_or(MemoryLimit::Infinite, MemoryLimit::Finite)
    }
}

impl Placed {
    async fn seeded(name: &'static str) -> Self {
        Self::seeded_with(name, Shape::default()).await
    }

    /// As [`Self::seeded`], with `shape`.
    async fn seeded_with(name: &'static str, shape: Shape) -> Self {
        Self::seeded_on(name, shape, Arc::new(InMemory::new())).await
    }

    /// As [`Self::seeded_with`], in `bucket`.
    async fn seeded_on(name: &'static str, shape: Shape, bucket: Arc<dyn ObjectStore>) -> Self {
        let catalog = if shape.spills_records {
            ObjectNativeCatalog::open_or_create_at_with_config(
                Arc::clone(&bucket),
                ObjectStorePath::from(CATALOG_PREFIX),
                LOCATION,
                crate::metastore::object_native::NativeCatalogConfig {
                    log: object_store_occ::headlog::HeadLogConfig {
                        spill_above_bytes: 256,
                        newest_payload_max_bytes: 0,
                        ..object_store_occ::headlog::HeadLogConfig::default()
                    },
                    publish_attempts: 2,
                    retry_delay: Duration::from_millis(10),
                    ..crate::metastore::object_native::NativeCatalogConfig::default()
                },
            )
            .await
            .expect("open the object-native catalog")
        } else {
            Self::open_catalog(&bucket).await
        };
        catalog.init().await.expect("init the catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let pool = Arc::new(LimitSetByTest::default());
        let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .build_arc()
            .expect("a runtime on the test's pool");
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
        let inline = VortexConfig::default();
        let mut vortex_config = VortexConfig {
            deletion_mode: DeletionMode::Key,
            cdc_durability: CdcDurability::File,
            inline_max_rows: if shape.inline {
                inline.inline_max_rows
            } else {
                0
            },
            inline_max_bytes: if shape.inline {
                inline.inline_max_bytes
            } else {
                0
            },
            inline_max_buffer_bytes: if shape.inline {
                inline.inline_max_buffer_bytes
            } else {
                0
            },
            compaction_background_interval_ms: 3_600_000,
            // No pass runs unprompted: each test drives its own rewrite.
            compaction_trigger_files: 1_000,
            // One append per statement, which starts writing at its first
            // batch rather than at a segment's age.
            stream_publish_interval_ms: 0,
            ..VortexConfig::default()
        };
        if shape.picks_two {
            vortex_config.compaction_max_files_per_pick = 2;
        }
        let datalake = shape
            .datalake
            .then(|| tempfile::tempdir().expect("a datalake directory"));
        if let Some(dir) = &datalake {
            vortex_config.cold_tier_location = Some(format!("file://{}", dir.path().display()));
            vortex_config.cold_tier_warm_max_files = 1;
            vortex_config.cold_tier_gc_interval_ms = 300_000;
            vortex_config.cold_tier_background_interval_ms = 3_600_000;
        }
        let provider = Self::builder(&bucket, &data_url, Arc::new(catalog), &ctx)
            .with_maintained_aggregates(if shape.aggregate {
                vec![count_and_sum_spec()]
            } else {
                Vec::new()
            })
            .with_secondary_indexes(if shape.indexed {
                vec![vec!["id".to_string()]]
            } else {
                Vec::new()
            })
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: vec!["id".to_string()],
                on_conflict: shape
                    .upsert
                    .then(|| OnConflict::Upsert(ColumnReference::new(vec!["id".to_string()]))),
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config,
            })
            .await
            .expect("create the placed table");
        assert!(
            provider.writes_at_final_keys() && !provider.pk_deletion_strategy.is_position_based(),
            "precondition: a key-delete table whose appends write at final keys"
        );
        for k in 0..SEEDED_WRITES {
            insert_batch(&provider, rows(k * ROWS_PER_WRITE, ROWS_PER_WRITE)).await;
        }
        if shape.upsert {
            provider
                .force_full_compaction()
                .await
                .expect("compact the seed's protected snapshots into the current snapshot");
        }
        if shape.inline {
            provider
                .checkpoint_inlined_data()
                .await
                .expect("flush the seed's inline rows into the current snapshot");
        }
        if shape.aggregate {
            let _ = provider
                .rebuild_maintained_aggregates_from_visible_state()
                .await
                .expect("build the maintained aggregate from the seed");
        }
        Self {
            name,
            bucket,
            data_url: provider.table_path_str().to_string(),
            provider,
            pool,
            _datalake: datalake,
        }
    }

    async fn open_catalog(bucket: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(bucket),
            ObjectStorePath::from(CATALOG_PREFIX),
            LOCATION,
        )
        .await
        .expect("open the object-native catalog")
    }

    fn builder(
        bucket: &Arc<dyn ObjectStore>,
        data_url: &str,
        catalog: Arc<dyn MetadataCatalog>,
        ctx: &SessionContext,
    ) -> CayenneTableProviderBuilder {
        CayenneTableProviderBuilder::new(catalog, ctx.runtime_env()).with_object_store(
            ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(bucket),
            },
        )
    }

    /// The table as a new process opens it from the store alone.
    async fn reopen(&self) -> CayenneTableProvider {
        self.provider.quiesce().await;
        let catalog = Self::open_catalog(&self.bucket).await;
        let ctx = SessionContext::new();
        Self::builder(&self.bucket, &self.data_url, Arc::new(catalog), &ctx)
            .open(self.name)
            .await
            .expect("reopen the placed table")
    }

    /// The subset rewrite of the first two of the current snapshot's files,
    /// as a task that runs it on a clone of the table.
    async fn subset_rewrite(&self) -> futures::future::BoxFuture<'static, Result<bool>> {
        self.subset_rewrite_of(usize::try_from(SEEDED_WRITES).expect("fits"))
            .await
    }

    /// As [`Self::subset_rewrite`], over a snapshot of `appends` files.
    async fn subset_rewrite_of(
        &self,
        appends: usize,
    ) -> futures::future::BoxFuture<'static, Result<bool>> {
        let table = self.provider.clone_for_write();
        let source = table.get_current_snapshot_id();
        let generation = table.current_dir_generation.load(Ordering::Relaxed);
        let credits = table
            .new_files_since_last_compaction
            .load(Ordering::Acquire);
        let files = table
            .list_snapshot_files_with_sizes(&source)
            .await
            .expect("list the seeded files");
        assert_eq!(files.len(), appends, "precondition: one file per append");
        Box::pin(async move {
            let candidate = CompactionCandidate {
                tier: crate::provider::compaction::Tier::Small,
                paths: files
                    .iter()
                    .take(2)
                    .map(|(path, _)| path.as_str())
                    .collect(),
                total_bytes: files.iter().take(2).map(|(_, size)| *size).sum(),
            };
            table
                .rewrite_current_snapshot_small_file_subset(
                    &candidate, &files, &source, generation, credits,
                )
                .await
        })
    }

    /// The full rewrite, as a task that runs it on a clone of the table.
    fn full_rewrite(&self) -> futures::future::BoxFuture<'static, Result<bool>> {
        let table = self.provider.clone_for_write();
        Box::pin(async move { table.force_full_compaction().await })
    }
}

/// A source that yields its rows, then stays open until `release` fires: an
/// `INSERT` reading it has started writing and cannot finish.
#[derive(Debug)]
struct HeldOpen {
    batch: RecordBatch,
    release: ParkingMutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    /// Set once the `INSERT` executes its source.
    reading: Arc<AtomicBool>,
}

impl PartitionStream for HeldOpen {
    fn schema(&self) -> &SchemaRef {
        self.batch.schema_ref()
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let release = self.release.lock().take().expect("executed once");
        self.reading.store(true, Ordering::SeqCst);
        let rows = futures::stream::iter([Ok(self.batch.clone())]);
        let held = futures::stream::once(async move {
            let _ = release.await;
        })
        .filter_map(|()| async { None });
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                self.batch.schema(),
                rows.chain(held),
            ),
        )
    }
}

/// An `INSERT` held open mid-write, and its task.
type HeldInsert = (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<datafusion::error::Result<Vec<RecordBatch>>>,
);

/// Starts an `INSERT` of `batch` whose source stays open until the returned
/// sender fires, and waits until it is writing at final keys while
/// `snapshot_id` is current.
async fn start_held_insert(
    provider: &CayenneTableProvider,
    batch: RecordBatch,
    snapshot_id: &str,
) -> HeldInsert {
    let (release, held) = tokio::sync::oneshot::channel();
    let source: Arc<dyn PartitionStream> = Arc::new(HeldOpen {
        batch,
        release: ParkingMutex::new(Some(held)),
        reading: Arc::new(AtomicBool::new(false)),
    });
    let input = Arc::new(
        StreamingTableExec::try_new(schema(), vec![source], None, Vec::new(), false, None)
            .expect("source plan"),
    );
    let ctx = SessionContext::new();
    let insert = provider
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await
        .expect("insert plan");
    let task = tokio::spawn(collect(insert, ctx.task_ctx()));
    let deadline = Instant::now() + Duration::from_secs(30);
    while !provider.uncommitted_files.holds_snapshot(snapshot_id) {
        assert!(
            !task.is_finished() && Instant::now() < deadline,
            "precondition: the INSERT starts writing while snapshot '{snapshot_id}' is current"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    (release, task)
}

/// `(count(*), sum(v))` of the table, through a full scan.
async fn count_and_sum(provider: &CayenneTableProvider) -> (i64, i64) {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register");
    let batches = ctx
        .sql("SELECT count(*), coalesce(sum(v), 0) FROM t")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    let column = |i: usize| {
        batches[0]
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an Int64 column")
            .value(0)
    };
    (column(0), column(1))
}

/// Every seeded and racing row.
fn every_row() -> (i64, i64) {
    let rows = (SEEDED_WRITES + 1) * ROWS_PER_WRITE;
    (rows, (0..rows).map(|id| id * 10).sum())
}

/// How a rewrite commits: a subset rewrite changes the snapshot's files in
/// place, a full rewrite publishes a new snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commits {
    InPlace,
    NewSnapshot,
}

/// Runs `rewrite` with an `INSERT` of [`racing_rows`] started from its
/// pre-commit hook, so after the encode, and still writing when the rewrite
/// commits. Requires that the rewrite commits as `commits` says, without
/// waiting for the `INSERT`, that the `INSERT` then commits, and that every row is there, now
/// and after a reopen.
async fn rewrite_with_an_insert_in_flight(
    placed: &Placed,
    rewrite: futures::future::BoxFuture<'static, Result<bool>>,
    commits: Commits,
) {
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let held: Arc<ParkingMutex<Option<HeldInsert>>> = Arc::new(ParkingMutex::new(None));
    let racer = provider.clone_for_write();
    let racer_source = source.clone();
    let racer_held = Arc::clone(&held);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let insert = start_held_insert(&racer, racing_rows(), &racer_source).await;
            *racer_held.lock() = Some(insert);
        })
    }));

    assert!(
        rewrite.await.expect("the rewrite runs"),
        "the rewrite commits without waiting for the INSERT"
    );
    let (release, insert) = held
        .lock()
        .take()
        .expect("the INSERT started inside the rewrite");
    assert_eq!(
        provider.get_current_snapshot_id() == source,
        commits == Commits::InPlace,
        "precondition: the rewrite commits as {commits:?} against the snapshot the INSERT started in"
    );

    release.send(()).expect("the INSERT is still reading");
    insert
        .await
        .expect("the INSERT task ran")
        .expect("the INSERT commits into the snapshot the rewrite left current");
    assert_eq!(count_and_sum(provider).await, every_row(), "every row");
    assert_eq!(
        count_and_sum(&placed.reopen().await).await,
        every_row(),
        "every row after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_commits_into_the_snapshot_a_subset_rewrite_changed_in_place_while_it_wrote() {
    let placed = Placed::seeded("subset_vs_held_insert").await;
    let rewrite = placed.subset_rewrite().await;
    rewrite_with_an_insert_in_flight(&placed, rewrite, Commits::InPlace).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_commits_into_the_snapshot_a_full_rewrite_published_while_it_wrote() {
    let placed = Placed::seeded("full_vs_held_insert").await;
    rewrite_with_an_insert_in_flight(&placed, placed.full_rewrite(), Commits::NewSnapshot).await;
}

/// A change-stream append writes its files, then publishes once its receipt
/// finishes. A rewrite that commits in between leaves it to publish into the
/// snapshot the rewrite published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_stream_append_publishes_into_the_snapshot_a_rewrite_published_after_it_wrote() {
    change_stream_append_across_a_rewrite("subset_vs_cdc_append", false).await;
}

/// As above, with an in-place reload from the catalog between the append's
/// write and the rewrite's commit. The reload finds the snapshot the table
/// already serves, which replaces no rows, so the append still follows the
/// rewrite rather than holding it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_stream_append_follows_a_rewrite_after_a_reload_that_found_its_snapshot() {
    change_stream_append_across_a_rewrite("subset_vs_cdc_append_reloaded", true).await;
}

async fn change_stream_append_across_a_rewrite(name: &'static str, reload_meanwhile: bool) {
    let placed = Placed::seeded(name).await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let rewrite = placed.subset_rewrite().await;

    let written = Arc::new(ParkingMutex::new(None));
    let racer = provider.clone_for_write();
    let racer_written = Arc::clone(&written);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let stream: SendableRecordBatchStream = Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    schema(),
                    futures::stream::iter([Ok(racing_rows())]),
                ),
            );
            let ctx = SessionContext::new();
            let write = racer
                .write_cdc_append_stream(stream, &ctx.task_ctx())
                .await
                .expect("write the change-stream append");
            if reload_meanwhile {
                tokio::time::timeout(Duration::from_secs(30), racer.refresh(&racer))
                    .await
                    .expect("the reload does not wait for the written append")
                    .expect("reload the table from its catalog");
            }
            *racer_written.lock() = Some(write);
        })
    }));

    assert!(
        rewrite.await.expect("the rewrite runs"),
        "the rewrite commits without waiting for the append"
    );
    let write = written
        .lock()
        .take()
        .expect("the append wrote inside the rewrite");
    assert_eq!(
        provider.get_current_snapshot_id(),
        source,
        "precondition: the rewrite changed the snapshot the append started against in place"
    );
    write
        .finish()
        .await
        .expect("the append publishes into the snapshot the rewrite changed");
    assert_eq!(count_and_sum(provider).await, every_row(), "every row");
    assert_eq!(
        count_and_sum(&placed.reopen().await).await,
        every_row(),
        "every row after a reopen"
    );
}

/// An append at its final keys may move to the snapshot a rewrite published
/// while it wrote, which keeps the rows it extends, and to no other: after an
/// overwrite, an append that publishes a new snapshot or a reload from the
/// catalog, the snapshot it wrote against no longer holds the rows it was
/// appended to, so its commit must conflict. The write lock keeps those
/// replacements from landing between a write and its commit on today's paths;
/// this pins the check that refuses the move if one ever does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_follows_only_a_rewrite_to_a_new_snapshot() {
    let placed = Placed::seeded("follows_only_a_rewrite").await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let begin = async |key: &str, target: FinalKeyTarget| {
        let (snapshot, write) = provider
            .begin_append_into_current_snapshot(key, target)
            .await;
        (
            snapshot,
            write.expect("precondition: the table writes at final keys"),
        )
    };
    let (target, after_rewrite) =
        begin("_staging/after_rewrite", FinalKeyTarget::FollowsRewrites).await;
    assert_eq!(
        target, source,
        "an append begins against the current snapshot"
    );

    provider.update_current_snapshot_id_after_rewrite("rewritten");
    assert!(
        provider.final_key_write_may_follow("_staging/after_rewrite", "rewritten"),
        "an append follows a rewrite to its new snapshot"
    );
    let (target, after_replacement) = begin(
        "_staging/after_replacement",
        FinalKeyTarget::FollowsRewrites,
    )
    .await;
    assert_eq!(target, "rewritten");
    let (target, pinned) = begin("_staging/pinned", FinalKeyTarget::Pinned).await;
    assert_eq!(target, "rewritten");
    let stale = provider
        .begin_append_into_new_snapshot("_staging/stale", &source)
        .expect("precondition: the table writes at final keys");
    assert!(
        !provider.final_key_write_may_follow("_staging/stale", "rewritten"),
        "an append that began against a snapshot no longer current never moves"
    );
    provider.update_current_snapshot_id_after_rewrite("rewritten_again");
    // A reload that finds the snapshot it already serves replaces no rows.
    provider.update_current_snapshot_id("rewritten_again");
    assert!(
        provider.final_key_write_may_follow("_staging/after_replacement", "rewritten_again"),
        "an append follows every rewrite while it writes, and a reload to the same snapshot"
    );
    assert!(
        !provider.final_key_write_may_follow("_staging/pinned", "rewritten_again"),
        "an append pinned to the snapshot it writes into never follows a rewrite"
    );
    assert!(
        provider.pinned_final_key_append_open_into("rewritten")
            && !provider.pinned_final_key_append_open_into("rewritten_again"),
        "only the pinned append holds a rewrite of its snapshot off"
    );
    provider.update_current_snapshot_id("replaced");
    assert!(
        !provider.final_key_write_may_follow("_staging/after_rewrite", "replaced"),
        "an append does not follow a replacement after a rewrite"
    );
    assert!(
        !provider.final_key_write_may_follow("_staging/after_replacement", "replaced"),
        "an append does not follow a replacement"
    );
    assert!(
        !provider.final_key_write_may_follow("_staging/unknown", "replaced"),
        "a write not at final keys never moves"
    );
    drop(pinned);
    assert!(
        provider.pinned_final_key_append_open_into("rewritten"),
        "an append the replacement left unable to follow holds off a rewrite of its snapshot"
    );
    drop((stale, after_rewrite, after_replacement));
    assert!(
        !provider
            .uncommitted_files
            .has_final_key_write_into("rewritten"),
        "dropping the guards ends the writes"
    );
}

/// An append asked to commit into a snapshot it cannot follow into fails with
/// a write conflict, which its caller may retry, when it began to follow
/// rewrites and a replacement other than a rewrite landed since; a pinned
/// append asked to commit elsewhere is a caller's error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_a_replacement_left_unable_to_follow_conflicts() {
    let placed = Placed::seeded("unable_to_follow_conflicts").await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let (_, following) = provider
        .begin_append_into_current_snapshot("_staging/following", FinalKeyTarget::FollowsRewrites)
        .await;
    let (_, pinned) = provider
        .begin_append_into_current_snapshot("_staging/pinned", FinalKeyTarget::Pinned)
        .await;
    provider.update_current_snapshot_id("replaced");
    let following_outcome = provider
        .commit_final_key_write(
            "_staging/following",
            (&source, "replaced"),
            None,
            None,
            StagingWalTargetKind::CurrentSnapshot,
            &[],
        )
        .await;
    let pinned_outcome = provider
        .commit_final_key_write(
            "_staging/pinned",
            (&source, "replaced"),
            None,
            None,
            StagingWalTargetKind::CurrentSnapshot,
            &[],
        )
        .await;
    assert!(
        matches!(following_outcome, Err(Error::WriteConflict { .. })),
        "a following append the replacement stranded conflicts: {following_outcome:?}"
    );
    assert!(
        matches!(pinned_outcome, Err(Error::Internal { .. })),
        "a pinned append asked to commit elsewhere is an internal error: {pinned_outcome:?}"
    );
    drop((following, pinned));
}

/// A provider opened over another's pins, as a reload's replacement is, shares
/// its record of the files writes have uploaded, so it sees the other
/// provider's open writes. Such a write publishes through the provider that
/// began it, whose current snapshot the replacement's rewrites never move, so
/// the replacement counts it as pinned, even while its own snapshot lineage
/// reads the same as the other provider's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_opened_over_anothers_pins_counts_its_open_writes_as_pinned() {
    let placed = Placed::seeded("replacement_counts_writes_pinned").await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let (target, write) = provider
        .begin_append_into_current_snapshot("_staging/replaced", FinalKeyTarget::FollowsRewrites)
        .await;
    let write = write.expect("precondition: the table writes at final keys");
    assert_eq!(
        target, source,
        "precondition: the write began in the current snapshot"
    );
    let followed_before = !provider.pinned_final_key_append_open_into(&source);
    provider.quiesce().await;
    let catalog = Placed::open_catalog(&placed.bucket).await;
    let ctx = SessionContext::new();
    let replacement = Placed::builder(&placed.bucket, &placed.data_url, Arc::new(catalog), &ctx)
        .with_snapshot_dir_pins(provider.snapshot_dir_pins())
        .open(placed.name)
        .await
        .expect("open the replacement over the pins");
    let same_snapshot = replacement.get_current_snapshot_id() == source;
    let pinned_in_replacement = replacement.pinned_final_key_append_open_into(&source);
    drop(write);
    let pinned_after_it_ends = replacement.pinned_final_key_append_open_into(&source);
    assert_eq!(
        (
            followed_before,
            same_snapshot,
            pinned_in_replacement,
            pinned_after_it_ends
        ),
        (true, true, true, false),
        "(the write may follow its own provider's rewrites, the replacement serves the same \
         snapshot, the replacement counts the write as pinned, and not once it ends)"
    );
}

/// An `INSERT` on one provider follows that provider's rewrite into the
/// snapshot the rewrite published, and publishes through that provider. A
/// provider opened over the first's pins, as a reload's replacement is, takes
/// the table over: its open closes the first provider to new writes, which
/// fail as retryable write conflicts, and waits until the `INSERT` has
/// committed before it loads the table. So the replacement serves the
/// `INSERT`'s rows without reloading, and its own rewrite of the snapshot
/// commits over every row. The replacement shares the first provider's
/// catalog, as the accelerator's replacement does. A catalog of its own fences
/// the first provider's commits as it opens, before the take-over, so there
/// the `INSERT` fails, acknowledging none of its rows, and the replacement
/// still opens only once it has ended. Its rewrite is the full rewrite here,
/// and a subset of the snapshot's files below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacement_keeps_the_rows_of_an_insert_that_followed_the_provider_it_replaced() {
    replacement_with_a_followed_insert_open(
        "replacement_vs_followed_insert",
        true,
        ReplacementRewrite::Full,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacements_subset_rewrite_keeps_the_rows_of_an_insert_that_followed_the_provider_it_replaced()
 {
    replacement_with_a_followed_insert_open(
        "replacement_subset_vs_followed_insert",
        true,
        ReplacementRewrite::Subset,
    )
    .await;
}

/// As above, with the replacement on a catalog of its own, which takes the
/// dataset's log over and so fences every commit of the first provider.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacement_on_its_own_catalog_keeps_the_rows_of_an_insert_that_followed_the_provider_it_replaced()
 {
    replacement_with_a_followed_insert_open(
        "replacement_own_catalog_vs_followed_insert",
        false,
        ReplacementRewrite::Full,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacements_subset_rewrite_on_its_own_catalog_keeps_the_rows_of_an_insert_that_followed_the_provider_it_replaced()
 {
    replacement_with_a_followed_insert_open(
        "replacement_subset_own_catalog_vs_followed_insert",
        false,
        ReplacementRewrite::Subset,
    )
    .await;
}

/// Which rewrite the replacement runs over the snapshot it serves.
#[derive(Clone, Copy, Debug)]
enum ReplacementRewrite {
    Full,
    /// The first two of the snapshot's three files.
    Subset,
}

/// Which pass the replacement runs over the snapshot it serves while an
/// `INSERT` on the first provider commits into it.
#[derive(Clone, Copy, Debug)]
enum ReplacementPass {
    Rewrite(ReplacementRewrite),
    /// The move of the warm tier to the datalake.
    Datalake,
}

/// The fixture's `(id, v)` rows for the ids in `ranges`, sorted.
fn rows_with_ids(ranges: &[std::ops::Range<i64>]) -> Vec<(i64, i64)> {
    let mut rows: Vec<(i64, i64)> = ranges
        .iter()
        .cloned()
        .flatten()
        .map(|id| (id, id * 10))
        .collect();
    rows.sort_unstable();
    rows
}

/// The `(id, id * 10)` rows of the ids in `ids`, sorted.
fn rows_in(ids: std::ops::Range<i64>) -> Vec<(i64, i64)> {
    rows_with_ids(std::slice::from_ref(&ids))
}

/// `count(*)` of the table, as a query plans it: from the table's statistics
/// when it holds them exact.
async fn count_star(provider: &CayenneTableProvider) -> i64 {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register");
    let batches = ctx
        .sql("SELECT count(*) FROM t")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("count");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("an Int64 column")
        .value(0)
}

/// Every `(id, v)` row of the table, through a full scan, sorted.
async fn sorted_rows(provider: &CayenneTableProvider) -> Vec<(i64, i64)> {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register");
    let batches = ctx
        .sql("SELECT id, v FROM t ORDER BY id, v")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    let column = |batch: &RecordBatch, i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("an Int64 column")
            .clone()
    };
    batches
        .iter()
        .flat_map(|batch| {
            let (ids, values) = (column(batch, 0), column(batch, 1));
            (0..batch.num_rows()).map(move |row| (ids.value(row), values.value(row)))
        })
        .collect()
}

/// The writes that finish while a subset rewrite of a key-delete table encodes.
#[derive(Clone, Copy, Debug)]
enum FinishedDuringTheEncode {
    /// An `INSERT` of [`racing_rows`], which adds a file to the snapshot.
    Append,
    /// A `DELETE` of a row of a picked file and one of a file the pass leaves,
    /// then an `INSERT` of the first key with another value, which a table
    /// holding key deletes commits as a protected snapshot.
    DeleteAndReinsert,
}

/// Runs a subset rewrite of a key-delete table during whose encode `writes`
/// finish, and requires that it commits in place: the snapshot keeps its id,
/// the two picked files leave it, the file the pass left stays, and every row
/// reads as the writes left it, now, after a reopen, and after a full rewrite
/// folds what remains. The expected rows are the writes applied in order.
async fn subset_rewrite_with_writes_finished_during_its_encode(
    name: &'static str,
    writes: FinishedDuringTheEncode,
) {
    let placed = Placed::seeded(name).await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let names = async || -> std::collections::BTreeSet<String> {
        provider
            .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
            .await
            .expect("list the current snapshot")
            .into_iter()
            .map(|(path, _)| path)
            .collect()
    };
    // As `subset_rewrite` lists them: it picks the first two.
    let listed: Vec<String> = provider
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the seeded files")
        .into_iter()
        .map(|(path, _)| path)
        .collect();
    let rewrite = placed.subset_rewrite().await;
    let ran = Arc::new(AtomicBool::new(false));
    let racer = provider.clone_for_write();
    let racer_ran = Arc::clone(&ran);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            match writes {
                FinishedDuringTheEncode::Append => insert_batch(&racer, racing_rows()).await,
                FinishedDuringTheEncode::DeleteAndReinsert => {
                    let ctx = SessionContext::new();
                    let gone = datafusion_expr::col("id").in_list(
                        [5_i64, 105, 205]
                            .into_iter()
                            .map(datafusion_expr::lit)
                            .collect(),
                        false,
                    );
                    let plan = racer
                        .delete_from(&ctx.state(), vec![gone])
                        .await
                        .expect("plan the DELETE");
                    collect(plan, ctx.task_ctx()).await.expect("DELETE");
                    let again = RecordBatch::try_new(
                        schema(),
                        vec![
                            Arc::new(Int64Array::from(vec![5_i64])),
                            Arc::new(Int64Array::from(vec![-1_i64])),
                        ],
                    )
                    .expect("batch");
                    // The fixture's table resolves no conflicts, so its seed stays in
                    // the current snapshot as one file per append. The insert must
                    // supersede the key's delete, as every write of a table with
                    // conflict detection does.
                    let mut upserting = racer.clone_for_write();
                    upserting.table_metadata.on_conflict =
                        Some(OnConflict::Upsert(ColumnReference::new(vec![
                            "id".to_string(),
                        ])));
                    insert_batch(&upserting, again).await;
                    assert!(
                        !racer.protected_snapshots.load().is_empty(),
                        "premise: the reinsert published a protected snapshot"
                    );
                }
            }
            racer_ran.store(true, Ordering::SeqCst);
        })
    }));

    let committed = rewrite.await.expect("the rewrite runs");
    assert!(
        ran.load(Ordering::SeqCst),
        "premise: the writes finished during the encode"
    );
    assert!(
        committed,
        "the rewrite commits although writes finished during its encode"
    );
    assert_eq!(
        provider.get_current_snapshot_id(),
        source,
        "the rewrite commits in place"
    );
    let now = names().await;
    assert!(
        listed[..2].iter().all(|input| !now.contains(input)),
        "the picked files left the snapshot: {listed:?} -> {now:?}"
    );
    assert!(
        now.contains(&listed[2]),
        "the file the pass left keeps its entry: {listed:?} -> {now:?}"
    );

    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    match writes {
        FinishedDuringTheEncode::Append => {
            expected = rows_in(0..(SEEDED_WRITES + 1) * ROWS_PER_WRITE);
        }
        FinishedDuringTheEncode::DeleteAndReinsert => {
            expected.retain(|(id, _)| ![5, 105, 205].contains(id));
            expected.push((5, -1));
            expected.sort_unstable();
        }
    }
    let count = i64::try_from(expected.len()).expect("fits");
    assert_eq!(sorted_rows(provider).await, expected, "every row once");
    assert_eq!(count_star(provider).await, count, "count(*)");
    let reopened = placed.reopen().await;
    assert_eq!(
        sorted_rows(&reopened).await,
        expected,
        "every row once after a reopen"
    );
    reopened
        .force_full_compaction()
        .await
        .expect("rewrite the reopened table whole");
    assert_eq!(
        sorted_rows(&reopened).await,
        expected,
        "every row once after a full rewrite"
    );
}

/// Upserts one row through a clone of the fixture's table that resolves
/// conflicts, which commits it as a protected snapshot and records a key
/// tombstone for the version it supersedes.
async fn upsert_row(provider: &CayenneTableProvider, id: i64, v: i64) {
    let mut upserting = provider.clone_for_write();
    upserting.table_metadata.on_conflict = Some(OnConflict::Upsert(ColumnReference::new(vec![
        "id".to_string(),
    ])));
    let row = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![v])),
        ],
    )
    .expect("batch");
    insert_batch(&upserting, row).await;
}

/// Makes a small-file pass due over the current snapshot's files, whatever their
/// size. Returns the target file size it replaced.
async fn small_files_are_due(provider: &CayenneTableProvider) -> i64 {
    // A tier qualifies by its bytes too: a quarter of the target file size.
    let bytes: u64 = provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the current snapshot")
        .iter()
        .map(|(_, size)| *size)
        .sum();
    let default_target = i64::try_from(provider.context.target_file_size_bytes()).expect("fits");
    provider
        .context
        .set_compaction_picker(2, i64::try_from(bytes * 4).expect("fits"));
    default_target
}

/// Runs the small-file pass itself, which picks its files and chooses between
/// the subset and the full rewrite, with `during` run once it has encoded.
/// Returns whether it committed.
async fn small_file_pass(
    provider: &CayenneTableProvider,
    during: impl FnOnce(CayenneTableProvider) -> futures::future::BoxFuture<'static, ()>
    + Send
    + Sync
    + 'static,
) -> bool {
    let ran = Arc::new(AtomicBool::new(false));
    let hook_ran = Arc::clone(&ran);
    let racer = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            during(racer).await;
            hook_ran.store(true, Ordering::SeqCst);
        })
    }));
    let default_target = small_files_are_due(provider).await;
    let committed = provider
        .compact_current_snapshot_small_files()
        .await
        .expect("the pass runs");
    provider
        .context
        .set_compaction_picker(1_000, default_target);
    assert!(ran.load(Ordering::SeqCst), "premise: the pass encoded");
    committed
}

/// Requires that `expected` is what the table reads now, after a reopen, and
/// after a full rewrite folds its protected snapshots and key deletes.
async fn reads_the_same_until_folded(placed: &Placed, expected: &[(i64, i64)]) {
    let provider = &placed.provider;
    assert_eq!(sorted_rows(provider).await, expected, "every row once");
    assert_eq!(
        count_star(provider).await,
        i64::try_from(expected.len()).expect("fits"),
        "count(*)"
    );
    let reopened = placed.reopen().await;
    assert_eq!(sorted_rows(&reopened).await, expected, "after a reopen");
    assert!(
        reopened
            .force_full_compaction()
            .await
            .expect("rewrite the reopened table whole"),
        "premise: the full rewrite committed"
    );
    assert_eq!(
        sorted_rows(&reopened).await,
        expected,
        "after a full rewrite"
    );
}

/// A keyed table that holds protected snapshots merges its small files in
/// place: the pass rewrites the two files it picked, not the table, and leaves
/// the protected snapshots and the key tombstones as they are, also those
/// written while it encoded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_file_pass_commits_in_place_beside_protected_snapshots() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_in_place_beside_protected", shape).await;
    let provider = &placed.provider;
    // One superseded key in each seeded file, so whichever two the pass picks
    // it applies tombstones, and the file it leaves still needs one.
    for id in [5, 105, 205] {
        upsert_row(provider, id, -id).await;
    }
    let source = provider.get_current_snapshot_id();
    let protected = provider.protected_snapshot_ids();
    assert_eq!(protected.len(), 3, "premise: each upsert is protected");

    let committed = small_file_pass(provider, |racer| {
        Box::pin(async move {
            for id in [6, 106, 206] {
                upsert_row(&racer, id, -id).await;
            }
            // A second version of a key superseded before the pass began.
            upsert_row(&racer, 5, -50).await;
        })
    })
    .await;

    assert!(committed, "the pass commits beside protected snapshots");
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset
    );
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    assert_eq!(
        provider
            .list_snapshot_files_with_sizes(&source)
            .await
            .expect("list")
            .len(),
        2,
        "two of the three files became one"
    );
    let after = provider.protected_snapshot_ids();
    assert!(
        protected.iter().all(|id| after.contains(id)) && after.len() == 7,
        "every protected snapshot stays: {protected:?} -> {after:?}"
    );
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        match *id {
            5 => *v = -50,
            105 | 205 | 6 | 106 | 206 => *v = -*id,
            _ => {}
        }
    }
    reads_the_same_until_folded(&placed, &expected).await;
}

/// After a pass committed in place, a file it wrote keeps the sequence range of
/// the files it merged, so the seq-prefix bake, which prunes key tombstones,
/// still declines while the current snapshot holds rows older than them. The
/// merge of the protected snapshots, which prunes none, still runs, and no
/// superseded row comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protected_maintenance_after_an_in_place_pass_brings_no_superseded_row_back() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_in_place_then_merge", shape).await;
    let provider = &placed.provider;
    // One key of each seeded file is superseded before the pass: too few
    // protected snapshots for the table to merge them on its own beside it.
    let superseded: Vec<i64> = (0..8)
        .flat_map(|i| (0..SEEDED_WRITES).map(move |k| k * ROWS_PER_WRITE + i))
        .collect();
    let (before_pass, after_pass) =
        superseded.split_at(usize::try_from(SEEDED_WRITES).expect("fits"));
    for &id in before_pass {
        upsert_row(provider, id, -id - 1).await;
    }
    assert!(
        before_pass.len() < provider.protected_merge_min_inputs(),
        "premise: no merge is due before the pass"
    );
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert!(
        !provider
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "the bake declines while the current snapshot needs the tombstones"
    );
    for &id in after_pass {
        upsert_row(provider, id, -id - 1).await;
    }
    // The upserts also make the table merge on its own, and only one merge at a
    // time holds the compaction lock: ask until either has merged.
    let deadline = Instant::now() + Duration::from_secs(30);
    while provider.protected_snapshot_ids().len() >= superseded.len() {
        assert!(Instant::now() < deadline, "the protected snapshots merge");
        provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge the protected snapshots");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        if superseded.contains(id) {
            *v = -*id - 1;
        }
    }
    reads_the_same_until_folded(&placed, &expected).await;
}

/// The only file of the current snapshot is one a pass wrote, and it holds rows
/// superseded while the pass encoded. It records the sequence range of the files
/// it merged, so a bake with enough protected snapshots to merge still finds
/// rows older than their tombstones, and prunes none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_keeps_the_tombstones_of_rows_superseded_while_a_pass_encoded() {
    const SUPERSEDED: [i64; 5] = [5, 6, 105, 106, 205];
    let placed = Placed::seeded("keyed_bake_after_pass").await;
    let provider = &placed.provider;
    assert!(
        SUPERSEDED.len() >= provider.bake_keep_recent_snapshots() + 2
            && SUPERSEDED.len() < provider.protected_merge_min_inputs(),
        "premise: enough protected snapshots for a bake, too few for a merge"
    );
    let source = provider.get_current_snapshot_id();
    let range = |files: Vec<SnapshotFile>| {
        (
            files.iter().map(|file| file.min_sequence).min(),
            files.iter().map(|file| file.max_sequence).max(),
        )
    };
    let manifest = || async {
        provider
            .catalog
            .get_snapshot_files(provider.table_id(), &source)
            .await
            .expect("read the manifest")
    };
    let inputs = range(manifest().await);
    assert!(
        small_file_pass(provider, |racer| {
            Box::pin(async move {
                for id in SUPERSEDED {
                    upsert_row(&racer, id, -id).await;
                }
            })
        })
        .await
    );
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    let outputs = manifest().await;
    assert_eq!(outputs.len(), 1, "premise: only the pass's output is left");
    assert_eq!(range(outputs), inputs, "the range of the files it merged");
    assert!(
        !provider
            .bake_seq_prefix_protected_snapshots()
            .await
            .expect("bake"),
        "the bake declines"
    );
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        if SUPERSEDED.contains(id) {
            *v = -*id;
        }
    }
    reads_the_same_until_folded(&placed, &expected).await;
}

/// A bake that cannot read the current snapshot's manifest does not know
/// whether the snapshot holds rows older than the tombstones, so it prunes
/// none: pruned, the versions they hide would be read beside the newer ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_that_cannot_read_the_current_manifest_prunes_no_tombstone() {
    const SUPERSEDED: [i64; 5] = [5, 6, 105, 106, 205];
    let placed = Placed::seeded("keyed_bake_unreadable_manifest").await;
    let provider = &placed.provider;
    for id in SUPERSEDED {
        upsert_row(provider, id, -id).await;
    }
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        if SUPERSEDED.contains(id) {
            *v = -*id;
        }
    }
    assert_eq!(sorted_rows(provider).await, expected, "premise");
    *provider.write_admission.test_unreadable_snapshot.lock() =
        Some(provider.get_current_snapshot_id());
    let baked = provider
        .bake_seq_prefix_protected_snapshots()
        .await
        .expect("bake");
    *provider.write_admission.test_unreadable_snapshot.lock() = None;
    assert_eq!(sorted_rows(provider).await, expected, "each key once");
    // A write after it, since a scan until then may reuse the view an earlier
    // one captured with every tombstone.
    insert_batch(provider, racing_rows()).await;
    expected.extend(rows_in(
        SEEDED_WRITES * ROWS_PER_WRITE..(SEEDED_WRITES + 1) * ROWS_PER_WRITE,
    ));
    assert_eq!(
        sorted_rows(provider).await,
        expected,
        "each key once after the next write"
    );
    assert!(!baked, "the bake declines");
    reads_the_same_until_folded(&placed, &expected).await;
}

/// A pick of every file of a keyed table with no key delete pending commits in
/// place beside an append that finished while it encoded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pick_of_every_file_commits_in_place_while_no_key_delete_is_pending() {
    let placed = Placed::seeded("keyed_in_place_covering").await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let committed = small_file_pass(provider, |racer| {
        Box::pin(async move { insert_batch(&racer, racing_rows()).await })
    })
    .await;
    assert!(committed, "the pass commits beside the finished append");
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset
    );
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    let expected = rows_in(0..(SEEDED_WRITES + 1) * ROWS_PER_WRITE);
    reads_the_same_until_folded(&placed, &expected).await;
}

/// A pick of every file while key deletes are pending is the full rewrite,
/// which drops the deletes it applies for the same encode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pick_of_every_file_drops_the_key_deletes_it_applies() {
    let placed = Placed::seeded("keyed_covering_with_deletes").await;
    let provider = &placed.provider;
    upsert_row(provider, 5, -5).await;
    assert!(provider.has_pending_deletions(), "premise: a key tombstone");
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Full
    );
    assert!(!provider.has_pending_deletions(), "the tombstone is gone");
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    expected[5].1 = -5;
    assert_eq!(sorted_rows(provider).await, expected);
}

/// A pass committed in place writes the rows its inputs held, so the table's
/// maintained aggregates still describe it: queries keep being answered from
/// them. Only a rebuild, a scan of the whole table, brings back ones marked
/// stale.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_pass_committed_in_place_keeps_the_maintained_aggregates_current() {
    let shape = Shape {
        picks_two: true,
        aggregate: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_in_place_aggregates", shape).await;
    let provider = &placed.provider;
    let rows = SEEDED_WRITES * ROWS_PER_WRITE;
    let expected = (rows, (0..rows).map(|id| id * 10).sum());
    assert_eq!(
        maintained_count_and_sum(provider),
        Some(expected),
        "premise: the maintained aggregate is current before the pass"
    );
    let source = provider.get_current_snapshot_id();
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    assert_eq!(maintained_count_and_sum(provider), Some(expected));
    assert_eq!(count_and_sum(provider).await, expected, "as a scan counts");
}

/// A rebuild of the maintained aggregates that scanned the files a pass then
/// merged installs what it counted: the pass changed the files, not the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_rebuild_that_scanned_before_an_in_place_pass_counts_every_row() {
    let shape = Shape {
        aggregate: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_in_place_rebuild", shape).await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let rewrite = placed.subset_rewrite().await;
    let committed = Arc::new(AtomicBool::new(false));
    let hook_committed = Arc::clone(&committed);
    *provider.test_post_maintained_aggregate_scan_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            hook_committed.store(rewrite.await.expect("the pass runs"), Ordering::SeqCst);
        })
    }));
    let _ = provider
        .rebuild_maintained_aggregates_from_visible_state()
        .await
        .expect("rebuild");
    assert!(
        committed.load(Ordering::SeqCst),
        "premise: the pass committed"
    );
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    let scanned = count_and_sum(provider).await;
    assert_eq!(scanned.0, SEEDED_WRITES * ROWS_PER_WRITE);
    assert_eq!(maintained_count_and_sum(provider), Some(scanned));
}

/// Writes that land while a pass encodes change the maintained aggregates as
/// they would without the pass: what a query is answered from never lacks them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintained_aggregates_never_lack_writes_that_landed_during_an_in_place_pass() {
    let shape = Shape {
        aggregate: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_in_place_aggregate_writes", shape).await;
    let provider = &placed.provider;
    assert!(
        maintained_count_and_sum(provider).is_some(),
        "premise: current before the pass"
    );
    assert!(
        small_file_pass(provider, |racer| {
            Box::pin(async move {
                insert_batch(&racer, racing_rows()).await;
                upsert_row(&racer, 5, -5).await;
            })
        })
        .await
    );
    let (rows, sum) = every_row();
    let expected = (rows, sum - 50 - 5);
    assert_eq!(count_and_sum(provider).await, expected, "a scan");
    let maintained = maintained_count_and_sum(provider);
    assert!(
        maintained.is_none_or(|served| served == expected),
        "{maintained:?} served, {expected:?} in the table"
    );
    let _ = provider
        .rebuild_maintained_aggregates_from_visible_state()
        .await
        .expect("rebuild");
    assert_eq!(maintained_count_and_sum(provider), Some(expected));
}

/// Without a protected snapshot either, a pass over the memory ceiling drops
/// the key deletes it applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_over_the_ceiling_drops_the_deletes_of_a_table_with_no_protected_snapshot() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_deletes_over_ceiling", shape).await;
    let provider = &placed.provider;
    let ctx = SessionContext::new();
    let gone = datafusion_expr::col("id").in_list(
        [5_i64, 105, 205]
            .into_iter()
            .map(datafusion_expr::lit)
            .collect(),
        false,
    );
    let plan = provider
        .delete_from(&ctx.state(), vec![gone])
        .await
        .expect("plan the DELETE");
    collect(plan, ctx.task_ctx()).await.expect("DELETE");
    assert!(
        provider.has_pending_deletions() && provider.protected_snapshot_ids().is_empty(),
        "premise: key deletes and no protected snapshot"
    );
    *placed.pool.limit.lock() = Some(provider.pk_deletion_strategy.approx_resident_bytes());
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Full
    );
    assert!(
        !provider.has_pending_deletions(),
        "the tombstones are dropped"
    );
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    expected.retain(|(id, _)| ![5, 105, 205].contains(id));
    reads_the_same_until_folded(&placed, &expected).await;
}

/// A small-file pass in place folds no protected snapshot, so the compaction
/// trigger that ran it goes on to merge them. Ended there, a table whose
/// appends keep a small-file pass due at every tick would never merge them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_trigger_merges_protected_snapshots_after_a_pass_in_place() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_trigger_merges_protected", shape).await;
    let provider = &placed.provider;
    // Claimed, so no write starts a pass of its own: only the call below runs one.
    provider
        .post_write_compaction_state
        .store(COALESCED_TASK_RUNNING, Ordering::Release);
    let count = provider.protected_merge_min_inputs().max(5);
    let superseded: Vec<i64> = (0..i64::try_from(count).expect("fits")).collect();
    for &id in &superseded {
        upsert_row(provider, id, -id - 1).await;
    }
    assert_eq!(provider.protected_snapshot_ids().len(), count, "premise");
    let source = provider.get_current_snapshot_id();
    small_files_are_due(provider).await;
    assert!(
        crate::provider::compaction::CompactionRunner::run_compaction_trigger(provider)
            .await
            .expect("the trigger runs")
    );
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset
    );
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    let left = provider.protected_snapshot_ids().len();
    assert!(left < count, "{left} of {count} protected snapshots left");
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        if superseded.contains(id) {
            *v = -*id - 1;
        }
    }
    // Released, since a reopen waits for the table's own passes to end.
    provider
        .post_write_compaction_state
        .store(COALESCED_TASK_IDLE, Ordering::Release);
    reads_the_same_until_folded(&placed, &expected).await;
}

/// Key deletes over the memory ceiling are reclaimed by a full rewrite with no
/// small file due. After one that left them over it, the next waits for the pace
/// of whole-table reclaims, and a small-file pass meanwhile commits in place;
/// after one that brought them under it, the next runs as soon as they are over
/// it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_deletes_over_the_ceiling_are_reclaimed_at_the_whole_table_pace() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_ceiling_pace", shape).await;
    let provider = &placed.provider;
    provider
        .post_write_compaction_state
        .store(COALESCED_TASK_RUNNING, Ordering::Release);
    for id in [5, 105, 205] {
        upsert_row(provider, id, -id).await;
    }
    *placed.pool.limit.lock() = Some(provider.pk_deletion_strategy.approx_resident_bytes());
    assert!(
        provider.deletion_index_over_memory_ceiling()
            && !provider.new_current_files_above_compaction_threshold(),
        "premise: over the ceiling with no small-file pass due"
    );
    let pace = provider.context.whole_table_reclaim_pace();
    pace.record(Duration::from_secs(3_600), Instant::now(), true);
    assert!(
        !provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the pass runs"),
        "a reclaim that ran for an hour and left the index over just ended"
    );
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset
    );
    assert!(provider.has_pending_deletions(), "in place drops none");

    pace.forget();
    let started = Instant::now();
    assert!(pace.due(started), "premise: nothing recorded");
    assert!(
        provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the reclaim runs"),
        "the reclaim is due"
    );
    assert!(!pace.due(started), "the reclaim records the time it took");
    assert!(!provider.has_pending_deletions(), "it drops the deletes");

    for id in [6, 106, 206] {
        upsert_row(provider, id, -id).await;
    }
    assert!(
        provider.deletion_index_over_memory_ceiling() && !pace.due(started),
        "premise: over the ceiling again within the pace"
    );
    // As if the reclaim had just ended after an hour, so only its outcome can make
    // the next one due.
    pace.record(Duration::from_secs(3_600), Instant::now(), false);
    assert!(
        provider
            .compact_current_snapshot_small_files()
            .await
            .expect("the reclaim runs"),
        "the last reclaim brought the index under the ceiling"
    );
    assert!(!provider.has_pending_deletions(), "it drops the deletes");
    assert!(
        pace.due_over_ceiling(started),
        "a reclaim that brought the index under the ceiling records so"
    );
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        if [5, 6, 105, 106, 205, 206].contains(id) {
            *v = -*id;
        }
    }
    // Released, since a reopen waits for the table's own passes to end.
    provider
        .post_write_compaction_state
        .store(COALESCED_TASK_IDLE, Ordering::Release);
    reads_the_same_until_folded(&placed, &expected).await;
}

/// Neither scans nor writers wait while a keyed table's pass commits its record:
/// an upsert commits, and a scan reads it once, both before the record is sent
/// and between its commit and the pass's publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scans_and_upserts_finish_while_a_keyed_pass_commits_in_place() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_commit_blocks_no_scan", shape).await;
    let provider = &placed.provider;
    upsert_row(provider, 5, -5).await;
    let expected = |superseded: &[i64]| {
        let mut rows = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
        for (id, v) in &mut rows {
            if superseded.contains(id) {
                *v = -*id;
            }
        }
        rows
    };
    let (seen_tx, mut seen_rx) = tokio::sync::mpsc::unbounded_channel();
    let upsert_and_scan = |id: i64| -> TestPostCaptureHook {
        let racer = provider.clone_for_write();
        let seen = seen_tx.clone();
        Box::new(move || {
            Box::pin(async move {
                let read = tokio::time::timeout(Duration::from_secs(20), async {
                    upsert_row(&racer, id, -id).await;
                    sorted_rows(&racer).await
                })
                .await;
                let _ = seen.send(read.ok());
            })
        })
    };
    *provider.test_in_place_before_buffer_hook.lock() = Some(upsert_and_scan(6));
    *provider.test_in_place_committed_hook.lock() = Some(upsert_and_scan(106));
    let source = provider.get_current_snapshot_id();
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    assert_eq!(
        seen_rx.try_recv().expect("a scan before the commit"),
        Some(expected(&[5, 6])),
        "before the record is sent"
    );
    assert_eq!(
        seen_rx.try_recv().expect("a scan after the commit"),
        Some(expected(&[5, 6, 106])),
        "between the commit and the publish"
    );
    reads_the_same_until_folded(&placed, &expected(&[5, 6, 106])).await;
}

/// Upserts `id` with no keyset cached, so the key index must answer. Returns the
/// batches it answered.
async fn upsert_through_index(provider: &CayenneTableProvider, id: i64, v: i64) -> u64 {
    *provider.pk_keyset_cache.lock() = None;
    let before = provider.indexed_upsert_batches();
    upsert_row(provider, id, v).await;
    provider.indexed_upsert_batches() - before
}

/// Upserts that validate through the key index find every stored key while a
/// keyed table's pass replaces files in place: before its record is sent,
/// between its commit and its publish, and once the files it wrote are current.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexed_upserts_find_every_key_while_a_keyed_pass_commits_in_place() {
    let shape = Shape {
        picks_two: true,
        indexed: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_in_place_indexed", shape).await;
    let provider = &placed.provider;
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    let new_key = SEEDED_WRITES * ROWS_PER_WRITE;

    let (seen_tx, mut seen_rx) = tokio::sync::mpsc::unbounded_channel();
    // A key of each seeded file, so the picked files hold two of them.
    let upsert_each_file = |offset: i64| -> TestPostCaptureHook {
        let racer = provider.clone_for_write();
        let seen = seen_tx.clone();
        Box::new(move || {
            Box::pin(async move {
                let mut answered = 0;
                for file in 0..SEEDED_WRITES {
                    let id = file * ROWS_PER_WRITE + offset;
                    answered += upsert_through_index(&racer, id, -id).await;
                }
                let _ = seen.send((answered, sorted_rows(&racer).await));
            })
        })
    };
    *provider.test_in_place_before_buffer_hook.lock() = Some(upsert_each_file(6));
    *provider.test_in_place_committed_hook.lock() = Some(upsert_each_file(7));
    let source = provider.get_current_snapshot_id();
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");

    let mut supersede = |offset: i64| {
        for file in 0..SEEDED_WRITES {
            let id = file * ROWS_PER_WRITE + offset;
            expected[usize::try_from(id).expect("fits")].1 = -id;
        }
        expected.clone()
    };
    let (answered, read) = seen_rx.try_recv().expect("upserts before the commit");
    assert_eq!(read, supersede(6), "before the record is sent");
    assert_eq!(answered, 3, "the index answered before the record is sent");
    let (_, read) = seen_rx.try_recv().expect("upserts after the commit");
    assert_eq!(read, supersede(7), "between the commit and the publish");

    let mut answered = 0;
    for file in 0..SEEDED_WRITES {
        let id = file * ROWS_PER_WRITE + 8;
        answered += upsert_through_index(provider, id, -id).await;
    }
    answered += upsert_through_index(provider, new_key, -new_key).await;
    assert_eq!(answered, 4, "the index covers the files the pass wrote");
    let mut expected = supersede(8);
    expected.push((new_key, -new_key));
    reads_the_same_until_folded(&placed, &expected).await;
}

/// `provider`'s object-native catalog.
fn native(provider: &CayenneTableProvider) -> &ObjectNativeCatalog {
    provider
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("an object-native catalog")
}

/// How many commits the log of `provider`'s dataset has made.
async fn last_commit(provider: &CayenneTableProvider) -> u64 {
    native(provider).test_last_commit(provider.table_id()).await
}

/// Runs a pass beside a write that buffers nothing, and `work` once the pass has
/// left its record to join a commit for up to `joins_for`. Returns whether the
/// pass committed, and what `work` returned.
async fn pass_with_a_joining_record<T: Send + 'static>(
    provider: &CayenneTableProvider,
    joins_for: Duration,
    work: impl FnOnce(CayenneTableProvider) -> futures::future::BoxFuture<'static, T> + Send + 'static,
) -> (bool, T) {
    *provider.test_in_place_commit_joins_for.lock() = Some(joins_for);
    let writer = provider.clone_for_write();
    let work = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !native(&writer).test_joining(writer.table_id()).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the pass leaves its record to join");
        work(writer).await
    });
    let committed = small_file_pass(provider, |racer| {
        Box::pin(async move {
            drop(racer.admit_write().expect("a write beside the pass"));
        })
    })
    .await;
    (committed, work.await.expect("the work beside the pass"))
}

/// Longer than any test takes, so a pass that waits this long to join a commit
/// ends its wait only by joining one.
const JOINS_UNTIL_CARRIED: Duration = Duration::from_secs(60);

/// A table whose small-file pass merges two of its files in place.
async fn picks_two(name: &'static str) -> Placed {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with(name, shape).await;
    placed
        .provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed's maintenance");
    placed
}

/// A keyed table's pass leaves its record for the next write's commit to carry,
/// so a write that lands beside it does not wait for a commit of the pass's own:
/// one commit carries both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_pass_in_place_commits_with_the_write_that_follows_it() {
    let placed = picks_two("keyed_commit_joined").await;
    let provider = &placed.provider;
    let before = last_commit(provider).await;
    let (committed, before_the_write) =
        pass_with_a_joining_record(provider, JOINS_UNTIL_CARRIED, |writer| {
            Box::pin(async move {
                let commits = last_commit(&writer).await;
                upsert_row(&writer, 5, -5).await;
                commits
            })
        })
        .await;
    assert!(committed);
    assert_eq!(
        (
            before_the_write - before,
            last_commit(provider).await - before
        ),
        (0, 1),
        "(commits before the upsert, commits once both landed)"
    );
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    expected[5].1 = -5;
    reads_the_same_until_folded(&placed, &expected).await;
}

/// A write whose own changes have committed acknowledges without waiting for the
/// record a keyed table's pass left to join a commit, and begins no commit for
/// it. The pass commits the record itself once no write has carried it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acknowledgement_does_not_commit_the_record_a_keyed_pass_left_to_join() {
    let placed = picks_two("keyed_commit_not_awaited").await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let before = last_commit(provider).await;
    let (committed, acknowledged) =
        pass_with_a_joining_record(provider, Duration::from_secs(5), |writer| {
            Box::pin(async move {
                writer
                    .catalog
                    .commit_pending_for(writer.table_id())
                    .await
                    .expect("acknowledge");
                (
                    last_commit(&writer).await,
                    native(&writer).test_joining(writer.table_id()).await,
                )
            })
        })
        .await;
    assert_eq!(
        acknowledged,
        (before, true),
        "(commits once acknowledged, whether the pass's record was still joining)"
    );
    assert!(committed);
    assert_eq!(provider.get_current_snapshot_id(), source, "in place");
    assert_eq!(
        last_commit(provider).await - before,
        1,
        "the pass committed its record itself"
    );
    reads_the_same_until_folded(&placed, &rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE)).await;
}

/// A keyed table's pass with no write beside it commits at once: no commit is
/// coming for its record to join, and maintenance queued behind it would wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_pass_with_no_write_beside_it_commits_at_once() {
    let placed = picks_two("keyed_commit_alone").await;
    let provider = &placed.provider;
    *provider.test_in_place_commit_joins_for.lock() = Some(JOINS_UNTIL_CARRIED);
    let before = last_commit(provider).await;
    let committed = tokio::time::timeout(
        JOINS_UNTIL_CARRIED / 2,
        small_file_pass(provider, |_| Box::pin(async {})),
    )
    .await;
    assert_eq!(
        (committed.ok(), last_commit(provider).await - before),
        (Some(true), 1)
    );
    reads_the_same_until_folded(&placed, &rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE)).await;
}

/// An overwrite that arrives while a keyed table's pass waits to join a commit
/// carries the pass's record, which it applies after: the table holds only the
/// overwrite's rows, there and after a reopen. The files the pass wrote were never
/// live between two commits, so no commit retires them, and the orphan sweep
/// deletes them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overwrite_that_carries_a_keyed_passs_record_serves_only_its_rows() {
    let placed = picks_two("keyed_overwrite_joining").await;
    let provider = &placed.provider;
    let before = last_commit(provider).await;
    let source = provider.get_current_snapshot_id();
    let (_, ()) = pass_with_a_joining_record(provider, JOINS_UNTIL_CARRIED, |writer| {
        Box::pin(async move {
            try_write(&writer, InsertOp::Overwrite, rows(1_000, 50))
                .await
                .expect("the overwrite commits");
        })
    })
    .await;
    assert_ne!(provider.get_current_snapshot_id(), source, "overwritten");
    assert!(last_commit(provider).await > before, "premise: committed");
    let expected = rows_in(1_000..1_050);
    assert_eq!(sorted_rows(provider).await, expected);
    let reopened = placed.reopen().await;
    assert_eq!(sorted_rows(&reopened).await, expected, "after a reopen");
    reopened.set_orphan_age_floor(Duration::ZERO);
    let swept = reopened
        .sweep_orphan_files_now()
        .await
        .expect("sweep the orphans");
    assert!(
        !swept.retired.is_empty(),
        "premise: the pass's files were left to the sweep: {swept:?}"
    );
    reopened.reclaim_retired_snapshots_now().await;
    let live: Vec<String> = reopened
        .list_snapshot_files_with_sizes(&reopened.get_current_snapshot_id())
        .await
        .expect("list the current snapshot")
        .into_iter()
        .map(|(name, _)| name.rsplit('/').next().unwrap_or_default().to_string())
        .collect();
    let mut stored: Vec<String> =
        futures::TryStreamExt::try_collect::<Vec<_>>(placed.bucket.list(None))
            .await
            .expect("list the bucket")
            .into_iter()
            .filter_map(|object| object.location.filename().map(str::to_string))
            .filter(|name| name.ends_with(".vortex"))
            .collect();
    stored.sort_unstable();
    let mut live = live;
    live.sort_unstable();
    assert_eq!(stored, live, "only the overwrite's files are left");
    assert_eq!(sorted_rows(&reopened).await, expected, "after the sweep");
}

/// A query that arrives while a change batch is partly visible reads the table as
/// it was captured before the batch. A keyed table's pass that commits in place
/// meanwhile leaves that capture readable: it names the files the pass merged,
/// which stay in storage for the data-file retention, and hides the rows the key
/// deletes it captured name. So the query reads every row once, without waiting
/// for the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_pass_in_place_leaves_the_capture_from_before_a_batch_readable() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_capture_before_batch", shape).await;
    let provider = &placed.provider;
    for id in [5, 105, 205] {
        upsert_row(provider, id, -id).await;
    }
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        if [5, 105, 205].contains(id) {
            *v = -*id;
        }
    }
    assert_eq!(sorted_rows(provider).await, expected, "premise");
    let before = provider.capture_before_batch().await;
    assert!(before.is_some(), "premise: captured before the batch");
    let batch = provider.show_batch_whole(before).await;
    let source = provider.get_current_snapshot_id();
    let files = |provider: &CayenneTableProvider| {
        let provider = provider.clone_for_write();
        let source = source.clone();
        async move {
            provider
                .list_snapshot_files_with_sizes(&source)
                .await
                .expect("list the current snapshot")
                .len()
        }
    };
    let files_before = files(provider).await;
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(
        (
            provider.get_current_snapshot_id() == source,
            files(provider).await < files_before
        ),
        (true, true),
        "premise: (committed in place, fewer files)"
    );
    let read = tokio::time::timeout(Duration::from_secs(10), sorted_rows(provider)).await;
    assert_eq!(read.ok(), Some(expected.clone()), "while partly visible");
    drop(batch);
    reads_the_same_until_folded(&placed, &expected).await;
}

/// An overwrite that replaces the snapshot while a keyed table's pass commits in
/// place keeps the table: the pass's record is refused when the overwrite landed
/// first, and changes nothing the overwrite serves when it landed second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overwrite_during_a_keyed_commit_in_place_serves_only_its_rows() {
    for before_the_record in [true, false] {
        let shape = Shape {
            picks_two: true,
            ..Shape::default()
        };
        let name = if before_the_record {
            "keyed_overwrite_before_record"
        } else {
            "keyed_overwrite_after_record"
        };
        let placed = Placed::seeded_with(name, shape).await;
        let provider = &placed.provider;
        let racer = provider.clone_for_write();
        let hook: TestPostCaptureHook = Box::new(move || {
            Box::pin(async move {
                tokio::time::timeout(
                    Duration::from_secs(20),
                    try_write(&racer, InsertOp::Overwrite, rows(1_000, 50)),
                )
                .await
                .expect("the overwrite does not wait for the pass")
                .expect("the overwrite commits");
            })
        });
        if before_the_record {
            *provider.test_in_place_before_buffer_hook.lock() = Some(hook);
        } else {
            *provider.test_in_place_committed_hook.lock() = Some(hook);
        }
        let source = provider.get_current_snapshot_id();
        assert_eq!(
            small_file_pass(provider, |_| Box::pin(async {})).await,
            !before_the_record,
            "whether the pass committed"
        );
        assert_ne!(provider.get_current_snapshot_id(), source, "overwritten");
        reads_the_same_until_folded(&placed, &rows_in(1_000..1_050)).await;
    }
}

/// A pass committed in place drops no key tombstone. Where they hold more than
/// their share of the query memory pool, a table with protected snapshots takes
/// the full rewrite, which drops those it applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_over_the_deletion_memory_ceiling_drops_the_key_deletes_it_applies() {
    let shape = Shape {
        picks_two: true,
        ..Shape::default()
    };
    let placed = Placed::seeded_with("keyed_over_ceiling", shape).await;
    let provider = &placed.provider;
    for id in [5, 105, 205] {
        upsert_row(provider, id, -id).await;
    }
    let held = provider.pk_deletion_strategy.approx_resident_bytes();
    *placed.pool.limit.lock() = Some(held);
    assert!(
        held > 0 && provider.deletion_index_over_memory_ceiling(),
        "premise: the tombstones hold the whole of the pool's limit"
    );
    assert!(small_file_pass(provider, |_| Box::pin(async {})).await);
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Full
    );
    assert!(
        !provider.has_pending_deletions(),
        "the tombstones are dropped"
    );
    let mut expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    for (id, v) in &mut expected {
        if [5, 105, 205].contains(id) {
            *v = -*id;
        }
    }
    reads_the_same_until_folded(&placed, &expected).await;
}

/// Regression test for #17176: an append that finished during the encode made
/// the pass discard its work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_of_a_keyed_table_commits_in_place_beside_a_finished_append() {
    subset_rewrite_with_writes_finished_during_its_encode(
        "keyed_in_place_vs_append",
        FinishedDuringTheEncode::Append,
    )
    .await;
}

/// The rows the pass wrote hold a key deleted after it read its inputs: the
/// key's delete hides the old row there as it did in the input, and not the
/// row inserted since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_of_a_keyed_table_commits_in_place_beside_a_delete_and_a_reinsert() {
    subset_rewrite_with_writes_finished_during_its_encode(
        "keyed_in_place_vs_delete_reinsert",
        FinishedDuringTheEncode::DeleteAndReinsert,
    )
    .await;
}

async fn replacement_with_a_followed_insert_open(
    name: &'static str,
    shared_catalog: bool,
    rewrite: ReplacementRewrite,
) {
    let placed = Placed::seeded(name).await;
    let provider = &placed.provider;
    // A fourth file, so the first provider's rewrite of two leaves three in
    // the snapshot it publishes, and a subset of those is not all of them.
    // Written before the INSERT opens: the table's writes queue behind it.
    let later_write = 500..600;
    insert_batch(
        provider,
        rows(later_write.start, later_write.end - later_write.start),
    )
    .await;
    let source = provider.get_current_snapshot_id();
    let (release, insert) = start_held_insert(provider, racing_rows(), &source).await;
    let first_rewrite = placed
        .subset_rewrite_of(usize::try_from(SEEDED_WRITES + 1).expect("fits"))
        .await;
    assert!(
        first_rewrite.await.expect("the first rewrite runs"),
        "premise: the first provider's rewrite commits while the INSERT writes"
    );
    let rewritten = provider.get_current_snapshot_id();
    assert_eq!(
        rewritten, source,
        "premise: the subset rewrite committed in place"
    );
    let quiesced_with_the_insert_open =
        tokio::time::timeout(Duration::from_secs(5), provider.quiesce())
            .await
            .is_ok();
    let catalog: Arc<dyn MetadataCatalog> = if shared_catalog {
        Arc::clone(&provider.catalog)
    } else {
        Arc::new(Placed::open_catalog(&placed.bucket).await)
    };
    let waits_for_writes = provider.snapshot_dir_pins().hand_over.on_wait_for_writes();
    let opening = {
        let builder = Placed::builder(
            &placed.bucket,
            &placed.data_url,
            catalog,
            &SessionContext::new(),
        )
        .with_snapshot_dir_pins(provider.snapshot_dir_pins());
        let name = placed.name;
        tokio::spawn(async move { builder.open(name).await })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while !provider.is_handed_over() {
        assert!(
            !opening.is_finished() && Instant::now() < deadline,
            "the replacement's open closes the first provider to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Begun now, a write of the first provider would land after the
    // replacement loaded the table, where it does not look.
    // Bounded: a late write let through could wait for the held INSERT, which
    // only this test releases.
    let late = tokio::time::timeout(
        Duration::from_secs(10),
        try_write(provider, InsertOp::Append, rows(2_000, 10)),
    )
    .await
    .unwrap_or_else(|_| {
        Err(datafusion::error::DataFusionError::Execution(
            "the late write was neither refused nor done within 10 s".to_string(),
        ))
    });
    let open_waited_for_the_insert = reported(waits_for_writes).await;
    release.send(()).expect("the INSERT is still reading");
    let inserted = tokio::time::timeout(Duration::from_secs(30), insert)
        .await
        .expect("the INSERT ends once released")
        .expect("the INSERT task ran");
    let replacement = tokio::time::timeout(Duration::from_secs(30), opening)
        .await
        .expect("the open ends once the INSERT has committed")
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let rows_on_open = sorted_rows(&replacement).await;
    let replacement_serves_the_rewrite = replacement.get_current_snapshot_id() == rewritten;
    let files = replacement
        .list_snapshot_files_with_sizes(&rewritten)
        .await
        .expect("list the rewritten snapshot");
    let replacement_compacted = match rewrite {
        ReplacementRewrite::Full => replacement.force_full_compaction().await,
        ReplacementRewrite::Subset => {
            let candidate = CompactionCandidate {
                tier: crate::provider::compaction::Tier::Small,
                paths: files
                    .iter()
                    .take(2)
                    .map(|(path, _)| path.as_str())
                    .collect(),
                total_bytes: files.iter().take(2).map(|(_, size)| *size).sum(),
            };
            let generation = replacement.current_dir_generation.load(Ordering::Relaxed);
            let credits = replacement
                .new_files_since_last_compaction
                .load(Ordering::Acquire);
            replacement
                .rewrite_current_snapshot_small_file_subset(
                    &candidate, &files, &rewritten, generation, credits,
                )
                .await
        }
    }
    .expect("the replacement's rewrite runs");
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (
            quiesced_with_the_insert_open,
            replacement_serves_the_rewrite,
            files.len()
        ),
        (true, true, if shared_catalog { 4 } else { 3 }),
        "premise: (the first provider quiesces while its INSERT is open, the replacement \
         serves the rewrite's snapshot, which holds its three files and, once committed, the \
         INSERT's): INSERT {inserted:?}"
    );
    let fenced = inserted.as_ref().is_err_and(|error| {
        error
            .to_string()
            .contains("is now written by another instance")
    });
    assert_eq!(
        (
            open_waited_for_the_insert,
            is_write_conflict(&late),
            inserted.is_ok(),
            fenced,
            replacement_compacted
        ),
        (true, true, shared_catalog, !shared_catalog, true),
        "(the replacement's open waited for the INSERT, a write the first provider began once \
         it was replaced failed as a write conflict, the INSERT committed, its commit was fenced \
         by the replacement's own catalog, the {rewrite:?} rewrite of the replacement \
         committed): late write {late:?}, INSERT {inserted:?}"
    );
    // Expected rows come from the generated ids, never from the table. Each
    // acknowledged row once, by its key and value: a count alone would not
    // see a lost row beside a duplicated one.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let racing = seeded.end..seeded.end + ROWS_PER_WRITE;
    let expected = if shared_catalog {
        rows_with_ids(&[seeded, racing, later_write])
    } else {
        rows_with_ids(&[seeded, later_write])
    };
    assert_eq!(
        rows_on_open, expected,
        "the rows the replacement serves once it opens"
    );
    assert_eq!(
        rows_now, expected,
        "the rows the replacement serves after its rewrite"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// Runs `batch` through an `INSERT` of kind `op` into `provider`, to its end.
async fn try_write(
    provider: &CayenneTableProvider,
    op: InsertOp,
    batch: RecordBatch,
) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None)?;
    let plan = provider.insert_into(&ctx.state(), input, op).await?;
    collect(plan, ctx.task_ctx()).await
}

/// Whether `result` failed as the retryable write conflict a replaced
/// provider refuses a write with.
fn is_write_conflict<T>(result: &datafusion::error::Result<T>) -> bool {
    result.as_ref().is_err_and(|error| {
        error
            .to_string()
            .contains("Transaction write conflict on table")
    })
}

/// Opens a second provider of `placed`'s table on the first's catalog, not
/// over the first's pins, so the hand-over does not order it after the first:
/// both write. A reload's replacement never does this; it lets a test reach,
/// on the engine, a commit of one provider landing between another's read of
/// the table and its commit, which the commit-time checks must refuse.
async fn open_unpaired(placed: &Placed) -> CayenneTableProvider {
    let ctx = SessionContext::new();
    let other = Placed::builder(
        &placed.bucket,
        &placed.data_url,
        Arc::clone(&placed.provider.catalog),
        &ctx,
    )
    .open(placed.name)
    .await
    .expect("open a second provider of the table");
    assert!(
        !placed.provider.is_handed_over(),
        "precondition: a provider opened without the first's pins leaves it writing"
    );
    other
}

/// An `INSERT` on one provider writes into the snapshot that provider serves.
/// Another provider of the table on the same catalog, which the hand-over
/// does not order after the first ([`open_unpaired`]), overwrites the table
/// while the `INSERT` still writes, which replaces that snapshot in the
/// catalog. Committed into the replaced snapshot, the `INSERT` would name its
/// files where no reader of the catalog looks, so it must fail as a retryable
/// write conflict rather than return success with its rows missing. The table
/// then holds the overwrite's rows alone, once the other provider reloads and
/// after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_into_the_snapshot_another_provider_overwrote_conflicts() {
    let placed = Placed::seeded("unpaired_overwrite_vs_open_insert").await;
    let provider = &placed.provider;
    let other = open_unpaired(&placed).await;
    let source = provider.get_current_snapshot_id();
    let (release, insert) = start_held_insert(provider, racing_rows(), &source).await;
    let overwrite = 1_000..1_050;
    let overwrite_ended = tokio::time::timeout(
        Duration::from_secs(30),
        try_write(
            &other,
            InsertOp::Overwrite,
            rows(overwrite.start, overwrite.end - overwrite.start),
        ),
    )
    .await;
    let replaced = other.get_current_snapshot_id() != source;
    release.send(()).expect("the INSERT is still reading");
    let inserted = insert.await.expect("the INSERT task ran");
    other
        .refresh(&other)
        .await
        .expect("reload the other provider from the catalog");
    let rows_now = sorted_rows(&other).await;
    provider.quiesce().await;
    other.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (matches!(overwrite_ended, Ok(Ok(_))), replaced),
        (true, true),
        "premise: (the other provider's overwrite commits while the INSERT writes, and \
         replaces the snapshot): {overwrite_ended:?}"
    );
    assert_eq!(
        (inserted.is_ok(), is_write_conflict(&inserted)),
        (false, true),
        "(the INSERT committed, it failed as a write conflict): {inserted:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected = rows_with_ids(&[overwrite]);
    assert_eq!(
        rows_now, expected,
        "the rows the other provider serves once it reloads"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// A pass over the table reads the current snapshot's files, and an `INSERT`
/// commits into that snapshot after the pass read it and before the pass
/// reaches its commit point. Published over the snapshot, the pass would leave
/// the `INSERT`'s acknowledged rows in a snapshot no reader scans, so its
/// commit lands only while the snapshot names no file it did not read, and
/// every acknowledged row stays, once the pass's provider reloads and after a
/// reopen. The `INSERT` runs on the pass's own provider, whose rewrites hold
/// its writers off only while they capture what they read, so it starts and
/// commits in the window; and on another provider of the table
/// ([`open_unpaired`]), where it starts before the pass. A move to the
/// datalake holds its own provider's writers off throughout, so only another
/// provider's `INSERT` reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_keeps_the_rows_of_an_insert_committed_after_it_read_the_snapshot() {
    pass_with_an_insert_committed_meanwhile(
        "rewrite_vs_insert_committed_meanwhile",
        ReplacementPass::Rewrite(ReplacementRewrite::Full),
        Writer::Own,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_keeps_the_rows_of_an_insert_committed_after_it_read_the_snapshot() {
    pass_with_an_insert_committed_meanwhile(
        "subset_vs_insert_committed_meanwhile",
        ReplacementPass::Rewrite(ReplacementRewrite::Subset),
        Writer::Own,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_keeps_the_rows_of_another_providers_insert_committed_after_it_read_the_snapshot()
{
    pass_with_an_insert_committed_meanwhile(
        "rewrite_vs_unpaired_insert_committed_meanwhile",
        ReplacementPass::Rewrite(ReplacementRewrite::Full),
        Writer::Unpaired,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_keeps_the_rows_of_another_providers_insert_committed_after_it_read_the_snapshot()
 {
    pass_with_an_insert_committed_meanwhile(
        "subset_vs_unpaired_insert_committed_meanwhile",
        ReplacementPass::Rewrite(ReplacementRewrite::Subset),
        Writer::Unpaired,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_the_datalake_keeps_the_rows_of_another_providers_insert_committed_after_it_read_the_snapshot()
 {
    pass_with_an_insert_committed_meanwhile(
        "datalake_vs_unpaired_insert_committed_meanwhile",
        ReplacementPass::Datalake,
        Writer::Unpaired,
    )
    .await;
}

/// Which provider's `INSERT` commits while a pass runs over the table.
#[derive(Clone, Copy, Debug)]
enum Writer {
    /// The provider the pass runs on, from the pass's pre-commit hook.
    Own,
    /// Another provider of the table on the same catalog ([`open_unpaired`]),
    /// which runs the pass.
    Unpaired,
}

/// An `INSERT` [`HeldInsert`] releases from a pass's pre-commit hook, and its
/// result once it ends, or the timeout it hit.
type InsertFinishedInHook = Arc<
    ParkingMutex<
        Option<
            std::result::Result<
                datafusion::error::Result<Vec<RecordBatch>>,
                tokio::time::error::Elapsed,
            >,
        >,
    >,
>;

/// Makes `provider`'s next pass release `held` from its pre-commit hook and
/// wait, for a bounded time, until the `INSERT` ends. Returns where its
/// result lands.
fn finish_insert_in_pre_commit_hook(
    provider: &CayenneTableProvider,
    held: HeldInsert,
) -> InsertFinishedInHook {
    let inserted: InsertFinishedInHook = Arc::new(ParkingMutex::new(None));
    let landed = Arc::clone(&inserted);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let (release, insert) = held;
            release.send(()).expect("the INSERT is still reading");
            let result = tokio::time::timeout(Duration::from_secs(30), insert)
                .await
                .map(|joined| joined.expect("the INSERT task ran"));
            *landed.lock() = Some(result);
        })
    }));
    inserted
}

/// Makes `provider`'s next pass run an `INSERT` of [`racing_rows`] into
/// `provider` from its pre-commit hook, for a bounded time. Returns where its
/// result lands.
fn insert_in_pre_commit_hook(provider: &CayenneTableProvider) -> InsertFinishedInHook {
    let inserted: InsertFinishedInHook = Arc::new(ParkingMutex::new(None));
    let landed = Arc::clone(&inserted);
    let racer = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let result = tokio::time::timeout(
                Duration::from_secs(30),
                try_write(&racer, InsertOp::Append, racing_rows()),
            )
            .await;
            *landed.lock() = Some(result);
        })
    }));
    inserted
}

async fn pass_with_an_insert_committed_meanwhile(
    name: &'static str,
    pass: ReplacementPass,
    writer: Writer,
) {
    let placed = Placed::seeded_with(
        name,
        Shape {
            datalake: matches!(pass, ReplacementPass::Datalake),
            ..Shape::default()
        },
    )
    .await;
    let provider = &placed.provider;
    let other = match writer {
        Writer::Own => None,
        Writer::Unpaired => Some(open_unpaired(&placed).await),
    };
    let passing = other.as_ref().unwrap_or(provider);
    let source = provider.get_current_snapshot_id();
    // The INSERT finishes from the pass's pre-commit hook: after the pass read
    // and encoded the snapshot's files, before its commit-point checks.
    let inserted = if other.is_some() {
        let held = start_held_insert(provider, racing_rows(), &source).await;
        // Only the other provider's pass runs.
        provider.quiesce().await;
        finish_insert_in_pre_commit_hook(passing, held)
    } else {
        insert_in_pre_commit_hook(passing)
    };
    let files = passing
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the seeded snapshot");
    let compacted = match pass {
        ReplacementPass::Rewrite(ReplacementRewrite::Full) => passing.force_full_compaction().await,
        ReplacementPass::Rewrite(ReplacementRewrite::Subset) => {
            let candidate = CompactionCandidate {
                tier: crate::provider::compaction::Tier::Small,
                paths: files
                    .iter()
                    .take(2)
                    .map(|(path, _)| path.as_str())
                    .collect(),
                total_bytes: files.iter().take(2).map(|(_, size)| *size).sum(),
            };
            let generation = passing.current_dir_generation.load(Ordering::Relaxed);
            let credits = passing
                .new_files_since_last_compaction
                .load(Ordering::Acquire);
            passing
                .rewrite_current_snapshot_small_file_subset(
                    &candidate, &files, &source, generation, credits,
                )
                .await
        }
        ReplacementPass::Datalake => passing.promote_warm_to_cold().await,
    }
    .expect("the pass runs");
    let inserted = inserted
        .lock()
        .take()
        .expect("the pass ran its pre-commit hook");
    let rows_before_reload = sorted_rows(passing).await;
    let count_before_reload = count_star(passing).await;
    passing
        .refresh(passing)
        .await
        .expect("reload the pass's provider from the catalog");
    let rows_now = sorted_rows(passing).await;
    provider.quiesce().await;
    if let Some(other) = &other {
        other.quiesce().await;
    }
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (files.len(), matches!(inserted, Ok(Ok(_)))),
        (3, true),
        "premise: (the pass reads three files, the INSERT commits into the snapshot it began \
         in, which is still current): {inserted:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let racing = seeded.end..seeded.end + ROWS_PER_WRITE;
    let expected = rows_with_ids(&[seeded, racing]);
    assert_eq!(
        (
            compacted,
            rows_before_reload.len(),
            count_before_reload,
            rows_now.len(),
            rows_after_reopen.len()
        ),
        (
            // Only the subset rewrite commits in place, beside the INSERT's file.
            matches!(pass, ReplacementPass::Rewrite(ReplacementRewrite::Subset)),
            expected.len(),
            i64::try_from(expected.len()).expect("fits"),
            expected.len(),
            expected.len()
        ),
        "({writer:?} INSERT, {pass:?}: the pass committed over the INSERT's files, rows the \
         pass's provider serves once its pass is refused, its count(*) then, rows once it \
         reloads, rows after a reopen)"
    );
    assert_eq!(
        rows_before_reload, expected,
        "the rows the pass's provider serves once its pass ends"
    );
    assert_eq!(
        rows_now, expected,
        "the rows the pass's provider serves once it reloads"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// What another provider's `INSERT` commits as while a pass moves the table
/// to the datalake.
#[derive(Clone, Copy, Debug)]
enum LateWrite {
    /// A resolved append (the table upserts on its key): a protected snapshot
    /// of its own.
    ResolvedAppend,
    /// Rows small enough to keep inline.
    Inline,
}

/// An `INSERT` on one provider commits while another provider of the table
/// ([`open_unpaired`]) moves the table to the datalake: after the move read the
/// table and before its commit point. The `INSERT` commits as state the move
/// clears besides the warm snapshot's files, a protected snapshot here and
/// inline rows below. Every acknowledged row must stay, once the other
/// provider reloads and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_the_datalake_keeps_another_providers_resolved_append_committed_meanwhile() {
    datalake_move_with_a_late_write(
        "datalake_vs_unpaired_resolved_append",
        LateWrite::ResolvedAppend,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_the_datalake_keeps_another_providers_inline_rows_committed_meanwhile() {
    datalake_move_with_a_late_write("datalake_vs_unpaired_inline_rows", LateWrite::Inline).await;
}

async fn datalake_move_with_a_late_write(name: &'static str, late: LateWrite) {
    let placed = Placed::seeded_with(
        name,
        Shape {
            datalake: true,
            upsert: matches!(late, LateWrite::ResolvedAppend),
            inline: matches!(late, LateWrite::Inline),
            picks_two: false,
            aggregate: false,
            indexed: false,
            spills_records: false,
        },
    )
    .await;
    let provider = &placed.provider;
    let other = open_unpaired(&placed).await;
    let reading = Arc::new(AtomicBool::new(false));
    let (release, held) = tokio::sync::oneshot::channel();
    let source: Arc<dyn PartitionStream> = Arc::new(HeldOpen {
        batch: racing_rows(),
        release: ParkingMutex::new(Some(held)),
        reading: Arc::clone(&reading),
    });
    let input = Arc::new(
        StreamingTableExec::try_new(schema(), vec![source], None, Vec::new(), false, None)
            .expect("source plan"),
    );
    let insert_ctx = SessionContext::new();
    let plan = provider
        .insert_into(&insert_ctx.state(), input, InsertOp::Append)
        .await
        .expect("insert plan");
    let insert = tokio::spawn(collect(plan, insert_ctx.task_ctx()));
    let deadline = Instant::now() + Duration::from_secs(30);
    while !reading.load(Ordering::SeqCst) {
        assert!(
            !insert.is_finished() && Instant::now() < deadline,
            "precondition: the INSERT starts reading its source"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Only the other provider's move runs.
    provider.quiesce().await;

    // The INSERT finishes from the move's pre-commit hook: after the move read
    // the table and wrote its datalake files, before its commit.
    let inserted = finish_insert_in_pre_commit_hook(&other, (release, insert));
    let moved = other
        .promote_warm_to_cold()
        .await
        .expect("the other provider's move runs");
    let inserted = inserted
        .lock()
        .take()
        .expect("the move ran its pre-commit hook");
    // Reloaded as a table that follows another instance's commits reloads:
    // `refresh` reads protected snapshots and the listing again, but not the
    // inline entries, which the inline-state reload reads.
    other
        .refresh(&other)
        .await
        .expect("reload the other provider from the catalog");
    other
        .reload_cached_statistics_and_inline_state()
        .await
        .expect("reload the other provider's inline entries from the catalog");
    let rows_now = sorted_rows(&other).await;
    other.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert!(
        matches!(inserted, Ok(Ok(_))),
        "premise: the INSERT commits: {inserted:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let racing = seeded.end..seeded.end + ROWS_PER_WRITE;
    let expected = rows_with_ids(&[seeded, racing]);
    assert_eq!(
        (moved, rows_now.len(), rows_after_reopen.len()),
        (false, expected.len(), expected.len()),
        "({late:?}: the move committed over the INSERT's rows, rows once the other provider \
         reloads, rows after a reopen)"
    );
    assert_eq!(
        rows_now, expected,
        "the rows once the other provider reloads"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// A table holding a protected snapshot its own provider committed (a
/// resolved append) moves to the datalake: the move reads that snapshot and
/// names it, so its commit lands, and every row stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_the_datalake_lands_over_a_protected_snapshot_it_read() {
    let placed = Placed::seeded_with(
        "datalake_move_over_its_protected_snapshot",
        Shape {
            datalake: true,
            upsert: true,
            inline: false,
            picks_two: false,
            aggregate: false,
            indexed: false,
            spills_records: false,
        },
    )
    .await;
    let provider = &placed.provider;
    insert_batch(provider, racing_rows()).await;
    let protected = provider.protected_snapshots.load().len();
    let moved = provider
        .promote_warm_to_cold()
        .await
        .expect("the move runs");
    let rows_now = sorted_rows(provider).await;
    provider.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let appended = seeded.end..seeded.end + ROWS_PER_WRITE;
    let expected = rows_with_ids(&[seeded, appended]);
    assert_eq!(
        (protected, moved, rows_now.len(), rows_after_reopen.len()),
        (1, true, expected.len(), expected.len()),
        "(protected snapshots before the move, the move committed, rows after it, rows after \
         a reopen)"
    );
    assert_eq!(rows_now, expected, "the rows after the move");
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// Opens a provider of `placed`'s table over its provider's pins, on its
/// catalog, as a reload's replacement is opened, once that provider's
/// maintenance has stopped.
async fn open_replacement(placed: &Placed) -> CayenneTableProvider {
    let provider = &placed.provider;
    provider.quiesce().await;
    let ctx = SessionContext::new();
    Placed::builder(
        &placed.bucket,
        &placed.data_url,
        Arc::clone(&provider.catalog),
        &ctx,
    )
    .with_snapshot_dir_pins(provider.snapshot_dir_pins())
    .open(placed.name)
    .await
    .expect("open the replacement over the pins")
}

/// A stream of `batch` alone.
fn stream_of(batch: RecordBatch) -> SendableRecordBatchStream {
    Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema(),
            futures::stream::iter([Ok(batch)]),
        ),
    )
}

/// Runs a `DELETE` of the rows `filter` selects from `provider`, to its end.
async fn try_delete(
    provider: &CayenneTableProvider,
    filter: Expr,
) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = provider.delete_from(&ctx.state(), vec![filter]).await?;
    collect(plan, ctx.task_ctx()).await
}

/// A provider opened over another's pins, as a reload's replacement is, takes
/// the table over before it reads it: the provider it replaces writes no
/// more. A `DELETE` that provider begins while the replacement's pass runs,
/// after the pass read the table and before its commit point, fails as a
/// retryable write conflict and removes nothing, and the pass commits over
/// every row. Let through, the `DELETE` committed tombstones the pass's commit
/// then cleared, and the rows it had deleted came back. The pass is the move
/// to the datalake here, and the full and the subset rewrite below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_on_the_replaced_provider_is_refused_during_a_replacements_move_to_the_datalake() {
    delete_on_the_replaced_provider_during_a_replacements_pass(
        "replaced_delete_vs_datalake",
        ReplacementPass::Datalake,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_on_the_replaced_provider_is_refused_during_a_replacements_rewrite() {
    delete_on_the_replaced_provider_during_a_replacements_pass(
        "replaced_delete_vs_rewrite",
        ReplacementPass::Rewrite(ReplacementRewrite::Full),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_on_the_replaced_provider_is_refused_during_a_replacements_subset_rewrite() {
    delete_on_the_replaced_provider_during_a_replacements_pass(
        "replaced_delete_vs_subset",
        ReplacementPass::Rewrite(ReplacementRewrite::Subset),
    )
    .await;
}

async fn delete_on_the_replaced_provider_during_a_replacements_pass(
    name: &'static str,
    pass: ReplacementPass,
) {
    let placed = Placed::seeded_with(
        name,
        Shape {
            datalake: matches!(pass, ReplacementPass::Datalake),
            ..Shape::default()
        },
    )
    .await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let replacement = open_replacement(&placed).await;
    let files = replacement
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the seeded snapshot");

    // The replaced provider deletes the ids below this from the pass's
    // pre-commit hook.
    let deleted_below: i64 = 10;
    let deleting = Arc::new(ParkingMutex::new(Some(provider.clone_for_write())));
    let deleted: Arc<ParkingMutex<Option<datafusion::error::Result<Vec<RecordBatch>>>>> =
        Arc::new(ParkingMutex::new(None));
    {
        let (deleting, deleted) = (Arc::clone(&deleting), Arc::clone(&deleted));
        *replacement.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let table = deleting.lock().take().expect("the DELETE runs once");
                let result = try_delete(
                    &table,
                    datafusion::prelude::col("id").lt(datafusion::prelude::lit(deleted_below)),
                )
                .await;
                *deleted.lock() = Some(result);
            })
        }));
    }
    let landed = match pass {
        ReplacementPass::Rewrite(ReplacementRewrite::Full) => {
            replacement.force_full_compaction().await
        }
        ReplacementPass::Rewrite(ReplacementRewrite::Subset) => {
            let candidate = CompactionCandidate {
                tier: crate::provider::compaction::Tier::Small,
                paths: files
                    .iter()
                    .take(2)
                    .map(|(path, _)| path.as_str())
                    .collect(),
                total_bytes: files.iter().take(2).map(|(_, size)| *size).sum(),
            };
            let generation = replacement.current_dir_generation.load(Ordering::Relaxed);
            let credits = replacement
                .new_files_since_last_compaction
                .load(Ordering::Acquire);
            replacement
                .rewrite_current_snapshot_small_file_subset(
                    &candidate, &files, &source, generation, credits,
                )
                .await
        }
        ReplacementPass::Datalake => replacement.promote_warm_to_cold().await,
    }
    .expect("the replacement's pass runs");
    let deleted = deleted
        .lock()
        .take()
        .expect("the pass ran its pre-commit hook");
    replacement
        .refresh(&replacement)
        .await
        .expect("reload the replacement from the catalog");
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    // Expected rows come from the generated ids, never from the table: the
    // DELETE removed none.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let expected = rows_with_ids(&[seeded]);
    assert_eq!(
        (
            files.len(),
            is_write_conflict(&deleted),
            landed,
            rows_now.len(),
            rows_after_reopen.len()
        ),
        (3, true, true, expected.len(), expected.len()),
        "({pass:?}: files the pass read, the replaced provider's DELETE failed as a write \
         conflict, the pass landed, rows once the replacement reloads, rows after a reopen): \
         DELETE {deleted:?}"
    );
    assert_eq!(rows_now, expected, "the rows once the replacement reloads");
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// Once a provider opened over another's pins has taken the table over, every
/// kind of write the replaced provider begins fails as a retryable write
/// conflict and changes nothing: an `INSERT`, an overwrite, a `DELETE`, an
/// `UPDATE`, a change-stream append and a staged append. The replacement
/// writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_provider_refuses_every_write() {
    let placed = Placed::seeded("replaced_refuses_every_write").await;
    let provider = &placed.provider;
    let replacement = open_replacement(&placed).await;
    let ctx = SessionContext::new();
    let id_below_10 = || datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64));

    let insert = try_write(provider, InsertOp::Append, rows(1_000, 10)).await;
    let overwrite = try_write(provider, InsertOp::Overwrite, rows(1_000, 10)).await;
    let delete = try_delete(provider, id_below_10()).await;
    let update = match provider
        .update(
            &ctx.state(),
            vec![("v".to_string(), datafusion::prelude::lit(-1_i64))],
            vec![id_below_10()],
        )
        .await
    {
        Ok(plan) => collect(plan, ctx.task_ctx()).await,
        Err(error) => Err(error),
    };
    let change_stream_append = provider
        .write_cdc_append_stream(stream_of(rows(1_000, 10)), &ctx.task_ctx())
        .await
        .map(drop);
    let staged_append = provider
        .begin_staged_append(stream_of(rows(1_000, 10)), 1)
        .await
        .map(drop);
    let conflict = |result: &Result<()>| matches!(result, Err(Error::WriteConflict { table }) if table == placed.name);
    let not_refused: Vec<&str> = [
        ("INSERT", is_write_conflict(&insert)),
        ("overwrite", is_write_conflict(&overwrite)),
        ("DELETE", is_write_conflict(&delete)),
        ("UPDATE", is_write_conflict(&update)),
        ("change-stream append", conflict(&change_stream_append)),
        ("staged append", conflict(&staged_append)),
    ]
    .into_iter()
    .filter_map(|(write, refused)| (!refused).then_some(write))
    .collect();
    assert_eq!(
        not_refused,
        Vec::<&str>::new(),
        "writes of the replaced provider that did not fail as write conflicts: INSERT \
         {insert:?}, overwrite {overwrite:?}, DELETE {delete:?}, UPDATE {update:?}, \
         change-stream append {change_stream_append:?}, staged append {staged_append:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    assert_eq!(
        sorted_rows(&replacement).await,
        rows_with_ids(std::slice::from_ref(&seeded)),
        "the rows the replacement serves after the refused writes"
    );
    insert_batch(&replacement, rows(2_000, 10)).await;
    let expected = rows_with_ids(&[seeded, 2_000..2_010]);
    assert_eq!(
        sorted_rows(&replacement).await,
        expected,
        "the rows once the replacement writes"
    );
    replacement.quiesce().await;
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "the rows after a reopen"
    );
}

/// A provider opened over another's pins, as a reload's replacement is, takes
/// the table over: the replaced provider's flush of its inline rows is a
/// write, refused as a write conflict before it writes anything, and the
/// replacement keeps serving the rows from the inline entries it loaded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_providers_inline_flush_is_refused_before_it_writes() {
    let placed = Placed::seeded_with(
        "replaced_flush_refused",
        Shape {
            inline: true,
            ..Shape::default()
        },
    )
    .await;
    let provider = &placed.provider;
    let inline = 1_000..1_010;
    insert_batch(provider, rows(inline.start, inline.end - inline.start)).await;
    let inline_before = provider.inlined_row_count.load(Ordering::Relaxed);
    let replacement = open_replacement(&placed).await;
    let flushed = provider.checkpoint_inlined_data().await;
    let refused = flushed.as_ref().is_err_and(|error| {
        error
            .to_string()
            .contains("Transaction write conflict on table")
    });
    replacement
        .reload_cached_statistics_and_inline_state()
        .await
        .expect("reload the replacement's inline entries from the catalog");
    let inline_in_replacement = replacement.inlined_row_count.load(Ordering::Relaxed);
    // Expected rows come from the generated ids, never from the table.
    let expected = rows_with_ids(&[0..SEEDED_WRITES * ROWS_PER_WRITE, inline.clone()]);
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (inline_before, refused, inline_in_replacement),
        (10, true, 10),
        "(rows inline before the take-over, the replaced provider's flush was refused as a \
         write conflict, rows inline in the catalog after it): flush {flushed:?}"
    );
    assert_eq!(rows_now, expected, "the rows the replacement serves");
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// An `UPDATE` admitted before a provider opened over its table's pins takes
/// the table over runs to its end, its delete and its insert halves both,
/// and the replacement opens only once it has, serving the updated rows: the
/// halves are part of the write the take-over waits for, not writes of their
/// own it refuses, which would leave the matched rows deleted and never
/// re-inserted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_admitted_before_a_take_over_runs_both_its_halves() {
    let placed = Placed::seeded("update_across_take_over").await;
    let provider = &placed.provider;
    let (admitted, admitted_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume, resume_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_admitted_write_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = admitted.send(());
            let _ = resume_rx.await;
        })
    }));
    let updated_below: i64 = 10;
    let updating = {
        let table = provider.clone_for_write();
        tokio::spawn(async move {
            let ctx = SessionContext::new();
            let plan = table
                .update(
                    &ctx.state(),
                    vec![("v".to_string(), datafusion::prelude::lit(-1_i64))],
                    vec![
                        datafusion::prelude::col("id").lt(datafusion::prelude::lit(updated_below)),
                    ],
                )
                .await?;
            collect(plan, ctx.task_ctx()).await
        })
    };
    tokio::time::timeout(Duration::from_secs(30), admitted_rx)
        .await
        .expect("the UPDATE is admitted")
        .expect("the UPDATE's hook ran");
    provider.quiesce().await;
    let opening = {
        let builder = Placed::builder(
            &placed.bucket,
            &placed.data_url,
            Arc::clone(&provider.catalog),
            &SessionContext::new(),
        )
        .with_snapshot_dir_pins(provider.snapshot_dir_pins());
        let name = placed.name;
        tokio::spawn(async move { builder.open(name).await })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while !provider.is_handed_over() {
        assert!(
            !opening.is_finished() && Instant::now() < deadline,
            "the replacement's open closes the first provider to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    resume.send(()).expect("the UPDATE waits in its hook");
    let updated = tokio::time::timeout(Duration::from_secs(30), updating)
        .await
        .expect("the UPDATE ends")
        .expect("the UPDATE task ran");
    let replacement = tokio::time::timeout(Duration::from_secs(30), opening)
        .await
        .expect("the open ends once the UPDATE has")
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let rows_on_open = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    let count = updated.as_ref().ok().and_then(|batches| {
        batches.first().map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a UInt64 count")
                .value(0)
        })
    });
    assert_eq!(
        count,
        Some(10),
        "the UPDATE's count of rows it rewrote: {updated:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let expected: Vec<(i64, i64)> = rows_with_ids(&[seeded])
        .into_iter()
        .map(|(id, v)| (id, if id < updated_below { -1 } else { v }))
        .collect();
    assert_eq!(
        rows_on_open, expected,
        "the rows the replacement serves once it opens"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// An `INSERT` whose caller is cancelled while its publication runs, in a task
/// of its own, still holds the table's write until that publication has
/// landed: a provider opened over the table's pins meanwhile, as a reload's
/// replacement is, waits for it and serves the inserted rows. Released with
/// the cancelled caller, the replacement read the table before the
/// publication landed, the replaced provider's fence then refused it, and the
/// inserted rows were lost. The publication is a plain append's publish here,
/// and a resolved append's commit below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_inserts_publish_holds_off_a_replacement_until_it_lands() {
    cancelled_insert_publication_across_a_take_over("cancelled_plain_publish", Shape::default())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_upserts_commit_holds_off_a_replacement_until_it_lands() {
    cancelled_insert_publication_across_a_take_over(
        "cancelled_resolved_commit",
        Shape {
            upsert: true,
            ..Shape::default()
        },
    )
    .await;
}

/// The publication is a grouped inline append's commit and publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_inline_inserts_publish_holds_off_a_replacement_until_it_lands() {
    cancelled_insert_publication_across_a_take_over(
        "cancelled_inline_publish",
        Shape {
            inline: true,
            ..Shape::default()
        },
    )
    .await;
}

/// Starts an `INSERT` of [`racing_rows`] into a `shape` table, cancels its
/// caller once its publication has started in a task of its own, then opens a
/// provider over the table's pins. Requires that the open waits until the
/// publication has landed and that the replacement then serves every row.
async fn cancelled_insert_publication_across_a_take_over(name: &'static str, shape: Shape) {
    let placed = Placed::seeded_with(name, shape).await;
    let provider = &placed.provider;
    let (publishing, publishing_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume, resume_rx) = tokio::sync::oneshot::channel::<()>();
    let hook = if shape.inline {
        &provider.test_pre_inline_publish_hook
    } else {
        &provider.test_detached_publish_hook
    };
    *hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = publishing.send(());
            let _ = resume_rx.await;
        })
    }));
    let inserting = {
        let table = provider.clone_for_write();
        tokio::spawn(async move { try_write(&table, InsertOp::Append, racing_rows()).await })
    };
    tokio::time::timeout(Duration::from_secs(30), publishing_rx)
        .await
        .expect("the INSERT's publication starts in a task of its own")
        .expect("the publication's hook ran");
    inserting.abort();
    let cancelled = tokio::time::timeout(Duration::from_secs(30), inserting)
        .await
        .expect("the INSERT's caller ends once cancelled");
    assert!(
        cancelled
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "precondition: the INSERT's caller was cancelled while its publication ran: {cancelled:?}"
    );
    tokio::time::timeout(Duration::from_secs(30), provider.quiesce())
        .await
        .expect("the first provider's maintenance stops");
    let waits_for_writes = provider.snapshot_dir_pins().hand_over.on_wait_for_writes();
    let opening = {
        let builder = Placed::builder(
            &placed.bucket,
            &placed.data_url,
            Arc::clone(&provider.catalog),
            &SessionContext::new(),
        )
        .with_snapshot_dir_pins(provider.snapshot_dir_pins());
        let name = placed.name;
        tokio::spawn(async move { builder.open(name).await })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while !provider.is_handed_over() {
        assert!(
            !opening.is_finished() && Instant::now() < deadline,
            "the replacement's open closes the first provider to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let open_waited_for_the_publication = reported(waits_for_writes).await;
    resume.send(()).expect("the publication waits in its hook");
    let replacement = tokio::time::timeout(Duration::from_secs(30), opening)
        .await
        .expect("the open ends once the publication has")
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let rows_on_open = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert!(
        open_waited_for_the_publication,
        "the replacement's open waits for the cancelled INSERT's publication"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected = rows_in(0..(SEEDED_WRITES + 1) * ROWS_PER_WRITE);
    assert_eq!(
        rows_on_open, expected,
        "the rows the replacement serves once it opens"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// A `MERGE` admitted before a provider opened over its target's pins takes
/// the table over runs both its legs, the delete of the matched rows and the
/// insert of their new values, and the replacement opens only once it has,
/// serving the merged rows. Admitted as two writes, the insert was refused
/// once the delete had committed, and the matched rows were gone, which a
/// retry could not repair.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_admitted_before_a_take_over_runs_both_its_legs() {
    let placed = Placed::seeded("merge_across_take_over").await;
    let provider = &placed.provider;
    let (between_legs, between_legs_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume, resume_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_admitted_write_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let _ = between_legs.send(());
            let _ = resume_rx.await;
        })
    }));
    let merged_below: i64 = 10;
    // The join's output: each matched key with its new value.
    let merged_rows = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..merged_below)),
            Arc::new(Int64Array::from_iter_values(std::iter::repeat_n(
                -1,
                usize::try_from(merged_below).expect("a row count"),
            ))),
        ],
    )
    .expect("the merged rows");
    let merging = {
        let target: Arc<dyn TableProvider> = Arc::new(provider.clone_for_write());
        tokio::spawn(async move {
            let ctx = SessionContext::new();
            let join = MemorySourceConfig::try_new_exec(&[vec![merged_rows]], schema(), None)?;
            let merge = Arc::new(crate::ddl::CayenneMergeExec::new(
                join,
                target,
                ctx.state(),
                vec!["id".to_string()],
            ));
            collect(merge, ctx.task_ctx()).await
        })
    };
    tokio::time::timeout(Duration::from_secs(30), between_legs_rx)
        .await
        .expect("the MERGE's delete commits")
        .expect("the MERGE's hook ran");
    tokio::time::timeout(Duration::from_secs(30), provider.quiesce())
        .await
        .expect("the first provider's maintenance stops");
    let waits_for_writes = provider.snapshot_dir_pins().hand_over.on_wait_for_writes();
    let opening = {
        let builder = Placed::builder(
            &placed.bucket,
            &placed.data_url,
            Arc::clone(&provider.catalog),
            &SessionContext::new(),
        )
        .with_snapshot_dir_pins(provider.snapshot_dir_pins());
        let name = placed.name;
        tokio::spawn(async move { builder.open(name).await })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while !provider.is_handed_over() {
        assert!(
            !opening.is_finished() && Instant::now() < deadline,
            "the replacement's open closes the first provider to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let open_waited_for_the_merge = reported(waits_for_writes).await;
    resume.send(()).expect("the MERGE waits between its legs");
    let merged = tokio::time::timeout(Duration::from_secs(30), merging)
        .await
        .expect("the MERGE ends")
        .expect("the MERGE task ran");
    let replacement = tokio::time::timeout(Duration::from_secs(30), opening)
        .await
        .expect("the open ends once the MERGE has")
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let rows_on_open = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    let count = merged.as_ref().ok().and_then(|batches| {
        batches.first().map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a UInt64 count")
                .value(0)
        })
    });
    assert_eq!(
        count,
        Some(10),
        "the MERGE's count of rows it merged: {merged:?}"
    );
    assert!(
        open_waited_for_the_merge,
        "the replacement's open waits for the MERGE's insert"
    );
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let expected: Vec<(i64, i64)> = rows_with_ids(&[seeded])
        .into_iter()
        .map(|(id, v)| (id, if id < merged_below { -1 } else { v }))
        .collect();
    assert_eq!(
        rows_on_open, expected,
        "the rows the replacement serves once it opens"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// A take-over closes the replaced provider's maintenance and waits only for
/// its writes, so maintenance already running may still try to commit. Once
/// no write the replaced provider admitted is running, its catalog refuses
/// every change: its rewrite of the current snapshot, which would replace the
/// snapshot the replacement serves, commits nothing, and the replacement
/// keeps serving every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_provider_commits_no_maintenance() {
    let placed = Placed::seeded("replaced_commits_no_maintenance").await;
    let provider = &placed.provider;
    let replacement = open_replacement(&placed).await;
    let snapshot_before = replacement.get_current_snapshot_id();
    let rewritten = tokio::time::timeout(Duration::from_secs(60), provider.force_full_compaction())
        .await
        .expect("the replaced provider's rewrite ends");
    let refused = rewritten.as_ref().is_err_and(|error| {
        error.to_string().contains(&format!(
            "Table '{}' was reloaded while this change ran, so the change was not committed",
            placed.name
        ))
    });
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let reopened = placed.reopen().await;
    let rows_after_reopen = sorted_rows(&reopened).await;
    // Expected rows come from the generated ids, never from the table.
    let expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    assert!(
        refused,
        "the replaced provider's rewrite is refused as reloaded: {rewritten:?}"
    );
    assert_eq!(
        reopened.get_current_snapshot_id(),
        snapshot_before,
        "the current snapshot after a reopen is the one the replacement opened on"
    );
    assert_eq!(rows_now, expected, "the rows the replacement serves");
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// As above, for a rewrite that has read its rows when the take-over closes the
/// provider's maintenance, so its commit is what the catalog refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewrite_that_a_take_over_overtakes_commits_nothing() {
    let placed = Arc::new(Placed::seeded("overtaken_rewrite_commits_nothing").await);
    let (opened, mut replacement) = tokio::sync::oneshot::channel();
    let overtaking = Arc::clone(&placed);
    *placed.provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            // Unlike a reload, it does not wait for the rewrite to end.
            let ctx = SessionContext::new();
            let replacement = Placed::builder(
                &overtaking.bucket,
                &overtaking.data_url,
                Arc::clone(&overtaking.provider.catalog),
                &ctx,
            )
            .with_snapshot_dir_pins(overtaking.provider.snapshot_dir_pins())
            .open(overtaking.name)
            .await
            .expect("open the replacement over the pins");
            let snapshot = replacement.get_current_snapshot_id();
            let _ = opened.send((replacement, snapshot));
        })
    }));
    let rewritten = tokio::time::timeout(
        Duration::from_secs(60),
        placed.provider.force_full_compaction(),
    )
    .await
    .expect("the overtaken rewrite ends");
    let (replacement, snapshot_before) = replacement
        .try_recv()
        .expect("the rewrite reached its commit");
    let error = rewritten.expect_err("the catalog refuses the rewrite's commit");
    assert!(
        error.to_string().contains(&format!(
            "Table '{}' was reloaded while this change ran, so the change was not committed",
            placed.name
        )),
        "{error}"
    );
    let expected = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    assert_eq!(sorted_rows(&replacement).await, expected, "the replacement");
    replacement.quiesce().await;
    let reopened = placed.reopen().await;
    assert_eq!(reopened.get_current_snapshot_id(), snapshot_before);
    assert_eq!(sorted_rows(&reopened).await, expected, "after a reopen");
}

/// A table without a primary key in `dir`, whose catalog is a `SQLite` file
/// there, with no compaction it did not ask for. With `inline`, small writes
/// stay inline, and its inline flush writes into the current snapshot's
/// directory, which a scan lists.
async fn local_position_table(
    dir: &tempfile::TempDir,
    name: &str,
    inline: bool,
) -> CayenneTableProvider {
    let catalog = local_catalog(dir).await;
    let defaults = VortexConfig::default();
    let provider = CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env())
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: Vec::new(),
            on_conflict: None,
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: if inline { defaults.inline_max_rows } else { 0 },
                inline_max_bytes: if inline { defaults.inline_max_bytes } else { 0 },
                inline_max_buffer_bytes: if inline {
                    defaults.inline_max_buffer_bytes
                } else {
                    0
                },
                compaction_background_interval_ms: 3_600_000,
                compaction_trigger_files: 1_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the local table");
    assert!(
        !provider.data_in_object_native_location()
            && provider.pk_deletion_strategy.is_position_based(),
        "precondition: a position-delete table outside the object-native location"
    );
    provider
}

/// A key-delete table keyed on `id` in a `SQLite` catalog under `dir`, its
/// data in `dir` too.
async fn local_key_table(dir: &tempfile::TempDir, name: &str) -> CayenneTableProvider {
    let catalog = local_catalog(dir).await;
    let provider = CayenneTableProviderBuilder::new(catalog, SessionContext::new().runtime_env())
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: dir.path().join("data").to_string_lossy().into_owned(),
            partition_column: None,
            vortex_config: VortexConfig {
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_background_interval_ms: 3_600_000,
                compaction_trigger_files: 1_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the local key table");
    assert!(
        !provider.data_in_object_native_location()
            && !provider.pk_deletion_strategy.is_position_based(),
        "precondition: a key-delete table outside the object-native location"
    );
    provider
}

/// The `SQLite` catalog in `dir`, as a new process opens it.
async fn local_catalog(dir: &tempfile::TempDir) -> Arc<dyn MetadataCatalog> {
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(
        crate::cayenne_catalog::CayenneCatalog::new(format!(
            "sqlite://{}",
            dir.path().join("catalog.db").display()
        ))
        .expect("the SQLite catalog"),
    );
    catalog.init().await.expect("init the catalog");
    catalog
}

/// Opens a provider of the local table `name` over `provider`'s pins, on its
/// catalog, as a reload's replacement is opened.
fn open_local_replacement(
    provider: &CayenneTableProvider,
    name: &'static str,
) -> tokio::task::JoinHandle<Result<CayenneTableProvider>> {
    let builder = CayenneTableProviderBuilder::new(
        Arc::clone(&provider.catalog),
        SessionContext::new().runtime_env(),
    )
    .with_snapshot_dir_pins(provider.snapshot_dir_pins());
    tokio::spawn(async move { builder.open(name).await })
}

/// Whether a take-over reported waiting where a test asked it to, through
/// [`crate::provider::hand_over::HandOver::on_wait_for_writes`] or
/// [`crate::provider::hand_over::HandOver::on_settle`]. An open that does not
/// wait there never reports, and this is `false` after 30 s.
async fn reported(report: tokio::sync::oneshot::Receiver<()>) -> bool {
    tokio::time::timeout(Duration::from_secs(30), report)
        .await
        .is_ok_and(|reported| reported.is_ok())
}

/// Outside the object-native location an inline flush writes its file into
/// the current snapshot's directory, which a scan lists, before its catalog
/// change clears the inline rows the file holds. A replaced provider's flush
/// is refused before it writes anything, so every later open finds each row
/// once. Let through to its catalog change and refused there, it left the
/// file beside the inline rows it copied, and each flushed row was served
/// twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_providers_inline_flush_in_a_local_directory_writes_nothing() {
    let dir = tempfile::tempdir().expect("a table directory");
    let name = "replaced_local_flush";
    let provider = local_position_table(&dir, name, true).await;
    insert_batch(&provider, rows(0, 10)).await;
    assert_eq!(
        provider.inlined_row_count.load(Ordering::Relaxed),
        10,
        "precondition: the rows are inline"
    );
    provider.quiesce().await;
    let replacement = tokio::time::timeout(
        Duration::from_secs(30),
        open_local_replacement(&provider, name),
    )
    .await
    .expect("the replacement opens")
    .expect("the open task ran")
    .expect("open the replacement over the pins");
    let flushed = provider.checkpoint_inlined_data().await;
    let refused = flushed.as_ref().is_err_and(|error| {
        error
            .to_string()
            .contains("Transaction write conflict on table")
    });
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    drop(replacement);
    let reopened = CayenneTableProviderBuilder::new(
        local_catalog(&dir).await,
        SessionContext::new().runtime_env(),
    )
    .open(name)
    .await
    .expect("reopen the local table");
    let rows_after_reopen = sorted_rows(&reopened).await;
    // Expected rows come from the generated ids, never from the table.
    let expected = rows_in(0..10);
    assert!(
        refused,
        "the replaced provider's flush is refused as a write conflict: {flushed:?}"
    );
    assert_eq!(rows_now, expected, "the rows the replacement serves");
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// A live schema change admitted before a provider is opened over the
/// table's pins is one write of the table: the open waits until the change
/// has committed, and the replacement serves the evolved schema. A schema
/// change asked of the replaced provider afterwards is refused as a write
/// conflict, and no later open finds it. Not admitted, the change's catalog
/// update reached the fence after the take-over, so the replacement opened at
/// once with the old schema and the change the source asked for failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_schema_change_admitted_before_a_take_over_lands_before_the_replacement_reads() {
    let dir = tempfile::tempdir().expect("a table directory");
    let name = "live_schema_take_over";
    let provider = Arc::new(local_position_table(&dir, name, false).await);
    insert_batch(&provider, rows(0, 10)).await;
    provider.quiesce().await;
    let widen = |columns: &[&str]| {
        let mut fields: Vec<Field> = schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect();
        fields.extend(
            columns
                .iter()
                .map(|column| Field::new(*column, DataType::Int64, true)),
        );
        let incoming = Schema::new(fields);
        let ctx = arrow_tools::schema_evolution::EvolutionContext {
            constraint_columns: &[],
        };
        match arrow_tools::schema_evolution::classify(
            provider.table_schema().as_ref(),
            &incoming,
            &ctx,
        ) {
            arrow_tools::schema_evolution::SchemaEvolution::Widening(plan) => plan,
            other => panic!("expected a widening of the stored schema, got {other:?}"),
        }
    };
    let added = widen(&["added"]);

    // The change stops at the statistics lock, inside its catalog update.
    let held = provider.table_statistics_persistence_lock.lock().await;
    let (entered, reached) = tokio::sync::oneshot::channel();
    let acquired = Arc::new(AtomicBool::new(false));
    *provider.test_schema_statistics_lock_probe.lock() = Some((entered, Arc::clone(&acquired)));
    let evolving = {
        let provider = Arc::clone(&provider);
        let plan = added.clone();
        tokio::spawn(async move { provider.evolve_schema_live(&plan).await })
    };
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .expect("the change reaches its catalog update")
        .expect("the change reports its arrival");
    let waits_for_writes = provider.snapshot_dir_pins().hand_over.on_wait_for_writes();
    let opening = open_local_replacement(&provider, name);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !provider.is_handed_over() {
        assert!(
            !opening.is_finished() && Instant::now() < deadline,
            "the replacement's open closes the first provider to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let waited = reported(waits_for_writes).await;
    drop(held);
    let evolved = tokio::time::timeout(Duration::from_secs(30), evolving)
        .await
        .expect("the change ends")
        .expect("the change task ran");
    let replacement = tokio::time::timeout(Duration::from_secs(30), opening)
        .await
        .expect("the replacement opens")
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let replacement_columns: Vec<String> = replacement
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let rows_now = sorted_rows(&replacement).await;

    let refused_plan = widen(&["added", "refused"]);
    let refused = provider.evolve_schema_live(&refused_plan).await;
    let refused_as_conflict = refused.as_ref().is_err_and(|error| {
        error
            .to_string()
            .contains("Transaction write conflict on table")
    });
    replacement.quiesce().await;
    drop(replacement);
    let reopened = CayenneTableProviderBuilder::new(
        local_catalog(&dir).await,
        SessionContext::new().runtime_env(),
    )
    .open(name)
    .await
    .expect("reopen the local table");
    let reopened_columns: Vec<String> = reopened
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let rows_after_reopen = sorted_rows(&reopened).await;

    // Expected columns and rows come from the plans and generated ids, never
    // from the table.
    let expected_columns = vec!["id".to_string(), "v".to_string(), "added".to_string()];
    let expected = rows_in(0..10);
    assert!(
        waited,
        "the open waits for the live schema change admitted before it"
    );
    assert!(
        evolved.is_ok(),
        "the admitted live schema change commits: {evolved:?}"
    );
    assert!(
        acquired.load(Ordering::SeqCst),
        "the change ran its catalog update"
    );
    assert_eq!(
        replacement_columns, expected_columns,
        "the replacement serves the evolved schema"
    );
    assert_eq!(rows_now, expected, "the rows the replacement serves");
    assert!(
        refused_as_conflict,
        "the replaced provider's schema change is refused as a write conflict: {refused:?}"
    );
    assert_eq!(
        reopened_columns, expected_columns,
        "a reopen finds the admitted change and not the refused one"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// The deletion-vector files under the local table directory `dir`.
fn deletion_vector_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(at) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&at) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "arrow")
                && path
                    .parent()
                    .and_then(std::path::Path::file_name)
                    .is_some_and(|parent| parent == "deletions")
            {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

/// A `DELETE` whose caller is cancelled once its catalog transaction's
/// `COMMIT` is bound to run on the `SQLite` writer thread still commits there,
/// and keeps the deletion-vector files that commit names: the table reopens
/// without the deleted rows. The cancelled `DELETE` removed its files as
/// uncommitted while the `COMMIT` waited, so the committed delete named files
/// that were gone and every later open of the table failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_deletes_commit_keeps_the_deletion_vectors_it_names() {
    let dir = tempfile::tempdir().expect("a table directory");
    let name = "cancelled_delete_vectors";
    let provider = local_position_table(&dir, name, false).await;
    insert_batch(&provider, rows(0, 100)).await;
    tokio::time::timeout(Duration::from_secs(30), provider.quiesce())
        .await
        .expect("the provider's maintenance stops");
    let (reached, resume) =
        crate::metastore::sqlite::commit_pause::arm(&dir.path().join("catalog.db"));
    let deleting = {
        let table = provider.clone_for_write();
        tokio::spawn(async move {
            try_delete(
                &table,
                datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64)),
            )
            .await
        })
    };
    tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(30)))
        .await
        .expect("the wait for the COMMIT ran")
        .expect("the DELETE's COMMIT reaches the writer thread");
    let written = deletion_vector_files(dir.path());
    deleting.abort();
    let cancelled = tokio::time::timeout(Duration::from_secs(30), deleting)
        .await
        .expect("the DELETE's caller ends once cancelled");
    // A cleanup that does not wait for the COMMIT removes the files at once;
    // give it 2 s to show, while the COMMIT is still paused.
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && !deletion_vector_files(dir.path()).is_empty() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let kept_while_paused = deletion_vector_files(dir.path());
    resume.send(()).expect("the COMMIT is paused");
    provider
        .catalog
        .settle_changes()
        .await
        .expect("the catalog settles once the COMMIT lands");
    // The cleanup reads the catalog once it has settled; let it end before the
    // reopen reads the files.
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && deletion_vector_files(dir.path()) == written {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let kept_after_commit = deletion_vector_files(dir.path());
    drop(provider);
    let reopened = CayenneTableProviderBuilder::new(
        local_catalog(&dir).await,
        SessionContext::new().runtime_env(),
    )
    .open(name)
    .await
    .map_err(|error| error.to_string());
    let rows_after_reopen = match &reopened {
        Ok(reopened) => Some(sorted_rows(reopened).await),
        Err(_) => None,
    };

    // Expected rows come from the generated ids, never from the table.
    let expected = rows_in(10..100);
    assert!(
        cancelled
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled)
            && !written.is_empty(),
        "precondition: the DELETE wrote its deletion vectors and its caller was cancelled \
         while its COMMIT was bound to run (files: {written:?}; caller: {cancelled:?})"
    );
    assert_eq!(
        kept_while_paused, written,
        "the deletion vectors stay while the COMMIT that names them is pending"
    );
    assert_eq!(
        kept_after_commit, written,
        "the deletion vectors the committed delete names stay"
    );
    assert!(reopened.is_ok(), "the table reopens: {:?}", reopened.err());
    assert_eq!(
        rows_after_reopen,
        Some(expected),
        "the rows after a reopen, without the deleted ones"
    );
}

/// A `DELETE` whose caller is cancelled once its catalog transaction's
/// `COMMIT` is bound to run on the `SQLite` writer thread still commits there.
/// A provider opened over the table's pins meanwhile waits for that `COMMIT`
/// before it reads the table, and serves the table without the deleted rows.
/// The `DELETE`'s admission ended with its caller, so the take-over waited
/// for nothing, and the replacement read the table before the `COMMIT`
/// landed: it served the deleted rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacement_waits_for_a_cancelled_deletes_commit_in_a_sqlite_catalog() {
    let dir = tempfile::tempdir().expect("a table directory");
    let name = "cancelled_delete_commit";
    let provider = local_position_table(&dir, name, false).await;
    insert_batch(&provider, rows(0, 100)).await;
    // Stopped while the writer is free: once the `COMMIT` is paused, the
    // maintenance it would wait for queues behind it.
    tokio::time::timeout(Duration::from_secs(30), provider.quiesce())
        .await
        .expect("the first provider's maintenance stops");
    let (reached, resume) =
        crate::metastore::sqlite::commit_pause::arm(&dir.path().join("catalog.db"));
    let deleted_below: i64 = 10;
    let deleting = {
        let table = provider.clone_for_write();
        tokio::spawn(async move {
            try_delete(
                &table,
                datafusion::prelude::col("id").lt(datafusion::prelude::lit(deleted_below)),
            )
            .await
        })
    };
    tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(30)))
        .await
        .expect("the wait for the COMMIT ran")
        .expect("the DELETE's COMMIT reaches the writer thread");
    deleting.abort();
    let cancelled = tokio::time::timeout(Duration::from_secs(30), deleting)
        .await
        .expect("the DELETE's caller ends once cancelled");
    assert!(
        cancelled
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "precondition: the DELETE's caller was cancelled while its COMMIT was bound to run: \
         {cancelled:?}"
    );
    let settles = provider.snapshot_dir_pins().hand_over.on_settle();
    let mut opening = open_local_replacement(&provider, name);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !provider.is_handed_over() {
        assert!(
            !opening.is_finished() && Instant::now() < deadline,
            "the replacement's open closes the first provider to new writes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let settling = reported(settles).await;
    // The COMMIT stays paused until the open ends or 2 s pass: an open whose
    // settle does not wait for it ends well within that, having read the table
    // without the DELETE.
    let opened_while_paused = tokio::time::timeout(Duration::from_secs(2), &mut opening)
        .await
        .ok();
    let open_waited_for_the_commit = settling && opened_while_paused.is_none();
    resume.send(()).expect("the COMMIT is paused");
    let opened = match opened_while_paused {
        Some(opened) => opened,
        None => tokio::time::timeout(Duration::from_secs(30), opening)
            .await
            .expect("the open ends once the COMMIT has"),
    };
    let replacement = opened
        .expect("the open task ran")
        .expect("open the replacement over the pins");
    let rows_on_open = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    drop(replacement);
    let reopened = CayenneTableProviderBuilder::new(
        local_catalog(&dir).await,
        SessionContext::new().runtime_env(),
    )
    .open(name)
    .await
    .expect("reopen the local table");
    let rows_after_reopen = sorted_rows(&reopened).await;
    // Expected rows come from the generated ids, never from the table.
    let expected = rows_in(deleted_below..100);
    assert!(
        open_waited_for_the_commit,
        "the replacement's open waits for the cancelled DELETE's COMMIT"
    );
    assert_eq!(
        rows_on_open, expected,
        "the rows the replacement serves once it opens"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// A `DELETE` whose caller is cancelled once its catalog transaction's
/// `COMMIT` is bound to run on the `SQLite` writer thread leaves its table
/// refusing writes and maintenance until the table is reloaded: the `COMMIT`
/// lands, but the table never published the delete in memory. Let through, an
/// insert and a full compaction on that table rewrote the deleted rows into
/// new files and retired the files the deletion vectors named, so a reopen
/// served the deleted rows again.
/// The table deletes by position here, and by key below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_whose_deletes_commit_was_cancelled_refuses_writes_until_reloaded() {
    let dir = tempfile::tempdir().expect("a table directory");
    let name = "cancelled_delete_refuses_writes";
    let provider = local_position_table(&dir, name, false).await;
    cancelled_delete_commit_then_writes(&dir, name, provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_table_whose_deletes_commit_was_cancelled_refuses_writes_until_reloaded() {
    let dir = tempfile::tempdir().expect("a table directory");
    let name = "cancelled_key_delete_refuses_writes";
    let provider = local_key_table(&dir, name).await;
    cancelled_delete_commit_then_writes(&dir, name, provider).await;
}

/// Cancels a `DELETE` of `provider`'s ids below 10 while its `COMMIT` is paused,
/// lets the `COMMIT` land, asks the same table for an insert and a full
/// compaction, and checks a reopen serves exactly the rows the `DELETE` kept.
async fn cancelled_delete_commit_then_writes(
    dir: &tempfile::TempDir,
    name: &str,
    provider: CayenneTableProvider,
) {
    // Two data files, so a full compaction has files to merge whether or not
    // the insert below lands.
    insert_batch(&provider, rows(0, 50)).await;
    insert_batch(&provider, rows(50, 50)).await;
    tokio::time::timeout(Duration::from_secs(30), provider.quiesce())
        .await
        .expect("the provider's maintenance stops");
    let (reached, resume) =
        crate::metastore::sqlite::commit_pause::arm(&dir.path().join("catalog.db"));
    let deleting = {
        let table = provider.clone_for_write();
        tokio::spawn(async move {
            try_delete(
                &table,
                datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64)),
            )
            .await
        })
    };
    tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(30)))
        .await
        .expect("the wait for the COMMIT ran")
        .expect("the DELETE's COMMIT reaches the writer thread");
    deleting.abort();
    let cancelled = tokio::time::timeout(Duration::from_secs(30), deleting)
        .await
        .expect("the DELETE's caller ends once cancelled");
    resume.send(()).expect("the COMMIT is paused");
    provider
        .catalog
        .settle_changes()
        .await
        .expect("the catalog settles once the COMMIT lands");

    let inserted = try_write(&provider, InsertOp::Append, rows(100, 50)).await;
    let compacted = provider
        .force_full_compaction()
        .await
        .map_err(|error| error.to_string());
    drop(provider);
    let reopened = CayenneTableProviderBuilder::new(
        local_catalog(dir).await,
        SessionContext::new().runtime_env(),
    )
    .open(name)
    .await
    .map_err(|error| error.to_string());
    let rows_after_reopen = match &reopened {
        Ok(reopened) => Some(sorted_rows(reopened).await),
        Err(_) => None,
    };

    // Expected rows come from the generated ids, never from the table: the
    // DELETE removed ids below 10, and the insert of 100..150 was refused.
    let expected = rows_in(10..100);
    assert!(
        cancelled
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "precondition: the DELETE's caller was cancelled while its COMMIT was bound \
         to run: {cancelled:?}"
    );
    assert!(
        inserted.as_ref().is_err_and(|error| error
            .to_string()
            .contains("an earlier write could not confirm whether it committed")),
        "the table refuses an insert until it is reloaded: {inserted:?}"
    );
    assert_eq!(
        compacted,
        Ok(false),
        "the table declines a compaction until it is reloaded"
    );
    assert!(reopened.is_ok(), "the table reopens: {:?}", reopened.err());
    assert_eq!(
        rows_after_reopen,
        Some(expected),
        "the rows after a reopen, without the deleted ones"
    );
}

/// Run `UPDATE <placed> SET v = -1 WHERE id < 10` on `placed`'s provider.
async fn update_first_ten(placed: &Placed) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = placed
        .provider
        .update(
            &ctx.state(),
            vec![("v".to_string(), datafusion::prelude::lit(-1_i64))],
            vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
        )
        .await?;
    collect(plan, ctx.task_ctx()).await
}

/// An UPDATE that writes back fewer rows than it matched fails, and since its
/// change is held until then, the table keeps every row as it was and serves
/// without a reload. The replacements are forced through the table's own
/// writer, whose keep-first key check drops each one: the key is still stored
/// until the delete leg commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_that_writes_back_fewer_rows_than_it_matched_changes_nothing() {
    use crate::provider::update_exec::{REPLACEMENT_FAULTS, ReplacementFault};
    let placed = Placed::seeded("held_update_written_check").await;
    let seeded = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "precondition: the seed"
    );
    REPLACEMENT_FAULTS
        .lock()
        .insert(placed.name.to_string(), ReplacementFault::OwnWriter);
    let update = update_first_ten(&placed).await;
    REPLACEMENT_FAULTS.lock().remove(placed.name);
    let error = update
        .expect_err("the UPDATE that lost its replacements fails")
        .to_string();
    assert!(
        error.contains("Failed to update dataset 'held_update_written_check': the UPDATE matched 10 rows but wrote 0 of them back."),
        "the written check's error: {error}"
    );
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the failed UPDATE committed nothing, so the table serves without a reload");
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the failed UPDATE changed no row"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        seeded,
        "nothing of it is in the store"
    );
}

/// An UPDATE that commits its rows as it writes them (the insert leg alone, on
/// an upsert table) has no written check: its insert has committed by then, so
/// an error would invite a retry. One replacement row is left out, and the
/// UPDATE reports the rows it matched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_outside_a_held_change_has_no_written_check() {
    use crate::provider::update_exec::{REPLACEMENT_FAULTS, ReplacementFault};
    let placed = Placed::seeded_with(
        "unheld_update_written_check",
        Shape {
            upsert: true,
            ..Shape::default()
        },
    )
    .await;
    REPLACEMENT_FAULTS
        .lock()
        .insert(placed.name.to_string(), ReplacementFault::DropLast);
    let update = update_first_ten(&placed).await;
    REPLACEMENT_FAULTS.lock().remove(placed.name);
    let counts = update.expect("the UPDATE has no written check");
    let reported: Vec<u64> = counts
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a UInt64 count")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(reported, vec![10], "the UPDATE reports the rows it matched");
    // Nine of ids 0 through 9 take the new value; the one whose replacement
    // was left out keeps its row, since the upsert never superseded it. Every
    // other row is as seeded.
    let rows = sorted_rows(&placed.provider).await;
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    assert_eq!(
        ids,
        (0..SEEDED_WRITES * ROWS_PER_WRITE).collect::<Vec<_>>(),
        "every id once"
    );
    let kept: Vec<(i64, i64)> = rows[..10]
        .iter()
        .copied()
        .filter(|(_, v)| *v != -1)
        .collect();
    assert!(
        matches!(kept.as_slice(), [(id, v)] if *v == id * 10),
        "exactly one matched row keeps its seeded value: {kept:?}"
    );
    assert_eq!(
        rows[10..],
        rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE),
        "the unmatched rows"
    );
}

/// Work for an attempt of a held UPDATE of `placed` ([`BEFORE_HELD_COMMIT`]):
/// a subset rewrite of the first two files of the current snapshot, run as
/// its own task, as the background compaction of a key-delete table runs
/// beside a writer. It commits, so the attempt's held change is refused.
fn rewrite_two_files_beside(placed: &Placed) -> futures::future::BoxFuture<'static, ()> {
    let table = placed.provider.clone_for_write();
    Box::pin(async move {
        let rewrite = tokio::spawn(async move {
            let source = table.get_current_snapshot_id();
            let generation = table.current_dir_generation.load(Ordering::Relaxed);
            let credits = table
                .new_files_since_last_compaction
                .load(Ordering::Acquire);
            let files = table
                .list_snapshot_files_with_sizes(&source)
                .await
                .expect("list the current files");
            let candidate = CompactionCandidate {
                tier: crate::provider::compaction::Tier::Small,
                paths: files
                    .iter()
                    .take(2)
                    .map(|(path, _)| path.as_str())
                    .collect(),
                total_bytes: files.iter().take(2).map(|(_, size)| *size).sum(),
            };
            table
                .rewrite_current_snapshot_small_file_subset(
                    &candidate, &files, &source, generation, credits,
                )
                .await
        });
        let committed = tokio::time::timeout(Duration::from_secs(60), rewrite)
            .await
            .expect("the rewrite does not wait for the UPDATE")
            .expect("the rewrite task")
            .expect("the rewrite");
        assert!(committed, "the rewrite beside the UPDATE commits");
    })
}

/// Work for an attempt of a held UPDATE that only records that the attempt ran.
fn note_attempt(ran: &Arc<AtomicBool>) -> futures::future::BoxFuture<'static, ()> {
    let ran = Arc::clone(ran);
    Box::pin(async move { ran.store(true, Ordering::SeqCst) })
}

/// The counts an UPDATE returned.
fn reported_counts(batches: &[RecordBatch]) -> Vec<u64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .expect("a UInt64 count")
                .values()
                .to_vec()
        })
        .collect()
}

/// Run `UPDATE <placed> SET v = v + 1 WHERE id < 10` on `placed`'s provider:
/// applied twice, it leaves `v + 2`.
async fn increment_first_ten(placed: &Placed) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = placed
        .provider
        .update(
            &ctx.state(),
            vec![(
                "v".to_string(),
                datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
            )],
            vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
        )
        .await?;
    collect(plan, ctx.task_ctx()).await
}

/// A held UPDATE whose first attempt is refused because a compaction committed
/// while its legs ran runs again on the table the compaction left, and
/// applies once: ids 0 through 9 gain exactly 1, every other row is as
/// seeded, now and after the table is reopened from the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_refused_once_applies_on_its_second_attempt() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_retried").await;
    let second_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            note_attempt(&second_attempt),
        ],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    assert!(
        second_attempt.load(Ordering::SeqCst) && left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A held UPDATE whose publishing task panics after its change committed
/// reports that the UPDATE committed and must not run again, rather than a
/// bare task error a client would retry
/// ([`publish_failed_after_commit_says_it_committed`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_whose_publish_fails_after_its_commit_says_it_committed() {
    use crate::provider::update_exec::PANIC_AFTER_HELD_PUBLISH;
    publish_failed_after_commit_says_it_committed(
        "held_update_publish_failed",
        &PANIC_AFTER_HELD_PUBLISH,
        tokio::task::JoinError::is_panic,
    )
    .await;
}

/// As [`a_held_update_whose_publish_fails_after_its_commit_says_it_committed`],
/// for a publishing task dropped before it first ran, as a runtime shutting
/// down drops it.
#[tokio::test(flavor = "current_thread")]
async fn a_held_update_whose_publish_is_dropped_unrun_says_it_committed() {
    use crate::provider::update_exec::ABORT_HELD_PUBLISH_UNRUN;
    publish_failed_after_commit_says_it_committed(
        "held_update_publish_unrun",
        &ABORT_HELD_PUBLISH_UNRUN,
        tokio::task::JoinError::is_cancelled,
    )
    .await;
}

/// Run `UPDATE ... SET v = v + 1 WHERE id < 10` on a seeded table `name`
/// whose publishing task the fault in `faults` ends after the change
/// committed, its failure matching `failure`. The UPDATE reports that it
/// committed. The table refuses work from before its fences release until it
/// is reloaded, so no scan reads its view in between and running the
/// statement again applies nothing, and the reloaded table holds the UPDATE
/// applied once.
async fn publish_failed_after_commit_says_it_committed(
    name: &'static str,
    faults: &parking_lot::Mutex<std::collections::HashSet<String>>,
    failure: fn(&tokio::task::JoinError) -> bool,
) {
    use crate::provider::update_exec::ON_HELD_FENCES_RELEASE;
    let placed = Placed::seeded(name).await;
    faults.lock().insert(placed.name.to_string());
    let marked_at_release = Arc::new(parking_lot::Mutex::new(None));
    let outcome_unknown = Arc::clone(placed.provider.publication_outcome_flag());
    let seen = Arc::clone(&marked_at_release);
    ON_HELD_FENCES_RELEASE.lock().insert(
        placed.name.to_string(),
        Box::new(move || *seen.lock() = Some(outcome_unknown.load(Ordering::Acquire))),
    );
    let error = increment_first_ten(&placed)
        .await
        .expect_err("the UPDATE reports its failed publish");
    assert!(
        !faults.lock().contains(placed.name),
        "precondition: the fault ended the publishing task"
    );
    assert_eq!(
        *marked_at_release.lock(),
        Some(true),
        "the table refuses work before the fences let a scan list the snapshot"
    );
    let DataFusionError::External(source) = &error else {
        panic!("a Cayenne error: {error:?}");
    };
    let Some(crate::provider::Error::UpdateCommittedUnpublished { table, source }) =
        source.downcast_ref::<crate::provider::Error>()
    else {
        panic!("the committed-UPDATE error: {error:?}");
    };
    assert_eq!(table, placed.name, "the dataset it names");
    assert!(failure(source), "the publishing task's failure: {source}");
    assert_eq!(
        error.to_string(),
        format!(
            "External error: Failed to show the committed UPDATE of dataset '{name}' to queries: {source}. The UPDATE committed, so do not run it again. The dataset reloads before it serves queries again. Report this at https://github.com/spiceai/spiceai/issues"
        ),
        "the error text"
    );
    let retry = increment_first_ten(&placed)
        .await
        .expect_err("the table refuses the statement run again until it reloads")
        .to_string();
    assert!(
        retry.contains(&format!(
            "Table '{name}' may be in an inconsistent state: an earlier write could not confirm whether it committed"
        )),
        "the refusal: {retry}"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "the reloaded table holds the UPDATE applied once"
    );
}

/// A held UPDATE refused on each of its three attempts reports the write
/// conflict and changes nothing: no fourth attempt runs, and the table keeps
/// every row as it was, serving without a reload and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_refused_three_times_reports_a_write_conflict() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_exhausted").await;
    // Three rewrites of two files each need five files.
    for k in SEEDED_WRITES..SEEDED_WRITES + 2 {
        insert_batch(&placed.provider, rows(k * ROWS_PER_WRITE, ROWS_PER_WRITE)).await;
    }
    let seeded = rows_in(0..(SEEDED_WRITES + 2) * ROWS_PER_WRITE);
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "precondition: the seed"
    );
    let protected_before = protected_snapshot_ids(&placed.provider);
    let fourth_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            rewrite_two_files_beside(&placed),
            rewrite_two_files_beside(&placed),
            note_attempt(&fourth_attempt),
        ],
    );
    let update = update_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let error = update
        .expect_err("the UPDATE refused three times fails")
        .to_string();
    assert!(
        error.contains(
            "Transaction write conflict on table 'held_update_exhausted': the table changed since the transaction started; retry"
        ),
        "the write conflict: {error}"
    );
    assert!(
        !fourth_attempt.load(Ordering::SeqCst) && left.is_some_and(|left| left.len() == 1),
        "three attempts ran, and no fourth"
    );
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the refused attempts committed nothing, so the table serves without a reload");
    assert_eq!(
        protected_snapshot_ids(&placed.provider),
        protected_before,
        "no refused attempt left a snapshot served"
    );
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the UPDATE changed no row"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        seeded,
        "nothing of it is in the store"
    );
}

/// What each reader beside a held UPDATE saw, one entry per attempt: `None`
/// when it waited on the UPDATE instead of answering.
type ReadsBeside = Arc<parking_lot::Mutex<Vec<Option<Vec<(i64, i64)>>>>>;

/// Work for an attempt of a held UPDATE of `placed`: a reader in its own task
/// scans the table while the attempt's legs are done and its held change is
/// not yet handed over, and records what it saw.
fn read_beside(placed: &Placed, seen: &ReadsBeside) -> futures::future::BoxFuture<'static, ()> {
    let table = placed.provider.clone_for_write();
    let seen = Arc::clone(seen);
    Box::pin(async move {
        // `None`: the reader waited on the UPDATE instead of answering.
        let rows = tokio::time::timeout(
            Duration::from_secs(20),
            tokio::spawn(async move { sorted_rows(&table).await }),
        )
        .await
        .ok()
        .map(|joined| joined.expect("the reader task"));
        seen.lock().push(rows);
    })
}

/// A reader beside a held UPDATE of a keyed keep-first table whose rows are in
/// files sees the table as it was before the UPDATE while the UPDATE's legs
/// are done and its held change is not yet committed, on a refused attempt
/// and on the attempt that applies, and the table after it once it returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_beside_a_held_update_sees_the_table_before_it_until_it_commits() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_read_beside").await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let reader_then_rewrite = {
        let read = read_beside(&placed, &seen);
        let rewrite = rewrite_two_files_beside(&placed);
        Box::pin(async move {
            read.await;
            rewrite.await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![reader_then_rewrite, read_beside(&placed, &seen)],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let counts = update.expect("the UPDATE applies on its second attempt");
    // What the readers saw first: a leg visible before the held commit shows
    // here, whatever it does to the UPDATE's own result.
    let before = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    let seen = seen.lock().clone();
    assert_eq!(seen.len(), 2, "a reader ran beside each attempt");
    for (attempt, rows) in seen.iter().enumerate() {
        let rows = rows
            .as_ref()
            .unwrap_or_else(|| panic!("attempt {}: the reader answered", attempt + 1));
        assert_eq!(
            rows.len(),
            before.len(),
            "attempt {}: the reader saw {} rows, not {}",
            attempt + 1,
            rows.len(),
            before.len()
        );
        assert_eq!(
            rows,
            &before,
            "attempt {}: the table before the UPDATE",
            attempt + 1
        );
    }
    assert!(
        left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    let mut after: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    after.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    after.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        after,
        "the table after it"
    );
}

/// The protected snapshots a scan of `table` is served, by id.
fn protected_snapshot_ids(table: &CayenneTableProvider) -> Vec<String> {
    let mut ids: Vec<String> = table.protected_snapshots.load().keys().cloned().collect();
    ids.sort_unstable();
    ids
}

/// Work for an attempt of a held UPDATE of `placed` that records the protected
/// snapshots a scan is served once the attempt's legs are done.
fn note_protected(
    placed: &Placed,
    seen: &Arc<parking_lot::Mutex<Vec<Vec<String>>>>,
) -> futures::future::BoxFuture<'static, ()> {
    let table = placed.provider.clone_for_write();
    let seen = Arc::clone(seen);
    Box::pin(async move { seen.lock().push(protected_snapshot_ids(&table)) })
}

/// A held UPDATE whose rows go to a snapshot of their own publishes none of it
/// before its held change commits: once its legs are done, a scan is served the
/// protected snapshots it was served before the UPDATE, on the attempt a
/// compaction refuses and on the attempt that applies, and the refused
/// attempt's snapshot is never served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_refused_once_publishes_no_snapshot_before_its_commit() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_unpublished_snapshot").await;
    let before = protected_snapshot_ids(&placed.provider);
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let noted_then_rewrite = {
        let note = note_protected(&placed, &seen);
        let rewrite = rewrite_two_files_beside(&placed);
        Box::pin(async move {
            note.await;
            rewrite.await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![noted_then_rewrite, note_protected(&placed, &seen)],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    update.expect("the UPDATE applies on its second attempt");
    assert!(
        left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(
        *seen.lock(),
        vec![before.clone(), before.clone()],
        "each attempt's legs are done and no snapshot of theirs is served"
    );
    let after = protected_snapshot_ids(&placed.provider);
    let added: Vec<&String> = after.iter().filter(|id| !before.contains(id)).collect();
    assert_eq!(
        added.len(),
        1,
        "the applied attempt's snapshot, and only it, is served after it: {added:?}"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "the UPDATE applied once"
    );
}

/// A held UPDATE whose rows go to a snapshot of their own, cancelled after its
/// legs ran and before its held change is handed over, leaves no snapshot of
/// its legs served: the table serves the protected snapshots and rows it had
/// before the UPDATE without a reload and in the store, and the next UPDATE
/// applies once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_cancelled_before_its_hand_over_publishes_no_snapshot() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = Placed::seeded("held_update_cancel_unpublished").await;
    let seeded = rows_in(0..SEEDED_WRITES * ROWS_PER_WRITE);
    let before = protected_snapshot_ids(&placed.provider);
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let stall = {
        let note = note_protected(&placed, &seen);
        Box::pin(async move {
            note.await;
            let _ = reached_tx.send(());
            futures::future::pending::<()>().await;
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![stall]);
    let update = tokio::spawn({
        let table = placed.provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = table
                .update(
                    &ctx.state(),
                    vec![(
                        "v".to_string(),
                        datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
                    )],
                    vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
                )
                .await?;
            collect(plan, ctx.task_ctx()).await
        }
    });
    tokio::time::timeout(Duration::from_secs(30), reached_rx)
        .await
        .expect("the UPDATE's legs run")
        .expect("the stall signals before it waits");
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE was cancelled")
            .is_cancelled(),
        "the UPDATE ended by its cancellation"
    );
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    assert_eq!(
        *seen.lock(),
        vec![before.clone()],
        "the legs were done and no snapshot of theirs was served"
    );
    assert_eq!(
        protected_snapshot_ids(&placed.provider),
        before,
        "the cancelled UPDATE left no snapshot served"
    );
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the cancelled UPDATE handed nothing over, so the table serves without a reload");
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the cancelled UPDATE changed no row"
    );
    // The store as a new process opens it, which takes the table over: the
    // next UPDATE runs there.
    let reopened = placed.reopen().await;
    assert_eq!(
        sorted_rows(&reopened).await,
        seeded,
        "nothing of the cancelled UPDATE is in the store"
    );
    let before_next = protected_snapshot_ids(&reopened);
    let ctx = SessionContext::new();
    let plan = reopened
        .update(
            &ctx.state(),
            vec![(
                "v".to_string(),
                datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
            )],
            vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
        )
        .await
        .expect("plan the next UPDATE");
    let counts = collect(plan, ctx.task_ctx())
        .await
        .expect("the next UPDATE runs");
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    let added: Vec<String> = protected_snapshot_ids(&reopened)
        .into_iter()
        .filter(|id| !before_next.contains(id))
        .collect();
    assert_eq!(
        added.len(),
        1,
        "premise: an UPDATE's new rows go to a snapshot of their own on this table: {added:?}"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..SEEDED_WRITES * ROWS_PER_WRITE));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&reopened).await,
        expected,
        "the next UPDATE applied once"
    );
}

/// What a scan would have been told when a held UPDATE released its scan
/// fences: `Ok` when it would have been served.
type SeenAtRelease = Arc<parking_lot::Mutex<Option<std::result::Result<(), String>>>>;

/// A held UPDATE cancelled while the head write of its handed-over change is
/// unanswered marks the table's outcome unknown before it releases the scan
/// fences: the first scan the release lets through is refused until the
/// dataset reloads, never served the table without the mark. The check runs
/// at the release itself ([`crate::provider::update_exec::ON_HELD_FENCES_RELEASE`]),
/// as the scan's own outcome check does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_held_update_marks_its_outcome_before_it_releases_the_scan_fences() {
    use crate::provider::update_exec::{BEFORE_HELD_COMMIT, ON_HELD_FENCES_RELEASE};
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "held_update_cancel_mark",
        Shape::default(),
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    // Armed after the legs ran and before the change is handed over: the next
    // head write is the held change's.
    let arm = {
        let faults = Arc::clone(&faults);
        Box::pin(async move {
            faults.arm(
                Op::Cas,
                |path: &ObjectStorePath| path.as_ref().ends_with("/head"),
                Fault::Hold,
            );
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![arm]);
    // What a scan would be told at the moment the fences are released.
    let at_release: SeenAtRelease = Arc::default();
    {
        let table = placed.provider.clone_for_write();
        let at_release = Arc::clone(&at_release);
        ON_HELD_FENCES_RELEASE.lock().insert(
            placed.name.to_string(),
            Box::new(move || {
                *at_release.lock() = Some(
                    table
                        .ensure_publication_outcome_known()
                        .map_err(|error| error.to_string()),
                );
            }),
        );
    }
    let update = tokio::spawn({
        let table = placed.provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = table
                .update(
                    &ctx.state(),
                    vec![(
                        "v".to_string(),
                        datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
                    )],
                    vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
                )
                .await?;
            collect(plan, ctx.task_ctx()).await
        }
    });
    tokio::time::timeout(Duration::from_secs(30), faults.wait_held(None))
        .await
        .expect("the UPDATE hands its change over and its head write is held");
    assert!(
        at_release.lock().is_none(),
        "precondition: the UPDATE holds the scan fences while its head write is unanswered"
    );
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE was cancelled")
            .is_cancelled(),
        "the UPDATE ended by its cancellation"
    );
    faults.clear_rules();
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    ON_HELD_FENCES_RELEASE.lock().remove(placed.name);
    let seen = at_release
        .lock()
        .take()
        .expect("the cancelled UPDATE released its fences");
    let error = seen.expect_err(
        "a scan let through by the release is refused: the outcome was marked before the fences let it in",
    );
    assert!(
        error.contains("writes and queries are refused"),
        "the refusal names the reload: {error}"
    );
    assert!(
        placed.provider.ensure_publication_outcome_known().is_err(),
        "the table keeps refusing until its dataset reloads"
    );
}

/// Rows in each append to [`seeded_inline_in_two_files`] that is too large
/// to stay inline, so it writes a file.
const FILE_SIZED_WRITE: i64 = 1_100;

/// The ids of [`seeded_inline_in_two_files`]: `0..INLINE_TABLE_ROWS`.
const INLINE_TABLE_ROWS: i64 = SEEDED_WRITES * ROWS_PER_WRITE + 2 * FILE_SIZED_WRITE;

/// A [`Placed`] table that keeps small writes inline, with two appends too
/// large to stay inline after its seed, so its current snapshot names two
/// files for a rewrite beside a held UPDATE, and the UPDATE's own rows are
/// the only ones inline. Holds ids `0..INLINE_TABLE_ROWS`.
async fn seeded_inline_in_two_files(name: &'static str) -> Placed {
    let placed = Placed::seeded_with(
        name,
        Shape {
            inline: true,
            ..Shape::default()
        },
    )
    .await;
    assert!(
        usize::try_from(FILE_SIZED_WRITE).expect("a row count")
            > crate::metadata::DEFAULT_INLINE_MAX_ROWS,
        "precondition: each later append is too large to stay inline"
    );
    let base = SEEDED_WRITES * ROWS_PER_WRITE;
    for k in 0..2 {
        insert_batch(
            &placed.provider,
            rows(base + k * FILE_SIZED_WRITE, FILE_SIZED_WRITE),
        )
        .await;
    }
    let files = placed
        .provider
        .list_snapshot_files_with_sizes(&placed.provider.get_current_snapshot_id())
        .await
        .expect("list the current files");
    assert!(
        files.len() >= 2,
        "precondition: two files to rewrite, not {}",
        files.len()
    );
    assert_eq!(
        placed.provider.inlined_row_count.load(Ordering::Relaxed),
        0,
        "precondition: no row inline"
    );
    assert_eq!(
        sorted_rows(&placed.provider).await,
        rows_in(0..INLINE_TABLE_ROWS),
        "precondition: the seed"
    );
    placed
}

/// [`a_held_update_refused_once_applies_on_its_second_attempt`] on a table
/// that keeps the UPDATE's new rows inline: the refused attempt's inline
/// write leaves the table's outcome known, so the second attempt runs and
/// applies once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_with_inline_writes_refused_once_applies_on_its_second_attempt() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_inline_retried").await;
    let second_attempt = Arc::new(AtomicBool::new(false));
    BEFORE_HELD_COMMIT.lock().insert(
        placed.name.to_string(),
        vec![
            rewrite_two_files_beside(&placed),
            note_attempt(&second_attempt),
        ],
    );
    let update = increment_first_ten(&placed).await;
    let left = BEFORE_HELD_COMMIT.lock().remove(placed.name);
    let ran_second = second_attempt.load(Ordering::SeqCst);
    let counts = update.unwrap_or_else(|error| {
        panic!(
            "the UPDATE applies on its second attempt (second attempt ran: {ran_second}): {error}"
        )
    });
    assert!(
        ran_second && left.is_some_and(|left| left.is_empty()),
        "the first attempt was refused and a second one ran"
    );
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    assert_eq!(
        placed.provider.inlined_row_count.load(Ordering::Relaxed),
        10,
        "premise: the UPDATE's new rows went inline"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..INLINE_TABLE_ROWS));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A held UPDATE on a table that keeps its new rows inline, cancelled after
/// its legs ran and before its held change is handed over, committed nothing:
/// the table's outcome stays known, so it serves without a reload, keeps
/// every row as it was, and the next UPDATE applies once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_with_inline_writes_cancelled_before_its_hand_over_needs_no_reload() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let placed = seeded_inline_in_two_files("held_update_inline_cancel_early").await;
    let seeded = rows_in(0..INLINE_TABLE_ROWS);
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let stall = Box::pin(async move {
        let _ = reached_tx.send(());
        futures::future::pending::<()>().await;
    }) as futures::future::BoxFuture<'static, ()>;
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![stall]);
    let update = tokio::spawn({
        let table = placed.provider.clone_for_write();
        async move {
            let ctx = SessionContext::new();
            let plan = table
                .update(
                    &ctx.state(),
                    vec![(
                        "v".to_string(),
                        datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
                    )],
                    vec![datafusion::prelude::col("id").lt(datafusion::prelude::lit(10_i64))],
                )
                .await?;
            collect(plan, ctx.task_ctx()).await
        }
    });
    tokio::time::timeout(Duration::from_secs(30), reached_rx)
        .await
        .expect("the UPDATE's legs run")
        .expect("the stall signals before it waits");
    update.abort();
    assert!(
        update
            .await
            .expect_err("the UPDATE was cancelled")
            .is_cancelled(),
        "the UPDATE ended by its cancellation"
    );
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    placed
        .provider
        .ensure_publication_outcome_known()
        .expect("the cancelled UPDATE handed nothing over, so the table serves without a reload");
    assert_eq!(
        sorted_rows(&placed.provider).await,
        seeded,
        "the cancelled UPDATE changed no row"
    );
    let counts = increment_first_ten(&placed)
        .await
        .expect("the next UPDATE runs without a reload");
    assert_eq!(reported_counts(&counts), vec![10], "the rows it matched");
    assert_eq!(
        placed.provider.inlined_row_count.load(Ordering::Relaxed),
        10,
        "premise: an UPDATE's new rows go inline on this table"
    );
    let mut expected: Vec<(i64, i64)> = (0..10).map(|id| (id, id * 10 + 1)).collect();
    expected.extend(rows_in(10..INLINE_TABLE_ROWS));
    expected.sort_unstable();
    assert_eq!(
        sorted_rows(&placed.provider).await,
        expected,
        "only the next UPDATE applied"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A keyed table's pass run inside a caller's deferred scope lets only its own
/// record join a commit. The caller's change, buffered before the pass's record,
/// is still what an acknowledgement outside the scope waits for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_pass_in_a_deferred_scope_leaves_the_scopes_change_awaited() {
    let placed = picks_two("keyed_commit_nested").await;
    let provider = &placed.provider;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let writer = provider.clone_for_write();
    *provider.test_in_place_before_buffer_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            // Run by the pass, so inside the caller's scope.
            writer
                .catalog
                .increment_sequence_number(writer.table_id())
                .await
                .expect("buffer the scope's change");
            let _ = tx.send(last_commit(&writer).await);
        })
    }));
    // The work is spawned, so it acknowledges outside the caller's scope.
    let (committed, commits) = crate::catalog::with_deferred_commits(pass_with_a_joining_record(
        provider,
        Duration::from_secs(5),
        |other| {
            Box::pin(async move {
                let before = rx.await.expect("the pass reached its commit");
                let buffered = last_commit(&other).await - before;
                other
                    .catalog
                    .commit_pending_for(other.table_id())
                    .await
                    .expect("acknowledge");
                (buffered, last_commit(&other).await - before)
            })
        },
    ))
    .await;
    assert!(committed);
    assert_eq!(
        commits,
        (0, 1),
        "(commits before the acknowledgement, commits once it returned)"
    );
}

/// Run `UPDATE <provider> SET v = v + 1` over every row, answering the counts it
/// reports or its error's text.
async fn increment_every_row(
    provider: &CayenneTableProvider,
) -> std::result::Result<Vec<u64>, String> {
    let ctx = SessionContext::new();
    let plan = provider
        .update(
            &ctx.state(),
            vec![(
                "v".to_string(),
                datafusion::prelude::col("v") + datafusion::prelude::lit(1_i64),
            )],
            Vec::new(),
        )
        .await
        .map_err(|error| error.to_string())?;
    collect(plan, ctx.task_ctx())
        .await
        .map(|batches| reported_counts(&batches))
        .map_err(|error| error.to_string())
}

/// A held UPDATE that runs while a keyed table's pass waits to join a commit
/// applies once: every row gains exactly 1, now and after a reopen, and the
/// table serves without a reload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_beside_a_keyed_pass_waiting_to_join_applies_once() {
    let placed = picks_two("held_update_beside_joining_pass").await;
    let provider = &placed.provider;
    let before = last_commit(provider).await;
    let (committed, update) = pass_with_a_joining_record(provider, JOINS_UNTIL_CARRIED, |writer| {
        Box::pin(async move { increment_every_row(&writer).await })
    })
    .await;
    assert!(committed, "the pass committed");
    assert_eq!(
        last_commit(provider).await - before,
        1,
        "one commit carried the pass and the UPDATE"
    );
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    assert_eq!(
        update,
        Ok(vec![u64::try_from(seeded).expect("fits")]),
        "the UPDATE matched every row"
    );
    let expected: Vec<(i64, i64)> = rows_in(0..seeded)
        .into_iter()
        .map(|(id, v)| (id, v + 1))
        .collect();
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(
        sorted_rows(provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A held UPDATE whose legs ran while a keyed table's pass waited to join a
/// commit applies once after that pass's own commit is known not to have
/// landed and its record is taken back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_applies_once_after_a_joining_pass_is_taken_back() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "held_update_after_pass_taken_back",
        Shape {
            picks_two: true,
            spills_records: true,
            ..Shape::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    let provider = &placed.provider;
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed's maintenance");
    *provider.test_in_place_commit_joins_for.lock() = Some(Duration::from_millis(500));

    let (pass_done_tx, pass_done_rx) = tokio::sync::watch::channel(false);
    let hold = {
        let faults = Arc::clone(&faults);
        let mut pass_done = pass_done_rx.clone();
        Box::pin(async move {
            for op in [Op::Create, Op::Put] {
                faults.fail_while(op, |path: &ObjectStorePath| {
                    path.as_ref().contains("/records/")
                });
            }
            tokio::time::timeout(Duration::from_secs(60), pass_done.wait_for(|done| *done))
                .await
                .expect("the pass ends")
                .expect("the pass reports its end");
            faults.clear_rules();
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![hold]);

    let writer = provider.clone_for_write();
    let update = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !native(&writer).test_joining(writer.table_id()).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the pass leaves its record to join");
        increment_every_row(&writer).await
    });
    let racer = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            drop(racer.admit_write().expect("a write beside the pass"));
        })
    }));
    let default_target = small_files_are_due(provider).await;
    let pass = provider.compact_current_snapshot_small_files().await;
    provider
        .context
        .set_compaction_picker(1_000, default_target);
    pass_done_tx
        .send(true)
        .expect("the UPDATE waits on the pass");
    let update = update.await.expect("the UPDATE task");
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    assert!(
        pass.is_err(),
        "precondition: the pass's commit did not land"
    );

    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let expected: Vec<(i64, i64)> = rows_in(0..seeded)
        .into_iter()
        .map(|(id, v)| (id, v + 1))
        .collect();
    assert_eq!(
        update,
        Ok(vec![u64::try_from(seeded).expect("fits")]),
        "the UPDATE matched every row"
    );
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(
        sorted_rows(provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A query that runs after a joining pass's record is taken back, while a held
/// UPDATE whose legs read that record waits to commit, reads the table as it
/// was before the UPDATE, without the files the pass deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_beside_a_held_update_after_a_joining_pass_is_taken_back_reads_the_seed() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "query_after_pass_taken_back",
        Shape {
            picks_two: true,
            spills_records: true,
            ..Shape::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    let provider = &placed.provider;
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed's maintenance");
    *provider.test_in_place_commit_joins_for.lock() = Some(Duration::from_millis(500));

    let (pass_done_tx, pass_done_rx) = tokio::sync::watch::channel(false);
    let seen_beside = Arc::new(ParkingMutex::new(None));
    let hold = {
        let faults = Arc::clone(&faults);
        let reader = provider.clone_for_write();
        let seen_beside = Arc::clone(&seen_beside);
        let mut pass_done = pass_done_rx.clone();
        Box::pin(async move {
            for op in [Op::Create, Op::Put] {
                faults.fail_while(op, |path: &ObjectStorePath| {
                    path.as_ref().contains("/records/")
                });
            }
            tokio::time::timeout(Duration::from_secs(60), pass_done.wait_for(|done| *done))
                .await
                .expect("the pass ends")
                .expect("the pass reports its end");
            faults.clear_rules();
            // Its own task, so the query runs outside the UPDATE's held change.
            let seen = tokio::spawn(async move { sorted_rows(&reader).await })
                .await
                .map_err(|error| error.to_string());
            *seen_beside.lock() = Some(seen);
        }) as futures::future::BoxFuture<'static, ()>
    };
    BEFORE_HELD_COMMIT
        .lock()
        .insert(placed.name.to_string(), vec![hold]);

    let writer = provider.clone_for_write();
    let update = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !native(&writer).test_joining(writer.table_id()).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the pass leaves its record to join");
        increment_every_row(&writer).await
    });
    let racer = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            drop(racer.admit_write().expect("a write beside the pass"));
        })
    }));
    let default_target = small_files_are_due(provider).await;
    let pass = provider.compact_current_snapshot_small_files().await;
    provider
        .context
        .set_compaction_picker(1_000, default_target);
    pass_done_tx
        .send(true)
        .expect("the UPDATE waits on the pass");
    let update = update.await.expect("the UPDATE task");
    BEFORE_HELD_COMMIT.lock().remove(placed.name);
    assert!(
        pass.is_err(),
        "precondition: the pass's commit did not land"
    );

    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let expected: Vec<(i64, i64)> = rows_in(0..seeded)
        .into_iter()
        .map(|(id, v)| (id, v + 1))
        .collect();
    assert_eq!(
        seen_beside.lock().take(),
        Some(Ok(rows_in(0..seeded))),
        "the query beside the UPDATE reads the seed"
    );
    assert_eq!(
        update,
        Ok(vec![u64::try_from(seeded).expect("fits")]),
        "the UPDATE matched every row"
    );
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(
        sorted_rows(provider).await,
        expected,
        "the UPDATE applied once"
    );
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        expected,
        "and so it is in the store"
    );
}

/// A keyed table's pass whose own commit is known not to have landed, with no
/// write beside it, is taken back: the table reads its seed, now and after a
/// reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_pass_taken_back_alone_leaves_the_seed() {
    use object_store_sim::Op;
    use object_store_sim::fault::FaultStore;

    let faults = Arc::new(FaultStore::new(
        Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
    ));
    let placed = Placed::seeded_on(
        "pass_taken_back_alone",
        Shape {
            picks_two: true,
            spills_records: true,
            ..Shape::default()
        },
        Arc::clone(&faults) as Arc<dyn ObjectStore>,
    )
    .await;
    let provider = &placed.provider;
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the seed's maintenance");
    *provider.test_in_place_commit_joins_for.lock() = Some(Duration::from_millis(500));
    let racer = provider.clone_for_write();
    let arm = Arc::clone(&faults);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            drop(racer.admit_write().expect("a write beside the pass"));
            for op in [Op::Create, Op::Put] {
                arm.fail_while(op, |path: &ObjectStorePath| {
                    path.as_ref().contains("/records/")
                });
            }
        })
    }));
    let default_target = small_files_are_due(provider).await;
    let pass = provider.compact_current_snapshot_small_files().await;
    provider
        .context
        .set_compaction_picker(1_000, default_target);
    faults.clear_rules();
    assert!(
        pass.is_err(),
        "precondition: the pass's commit did not land"
    );
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    assert!(
        provider.ensure_publication_outcome_known().is_ok(),
        "the table serves without a reload"
    );
    assert_eq!(sorted_rows(provider).await, rows_in(0..seeded), "the seed");
    assert_eq!(
        sorted_rows(&placed.reopen().await).await,
        rows_in(0..seeded),
        "and so it is in the store"
    );
}
