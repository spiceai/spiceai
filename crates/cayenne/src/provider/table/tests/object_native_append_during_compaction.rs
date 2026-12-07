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
//! `deletion_mode: key` table the subset and the full rewrite replace the
//! current snapshot without holding writers off, so one can commit while such
//! an append is still writing (regression tests for #16957). Compaction must not
//! wait for appends, nor appends for compaction: in these tests a write starts while each rewrite encodes and is
//! still in flight when the rewrite commits; the rewrite commits, then the write
//! commits into the snapshot the rewrite published, and every row is there, now
//! and after the table is reopened from the store.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use crate::provider::uncommitted_files::FinalKeyTarget;
use arrow::array::Int64Array;
use datafusion::execution::TaskContext;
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
    /// The local directory of the table's datalake tier, if it has one.
    _datalake: Option<tempfile::TempDir>,
}

/// What a [`Placed`] table has besides what [`Placed::seeded`] gives it.
#[derive(Clone, Copy, Debug, Default)]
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
}

impl Placed {
    async fn seeded(name: &'static str) -> Self {
        Self::seeded_with(name, Shape::default()).await
    }

    /// As [`Self::seeded`], with `shape`.
    async fn seeded_with(name: &'static str, shape: Shape) -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Self::open_catalog(&bucket).await;
        catalog.init().await.expect("init the catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let ctx = SessionContext::new();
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
        Self {
            name,
            bucket,
            data_url,
            provider,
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
                .rewrite_current_snapshot_small_file_subset(&candidate, &files, &source, generation)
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

/// Runs `rewrite` with an `INSERT` of [`racing_rows`] started from its
/// pre-commit hook, so after the encode, and still writing when the rewrite
/// commits. Requires that the rewrite commits without waiting for the
/// `INSERT`, that the `INSERT` then commits, and that every row is there, now
/// and after a reopen.
async fn rewrite_with_an_insert_in_flight(
    placed: &Placed,
    rewrite: futures::future::BoxFuture<'static, Result<bool>>,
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
    assert_ne!(
        provider.get_current_snapshot_id(),
        source,
        "precondition: the rewrite replaced the snapshot the INSERT started against"
    );

    release.send(()).expect("the INSERT is still reading");
    insert
        .await
        .expect("the INSERT task ran")
        .expect("the INSERT commits into the snapshot the rewrite published");
    assert_eq!(count_and_sum(provider).await, every_row(), "every row");
    assert_eq!(
        count_and_sum(&placed.reopen().await).await,
        every_row(),
        "every row after a reopen"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_commits_into_the_snapshot_a_subset_rewrite_published_while_it_wrote() {
    let placed = Placed::seeded("subset_vs_held_insert").await;
    let rewrite = placed.subset_rewrite().await;
    rewrite_with_an_insert_in_flight(&placed, rewrite).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_commits_into_the_snapshot_a_full_rewrite_published_while_it_wrote() {
    let placed = Placed::seeded("full_vs_held_insert").await;
    rewrite_with_an_insert_in_flight(&placed, placed.full_rewrite()).await;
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
    assert_ne!(
        provider.get_current_snapshot_id(),
        source,
        "precondition: the rewrite replaced the snapshot the append started against"
    );
    write
        .finish()
        .await
        .expect("the append publishes into the snapshot the rewrite published");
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
            &source,
            "replaced",
            StagingWalTargetKind::CurrentSnapshot,
        )
        .await;
    let pinned_outcome = provider
        .commit_final_key_write(
            "_staging/pinned",
            &source,
            "replaced",
            StagingWalTargetKind::CurrentSnapshot,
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
/// provider opened over the first's pins, as a reload's replacement is,
/// serves the rewrite's snapshot. Its own rewrite of that snapshot must not
/// leave the `INSERT`'s rows out of the table: either the rewrite waits for
/// the `INSERT` and declines, or the `INSERT`'s commit lands where the table's
/// readers see it, once the replacement reloads from the catalog and after a
/// reopen from the store. The replacement shares the first provider's
/// catalog, as the accelerator's replacement does. Its rewrite is the full
/// rewrite here, and a subset of the snapshot's files below; each checks
/// pinned writes at its own commit.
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
    assert_ne!(
        rewritten, source,
        "premise: the rewrite replaced the snapshot"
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
    let ctx = SessionContext::new();
    let replacement = Placed::builder(&placed.bucket, &placed.data_url, catalog, &ctx)
        .with_snapshot_dir_pins(provider.snapshot_dir_pins())
        .open(placed.name)
        .await
        .expect("open the replacement over the pins");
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
            replacement
                .rewrite_current_snapshot_small_file_subset(
                    &candidate, &files, &rewritten, generation,
                )
                .await
        }
    }
    .expect("the replacement's rewrite runs");
    release.send(()).expect("the INSERT is still reading");
    let inserted = insert.await.expect("the INSERT task ran");
    // The replacement lists its snapshot's files in memory, so a commit
    // another provider makes after it opened shows once it reloads.
    let rows_before_reload = count_and_sum(&replacement).await;
    replacement
        .refresh(&replacement)
        .await
        .expect("reload the replacement from the catalog");
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (
            quiesced_with_the_insert_open,
            replacement_serves_the_rewrite,
            files.len()
        ),
        (true, true, 3),
        "premise: (the first provider quiesces while its INSERT is open, the replacement \
         serves the rewrite's snapshot, which holds three files)"
    );
    // On the shared catalog the INSERT commits, once the replacement left its
    // snapshot alone; a replacement on a catalog of its own took the dataset's
    // log over, which fences the first provider's commit. Either way every row
    // acknowledged is there: the seeded rows, and the INSERT's once it commits.
    let committed = inserted.is_ok();
    let fenced = inserted.as_ref().is_err_and(|error| {
        error
            .to_string()
            .contains("is now written by another instance")
    });
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let racing = seeded.end..seeded.end + ROWS_PER_WRITE;
    let expected = if committed {
        rows_with_ids(&[seeded, racing, later_write])
    } else {
        rows_with_ids(&[seeded, later_write])
    };
    assert_eq!(
        (
            replacement_compacted,
            committed,
            fenced,
            rows_now.len(),
            rows_after_reopen.len()
        ),
        (
            false,
            shared_catalog,
            !shared_catalog,
            expected.len(),
            expected.len()
        ),
        "(the {rewrite:?} rewrite of the replacement committed under the open INSERT, the \
         INSERT committed, its commit was fenced, rows once the replacement reloads, rows after \
         a reopen; (count, sum) the replacement served before it reloaded: \
         {rows_before_reload:?}): {inserted:?}"
    );
    // Each acknowledged row once, by its key and value: a count alone would
    // not see a lost row beside a duplicated one.
    assert_eq!(
        rows_now, expected,
        "the rows the replacement serves once it reloads"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// An `INSERT` on one provider writes into the snapshot that provider serves.
/// A provider opened over the first's pins on the same catalog, as a reload's
/// replacement is, overwrites the table while the `INSERT` still writes, which
/// replaces that snapshot in the catalog. Committed into the replaced snapshot,
/// the `INSERT` would name its files where no reader of the catalog looks, so
/// it must fail as a retryable write conflict rather than return success with
/// its rows missing. The table then holds the overwrite's rows alone, once the
/// replacement reloads and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_into_the_snapshot_a_replacement_overwrote_conflicts() {
    let placed = Placed::seeded("replacement_overwrite_vs_open_insert").await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let (release, insert) = start_held_insert(provider, racing_rows(), &source).await;
    let quiesced_with_the_insert_open =
        tokio::time::timeout(Duration::from_secs(5), provider.quiesce())
            .await
            .is_ok();
    let ctx = SessionContext::new();
    let replacement = Placed::builder(
        &placed.bucket,
        &placed.data_url,
        Arc::clone(&provider.catalog),
        &ctx,
    )
    .with_snapshot_dir_pins(provider.snapshot_dir_pins())
    .open(placed.name)
    .await
    .expect("open the replacement over the pins");
    let overwrite = 1_000..1_050;
    let overwrite_ended = tokio::time::timeout(Duration::from_secs(30), async {
        let input = MemorySourceConfig::try_new_exec(
            &[vec![rows(overwrite.start, overwrite.end - overwrite.start)]],
            schema(),
            None,
        )
        .expect("the overwrite's source");
        let plan = replacement
            .insert_into(&ctx.state(), input, InsertOp::Overwrite)
            .await
            .expect("the overwrite's plan");
        collect(plan, ctx.task_ctx()).await
    })
    .await;
    let replaced = replacement.get_current_snapshot_id() != source;
    release.send(()).expect("the INSERT is still reading");
    let inserted = insert.await.expect("the INSERT task ran");
    replacement
        .refresh(&replacement)
        .await
        .expect("reload the replacement from the catalog");
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (
            quiesced_with_the_insert_open,
            matches!(overwrite_ended, Ok(Ok(_))),
            replaced
        ),
        (true, true, true),
        "premise: (the first provider quiesces while its INSERT is open, the replacement's \
         overwrite commits while it writes, and replaces the snapshot): {overwrite_ended:?}"
    );
    let conflicted = inserted.as_ref().is_err_and(|error| {
        error
            .to_string()
            .contains("Transaction write conflict on table")
    });
    assert_eq!(
        (inserted.is_ok(), conflicted),
        (false, true),
        "(the INSERT committed, it failed as a write conflict): {inserted:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected = rows_with_ids(&[overwrite]);
    assert_eq!(
        rows_now, expected,
        "the rows the replacement serves once it reloads"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// An `INSERT` on one provider writes into the snapshot that provider serves.
/// A provider opened over the first's pins on the same catalog, as a reload's
/// replacement is, rewrites that snapshot, and the `INSERT` commits into it
/// after the rewrite read the snapshot's files and before the rewrite reaches
/// its commit point. Published over the snapshot, the rewrite would leave the
/// `INSERT`'s acknowledged rows in a snapshot no reader scans, so every
/// acknowledged row must stay, once the replacement reloads and after a
/// reopen. The rewrite is the full rewrite here, and a subset of the
/// snapshot's files below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacements_rewrite_keeps_the_rows_of_an_insert_committed_after_it_read_the_snapshot() {
    replacement_rewrite_with_an_insert_committed_meanwhile(
        "replacement_rewrite_vs_insert_committed_meanwhile",
        ReplacementPass::Rewrite(ReplacementRewrite::Full),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacements_subset_rewrite_keeps_the_rows_of_an_insert_committed_after_it_read_the_snapshot()
 {
    replacement_rewrite_with_an_insert_committed_meanwhile(
        "replacement_subset_vs_insert_committed_meanwhile",
        ReplacementPass::Rewrite(ReplacementRewrite::Subset),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacements_move_to_the_datalake_keeps_the_rows_of_an_insert_committed_after_it_read_the_snapshot()
 {
    replacement_rewrite_with_an_insert_committed_meanwhile(
        "replacement_datalake_vs_insert_committed_meanwhile",
        ReplacementPass::Datalake,
    )
    .await;
}

async fn replacement_rewrite_with_an_insert_committed_meanwhile(
    name: &'static str,
    rewrite: ReplacementPass,
) {
    let placed = Placed::seeded_with(
        name,
        Shape {
            datalake: matches!(rewrite, ReplacementPass::Datalake),
            ..Shape::default()
        },
    )
    .await;
    let provider = &placed.provider;
    let source = provider.get_current_snapshot_id();
    let (release, insert) = start_held_insert(provider, racing_rows(), &source).await;
    let quiesced_with_the_insert_open =
        tokio::time::timeout(Duration::from_secs(5), provider.quiesce())
            .await
            .is_ok();
    let ctx = SessionContext::new();
    let replacement = Placed::builder(
        &placed.bucket,
        &placed.data_url,
        Arc::clone(&provider.catalog),
        &ctx,
    )
    .with_snapshot_dir_pins(provider.snapshot_dir_pins())
    .open(placed.name)
    .await
    .expect("open the replacement over the pins");
    let files = replacement
        .list_snapshot_files_with_sizes(&source)
        .await
        .expect("list the seeded snapshot");

    // The INSERT finishes from the rewrite's pre-commit hook: after the rewrite
    // read and encoded the snapshot's files, before its commit-point checks.
    let held = Arc::new(ParkingMutex::new(Some((release, insert))));
    let inserted: Arc<ParkingMutex<Option<datafusion::error::Result<Vec<RecordBatch>>>>> =
        Arc::new(ParkingMutex::new(None));
    {
        let (held, inserted) = (Arc::clone(&held), Arc::clone(&inserted));
        *replacement.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let (release, insert) = held.lock().take().expect("the INSERT is held once");
                release.send(()).expect("the INSERT is still reading");
                let result = insert.await.expect("the INSERT task ran");
                *inserted.lock() = Some(result);
            })
        }));
    }
    let replacement_compacted = match rewrite {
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
            replacement
                .rewrite_current_snapshot_small_file_subset(&candidate, &files, &source, generation)
                .await
        }
        ReplacementPass::Datalake => replacement.promote_warm_to_cold().await,
    }
    .expect("the replacement's rewrite runs");
    let inserted = inserted
        .lock()
        .take()
        .expect("the rewrite ran its pre-commit hook");
    let rows_before_reload = sorted_rows(&replacement).await;
    let count_before_reload = count_star(&replacement).await;
    replacement
        .refresh(&replacement)
        .await
        .expect("reload the replacement from the catalog");
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (quiesced_with_the_insert_open, files.len(), inserted.is_ok()),
        (true, 3, true),
        "premise: (the first provider quiesces while its INSERT is open, the replacement \
         reads three files, the INSERT commits into the snapshot it began in, which is \
         still current): {inserted:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let racing = seeded.end..seeded.end + ROWS_PER_WRITE;
    let expected = rows_with_ids(&[seeded, racing]);
    assert_eq!(
        (
            replacement_compacted,
            rows_before_reload.len(),
            count_before_reload,
            rows_now.len(),
            rows_after_reopen.len()
        ),
        (
            false,
            expected.len(),
            i64::try_from(expected.len()).expect("fits"),
            expected.len(),
            expected.len()
        ),
        "(the {rewrite:?} rewrite committed over the INSERT's files, rows the replacement serves \
         once its rewrite is refused, its count(*) then, rows once it reloads, rows after a \
         reopen)"
    );
    assert_eq!(
        rows_before_reload, expected,
        "the rows the replacement serves once its rewrite is refused"
    );
    assert_eq!(
        rows_now, expected,
        "the rows the replacement serves once it reloads"
    );
    assert_eq!(rows_after_reopen, expected, "the rows after a reopen");
}

/// What another provider's `INSERT` commits as while a replacement moves the
/// table to the datalake.
#[derive(Clone, Copy, Debug)]
enum LateWrite {
    /// A resolved append (the table upserts on its key): a protected snapshot
    /// of its own.
    ResolvedAppend,
    /// Rows small enough to keep inline.
    Inline,
}

/// An `INSERT` on one provider commits while a provider opened over the
/// first's pins on the same catalog, as a reload's replacement is, moves the
/// table to the datalake: after the move read the table and before its commit
/// point. The `INSERT` commits as state the move clears besides the warm
/// snapshot's files, a protected snapshot here and inline rows below. Every
/// acknowledged row must stay, once the replacement reloads and after a
/// reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacements_move_to_the_datalake_keeps_a_resolved_append_committed_meanwhile() {
    replacement_datalake_move_with_a_late_write(
        "replacement_datalake_vs_resolved_append",
        LateWrite::ResolvedAppend,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replacements_move_to_the_datalake_keeps_inline_rows_committed_meanwhile() {
    replacement_datalake_move_with_a_late_write(
        "replacement_datalake_vs_inline_rows",
        LateWrite::Inline,
    )
    .await;
}

async fn replacement_datalake_move_with_a_late_write(name: &'static str, late: LateWrite) {
    let placed = Placed::seeded_with(
        name,
        Shape {
            datalake: true,
            upsert: matches!(late, LateWrite::ResolvedAppend),
            inline: matches!(late, LateWrite::Inline),
        },
    )
    .await;
    let provider = &placed.provider;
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
    let quiesced_with_the_insert_open =
        tokio::time::timeout(Duration::from_secs(5), provider.quiesce())
            .await
            .is_ok();
    let ctx = SessionContext::new();
    let replacement = Placed::builder(
        &placed.bucket,
        &placed.data_url,
        Arc::clone(&provider.catalog),
        &ctx,
    )
    .with_snapshot_dir_pins(provider.snapshot_dir_pins())
    .open(placed.name)
    .await
    .expect("open the replacement over the pins");

    // The INSERT finishes from the move's pre-commit hook: after the move read
    // the table and wrote its datalake files, before its commit.
    let held = Arc::new(ParkingMutex::new(Some((release, insert))));
    let inserted: Arc<ParkingMutex<Option<datafusion::error::Result<Vec<RecordBatch>>>>> =
        Arc::new(ParkingMutex::new(None));
    {
        let (held, inserted) = (Arc::clone(&held), Arc::clone(&inserted));
        *replacement.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                let (release, insert) = held.lock().take().expect("the INSERT is held once");
                release.send(()).expect("the INSERT is still reading");
                let result = insert.await.expect("the INSERT task ran");
                *inserted.lock() = Some(result);
            })
        }));
    }
    let moved = replacement
        .promote_warm_to_cold()
        .await
        .expect("the replacement's move runs");
    let inserted = inserted
        .lock()
        .take()
        .expect("the move ran its pre-commit hook");
    // Reloaded as a table that follows another instance's commits reloads:
    // `refresh` reads protected snapshots and the listing again, but not the
    // inline entries, which the inline-state reload reads.
    replacement
        .refresh(&replacement)
        .await
        .expect("reload the replacement from the catalog");
    replacement
        .reload_cached_statistics_and_inline_state()
        .await
        .expect("reload the replacement's inline entries from the catalog");
    let rows_now = sorted_rows(&replacement).await;
    replacement.quiesce().await;
    let rows_after_reopen = sorted_rows(&placed.reopen().await).await;
    assert_eq!(
        (quiesced_with_the_insert_open, inserted.is_ok()),
        (true, true),
        "premise: (the first provider quiesces while its INSERT is open, the INSERT commits): \
         {inserted:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let seeded = 0..SEEDED_WRITES * ROWS_PER_WRITE;
    let racing = seeded.end..seeded.end + ROWS_PER_WRITE;
    let expected = rows_with_ids(&[seeded, racing]);
    assert_eq!(
        (moved, rows_now.len(), rows_after_reopen.len()),
        (false, expected.len(), expected.len()),
        "({late:?}: the move committed over the INSERT's rows, rows once the replacement \
         reloads, rows after a reopen)"
    );
    assert_eq!(rows_now, expected, "the rows once the replacement reloads");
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
