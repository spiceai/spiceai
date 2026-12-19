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

//! When a keyless table in the object-native location owes a small-file pass:
//! the catalog's count of committed files by size decides, so a table opened
//! over a backlog merges it with no new write, and a snapshot a pass found
//! nothing to merge in is not listed again until its files change.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const ROWS_PER_WRITE: i64 = 3_000;
const SEEDED_WRITES: i64 = 4;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn rows(start: i64, n: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + n).collect();
    // Values that do not compress, so each append's file is larger than a pass
    // extends its pick by (see `Keyless::seeded`).
    let values: Vec<i64> = ids
        .iter()
        .map(|id| {
            #[expect(clippy::cast_sign_loss, reason = "ids are non-negative")]
            let mixed = (*id as u64)
                .wrapping_add(0x9E37_79B9_7F4A_7C15)
                .wrapping_mul(0xBF58_476D_1CE4_E5B9);
            #[expect(clippy::cast_possible_wrap, reason = "any bit pattern is a value")]
            let value = (mixed ^ (mixed >> 31)) as i64;
            value
        })
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch")
}

/// Every seeded id, once each, in order.
fn every_id() -> Vec<i64> {
    (0..SEEDED_WRITES * ROWS_PER_WRITE).collect()
}

/// A keyless table in the object-native location of an in-memory store, one
/// file per append, with a 1 MiB target: Small below 256 KiB, tiny below 16 KiB.
struct Keyless {
    name: &'static str,
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
    provider: CayenneTableProvider,
}

impl Keyless {
    /// Seeded with [`SEEDED_WRITES`] appends while the compaction lock was held,
    /// so no pass merged any of them. A pass merges two files: a pass extends its
    /// pick only by files under 16 KiB (`append_only_merge_set`), and each seeded
    /// file is larger.
    async fn seeded(name: &'static str) -> Self {
        let table = Self::create(name, 2, 2).await;
        let held = table.provider.hold_compaction().await;
        for k in 0..SEEDED_WRITES {
            insert_batch(&table.provider, rows(k * ROWS_PER_WRITE, ROWS_PER_WRITE)).await;
        }
        table.release(held).await;
        let files = live_files(&table.provider).await;
        assert_eq!(
            files.len(),
            usize::try_from(SEEDED_WRITES).expect("fits"),
            "precondition: one unmerged file per append"
        );
        let tiers = table.provider.context.compaction_picker_config().tiers;
        let extends_below = tiers.tiny_max_bytes();
        assert!(
            files
                .iter()
                .all(|(_, size)| *size >= extends_below && *size < tiers.small_max_bytes),
            "precondition: every seeded file is small but too large for a pass to extend its pick by ({files:?}, extends below {extends_below}, small below {})",
            tiers.small_max_bytes
        );
        table
    }

    async fn create(
        name: &'static str,
        compaction_trigger_files: usize,
        compaction_max_files_per_pick: usize,
    ) -> Self {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = Self::open_catalog(&bucket).await;
        catalog.init().await.expect("init the catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let ctx = SessionContext::new();
        let vortex_config = VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            compaction_trigger_files,
            compaction_max_files_per_pick,
            target_vortex_file_size_mb: 1,
            stream_publish_interval_ms: 0,
            ..VortexConfig::default()
        };
        let provider = Self::builder(&bucket, &data_url, Arc::new(catalog), &ctx)
            .create(CreateTableOptions {
                table_name: name.to_string(),
                schema: schema(),
                primary_key: Vec::new(),
                on_conflict: None,
                base_path: data_url.clone(),
                partition_column: None,
                vortex_config,
            })
            .await
            .expect("create the keyless table");
        assert!(
            provider.pk_deletion_strategy.is_position_based()
                && provider.data_in_object_native_location(),
            "precondition: a keyless table in the object-native location"
        );
        Self {
            name,
            bucket,
            data_url,
            provider,
        }
    }

    /// Runs the maintenance of the appends made while `held` held the
    /// compaction lock, whose passes declined on it, then releases the lock.
    async fn release(&self, held: tokio::sync::OwnedRwLockWriteGuard<()>) {
        let provider = &self.provider;
        provider
            .flush_pending_maintenance()
            .await
            .expect("the writes' maintenance runs while the lock is held");
        wait_until(
            || {
                provider.post_write_compaction_state.load(Ordering::Acquire)
                    == super::super::COALESCED_TASK_IDLE
            },
            "the post-write pass declined on the held lock and ended",
        )
        .await;
        drop(held);
        wait_until(
            || {
                !provider
                    .manifest_rebuild_retry_scheduled
                    .load(Ordering::Acquire)
            },
            "no manifest rebuild retry is pending to take the lock alone",
        )
        .await;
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
        self.reopen_in(&self.bucket).await
    }

    async fn reopen_in(&self, bucket: &Arc<dyn ObjectStore>) -> CayenneTableProvider {
        self.provider.quiesce().await;
        let catalog = Self::open_catalog(bucket).await;
        let ctx = SessionContext::new();
        Self::builder(bucket, &self.data_url, Arc::new(catalog), &ctx)
            .open(self.name)
            .await
            .expect("reopen the keyless table")
    }
}

/// A transient read failure during a two-file merge must reach the caller
/// without waiting for a writer or starting a four-file rewrite.
#[rstest::rstest]
#[case::idle("failed_subset_idle", false)]
#[case::writing("failed_subset_writing", true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_subset_returns_its_error_and_the_next_pass_can_retry(
    #[case] name: &'static str,
    #[case] writing: bool,
) {
    use super::super::maintenance_metrics::{
        CompactionKind, CompactionOutcome, recorded_compactions,
    };
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};

    let table = Keyless::seeded(name).await;
    let faults = Arc::new(FaultStore::new(Arc::clone(&table.bucket)));
    let bucket = Arc::clone(&faults) as Arc<dyn ObjectStore>;
    let provider = table.reopen_in(&bucket).await;
    // Drive each pass here, including the retry after the one-shot fault.
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    let before = provider.get_current_snapshot_id();
    let _ = recorded_compactions::take(name);
    *provider.test_subset_rewrite_pre_scan_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            faults.arm(
                Op::Get,
                |path| path.as_ref().ends_with(".vortex"),
                Fault::Fail,
            );
        })
    }));

    let writer = writing.then(|| provider.write_lock_arc().try_lock_owned().expect("writer"));
    let pass = tokio::time::timeout(
        Duration::from_secs(10),
        provider.compact_current_snapshot_small_files(),
    )
    .await;
    drop(writer);
    assert_eq!(
        recorded_compactions::take(name),
        [(CompactionKind::SubsetCurrent, CompactionOutcome::Failed)],
        "the failed subset must be the only attempt: {pass:?}"
    );
    let error = pass
        .expect("a failed subset does not wait for the writer lock")
        .expect_err("return the subset's read failure");
    assert!(
        error.to_string().contains("get failed before I/O"),
        "{error:?}"
    );
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::None
    );
    assert_eq!(provider.get_current_snapshot_id(), before);
    assert!(!provider.in_flight_scan_snapshot_ids().contains(&before));
    assert_eq!(sorted_ids(&provider).await, every_id());

    assert!(
        crate::provider::compaction::CompactionRunner::run_compaction_trigger(&provider)
            .await
            .expect("the next trigger can retry without a new write")
    );
    assert_eq!(
        recorded_compactions::take(name),
        [
            (CompactionKind::Bake, CompactionOutcome::DeclinedNotKeyMode),
            (CompactionKind::SubsetCurrent, CompactionOutcome::Committed),
        ]
    );
    assert_eq!(
        provider.last_small_file_compact_path(),
        LastSmallFileCompactPath::Subset
    );
    assert_eq!(
        live_files(&provider).await.len(),
        3,
        "only two of four files merged"
    );
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_IDLE, Ordering::Release);
    provider.quiesce().await;
    assert_eq!(sorted_ids(&table.reopen().await).await, every_id());
}

/// Polls `done` for up to 30 s.
async fn wait_until(done: impl Fn() -> bool, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn live_files(provider: &CayenneTableProvider) -> Vec<(String, u64)> {
    provider
        .list_snapshot_files_with_sizes(&provider.get_current_snapshot_id())
        .await
        .expect("list the current snapshot")
}

/// Every id the table returns, sorted, duplicates kept.
async fn sorted_ids(provider: &CayenneTableProvider) -> Vec<i64> {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone_for_write()))
        .expect("register");
    let batches = ctx
        .sql("SELECT id FROM t ORDER BY id")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an Int64 column")
                .values()
                .to_vec()
        })
        .collect()
}

/// A table reopened over small files nobody merged (a restart, or a takeover of
/// the dataset) merges them at its first compaction trigger, as the periodic
/// tick runs it, with no new write. The trigger reads the catalog's count of the
/// committed files by size, which the state read back from the store derives
/// again; only writes add the small-file credits it falls back to elsewhere, so
/// those would decline every trigger until the next write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_table_merges_the_small_files_it_found() {
    let table = Keyless::seeded("reopened_small_file_backlog").await;
    let seeded = live_files(&table.provider).await;
    let reopened = table.reopen().await;
    assert_eq!(
        reopened
            .new_files_since_last_compaction
            .load(Ordering::Acquire),
        0,
        "precondition: a reopened table starts with no small-file credits"
    );
    let cfg = reopened.context.compaction_picker_config();
    let counted = reopened
        .committed_compaction_eligible(&reopened.get_current_snapshot_id(), &cfg)
        .expect("the object-native catalog counts its committed files by size");
    assert_eq!(
        (counted.at_least, counted.at_most),
        (seeded.len(), seeded.len()),
        "the catalog read back from the store counts every seeded file"
    );

    let compacted =
        crate::provider::compaction::CompactionRunner::run_compaction_trigger(&reopened)
            .await
            .expect("the trigger");
    assert!(
        compacted,
        "the first trigger after the reopen must merge the backlog"
    );
    assert!(
        !reopened
            .small_files_found_at_open_counted
            .load(Ordering::Acquire),
        "the trigger read the catalog's count, not the credits a listing at open seeds"
    );
    // The first pass ran outside the write-driven task, as the periodic tick
    // runs it; the pass it asks for once it releases the lock, and the ones
    // that pass asks for, merge the rest with no write or tick.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let live = live_files(&reopened).await;
        if live.iter().all(|live| !seeded.contains(live)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for every seeded file to be merged: {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(sorted_ids(&reopened).await, every_id());
}

/// A pass that lists the current snapshot and finds nothing to merge stops the
/// triggers listing it until its files change: the catalog's count of committed
/// files does not change with a listing, so without the note every write and
/// tick would list the snapshot again. A commit gives the file set a new stamp,
/// and the next trigger lists it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_a_pass_found_nothing_to_merge_in_is_listed_again_once_its_files_change() {
    let table = Keyless::seeded("declined_until_files_change").await;

    // Merge the seeded files down to one small file. Passes stop owing one while
    // fewer than `trigger_files` files beyond the last pass's outputs are counted,
    // so this setup forgets those outputs before each pass.
    let deadline = Instant::now() + Duration::from_secs(30);
    while live_files(&table.provider).await.len() > 1 {
        assert!(
            Instant::now() < deadline,
            "the seeded files did not merge into one"
        );
        table
            .provider
            .small_files_owing_no_pass
            .store(0, Ordering::Release);
        let _ = table
            .provider
            .compact_current_snapshot_small_files()
            .await
            .expect("a pass");
        wait_until(
            || {
                table
                    .provider
                    .post_write_compaction_state
                    .load(Ordering::Acquire)
                    == super::super::COALESCED_TASK_IDLE
            },
            "every pass returned",
        )
        .await;
    }
    // The rest runs as an instance that opened the table here, which owes a pass
    // for every file the catalog counts.
    let provider = &table.reopen().await;
    let cfg = provider.context.compaction_picker_config();
    let settle = || async {
        wait_until(
            || {
                provider.post_write_compaction_state.load(Ordering::Acquire)
                    == super::super::COALESCED_TASK_IDLE
            },
            "every pass returned",
        )
        .await;
    };
    let merged = live_files(provider).await;
    assert!(
        merged[0].1 < cfg.tiers.small_max_bytes,
        "precondition: the merged file is small: {merged:?}"
    );

    // One mid-tier file beside it: two files a pass could merge, but no tier holds
    // two, so the pass the write runs finds nothing to merge.
    let mid_rows = 25_000;
    insert_batch(provider, rows(SEEDED_WRITES * ROWS_PER_WRITE, mid_rows)).await;
    settle().await;
    let live = live_files(provider).await;
    assert_eq!(live.len(), 2, "nothing merged: {live:?}");
    assert!(
        live.iter()
            .any(|(_, size)| *size >= cfg.tiers.small_max_bytes && *size < cfg.tiers.mid_max_bytes),
        "precondition: the new file is in the mid tier: {live:?}"
    );
    let counted = provider
        .committed_compaction_eligible(&provider.get_current_snapshot_id(), &cfg)
        .expect("counted");
    assert!(
        counted.at_least >= cfg.trigger_files,
        "precondition: the count alone would owe a pass: {counted:?}"
    );
    let found_nothing = provider
        .compact_current_snapshot_small_files()
        .await
        .expect("a pass");
    assert!(!found_nothing, "no tier holds two files");
    assert!(
        !provider.small_file_pass_owed(&cfg),
        "a snapshot whose files did not change since a pass found nothing to merge is not listed again"
    );
    // Adaptive tuning can raise the target file size with no write. At four
    // times the target both files are Small, so the same file set holds a merge,
    // and the decline no longer holds triggers off.
    let raised_target = crate::provider::compaction::CompactionPickerConfig {
        tiers: crate::provider::compaction::CompactionTiers::from_target_file_size_bytes(
            cfg.tiers.target_file_size * 4,
        ),
        ..cfg.clone()
    };
    assert!(
        live_files(provider)
            .await
            .iter()
            .all(|(_, size)| *size < raised_target.tiers.small_max_bytes),
        "precondition: both files are Small at the raised target"
    );
    assert!(
        provider.small_file_pass_owed(&raised_target),
        "a decline under other picker settings does not hold off a pass the current ones may take"
    );

    // A new small file changes the file set: the write's pass lists it again and
    // merges the two small files. It holds more than half the merged file's rows,
    // so the merge is worth rewriting that file.
    let small_start = SEEDED_WRITES * ROWS_PER_WRITE + mid_rows;
    let small_rows = 3 * ROWS_PER_WRITE;
    insert_batch(provider, rows(small_start, small_rows)).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        settle().await;
        let live = live_files(provider).await;
        if live.len() == 2 && !live.iter().any(|file| merged.contains(file)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the two small files did not merge after the new one landed: {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let expected: Vec<i64> = (0..small_start + small_rows).collect();
    assert_eq!(sorted_ids(provider).await, expected);
}

/// The files a pass wrote do not make the next pass due: only files it left
/// unmerged and files written after it count toward `trigger_files`, as the
/// credits writes add count them where the catalog keeps no count. Otherwise a
/// pass whose outputs stay below the mid tier's bound would be owed again with
/// every write and rewrite the same bytes back to back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_files_a_pass_wrote_do_not_make_the_next_pass_due() {
    let table = Keyless::seeded("outputs_owe_no_pass").await;
    let seeded = live_files(&table.provider).await;
    let provider = &table.reopen().await;
    let cfg = provider.context.compaction_picker_config();
    let settle = || async {
        wait_until(
            || {
                provider.post_write_compaction_state.load(Ordering::Acquire)
                    == super::super::COALESCED_TASK_IDLE
            },
            "every pass returned",
        )
        .await;
    };

    // Four seeded files, two merged per pass: the first pass leaves its output
    // and two unmerged files, which owe the second; the second leaves the first's
    // output unmerged beside its own, one file short of the trigger.
    assert!(
        crate::provider::compaction::CompactionRunner::run_compaction_trigger(provider)
            .await
            .expect("the trigger"),
        "the reopened table owes a pass for the files it found"
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        settle().await;
        let live = live_files(provider).await;
        if live.iter().all(|live| !seeded.contains(live)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for every seeded file to be merged: {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    settle().await;
    let outputs = live_files(provider).await;
    let counted = provider
        .committed_compaction_eligible(&provider.get_current_snapshot_id(), &cfg)
        .expect("the object-native catalog counts its committed files by size");
    assert_eq!(
        (
            outputs.len(),
            counted.at_most,
            provider.small_files_owing_no_pass.load(Ordering::Acquire),
            provider.small_file_pass_owed(&cfg),
        ),
        (2, 2, 1, false),
        "two passes' outputs, both counted and both small ({outputs:?}), and the last pass's own owes no pass"
    );

    // One more small file makes two beyond the last pass's output: a pass is
    // owed, and the write's pass merges the two smallest.
    let next = SEEDED_WRITES * ROWS_PER_WRITE;
    insert_batch(provider, rows(next, ROWS_PER_WRITE)).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        settle().await;
        let live = live_files(provider).await;
        if live.len() == 2 && live.iter().filter(|file| outputs.contains(file)).count() == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the write's pass did not merge after a trigger's worth of new files: {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let expected: Vec<i64> = (0..next + ROWS_PER_WRITE).collect();
    assert_eq!(sorted_ids(provider).await, expected);
}

/// The files the last pass wrote are subtracted from the catalog's count as a
/// number, which stays behind when retention removes those files in place. The
/// credits each write of this instance adds still owe a pass once
/// `trigger_files` files arrive, so its new files are not held off by outputs
/// that are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_files_owe_a_pass_when_the_outputs_subtracted_are_gone() {
    let table = Keyless::seeded("outputs_gone").await;
    let seeded = live_files(&table.provider).await;
    let provider = &table.reopen().await;
    let cfg = provider.context.compaction_picker_config();
    let settle = || async {
        wait_until(
            || {
                provider.post_write_compaction_state.load(Ordering::Acquire)
                    == super::super::COALESCED_TASK_IDLE
            },
            "every pass returned",
        )
        .await;
    };
    assert!(
        crate::provider::compaction::CompactionRunner::run_compaction_trigger(provider)
            .await
            .expect("the trigger"),
        "the reopened table owes a pass for the files it found"
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        settle().await;
        let live = live_files(provider).await;
        if live.iter().all(|live| !seeded.contains(live)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for every seeded file to be merged: {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    settle().await;
    let outputs = live_files(provider).await;

    // The exemption as it stands once retention removed outputs it counts: more
    // files than the snapshot holds, so the catalog's count alone owes nothing.
    // Set here rather than through retention, which this fixture does not run.
    assert!(
        provider
            .committed_compaction_eligible(&provider.get_current_snapshot_id(), &cfg)
            .is_some(),
        "precondition: the catalog's count decides, not the credits alone"
    );
    provider
        .small_files_owing_no_pass
        .store(outputs.len() + 2 * cfg.trigger_files, Ordering::Release);
    assert!(
        !provider.small_file_pass_owed(&cfg),
        "precondition: the count less the stale exemption owes no pass"
    );

    // A trigger's worth of new files: the writes' credits owe a pass, which merges.
    let next = SEEDED_WRITES * ROWS_PER_WRITE;
    let appended = i64::try_from(cfg.trigger_files).expect("fits");
    for k in 0..appended {
        insert_batch(provider, rows(next + k * ROWS_PER_WRITE, ROWS_PER_WRITE)).await;
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        settle().await;
        let live = live_files(provider).await;
        if live.len() < outputs.len() + cfg.trigger_files {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no pass merged after a trigger's worth of new files: {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let expected: Vec<i64> = (0..next + appended * ROWS_PER_WRITE).collect();
    assert_eq!(sorted_ids(provider).await, expected);
}

/// Two tiny appends do not hide a table's larger small files from its passes: a
/// merge drops only its largest files, each while it holds more than twice the
/// bytes of the rest, so the larger files merge with the tiny ones. An idle
/// table gets no new files that would let a pass reach them otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiny_files_do_not_hide_a_tables_larger_small_files() {
    const LARGER: i64 = 8;
    const LARGER_ROWS: i64 = 2 * ROWS_PER_WRITE;
    const TINY_ROWS: i64 = 20;
    let table = Keyless::create("tiny_files_hide_nothing", 4, 32).await;
    let provider = &table.provider;
    let held = provider.hold_compaction().await;
    for k in 0..LARGER {
        insert_batch(provider, rows(k * LARGER_ROWS, LARGER_ROWS)).await;
    }
    for k in 0..2 {
        insert_batch(
            provider,
            rows(LARGER * LARGER_ROWS + k * TINY_ROWS, TINY_ROWS),
        )
        .await;
    }
    table.release(held).await;

    let before = live_files(provider).await;
    let tiers = provider.context.compaction_picker_config().tiers;
    let (tiny, larger): (Vec<u64>, Vec<u64>) = before
        .iter()
        .map(|(_, size)| *size)
        .partition(|size| *size < tiers.tiny_max_bytes());
    let tiny_bytes: u64 = tiny.iter().sum();
    assert!(
        tiny.len() == 2
            && larger.len() == usize::try_from(LARGER).expect("fits")
            && larger.iter().all(|size| *size < tiers.small_max_bytes)
            && larger.iter().sum::<u64>() >= tiers.small_max_bytes
            && larger.iter().all(|size| *size > 2 * tiny_bytes),
        "premise: two tiny files, and larger small files that hold the Small tier's bytes, each more than twice the tiny files' ({before:?}, tiny below {}, small below {})",
        tiers.tiny_max_bytes(),
        tiers.small_max_bytes
    );

    let compacted = crate::provider::compaction::CompactionRunner::run_compaction_trigger(provider)
        .await
        .expect("the trigger");
    assert!(compacted, "a pass merges the larger files: {before:?}");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let live = live_files(provider).await;
        if live.iter().all(|live| !before.contains(live)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for every file to be merged: before {before:?}, live {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        sorted_ids(provider).await,
        (0..LARGER * LARGER_ROWS + 2 * TINY_ROWS).collect::<Vec<i64>>()
    );
}
