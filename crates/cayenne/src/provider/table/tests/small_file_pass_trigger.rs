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
//! nothing to merge in is not listed again until its files change, and
//! files that a merge wrote back as it read them sit out picks.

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
            data_url: provider.table_path_str().to_string(),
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
        self.provider.quiesce().await;
        let catalog = Self::open_catalog(&self.bucket).await;
        let ctx = SessionContext::new();
        Self::builder(&self.bucket, &self.data_url, Arc::new(catalog), &ctx)
            .open(self.name)
            .await
            .expect("reopen the keyless table")
    }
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

/// 32 MiB of rows of 16 `BIGINT`s, where a write's first file ends: 8 times the
/// 4 MiB target, uncompressed.
const FIRST_FILE_ROWS: i64 = 262_144;

/// The files of [`written_back_quartet`].
const WRITTEN_BACK_FILES: i64 = 4;

/// The four files a merge writes back as it reads them: a sorted keyless table
/// in the object-native location of `bucket`, whose four Mid files hold id
/// ranges that do not overlap and together qualify their tier.
async fn written_back_quartet(
    name: &'static str,
    bucket: Arc<dyn ObjectStore>,
) -> (CayenneTableProvider, String) {
    let catalog = Keyless::open_catalog(&bucket).await;
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    let columns = std::iter::once("id".to_string()).chain((1..16).map(|i| format!("v{i}")));
    let schema = Arc::new(Schema::new(
        columns
            .map(|name| Field::new(name, DataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let provider = Keyless::builder(
        &bucket,
        &data_url,
        Arc::new(catalog),
        &SessionContext::new(),
    )
    .create(CreateTableOptions {
        table_name: name.to_string(),
        schema: Arc::clone(&schema),
        primary_key: Vec::new(),
        on_conflict: None,
        base_path: data_url.clone(),
        partition_column: None,
        vortex_config: VortexConfig {
            sort_columns: vec!["id".to_string()],
            inline_max_rows: 0,
            target_vortex_file_size_mb: 4,
            write_concurrency: Some(1),
            delta_encoding: crate::metadata::DeltaEncoding::Level(7),
            compaction_trigger_files: 2,
            compaction_max_files_per_pick: 2,
            compaction_background_interval_ms: 3_600_000,
            stream_publish_interval_ms: 0,
            ..VortexConfig::default()
        },
    })
    .await
    .expect("create the keyless table");
    let held = provider.compaction_lock.write().await;
    for file in 0..WRITTEN_BACK_FILES {
        let ids = file * FIRST_FILE_ROWS..(file + 1) * FIRST_FILE_ROWS;
        // Only `v1` takes space once encoded, more of it in each file.
        let mut columns: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(ids.clone())),
            Arc::new(Int64Array::from_iter_values(ids.map(|id| {
                let mixed = id.wrapping_mul(6_364_136_223_846_793_005);
                (mixed ^ (mixed >> 29)) & ((1_i64 << (42 + file)) - 1)
            }))),
        ];
        let rows = usize::try_from(FIRST_FILE_ROWS).expect("fits");
        columns.extend(
            (2..16).map(|v| Arc::new(Int64Array::from(vec![v; rows])) as arrow::array::ArrayRef),
        );
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).expect("batch");
        insert_batch(&provider, batch).await;
    }
    release_compaction_quiet(&provider, held).await;
    let tiers = provider.context.compaction_picker_config().tiers;
    let live = live_files(&provider).await;
    assert_eq!(live.len(), 4);
    assert!(
        live.iter()
            .all(|(_, size)| (tiers.small_max_bytes..tiers.mid_max_bytes).contains(size))
            && live.iter().map(|(_, size)| size).sum::<u64>() >= tiers.target_file_size,
        "precondition: Mid files that qualify their tier: {live:?}"
    );
    (provider, data_url)
}

/// A merge whose rows are cut into the files it read changes nothing, and is not
/// repeated: of a sorted table's four Mid files, whose id ranges do not overlap,
/// the two it wrote back sit out the next pick, and the two it left do not
/// qualify the tier.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_that_writes_its_files_back_is_not_repeated() {
    let (provider, _) = written_back_quartet("written_back_pair", Arc::new(InMemory::new())).await;
    let mut commits = 0;
    while commits < 6 && pass(&provider).await {
        commits += 1;
    }
    assert_eq!(commits, 1);
    let ids = sorted_ids(&provider).await;
    assert!(ids.into_iter().eq(0..WRITTEN_BACK_FILES * FIRST_FILE_ROWS));
}

/// A merge records the files it wrote back only once its commit in place is
/// known to have landed: when the record lands with its answer lost, once the
/// log reads back that it landed; not when another writer overtakes it, and not
/// while no read of the log answers whether it landed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_records_the_files_it_wrote_back_only_once_its_commit_lands() {
    use datafusion_expr::{col, lit};
    use object_store_sim::Op;
    use object_store_sim::fault::{Fault, FaultStore};
    fn is_head(path: &ObjectStorePath) -> bool {
        path.as_ref().ends_with("/head")
    }
    // One id in each of the four files, so a delete of them names whichever
    // files the merge picked.
    let deleted: Vec<i64> = (0..WRITTEN_BACK_FILES)
        .map(|f| f * FIRST_FILE_ROWS)
        .collect();
    for (case, name, outcome_expected, records) in [
        ("accepted", "written_back_accepted", Some(true), true),
        ("answer lost", "written_back_answer_lost", Some(true), true),
        ("overtaken", "written_back_overtaken", Some(false), false),
        ("unresolved", "written_back_unresolved", None, false),
    ] {
        let store = Arc::new(FaultStore::new(
            Arc::new(InMemory::new()) as Arc<dyn ObjectStore>
        ));
        let bucket = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let (provider, data_url) = written_back_quartet(name, Arc::clone(&bucket)).await;
        assert!(
            !provider.returned_files.lock().any_sits_out(),
            "{case}: precondition: no file sits out before the pass"
        );
        let name_of = |path: &str| path.rsplit('/').next().unwrap_or(path).to_string();
        let before: HashSet<String> = live_files(&provider)
            .await
            .iter()
            .map(|(path, _)| name_of(path))
            .collect();
        // Armed once the pass has encoded, so the faults meet the commit of its
        // record and no earlier write of the pass.
        let seen = Arc::new(AtomicUsize::new(usize::MAX));
        let hook_store = Arc::clone(&store);
        let hook_seen = Arc::clone(&seen);
        *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                hook_seen.store(hook_store.log().len(), Ordering::Release);
                match case {
                    "answer lost" => {
                        hook_store.arm(Op::Cas, is_head, Fault::DropResponse);
                        hook_store.arm(Op::Get, is_head, Fault::Fail);
                    }
                    // The record lands but no read of the head answers whether.
                    "unresolved" => {
                        hook_store.arm(Op::Cas, is_head, Fault::DropResponse);
                        hook_store.fail_while(Op::Get, is_head);
                    }
                    _ => {}
                }
            })
        }));
        // A second writer on the same catalog, whose locks the pass does not
        // hold, deletes in the picked files before the pass buffers its record.
        let overtaken = (case == "overtaken").then(|| {
            let other_ctx = SessionContext::new();
            let catalog = Arc::clone(provider.catalog());
            let bucket = Arc::clone(&bucket);
            let data_url = data_url.clone();
            let deleted = deleted.clone();
            let reached = Arc::new(AtomicUsize::new(usize::MAX));
            let hook_reached = Arc::clone(&reached);
            let hook_store = Arc::clone(&store);
            *provider.test_in_place_before_buffer_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    let other = Keyless::builder(&bucket, &data_url, catalog, &other_ctx)
                        .open(name)
                        .await
                        .expect("open a second writer on the same catalog");
                    other
                        .post_write_compaction_state
                        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
                    let plan = other
                        .delete_from(
                            &other_ctx.state(),
                            vec![col("id").in_list(deleted.into_iter().map(lit).collect(), false)],
                        )
                        .await
                        .expect("delete plan");
                    datafusion::physical_plan::collect(plan, other_ctx.task_ctx())
                        .await
                        .expect("the second writer's delete commits");
                    hook_reached.store(hook_store.log().len(), Ordering::Release);
                })
            }));
            reached
        });
        let outcome = provider.compact_current_snapshot_small_files().await;
        let seen = seen.load(Ordering::Acquire);
        assert_ne!(seen, usize::MAX, "{case}: the pass reached its commit");
        // The pass's own send of its record's head: the first after the encode,
        // or, when another writer committed first, the first after that commit.
        let after = match &overtaken {
            Some(reached) => {
                let reached = reached.load(Ordering::Acquire);
                assert_ne!(
                    reached,
                    usize::MAX,
                    "{case}: the second writer deleted before the record was buffered"
                );
                reached
            }
            None => seen,
        };
        let pass_head_write = store.log()[after..]
            .iter()
            .find(|applied| applied.op == Op::Cas && is_head(&applied.path))
            .map(|applied| applied.result.is_ok());
        // A table that cannot tell whether its record landed lists nothing until
        // it reloads; its files are not its outputs.
        let live: HashSet<String> = if case == "unresolved" {
            before.clone()
        } else {
            live_files(&provider)
                .await
                .iter()
                .map(|(path, _)| name_of(path))
                .collect()
        };
        let outputs: Vec<&String> = live.difference(&before).collect();
        let (any_sits_out, outputs_sit_out, inputs_sit_out) = {
            let returned = provider.returned_files.lock();
            (
                returned.any_sits_out(),
                !outputs.is_empty() && outputs.iter().all(|name| returned.sits_out(name)),
                before.iter().any(|name| returned.sits_out(name)),
            )
        };
        assert_eq!(
            (
                outcome.as_ref().ok().copied(),
                pass_head_write,
                any_sits_out,
                outputs_sit_out,
                inputs_sit_out,
                // A table that cannot tell whether its record landed refuses work
                // until it reloads; one that lost to another writer keeps working,
                // and one whose merge landed serves every row once.
                match case {
                    "unresolved" => provider.refuses_work_until_reload(),
                    "overtaken" => !provider.refuses_work_until_reload(),
                    _ => sorted_ids(&provider)
                        .await
                        .into_iter()
                        .eq(0..WRITTEN_BACK_FILES * FIRST_FILE_ROWS),
                },
            ),
            (
                outcome_expected,
                // The catalog refuses an overtaken record before it sends a head.
                (case != "overtaken").then_some(true),
                records,
                records,
                false,
                true
            ),
            "{case}: the pass ({outcome:?}), its record's head write, any file sits \
             out, every output it wrote sits out, an input sits out, the table's state"
        );
        store.clear_rules();
    }
}

/// Rows of an append whose file is in the Mid tier of [`Keyless`]'s 1 MiB target,
/// 256 to 512 KiB, at 16 bytes a row. A Mid merge needs 1 MiB, so more than 65,000
/// of these rows.
const MID_ROWS: std::ops::RangeInclusive<i64> = 16_500..=32_000;

/// A keyless table with one unmerged Mid file per entry of `rows_per_file`, the
/// first of them recorded as a file the last merge wrote back.
async fn mid_files_with_the_first_written_back(
    name: &'static str,
    rows_per_file: &[i64],
) -> Keyless {
    let table = Keyless::create(name, 2, 2).await;
    append_mid_files(&table, 0, rows_per_file).await;
    let files = live_files(&table.provider).await;
    let written_back = file_with_rows(&table.provider, rows_per_file[0]).await;
    let shape = (1, 1);
    let mut returned = table.provider.returned_files.lock();
    returned.count_pick(&files.iter().map(|(name, _)| name.as_str()).collect(), true);
    returned.record_merge([("read", shape)], [(written_back.as_str(), shape)]);
    drop(returned);
    table
}

/// Appends a Mid file per entry of `rows_per_file`, ids from `start` on, that no
/// pass merges yet.
async fn append_mid_files(table: &Keyless, start: i64, rows_per_file: &[i64]) {
    let provider = &table.provider;
    let held = provider.hold_compaction().await;
    let mut next = start;
    for count in rows_per_file {
        assert!(MID_ROWS.contains(count));
        insert_batch(provider, rows(next, *count)).await;
        next += count;
    }
    table.release(held).await;
    let tiers = provider.context.compaction_picker_config().tiers;
    let files = live_files(provider).await;
    assert!(
        files
            .iter()
            .all(|(_, size)| (tiers.small_max_bytes..tiers.mid_max_bytes).contains(size)),
        "precondition: only Mid files: {files:?}"
    );
}

/// The name of the current snapshot's one file of `count` rows.
async fn file_with_rows(provider: &CayenneTableProvider, count: i64) -> String {
    let mut names = provider
        .catalog
        .get_snapshot_files(provider.table_id(), &provider.get_current_snapshot_id())
        .await
        .expect("read the manifest")
        .into_iter()
        .filter(|file| file.row_count == count)
        .map(|file| file.file_path);
    let name = names.next().expect("a file of these rows");
    assert_eq!(names.next(), None, "one file of these rows");
    name
}

async fn holds(provider: &CayenneTableProvider, name: &str) -> bool {
    live_files(provider)
        .await
        .iter()
        .any(|(file, _)| file == name)
}

async fn pass(provider: &CayenneTableProvider) -> bool {
    provider
        .compact_current_snapshot_small_files()
        .await
        .expect("a small-file pass")
}

/// The tier's other files alone do not qualify it, so the pass declines and no
/// trigger lists the table again until something changes.
async fn assert_the_wait_holds(provider: &CayenneTableProvider, name: &str) {
    let cfg = provider.context.compaction_picker_config();
    let files = live_files(provider).await;
    let all = provider
        .small_file_merge_set(&provider.get_current_snapshot_id(), &files, &cfg)
        .await
        .expect("pick");
    assert!(
        all.is_some(),
        "precondition: the tier qualifies with {name}"
    );
    assert!(!pass(provider).await, "{name} sits out the pick");
    assert_eq!(live_files(provider).await, files);
    assert!(!provider.small_file_pass_owed(&cfg));
}

/// A file a merge wrote back does not qualify its tier while it sits out a pick.
/// A new file ends the wait even though it does not qualify the tier either, and
/// even when a delete already names it. The pick it ends in is not offered the
/// file, so that pass asks for the next one, which merges the two without
/// another write or tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_written_back_merges_with_a_file_that_arrives_later() {
    const FILES: [i64; 3] = [22_000, 23_000, 23_500];
    const NEW: i64 = 16_600;
    let table = mid_files_with_the_first_written_back("written_back_new_file", &FILES).await;
    let provider = &table.provider;
    let written_back = file_with_rows(provider, FILES[0]).await;
    assert_the_wait_holds(provider, &written_back).await;

    let total: i64 = FILES.iter().sum();
    let held = provider.hold_compaction().await;
    insert_batch(provider, rows(total, NEW)).await;
    let new = file_with_rows(provider, NEW).await;
    delete_where(
        provider,
        datafusion_expr::col("id").gt_eq(datafusion_expr::lit(total + NEW - 10)),
    )
    .await;
    table.release(held).await;
    assert!(
        !pass(provider).await,
        "it sits out the pick the new file is first in"
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    while holds(provider, &written_back).await || holds(provider, &new).await {
        assert!(Instant::now() < deadline, "no pass followed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        sorted_ids(provider)
            .await
            .into_iter()
            .eq(0..total + NEW - 10)
    );
}

async fn delete_where(provider: &CayenneTableProvider, rows: datafusion_expr::Expr) {
    let ctx = SessionContext::new();
    let plan = provider
        .delete_from(&ctx.state(), vec![rows])
        .await
        .expect("plan the delete");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("delete");
}

/// A delete of a row of a file that sits out picks ends its wait at once: only a
/// merge drops the row from storage. The delete changes no file of the snapshot,
/// so the pass that declined before it must not hold off the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_ends_the_wait_of_a_file_written_back() {
    const FILES: [i64; 3] = [22_000, 23_000, 23_500];
    let table = mid_files_with_the_first_written_back("written_back_delete", &FILES).await;
    let provider = &table.provider;
    let written_back = file_with_rows(provider, FILES[0]).await;
    assert_the_wait_holds(provider, &written_back).await;

    let held = provider.hold_compaction().await;
    delete_where(
        provider,
        datafusion_expr::col("id").lt(datafusion_expr::lit(10_i64)),
    )
    .await;
    assert!(
        holds(provider, &written_back).await
            && !provider
                .pk_deletion_strategy
                .position_cache()
                .load()
                .is_empty(),
        "precondition: a position delete, the file unchanged"
    );
    let cfg = provider.context.compaction_picker_config();
    // Whatever the count owes, as after a pass that wrote these files.
    let owing_no_pass = &provider.small_files_owing_no_pass;
    let counted = owing_no_pass.swap(FILES.len(), Ordering::AcqRel);
    assert!(provider.small_file_pass_owed(&cfg));
    owing_no_pass.store(counted, Ordering::Release);
    // A pass that fails after its pick, which ended the wait, is run again.
    let files = live_files(provider).await;
    let mid_files = super::super::mid_file_names(&files, &cfg.tiers);
    let offered = provider.files_offered_to_pick(&files, &mid_files).len();
    assert_eq!(offered, files.len());
    assert!(provider.small_file_pass_owed(&cfg));
    table.release(held).await;
    // The delete may have asked for the pass itself.
    let deadline = Instant::now() + Duration::from_secs(30);
    while holds(provider, &written_back).await {
        assert!(Instant::now() < deadline, "the file was not merged");
        pass(provider).await;
    }
    assert!(
        provider
            .pk_deletion_strategy
            .position_cache()
            .load()
            .is_empty()
    );
    assert!(
        sorted_ids(provider)
            .await
            .into_iter()
            .eq(10..FILES.iter().sum())
    );
}

/// A wait that ends in a pass that then fails leaves the snapshot as it was. The
/// pass that found nothing to merge in it before must not hold off the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_that_ends_undoes_an_earlier_decline() {
    const FILES: [i64; 3] = [22_000, 23_000, 23_500];
    let table = mid_files_with_the_first_written_back("written_back_failed", &FILES).await;
    let provider = &table.provider;
    let written_back = file_with_rows(provider, FILES[0]).await;
    assert_the_wait_holds(provider, &written_back).await;
    let cfg = provider.context.compaction_picker_config();
    let files = live_files(provider).await;
    let mid_files = super::super::mid_file_names(&files, &cfg.tiers);
    assert!(provider.count_pick_toward_waits(&mid_files, true));
    assert!(provider.small_file_pass_owed(&cfg));
}

/// Retention removes a file that sits out picks from the snapshot, as it does
/// any other; the pass then forgets it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_written_back_that_retention_removes_is_forgotten() {
    const FILES: [i64; 3] = [22_000, 23_000, 23_500];
    let table = mid_files_with_the_first_written_back("written_back_retention", &FILES).await;
    let provider = &table.provider;
    let written_back = file_with_rows(provider, FILES[0]).await;
    provider
        .catalog
        .remove_snapshot_files(
            provider.table_id(),
            &provider.get_current_snapshot_id(),
            std::slice::from_ref(&written_back),
        )
        .await
        .expect("remove the file as retention does");
    assert!(!holds(provider, &written_back).await);
    assert!(provider.returned_files.lock().any_sits_out());
    assert!(!pass(provider).await, "the others do not qualify the tier");
    assert!(!provider.returned_files.lock().any_sits_out());
}

/// The waits are held in memory: a table opened again offers the file to its
/// first pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_table_offers_a_file_written_back_at_once() {
    const FILES: [i64; 3] = [22_000, 23_000, 23_500];
    let table = mid_files_with_the_first_written_back("written_back_reopen", &FILES).await;
    let written_back = file_with_rows(&table.provider, FILES[0]).await;
    assert_the_wait_holds(&table.provider, &written_back).await;
    let reopened = table.reopen().await;
    assert!(pass(&reopened).await);
    assert!(!holds(&reopened, &written_back).await);
    assert!(
        sorted_ids(&reopened)
            .await
            .into_iter()
            .eq(0..FILES.iter().sum())
    );
}

/// The wait is for Mid merges: a larger target size puts the file in the Small
/// tier, whose merges take it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_written_back_that_leaves_the_mid_tier_is_offered() {
    let table =
        mid_files_with_the_first_written_back("written_back_tier", &[22_000, 23_000, 23_500]).await;
    let provider = &table.provider;
    let files = live_files(provider).await;
    let offered = |target_bytes| {
        let tiers =
            crate::provider::compaction::CompactionTiers::from_target_file_size_bytes(target_bytes);
        let mid = super::super::mid_file_names(&files, &tiers);
        provider.files_offered_to_pick(&files, &mid).len()
    };
    assert_eq!(offered(1 << 20), 2);
    assert_eq!(offered(4 << 20), 3);
}

/// The single `Int64` value `sql` answers over `provider`, registered as
/// `counted`.
async fn count_with(provider: &CayenneTableProvider, sql: &str) -> i64 {
    let ctx = SessionContext::new();
    ctx.register_table("counted", Arc::new(provider.clone_for_write()))
        .expect("register the table");
    let batches = ctx
        .sql(sql)
        .await
        .expect("plan the count")
        .collect()
        .await
        .expect("count");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("an Int64 count")
        .value(0)
}

/// What a keyless table counts once its writes' maintenance has run: `SELECT
/// count(*)`, which an exact row count answers without a scan and which must
/// agree with a count the filter makes scan, and the row count the table
/// reports.
async fn counted_rows(
    provider: &CayenneTableProvider,
) -> (i64, Option<datafusion::common::stats::Precision<usize>>) {
    provider
        .flush_pending_maintenance()
        .await
        .expect("the writes' maintenance runs");
    let reported = TableProvider::statistics(provider).map(|statistics| statistics.num_rows);
    let counted = count_with(provider, "SELECT count(*) AS n FROM counted").await;
    let scanned = count_with(provider, "SELECT count(*) AS n FROM counted WHERE id >= 0").await;
    assert_eq!(
        counted, scanned,
        "count(*) agrees with a count that scans ({reported:?})"
    );
    (counted, reported)
}

/// The row count `reported`, exact or estimated.
fn reported_value(reported: Option<datafusion::common::stats::Precision<usize>>) -> Option<i64> {
    reported
        .and_then(|rows| rows.get_value().copied())
        .map(|rows| i64::try_from(rows).expect("fits"))
}

/// `UPDATE <table> SET v = v + 1 WHERE id < 10` on `provider`, which matches
/// ten rows and keeps every row.
async fn increment_first_ten(
    provider: CayenneTableProvider,
) -> datafusion::error::Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    let plan = provider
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

/// After an UPDATE that keeps every row, `table` holds `committed` rows:
/// `count(*)` and the reported row count say so now, after a write of one more
/// batch, and after the table is reopened from the store.
async fn assert_counts(table: &Keyless, committed: i64) {
    let (counted, reported) = counted_rows(&table.provider).await;
    assert_eq!(counted, committed, "count(*) is the committed rows");
    assert_eq!(
        reported_value(reported),
        Some(committed),
        "the reported row count is the committed rows ({reported:?})"
    );
    insert_batch(&table.provider, rows(committed, ROWS_PER_WRITE)).await;
    let (counted, reported) = counted_rows(&table.provider).await;
    assert_eq!(
        counted,
        committed + ROWS_PER_WRITE,
        "count(*) after one more write"
    );
    assert_eq!(
        reported_value(reported),
        Some(committed + ROWS_PER_WRITE),
        "the reported row count after one more write ({reported:?})"
    );
    let reopened = table.reopen().await;
    let (counted, reported) = counted_rows(&reopened).await;
    assert_eq!(
        counted,
        committed + ROWS_PER_WRITE,
        "count(*) after a reopen"
    );
    assert_eq!(
        reported_value(reported),
        Some(counted),
        "the reported row count after a reopen agrees with count(*) ({reported:?})"
    );
}

/// After a held UPDATE of `table` that did not commit: the reported row count
/// is the `committed` rows, with no live-row delta left outstanding. It is an
/// estimate because the UPDATE's delete leg marks the count inexact before it
/// deletes, and nothing undoes that mark when the UPDATE does not commit.
async fn assert_uncommitted_update_counted_no_row(table: &Keyless, committed: i64) {
    let (_, reported) = counted_rows(&table.provider).await;
    assert_eq!(
        reported,
        Some(datafusion::common::stats::Precision::Inexact(
            usize::try_from(committed).expect("fits")
        )),
        "the UPDATE that did not commit counted no row"
    );
    assert!(
        !table
            .provider
            .post_write_maintenance
            .has_unapplied_live_rows_delta(),
        "the UPDATE that did not commit left no live-row delta outstanding"
    );
}

/// A held UPDATE of a keyless table cancelled after its legs ran and before its
/// change was handed over committed nothing, so the table counts the rows it
/// was seeded with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_cancelled_before_its_hand_over_counts_no_row() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let table = Keyless::seeded("held_update_cancel_row_count").await;
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let (counted, reported) = counted_rows(&table.provider).await;
    assert_eq!(
        (counted, reported),
        (
            seeded,
            Some(datafusion::common::stats::Precision::Exact(
                usize::try_from(seeded).expect("fits")
            ))
        ),
        "precondition: the seed, counted exactly"
    );
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let stall = Box::pin(async move {
        let _ = reached_tx.send(());
        futures::future::pending::<()>().await;
    }) as futures::future::BoxFuture<'static, ()>;
    BEFORE_HELD_COMMIT
        .lock()
        .insert(table.name.to_string(), vec![stall]);
    let update = tokio::spawn(increment_first_ten(table.provider.clone_for_write()));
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
    BEFORE_HELD_COMMIT.lock().remove(table.name);
    assert_uncommitted_update_counted_no_row(&table, seeded).await;
    assert_counts(&table, seeded).await;
}

/// A held UPDATE of a keyless table that fails after its legs ran (one of its
/// replacement rows is lost, so it wrote back fewer rows than it matched)
/// committed nothing, so the table counts the rows it was seeded with. A
/// compaction cannot refuse such an UPDATE instead: on a table without a
/// primary key it waits for the write lock the UPDATE holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_that_fails_after_its_legs_counts_no_row() {
    use crate::provider::update_exec::{REPLACEMENT_FAULTS, ReplacementFault};
    let table = Keyless::seeded("held_update_failed_row_count").await;
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    REPLACEMENT_FAULTS
        .lock()
        .insert(table.name.to_string(), ReplacementFault::DropLast);
    let update = increment_first_ten(table.provider.clone_for_write()).await;
    REPLACEMENT_FAULTS.lock().remove(table.name);
    let error = update
        .expect_err("the UPDATE that lost a replacement fails")
        .to_string();
    assert!(
        error.contains("the UPDATE matched 10 rows but wrote 9 of them back"),
        "the written check's error: {error}"
    );
    assert_uncommitted_update_counted_no_row(&table, seeded).await;
    assert_counts(&table, seeded).await;
}

/// A held UPDATE of a keyless table that commits counts its replacement rows
/// once, in place of the rows it replaced, so the table still counts the rows
/// it was seeded with. The reported row count is not checked: the delete leg
/// of an UPDATE of a keyless table does not take its rows off the count, so it
/// stays an overestimate until a full rewrite counts the table again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_update_that_commits_counts_its_rows_once() {
    use crate::provider::update_exec::BEFORE_HELD_COMMIT;
    let table = Keyless::seeded("held_update_commit_row_count").await;
    let seeded = SEEDED_WRITES * ROWS_PER_WRITE;
    let sum_first_ten = "SELECT sum(v) AS n FROM counted WHERE id < 10";
    let before = count_with(&table.provider, sum_first_ten).await;
    let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reached = Arc::clone(&held);
    BEFORE_HELD_COMMIT.lock().insert(
        table.name.to_string(),
        vec![Box::pin(async move {
            reached.store(true, std::sync::atomic::Ordering::SeqCst);
        })],
    );
    let update = increment_first_ten(table.provider.clone_for_write()).await;
    BEFORE_HELD_COMMIT.lock().remove(table.name);
    update.expect("the UPDATE commits");
    assert!(
        held.load(std::sync::atomic::Ordering::SeqCst),
        "the UPDATE committed as one held change"
    );
    assert_eq!(
        count_with(&table.provider, sum_first_ten).await,
        before + 10,
        "the UPDATE's ten rows are visible, each incremented once"
    );
    assert_eq!(counted_rows(&table.provider).await.0, seeded, "count(*)");
    insert_batch(&table.provider, rows(seeded, ROWS_PER_WRITE)).await;
    assert_eq!(
        counted_rows(&table.provider).await.0,
        seeded + ROWS_PER_WRITE,
        "count(*) after one more write"
    );
    let reopened = table.reopen().await;
    assert_eq!(
        counted_rows(&reopened).await.0,
        seeded + ROWS_PER_WRITE,
        "count(*) after a reopen"
    );
}
