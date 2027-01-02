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

//! A retired data file's cached segments are released once no scan that may
//! still read it is left: a scan planned before the retirement, or a cached
//! scan view built before it, holds the release back, and the segments go once
//! it ends. Released while such a scan runs, the file would be read from the
//! store again and cached again (#17365).
//!
//! These run a real object-native table against the real segment caches and
//! count what the caches hold for the retired files' paths.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{
    NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;

/// Enough rows of incompressible values that each file is far larger than the
/// footer's initial read, so a scan fetches its segments, and caches them,
/// rather than finding them in the bytes it read with the footer.
const ROWS_PER_WRITE: i64 = 50_000;
const WRITES: i64 = 3;
const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
/// Several polls of the release queue
/// ([`CayenneTableProvider::OLD_SCAN_POLL`]).
const HELD_FOR: Duration = Duration::from_millis(2_500);
/// How long a release may take once nothing holds it.
const RELEASE_DEADLINE: Duration = Duration::from_secs(15);

/// Require nextest's process isolation before installing the process-wide
/// segment cache, which every later table in the process would share.
fn require_process_per_test(why: &str) {
    assert!(
        std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test"),
        "{why}, so it must run in a process of its own. Run it with \
         `cargo nextest run -p cayenne --lib retired_segment_release`: plain \
         `cargo test` runs tests on threads of one process"
    );
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// A keyed upsert table in the object-native location of an in-memory store,
/// wrapped in an `Arc` as the runtime wraps it, so its scans go through the
/// scan-view cache and its releases through the queue. Each upsert publishes a
/// protected snapshot.
///
/// The weak self-reference is set the way
/// [`CayenneTableProvider::init_scan_view_cache`] sets it, without the
/// background evictor that function also starts: the tests evict cached views
/// themselves, so a view cached before a wait is still cached after it however
/// long the steps before the wait take.
async fn create(name: &'static str) -> Arc<CayenneTableProvider> {
    create_with(name, Keys::Keyed).await
}

/// The table [`create_with`] makes. A subset compaction of a table whose
/// writes append to the current snapshot commits in place: the snapshot stays
/// and only its files change.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Keys {
    /// A primary key, each write an upsert that publishes a protected snapshot.
    Keyed,
    /// A primary key and no conflict action: each write appends its file to
    /// the current snapshot, and deletes are key tombstones.
    KeyedAppends,
    /// No primary key: each write appends its file to the current snapshot.
    Keyless,
}

async fn create_with(name: &'static str, keys: Keys) -> Arc<CayenneTableProvider> {
    create_in(name, keys).await.0
}

/// [`create_with`], with the store and data URL the table is in, for another
/// instance to open.
async fn create_in(
    name: &'static str,
    keys: Keys,
) -> (Arc<CayenneTableProvider>, Arc<dyn ObjectStore>, String) {
    create_on(name, keys, Arc::new(InMemory::new())).await
}

/// [`create_in`], on `bucket`.
async fn create_on(
    name: &'static str,
    keys: Keys,
    bucket: Arc<dyn ObjectStore>,
) -> (Arc<CayenneTableProvider>, Arc<dyn ObjectStore>, String) {
    create_on_with(name, keys, bucket, NativeCatalogConfig::default()).await
}

/// [`create_on`], with the catalog opened with `config`.
async fn create_on_with(
    name: &'static str,
    keys: Keys,
    bucket: Arc<dyn ObjectStore>,
    config: NativeCatalogConfig,
) -> (Arc<CayenneTableProvider>, Arc<dyn ObjectStore>, String) {
    require_process_per_test("it installs the process-wide segment cache");
    // The cache `spiced` installs at startup, which Cayenne's scans share.
    vortex_datafusion::install_process_segment_cache(64 * 1024 * 1024);
    assert!(
        vortex_datafusion::process_segment_cache_capacity_bytes().is_some(),
        "precondition: the process-wide segment cache is installed"
    );
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
        config,
    )
    .await
    .expect("open the object-native catalog");
    catalog.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        catalog.datasets_prefix(),
        new_dataset_folder(name)
    );
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&bucket),
        })
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: match keys {
                Keys::Keyed | Keys::KeyedAppends => vec!["id".to_string()],
                Keys::Keyless => vec![],
            },
            on_conflict: match keys {
                Keys::Keyed => Some(OnConflict::Upsert(ColumnReference::new(vec![
                    "id".to_string(),
                ]))),
                Keys::KeyedAppends | Keys::Keyless => None,
            },
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::File,
                deletion_mode: match keys {
                    Keys::Keyed | Keys::KeyedAppends => DeletionMode::Key,
                    Keys::Keyless => VortexConfig::default().deletion_mode,
                },
                compaction_background_interval_ms: 0,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                // The merge this test runs takes the three protected snapshots
                // the writes publish.
                compaction_trigger_protected_snapshots: usize::try_from(WRITES)
                    .expect("writes fit usize"),
                // No append starts a pass over the current snapshot's files.
                compaction_trigger_files: 1_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
    assert!(
        provider.data_in_object_native_location() && provider.reclaims_retired_files(),
        "precondition: the table keeps a durable retirement record"
    );
    let provider = Arc::new(provider);
    provider
        .weak_self
        .set(Arc::downgrade(&provider))
        .expect("precondition: nothing set the weak self-reference yet");
    // No write-driven pass on an upsert table: the last write would start one,
    // which can take the protected snapshots before the merge these tests run.
    // The other tables' tests start or wait for their passes themselves.
    if keys == Keys::Keyed {
        provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    }
    (provider, bucket, data_url)
}

/// A value for `id` that does not compress: a multiplicative hash, below
/// 2^31 so the table's sum fits an `i64`.
fn value_of(id: i64) -> i64 {
    // The hash only scrambles bits, so reading them unsigned is harmless.
    id.cast_unsigned()
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .cast_signed()
        & 0x7FFF_FFFF
}

/// Upserts the keys of write `k`: `k * ROWS_PER_WRITE + 1 ..= (k + 1) *
/// ROWS_PER_WRITE`, each with `v = value_of(id)`.
async fn upsert_write(provider: &CayenneTableProvider, k: i64) {
    let stream: SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema(),
            futures::stream::iter([Ok(write_rows(k))]),
        ),
    );
    let ctx = SessionContext::new();
    provider
        .write_cdc_append_stream(stream, &ctx.task_ctx())
        .await
        .expect("apply the upsert")
        .finish()
        .await
        .expect("publish the upsert");
}

/// The rows of write `k`: see [`upsert_write`].
fn write_rows(k: i64) -> RecordBatch {
    let ids: Vec<i64> = (k * ROWS_PER_WRITE + 1..=(k + 1) * ROWS_PER_WRITE).collect();
    let values: Vec<i64> = ids.iter().copied().map(value_of).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch")
}

/// `sum(v % 1000)` through a full scan of `provider` itself, so the scan uses
/// (and leaves behind) the table's cached scan view. Not `sum(v)`: the table's
/// exact statistics answer that without reading a file.
async fn scan_sum(provider: &Arc<CayenneTableProvider>) -> i64 {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(provider) as Arc<dyn TableProvider>)
        .expect("register");
    let batches = ctx
        .sql("SELECT coalesce(sum(v % 1000), 0) FROM t")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("scan");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum")
        .value(0)
}

fn expected_sum() -> i64 {
    (1..=WRITES * ROWS_PER_WRITE)
        .map(|id| value_of(id) % 1000)
        .sum()
}

/// Writes the protected snapshots and scans them once, so the files a merge
/// will retire have segments cached. Returns the table's object prefix.
async fn write_and_warm(provider: &Arc<CayenneTableProvider>) -> String {
    for k in 0..WRITES {
        upsert_write(provider, k).await;
    }
    // The maintenance after a write records the table's statistics, and a later
    // record retires the blob of the one before it. Finished here, it retires
    // no file while a test waits for those its merge retired.
    provider
        .flush_pending_maintenance()
        .await
        .expect("finish the writes' maintenance");
    assert_eq!(
        provider.protected_snapshots.load().len(),
        usize::try_from(WRITES).expect("writes fit usize"),
        "precondition: one protected snapshot per upsert, none merged yet"
    );
    assert_eq!(scan_sum(provider).await, expected_sum());
    let root = provider
        .snapshot_root_key_prefix()
        .expect("the table's object prefix");
    let under_table =
        vortex_datafusion::cached_segment_count(|path| path.as_ref().starts_with(root.as_str()))
            .await;
    assert!(
        under_table > 0,
        "precondition: the scan cached segments of the table's files"
    );
    root
}

/// Merges the protected snapshots, has the table observe what the merge
/// retired, and returns the retired files' paths.
async fn merge_and_observe(
    provider: &Arc<CayenneTableProvider>,
    root: &str,
) -> HashSet<ObjectStorePath> {
    assert!(
        provider
            .compact_protected_snapshots_subset(usize::MAX)
            .await
            .expect("merge the protected snapshots"),
        "precondition: the merge committed"
    );
    provider.adopt_durable_retirements().await;
    let keys = provider
        .catalog
        .retired_files(&provider.table_metadata.table_id)
        .await
        .expect("read the retirement record")
        .expect("the catalog keeps a retirement record");
    assert!(!keys.is_empty(), "precondition: the merge retired files");
    keys.iter()
        .map(|key| CayenneTableProvider::retired_file_location(root, key))
        .collect()
}

/// While releases wait, exactly one task drains them: the queue says so, and
/// a later retirement queues behind that task instead of starting another.
///
/// Waits for the release to be queued first: the merge's own sweep may have
/// observed the retirement on another thread, and it queues the release just
/// after it starts the files' timers.
async fn assert_one_task_drains(provider: &CayenneTableProvider) {
    let deadline = Instant::now() + RELEASE_DEADLINE;
    loop {
        {
            let releases = provider.retired_releases.lock();
            if !releases.waiting.is_empty() {
                assert!(
                    releases.draining,
                    "a task drains the queue while releases wait in it"
                );
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "precondition: a release is queued within {RELEASE_DEADLINE:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn cached_for(paths: &HashSet<ObjectStorePath>) -> usize {
    vortex_datafusion::cached_segment_count(|path| paths.contains(path)).await
}

/// Waits until the queue has fixed which scans each queued release waits for,
/// so a scan planned after this is one none of them waits for: a release that
/// carries the commit that retired its files, once no in-memory source a
/// capture can read from is stamped below that commit, and a release without
/// one, once it fixed its pin boundary.
async fn wait_until_pins_fixed(provider: &CayenneTableProvider) {
    let deadline = Instant::now() + RELEASE_DEADLINE;
    loop {
        let sources = provider.oldest_source_stamp().await;
        let fixed = {
            let releases = provider.retired_releases.lock();
            !releases.waiting.is_empty()
                && releases.waiting.iter().all(|waiting| {
                    waiting
                        .at_commit
                        .map_or(waiting.first_later_pin.is_some(), |at_commit| {
                            sources.is_some_and(|sources| sources >= at_commit)
                        })
                })
        };
        if fixed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the queue did not fix the pins its releases wait for within {RELEASE_DEADLINE:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_release(paths: &HashSet<ObjectStorePath>, what: &str) {
    let deadline = Instant::now() + RELEASE_DEADLINE;
    loop {
        let cached = cached_for(paths).await;
        if cached == 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: {cached} segments of retired files still cached after {RELEASE_DEADLINE:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A scan planned before the merge holds the release of the files the merge
/// retired until the scan ends; then they are released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_scan_holds_the_release_of_files_it_may_read() {
    let provider = create("held_by_scan").await;
    let root = write_and_warm(&provider).await;

    let ctx = SessionContext::new();
    let running = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan before the merge");
    // Only the planned scan pins snapshots from here on.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    assert!(
        !provider.in_flight_scan_snapshot_ids().is_empty(),
        "precondition: the planned scan pins the snapshots it reads"
    );

    let retired = merge_and_observe(&provider, &root).await;
    assert_one_task_drains(&provider).await;
    let before = cached_for(&retired).await;
    assert!(
        before > 0,
        "precondition: the retired files have cached segments"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert!(
        provider.stale_scans_running(),
        "precondition: the scan planned before the merge is still running"
    );
    assert_eq!(
        cached_for(&retired).await,
        before,
        "the retired files' segments stay cached while a scan that may read them runs"
    );

    drop(running);
    assert!(
        !provider.stale_scans_running(),
        "precondition: nothing pins a retired snapshot once the scan ends"
    );
    wait_for_release(&retired, "after the scan ended").await;
    assert_eq!(scan_sum(&provider).await, expected_sum());
}

/// A compaction in place retires files and leaves the snapshot current. A scan
/// planned before it still holds the release of the files it may read. A scan
/// planned after it does not, even one planned before the queue fixed which
/// scans it waits for, and even once an append adds a file to the snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_planned_before_a_compaction_in_place_holds_the_release_of_its_inputs() {
    let provider = create_with("held_in_place", Keys::KeyedAppends).await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .expect("register");
    for k in 0..WRITES {
        ctx.read_batch(write_rows(k))
            .expect("the write's rows")
            .write_table("t", datafusion::dataframe::DataFrameWriteOptions::new())
            .await
            .expect("append");
    }
    provider.drain_in_flight_maintenance().await.expect("drain");
    let snapshot = provider.get_current_snapshot_id();
    assert_eq!(scan_sum(&provider).await, expected_sum());
    let root = provider
        .snapshot_root_key_prefix()
        .expect("the table's object prefix");

    let before = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan before the compaction");
    // Only the planned scan pins the snapshot from here on.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let generation = provider.current_dir_generation.load(Ordering::Relaxed);
    let credits = provider
        .new_files_since_last_compaction
        .load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot)
        .await
        .expect("list the current snapshot");
    let candidate = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: files
            .iter()
            .take(2)
            .map(|(path, _)| path.as_str())
            .collect(),
        total_bytes: files.iter().take(2).map(|(_, size)| *size).sum(),
    };
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate, &files, &snapshot, generation, credits,
            )
            .await
            .expect("compact"),
        "precondition: the compaction committed"
    );
    assert_eq!(
        provider.get_current_snapshot_id(),
        snapshot,
        "precondition: the compaction committed in place"
    );
    let after = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan after the compaction");
    ctx.read_batch(write_rows(WRITES))
        .expect("the write's rows")
        .write_table("t", datafusion::dataframe::DataFrameWriteOptions::new())
        .await
        .expect("append after the compaction");
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    provider.adopt_durable_retirements().await;
    let retired: HashSet<ObjectStorePath> = provider
        .catalog
        .retired_files(&provider.table_metadata.table_id)
        .await
        .expect("read the retirement record")
        .expect("the catalog keeps a retirement record")
        .iter()
        .map(|key| CayenneTableProvider::retired_file_location(&root, key))
        .collect();
    let cached = cached_for(&retired).await;
    assert!(
        cached > 0,
        "precondition: the retired files have cached segments"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert_eq!(
        cached_for(&retired).await,
        cached,
        "the retired files' segments stay cached while a scan that may read them runs"
    );
    wait_until_pins_fixed(&provider).await;

    drop(before);
    wait_for_release(&retired, "with only a scan planned after it running").await;
    drop(after);
    let appended: i64 = (WRITES * ROWS_PER_WRITE + 1..=(WRITES + 1) * ROWS_PER_WRITE)
        .map(|id| value_of(id) % 1000)
        .sum();
    assert_eq!(scan_sum(&provider).await, expected_sum() + appended);
}

/// A scan view cached before the merge holds the release the same way, with
/// no scan running, until the view is evicted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cached_scan_view_holds_the_release_of_files_it_lists() {
    let provider = create("held_by_view").await;
    let root = write_and_warm(&provider).await;
    assert!(
        !provider.in_flight_scan_snapshot_ids().is_empty(),
        "precondition: the scan view the warm-up scan left pins its snapshots"
    );

    let retired = merge_and_observe(&provider, &root).await;
    assert_one_task_drains(&provider).await;
    let before = cached_for(&retired).await;
    assert!(
        before > 0,
        "precondition: the retired files have cached segments"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert!(
        provider.stale_scans_running(),
        "precondition: the view cached before the merge is still cached"
    );
    assert_eq!(
        cached_for(&retired).await,
        before,
        "the retired files' segments stay cached while a view that lists them is cached"
    );

    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    assert!(
        !provider.stale_scans_running(),
        "precondition: nothing pins a retired snapshot once the view is evicted"
    );
    wait_for_release(&retired, "after the view was evicted").await;
    assert_eq!(scan_sum(&provider).await, expected_sum());
}

/// A scan planned after a retirement does not hold that retirement's release,
/// even once a later commit makes the snapshots it pins stale: only scans
/// planned before a retirement can read the files it retired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_planned_after_a_retirement_does_not_hold_its_release() {
    let provider = create("not_held_by_later_scan").await;
    let root = write_and_warm(&provider).await;

    let ctx = SessionContext::new();
    let before_merge = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan before the merge");
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let retired = merge_and_observe(&provider, &root).await;
    assert!(
        cached_for(&retired).await > 0,
        "precondition: the retired files have cached segments"
    );
    wait_until_pins_fixed(&provider).await;
    assert!(
        cached_for(&retired).await > 0,
        "precondition: the scan planned before the merge still holds the release"
    );

    let after_merge = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan after the merge");
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    assert!(
        provider
            .rewrite_current_snapshot_for_compaction()
            .await
            .expect("the full rewrite runs"),
        "precondition: the rewrite committed a new current snapshot"
    );
    drop(before_merge);
    assert!(
        provider.stale_scans_running(),
        "precondition: the scan planned after the merge pins snapshots the rewrite retired"
    );
    wait_for_release(&retired, "with only a scan planned after the merge running").await;

    drop(after_merge);
    assert_eq!(scan_sum(&provider).await, expected_sum());
}

/// A release whose pin boundary the queue cannot fix, because scan captures
/// hold the listing fence at every check, is still made at its deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_is_made_at_its_deadline_when_the_fence_is_never_free() {
    let provider = create("deadline_without_fence").await;
    let root = write_and_warm(&provider).await;
    let retired = merge_and_observe(&provider, &root).await;
    assert!(
        cached_for(&retired).await > 0,
        "precondition: the retired files have cached segments"
    );
    // Held shared for the rest of the test, as overlapping captures would.
    let _captures = provider.listing_fence.read().await;
    {
        let _retention = crate::metastore_layout::test_retention::set(Duration::from_secs(2));
        provider.release_after_stale_scans(retired.clone(), None, None);
    }
    assert!(
        provider.stale_scans_running(),
        "precondition: the view cached before the merge holds every release whose boundary is fixed"
    );
    let before = cached_for(&retired).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        cached_for(&retired).await,
        before,
        "nothing is released before the deadline"
    );
    wait_for_release(&retired, "after the deadline, with the fence never free").await;
}

/// Holds the listing fence shared without a gap, the way overlapping scan
/// captures do: each new guard is taken before the previous one is let go,
/// so `try_write` never finds the fence free. A writer waiting for the fence
/// makes the next `try_read` fail, and then the guard is let go, so a waiting
/// writer gets its turn, as it would between real captures.
fn hold_fence_with_overlapping_reads(
    fence: Arc<tokio::sync::RwLock<()>>,
    stop: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut held = Arc::clone(&fence).read_owned().await;
        while !stop.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(5)).await;
            if let Ok(next) = Arc::clone(&fence).try_read_owned() {
                held = next;
            } else {
                drop(held);
                held = Arc::clone(&fence).read_owned().await;
            }
        }
    })
}

/// While scan captures overlap so the listing fence is never free to try,
/// the queue waits for it, fixes the pin boundary of a release that carries no
/// commit, and releases the files once nothing pins a retired snapshot: long
/// before the deadline.
///
/// Only a release without a commit, of a retired snapshot directory on local
/// disk, fixes its boundary under the fence; a merge's release carries the
/// commit that retired its files and waits on none. So this queues one by
/// hand, of the files live after a merge, which a scan cached: releasing a live
/// file's cached segments costs a later scan only misses. The merge runs first,
/// and its own release is made, so no later retirement releases those files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_waits_for_the_fence_while_captures_overlap() {
    let provider = create("fence_wait").await;
    let root = write_and_warm(&provider).await;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let retired = merge_and_observe(&provider, &root).await;
    wait_for_release(&retired, "the merge's own release").await;
    assert_eq!(scan_sum(&provider).await, expected_sum());
    let mut paths = HashSet::new();
    let mut snapshots = vec![provider.get_current_snapshot_id()];
    snapshots.extend(provider.protected_snapshots.load().keys().cloned());
    for snapshot in &snapshots {
        for (key, _) in provider
            .list_snapshot_files_with_sizes(snapshot)
            .await
            .expect("list a live snapshot")
        {
            paths.insert(CayenneTableProvider::retired_file_location(&root, &key));
        }
    }
    // No pin is left to hold the release once its boundary is fixed.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let stop = Arc::new(AtomicBool::new(false));
    let captures =
        hold_fence_with_overlapping_reads(Arc::clone(&provider.listing_fence), Arc::clone(&stop));
    let before = cached_for(&paths).await;
    assert!(
        before > 0,
        "precondition: the live files have cached segments"
    );
    provider.release_after_stale_scans(paths.clone(), None, None);
    assert!(
        !provider.stale_scans_running(),
        "precondition: no pin holds the release"
    );
    // Trying alone never gets the fence while the captures overlap.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        cached_for(&paths).await,
        before,
        "precondition: the queue has not taken the fence by trying"
    );
    wait_for_release(&paths, "with captures overlapping").await;
    stop.store(true, Ordering::Release);
    captures.await.expect("the overlapping captures end");
}

/// Appends write `k` to a table with no primary key: ids `k * ROWS_PER_WRITE +
/// 1 ..= (k + 1) * ROWS_PER_WRITE`, each with `v = value_of(id)`, one file.
async fn append_write(provider: &CayenneTableProvider, k: i64) {
    let ids: Vec<i64> = (k * ROWS_PER_WRITE + 1..=(k + 1) * ROWS_PER_WRITE).collect();
    let values: Vec<i64> = ids.iter().copied().map(value_of).collect();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .expect("batch");
    insert_batch(provider, batch).await;
}

/// `(rows, sum(v % 1000))` of what `plan`, planned in `ctx`, returns.
async fn rows_and_sum(ctx: &SessionContext, plan: Arc<dyn ExecutionPlan>) -> (usize, i64) {
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("run the scan");
    let mut rows = 0;
    let mut sum = 0;
    for batch in &batches {
        rows += batch.num_rows();
        let v = batch
            .column_by_name("v")
            .expect("the scan reads v")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("v is Int64");
        sum += v
            .iter()
            .map(|v| v.expect("v is never null") % 1000)
            .sum::<i64>();
    }
    (rows, sum)
}

/// A compaction committed in place keeps the snapshot current and changes
/// only its files. A scan planned before it still lists the files it
/// retired, so it holds their release just as a scan of a replaced snapshot
/// does: their segments stay cached while it runs, it reads every row
/// correctly across the commit, and they are released once it ends.
/// A table with no primary key holding [`IN_PLACE_APPENDS`] appends, one file
/// each, with scheduled compaction held off so a test runs the one compaction
/// itself.
struct InPlaceFixture {
    provider: Arc<CayenneTableProvider>,
    snapshot: String,
    files: Vec<(String, u64)>,
    /// The rows and `sum(v % 1000)` the appends wrote, from the generated
    /// ids, never from the table.
    expected: (usize, i64),
}

const IN_PLACE_APPENDS: i64 = 4;

/// A scan a test hook planned, with the context it was planned in.
type Planned = (SessionContext, Arc<dyn ExecutionPlan>);
/// [`Planned`], with what the caches held of the retired files when it was.
type PlannedCounted = (SessionContext, Arc<dyn ExecutionPlan>, usize);

async fn in_place_fixture(name: &'static str) -> InPlaceFixture {
    let provider = create_with(name, Keys::Keyless).await;
    provider
        .post_write_compaction_state
        .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
    for k in 0..IN_PLACE_APPENDS {
        append_write(&provider, k).await;
    }
    let expected_rows = usize::try_from(IN_PLACE_APPENDS * ROWS_PER_WRITE).expect("rows fit usize");
    let expected_sum: i64 = (1..=IN_PLACE_APPENDS * ROWS_PER_WRITE)
        .map(|id| value_of(id) % 1000)
        .sum();
    let snapshot = provider.get_current_snapshot_id();
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot)
        .await
        .expect("list the current snapshot");
    assert_eq!(
        files.len(),
        usize::try_from(IN_PLACE_APPENDS).expect("appends fit usize"),
        "premise: one file per append"
    );
    assert_eq!(
        scan_sum(&provider).await,
        expected_sum,
        "premise: rows before the compaction"
    );
    InPlaceFixture {
        provider,
        snapshot,
        files,
        expected: (expected_rows, expected_sum),
    }
}

impl InPlaceFixture {
    /// The first two files: the inputs [`Self::compact`] rewrites.
    fn inputs(&self) -> Vec<&str> {
        self.files[..2]
            .iter()
            .map(|(path, _)| path.as_str())
            .collect()
    }

    /// Where the caches key [`Self::inputs`].
    fn input_locations(&self) -> HashSet<ObjectStorePath> {
        let root = self
            .provider
            .snapshot_root_key_prefix()
            .expect("the table's object prefix");
        self.inputs()
            .iter()
            .map(|name| CayenneTableProvider::retired_file_location(&root, name))
            .collect()
    }

    /// The files the catalog's retirement record names.
    async fn retired(&self) -> HashSet<ObjectStorePath> {
        let root = self
            .provider
            .snapshot_root_key_prefix()
            .expect("the table's object prefix");
        self.provider
            .catalog
            .retired_files(&self.provider.table_metadata.table_id)
            .await
            .expect("read the retirement record")
            .expect("the catalog keeps a retirement record")
            .iter()
            .map(|key| CayenneTableProvider::retired_file_location(&root, key))
            .collect()
    }

    /// Rewrite [`Self::inputs`] into one file, committed in place.
    async fn compact(&self) {
        let inputs = self.inputs();
        let candidate = crate::provider::compaction::CompactionCandidate {
            tier: crate::provider::compaction::Tier::Small,
            paths: inputs.clone(),
            total_bytes: self.files[..2].iter().map(|(_, size)| *size).sum(),
        };
        let committed = self
            .provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &self.files,
                &self.snapshot,
                self.provider.current_dir_generation.load(Ordering::Acquire),
                self.provider
                    .new_files_since_last_compaction
                    .load(Ordering::Acquire),
            )
            .await
            .expect("the subset compaction runs");
        assert!(
            committed && self.provider.get_current_snapshot_id() == self.snapshot,
            "premise: the compaction committed in place, the snapshot staying current"
        );
    }
}

/// A compaction committed in place keeps the snapshot current and changes
/// only its files. A scan planned before it still lists the files it
/// retired, so it holds their release just as a scan of a replaced snapshot
/// does: their segments stay cached while it runs, it reads every row
/// correctly across the commit, and they are released once it ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_planned_before_an_in_place_compaction_holds_the_release_of_its_inputs() {
    let fixture = in_place_fixture("in_place_held_by_scan").await;
    let provider = &fixture.provider;
    let ctx = SessionContext::new();
    let running = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan before the compaction");
    // Only the planned scan pins the files from here on.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));

    fixture.compact().await;
    provider.adopt_durable_retirements().await;
    let retired = fixture.retired().await;
    assert_eq!(
        retired,
        fixture.input_locations(),
        "premise: the compaction retired its two inputs"
    );
    // The writer's own sweep, which the commit scheduled, queues the release.
    assert_one_task_drains(provider).await;
    let before = cached_for(&retired).await;
    assert!(
        before > 0,
        "premise: the retired inputs have cached segments"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert_eq!(
        cached_for(&retired).await,
        before,
        "the retired inputs' segments stay cached while a scan planned before the in-place \
         compaction runs"
    );

    assert_eq!(
        rows_and_sum(&ctx, running).await,
        fixture.expected,
        "the scan planned before the in-place compaction reads every row once, across the commit"
    );
    wait_for_release(
        &retired,
        "after the scan planned before the compaction ended",
    )
    .await;
    assert_eq!(
        scan_sum(provider).await,
        fixture.expected.1,
        "rows after the compaction"
    );
}

/// The passes that merge the current snapshot's files.
#[derive(Clone, Copy, Debug)]
enum MergePass {
    SmallFiles,
    Tiered,
}

/// A merge that lists its files after an in-place compaction replaced two of
/// them never reads those two, so it does not hold their release, though it
/// pinned the snapshot, which stays current, before they were released.
async fn a_later_merge_does_not_hold_the_release(name: &'static str, pass: MergePass) {
    let fixture = in_place_fixture(name).await;
    let provider = &fixture.provider;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    // Holds the release until the later merge has listed its files.
    let (_, _, earlier) = provider.pin_current_snapshot_for_compaction();
    fixture.compact().await;
    provider.adopt_durable_retirements().await;
    let retired = fixture.input_locations();
    assert_eq!(
        fixture.retired().await,
        retired,
        "premise: the compaction retired its two inputs"
    );
    wait_until_pins_fixed(provider).await;

    // The three files left are enough for the pass to merge, which takes a
    // quarter of the target file size.
    let left: u64 = provider
        .list_snapshot_files_with_sizes(&fixture.snapshot)
        .await
        .expect("list the files left")
        .iter()
        .map(|(_, size)| *size)
        .sum();
    provider
        .context
        .set_compaction_picker(2, i64::try_from(left * 4).expect("size fits i64"));
    let (listed, has_listed) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
    *provider.test_after_small_file_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            listed.send(()).expect("the test waits for the listing");
            resumed.await.expect("the test resumes the merge");
        })
    }));
    let table = Arc::clone(provider);
    let merge = tokio::spawn(async move {
        match pass {
            MergePass::SmallFiles => table.merge_current_small_files(None).await,
            MergePass::Tiered => table.run_one_compaction_pass().await,
        }
    });
    has_listed.await.expect("the merge lists its files");
    assert!(
        cached_for(&retired).await > 0,
        "premise: the retired inputs have cached segments"
    );

    drop(earlier);
    wait_for_release(
        &retired,
        "while only a merge that listed its files after the retirement runs",
    )
    .await;
    resume.send(()).expect("the merge still runs");
    assert!(
        merge.await.expect("join the merge").expect("run the merge"),
        "the later merge commits"
    );
    assert_eq!(
        scan_sum(provider).await,
        fixture.expected.1,
        "rows after the later merge"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_file_pass_does_not_hold_the_release_of_files_it_did_not_list() {
    a_later_merge_does_not_hold_the_release("later_small_file_pass", MergePass::SmallFiles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tiered_pass_does_not_hold_the_release_of_files_it_did_not_list() {
    a_later_merge_does_not_hold_the_release("later_tiered_pass", MergePass::Tiered).await;
}

/// A merge that listed files an in-place compaction then replaced holds their
/// release until it ends. The hold only saves it reads: with their segments
/// released under it, it reads every row from the store, where only the
/// data-file retention decides when a retired file is deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_reads_files_replaced_after_it_listed_them() {
    let fixture = in_place_fixture("delayed_merge").await;
    let provider = &fixture.provider;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let (snapshot, _, pin) = provider.pin_current_snapshot_for_compaction();
    let files = provider
        .list_files_with_pin(&snapshot, Some(&pin))
        .await
        .expect("list the merge's files");
    assert!(
        matches!(provider.snapshot_scan_refs.lock().oldest_listed_at(), Some(commit) if commit > 0),
        "premise: the merge's pin has the commit of its list"
    );
    let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
    let (picked, _, _) = provider
        .committed_rows_named(&snapshot, &names, &[])
        .await
        .expect("read the picked files' rows")
        .expect("the snapshot names every listed file");

    fixture.compact().await;
    provider.adopt_durable_retirements().await;
    let retired = fixture.input_locations();
    assert_eq!(
        fixture.retired().await,
        retired,
        "premise: the compaction retired two of the merge's files"
    );
    wait_until_pins_fixed(provider).await;
    let cached = cached_for(&retired).await;
    assert!(
        cached > 0,
        "premise: the retired files have cached segments"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert_eq!(
        cached_for(&retired).await,
        cached,
        "the segments stay cached while a merge that listed the files runs"
    );

    provider.invalidate_retired_paths(retired.clone()).await;
    provider.sweep_retired_files_now().await;
    assert_eq!(cached_for(&retired).await, 0, "premise: nothing is cached");
    let ctx = provider.create_compaction_session_context();
    let (mut plans, _, _) = provider
        .plan_subset_merge_groups(
            &ctx.state(),
            &snapshot,
            &SortedScanOrdering::None,
            &provider.subset_rewrite_order(),
            &[picked],
        )
        .await
        .expect("plan the merge");
    assert_eq!(plans.len(), 1, "premise: one group, one plan");
    assert_eq!(
        rows_and_sum(&ctx, plans.remove(0)).await,
        fixture.expected,
        "the merge reads every row once"
    );

    assert!(
        cached_for(&retired).await > 0,
        "premise: the merge's reads cached the files again"
    );
    drop(pin);
    wait_for_release(&retired, "after the merge ended").await;
}

/// No commit covers a merge's files when one of them is unpublished, or when
/// their snapshot was replaced, whose kept manifest can name retired files.
/// Such a merge holds every release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_whose_files_no_commit_covers_holds_every_release() {
    let fixture = in_place_fixture("merge_without_commit").await;
    let provider = &fixture.provider;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let holds_every_release = || provider.snapshot_scan_refs.lock().oldest_listed_at() == Some(0);

    let (snapshot, _, pin) = provider.pin_current_snapshot_for_compaction();
    provider.uncommitted_files.note(
        &snapshot,
        "unpublished.vortex",
        1,
        crate::provider::uncommitted_files::WrittenFileRecord::default(),
    );
    let files = provider
        .list_files_with_pin(&snapshot, Some(&pin))
        .await
        .expect("list with an unpublished file");
    provider.uncommitted_files.forget(&snapshot);
    assert_eq!(
        files.len(),
        fixture.files.len() + 1,
        "premise: the listing has the unpublished file"
    );
    assert!(holds_every_release(), "a list with an unpublished file");
    drop(pin);

    let (_, _, pin) = provider.pin_current_snapshot_for_compaction();
    provider
        .list_files_with_pin(&snapshot, Some(&pin))
        .await
        .expect("list the live snapshot");
    assert!(
        matches!(provider.snapshot_scan_refs.lock().oldest_listed_at(), Some(commit) if commit > 0),
        "premise: a list of committed files of the live snapshot has a commit"
    );
    drop(pin);

    let (_, _, pin) = provider.pin_current_snapshot_for_compaction();
    assert!(
        provider
            .rewrite_current_snapshot_for_compaction_tracked(None)
            .await
            .expect("rewrite the snapshot"),
        "premise: the rewrite commits"
    );
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    assert_ne!(provider.get_current_snapshot_id(), snapshot);
    let files = provider
        .list_files_with_pin(&snapshot, Some(&pin))
        .await
        .expect("list the replaced snapshot");
    assert_eq!(
        files, fixture.files,
        "premise: the replaced snapshot's manifest is kept"
    );
    assert!(holds_every_release(), "a list of a replaced snapshot");
}

/// The writer commits a compaction in place, then publishes it in memory
/// under the listing fence. A scan planned between the two still reuses the
/// listing cached before the commit, which names the inputs, so it holds their
/// release, however long the publish waits after the commit: the release waits
/// for the scans listed below the commit that retired the inputs, and the
/// queue does not count a capture as listing at or after that commit while
/// the reusable listing is older.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_planned_between_an_in_place_commit_and_its_publish_holds_the_release() {
    let fixture = in_place_fixture("in_place_commit_to_publish").await;
    let provider = &fixture.provider;
    // Only what the hook plans pins the files from here on.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let inputs = fixture.input_locations();
    let input_names: Vec<String> = fixture
        .inputs()
        .iter()
        .map(|name| (*name).to_string())
        .collect();

    // Run after the commit, before the publish.
    let planned: Arc<parking_lot::Mutex<Option<PlannedCounted>>> = Arc::default();
    let planned_in_hook = Arc::clone(&planned);
    let table = Arc::clone(provider);
    let inputs_in_hook = inputs.clone();
    *provider.test_in_place_committed_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            // The release is queued from the committed retirement record...
            table.adopt_durable_retirements().await;
            assert!(
                !table.retired_releases.lock().waiting.is_empty(),
                "premise: the committed retirement is queued before the publish"
            );
            let cached = cached_for(&inputs_in_hook).await;
            assert!(
                cached > 0,
                "premise: the retired inputs have cached segments"
            );
            // The queue polls several times with no scan pinned; a capture
            // now would still reuse the listing cached before the commit.
            tokio::time::sleep(HELD_FOR).await;
            assert_eq!(
                cached_for(&inputs_in_hook).await,
                cached,
                "the retired inputs' segments stay cached until the commit is published: a scan \
                 planned before the publish still captures them"
            );
            let ctx = SessionContext::new();
            let plan = table
                .scan(&ctx.state(), None, &[], None)
                .await
                .expect("plan a scan between the commit and the publish");
            *planned_in_hook.lock() = Some((ctx, plan, cached));
        })
    }));
    fixture.compact().await;
    let (ctx, running, before) = planned
        .lock()
        .take()
        .expect("the hook planned a scan between the commit and the publish");
    let listed = datafusion::physical_plan::displayable(running.as_ref())
        .indent(true)
        .to_string();
    assert!(
        input_names
            .iter()
            .all(|name| listed.contains(name.as_str())),
        "premise: the scan planned before the publish lists the inputs:\n{listed}"
    );
    assert_eq!(
        fixture.retired().await,
        inputs,
        "premise: the compaction retired its two inputs"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert_eq!(
        cached_for(&inputs).await,
        before,
        "the retired inputs' segments stay cached while a scan planned between the commit and \
         the publish runs"
    );

    assert_eq!(
        rows_and_sum(&ctx, running).await,
        fixture.expected,
        "the scan planned between the commit and the publish reads every row once"
    );
    // Planning it also cached its view, which the publish made stale; the
    // runtime's evictor drops a view left unserved for its idle window, and
    // this table has no evictor.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    assert!(
        !provider.scans_running(),
        "precondition: nothing is pinned once the scan ended and its view is evicted"
    );
    wait_for_release(&inputs, "after the scan planned before the publish ended").await;
    // A scan pinned after the boundary is planned from a listing without the
    // inputs, though the listing cached before the commit, under the same
    // snapshot id, named them.
    let ctx = SessionContext::new();
    let after = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("plan a scan after the release");
    let listed_after = datafusion::physical_plan::displayable(after.as_ref())
        .indent(true)
        .to_string();
    assert!(
        input_names
            .iter()
            .all(|name| !listed_after.contains(name.as_str())),
        "a scan planned after the release lists none of the retired inputs:\n{listed_after}"
    );
    assert_eq!(
        rows_and_sum(&ctx, after).await,
        fixture.expected,
        "the scan planned after the release reads every row once"
    );
}

/// A merge of protected snapshots commits without `write_lock`, then publishes
/// the merge in memory under the listing fence. A scan planned between the two
/// still captures the protected snapshots the merge retired, so it holds their
/// release: the catalog state no longer holds those snapshots live, so their
/// listings carry no commit, and the queue does not count a capture as listing
/// at or after the merge's commit while memory names a snapshot the catalog
/// replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_planned_between_a_protected_merge_commit_and_its_publish_holds_the_release() {
    let provider = create("protected_commit_to_publish").await;
    let root = write_and_warm(&provider).await;
    // Only what the hook plans pins the files from here on.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));

    // Run after the merge's commit, before its publish.
    let planned: Arc<parking_lot::Mutex<Option<Planned>>> = Arc::default();
    let planned_in_hook = Arc::clone(&planned);
    let table = Arc::clone(&provider);
    *provider.test_pre_publish_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            table.adopt_durable_retirements().await;
            assert!(
                !table.retired_releases.lock().waiting.is_empty(),
                "premise: the committed retirement is queued before the publish"
            );
            let retired = retired_in_hook(&table).await;
            let cached = cached_for(&retired).await;
            assert!(
                cached > 0,
                "premise: the retired files have cached segments"
            );
            tokio::time::sleep(HELD_FOR).await;
            assert_eq!(
                cached_for(&retired).await,
                cached,
                "the retired files' segments stay cached until the merge is published: a scan \
                 planned before the publish still captures them"
            );
            let ctx = SessionContext::new();
            let plan = table
                .scan(&ctx.state(), None, &[], None)
                .await
                .expect("plan a scan between the commit and the publish");
            *planned_in_hook.lock() = Some((ctx, plan));
        })
    }));
    let retired = merge_and_observe(&provider, &root).await;
    let (ctx, running) = planned
        .lock()
        .take()
        .expect("the hook planned a scan between the commit and the publish");
    let listed = datafusion::physical_plan::displayable(running.as_ref())
        .indent(true)
        .to_string();
    assert!(
        retired.iter().any(|path| listed.contains(path.as_ref())),
        "premise: the scan planned before the publish lists retired files:\n{listed}"
    );
    let before = cached_for(&retired).await;
    assert!(
        before > 0,
        "premise: the retired files have cached segments"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert_eq!(
        cached_for(&retired).await,
        before,
        "the retired files' segments stay cached while a scan planned between the merge's \
         commit and its publish runs"
    );

    let expected_rows = usize::try_from(WRITES * ROWS_PER_WRITE).expect("rows fit usize");
    assert_eq!(
        rows_and_sum(&ctx, running).await,
        (expected_rows, expected_sum()),
        "the scan planned between the commit and the publish reads every row once"
    );
    // Its view, which the publish made stale, is dropped as the runtime's
    // evictor would drop it.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    assert!(
        !provider.scans_running(),
        "precondition: nothing is pinned once the scan ended and its view is evicted"
    );
    wait_for_release(&retired, "after the scan planned before the publish ended").await;
    assert_eq!(scan_sum(&provider).await, expected_sum());
}

/// The files the catalog's retirement record names, as the caches key them.
async fn retired_in_hook(provider: &CayenneTableProvider) -> HashSet<ObjectStorePath> {
    let root = provider
        .snapshot_root_key_prefix()
        .expect("the table's object prefix");
    provider
        .catalog
        .retired_files(&provider.table_metadata.table_id)
        .await
        .expect("read the retirement record")
        .expect("the catalog keeps a retirement record")
        .iter()
        .map(|key| CayenneTableProvider::retired_file_location(&root, key))
        .collect()
}

/// A scan view cached after a merge was published lists its files from a
/// catalog state at or after the merge's commit, so none of the retired
/// files. Queries that keep reusing it do not hold the release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_kept_in_use_after_a_published_merge_does_not_hold_its_release() {
    let provider = create("hot_view_after_merge").await;
    let root = write_and_warm(&provider).await;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let retired = merge_and_observe(&provider, &root).await;
    // Cached before the queue's first poll.
    assert_eq!(scan_sum(&provider).await, expected_sum());
    assert!(
        provider.scans_running(),
        "premise: the view cached after the publish is pinned"
    );
    let deadline = Instant::now() + RELEASE_DEADLINE;
    loop {
        // A query load that keeps the view in use.
        assert_eq!(scan_sum(&provider).await, expected_sum());
        if cached_for(&retired).await == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "a view cached after the merge was published, and kept in use, held the release \
             for {RELEASE_DEADLINE:?}: {} segments of retired files still cached",
            cached_for(&retired).await
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A scan capture that started before a merge, and has not yet taken the
/// listing fence, holds the merge's release with the unstamped pin it took
/// when it started: once it takes the fence it may list from the state before
/// the merge. It stops holding the release once it has captured, after the
/// merge was published, a listing without the retired files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_capture_waiting_for_the_listing_fence_holds_the_release() {
    let provider = create("held_by_parked_capture").await;
    let root = write_and_warm(&provider).await;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));

    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume_tx, resume_rx) = tokio::sync::oneshot::channel::<()>();
    *provider.test_pre_scan_capture_fence_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            parked_tx
                .send(())
                .expect("the test waits for the capture to park");
            resume_rx.await.expect("the test resumes the capture");
        })
    }));
    let table = Arc::clone(&provider);
    let capture = tokio::spawn(async move {
        let ctx = SessionContext::new();
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("plan a scan whose capture parked before the merge");
        (ctx, plan)
    });
    parked_rx
        .await
        .expect("the scan's capture parks before the listing fence");

    let retired = merge_and_observe(&provider, &root).await;
    let before = cached_for(&retired).await;
    assert!(
        before > 0,
        "precondition: the retired files have cached segments"
    );
    tokio::time::sleep(HELD_FOR).await;
    assert_eq!(
        cached_for(&retired).await,
        before,
        "the retired files' segments stay cached while a capture begun before the merge waits \
         for the listing fence"
    );
    assert!(provider.scans_running(), "the parked capture holds its pin");

    resume_tx
        .send(())
        .expect("the parked capture waits to resume");
    let (ctx, running) = capture.await.expect("the parked scan plans");
    let listed = datafusion::physical_plan::displayable(running.as_ref())
        .indent(true)
        .to_string();
    assert!(
        retired.iter().all(|path| !listed.contains(path.as_ref())),
        "premise: the capture resumed after the merge lists none of the retired files:\n{listed}"
    );
    assert!(
        provider.scans_running(),
        "precondition: the resumed scan is pinned"
    );
    wait_for_release(&retired, "with only a capture made after the merge running").await;
    let expected_rows = usize::try_from(WRITES * ROWS_PER_WRITE).expect("rows fit usize");
    assert_eq!(
        rows_and_sum(&ctx, running).await,
        (expected_rows, expected_sum())
    );
}

/// A keyed table on a writer that merges protected snapshots only when told
/// to, and the same table opened on a replica of the same location, in one
/// process: both read through the process-wide segment cache.
async fn writer_and_replica(
    name: &'static str,
) -> (Arc<CayenneTableProvider>, Arc<CayenneTableProvider>) {
    let (writer, bucket, data_url) = create_in(name, Keys::Keyed).await;
    let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
        crate::metastore::object_native::NativeCatalogConfig {
            access: crate::metastore::object_native::Access::Replica,
            ..crate::metastore::object_native::NativeCatalogConfig::default()
        },
    )
    .await
    .expect("open the replica's catalog");
    catalog.init().await.expect("init the replica's catalog");
    let ctx = SessionContext::new();
    let replica = CayenneTableProviderBuilder::new(Arc::new(catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: bucket,
        })
        .open(name)
        .await
        .expect("open the replica's table");
    assert!(
        replica.serves_from_writer(),
        "precondition: the replica serves the writer's commits"
    );
    let replica = Arc::new(replica);
    replica
        .weak_self
        .set(Arc::downgrade(&replica))
        .expect("precondition: nothing set the weak self-reference yet");
    (writer, replica)
}

/// The retired files' paths, and what the caches held of them when the
/// release was queued and a while after.
type ReleaseSeen = (HashSet<ObjectStorePath>, usize, usize);

/// A replica reload reads the protected snapshots from the catalog, then
/// publishes them in memory. A retirement of those snapshots that the
/// replica's log follows in between is released only once nothing can still
/// read their files: the reload is about to publish them, and a capture after
/// that lists them, so the release waits for the reload.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_reload_in_progress_holds_the_release_of_files_it_read() {
    let (writer, replica) = writer_and_replica("held_by_replica_reload").await;
    let root = write_and_warm(&writer).await;
    // The writer's own release of what its merge retires waits for this scan,
    // so only the replica's release can drop the files' cached segments.
    let writer_ctx = SessionContext::new();
    let writer_hold = writer
        .scan(&writer_ctx.state(), None, &[], None)
        .await
        .expect("plan a scan on the writer before the merge");

    let seen: Arc<parking_lot::Mutex<Option<ReleaseSeen>>> = Arc::default();
    *replica.test_reload_before_publish_hook.lock() = Some({
        let (writer, replica, seen) =
            (Arc::clone(&writer), Arc::clone(&replica), Arc::clone(&seen));
        Box::new(move || {
            Box::pin(async move {
                assert!(
                    writer
                        .compact_protected_snapshots_subset(usize::MAX)
                        .await
                        .expect("merge the protected snapshots"),
                    "precondition: the merge committed"
                );
                let table_id = replica.table_metadata.table_id.clone();
                replica
                    .catalog
                    .follow_commits(&table_id, 0)
                    .await
                    .expect("the replica's log follows the merge");
                // As a replica reads them to release what it followed.
                let (keys, at_commit) = replica
                    .catalog
                    .as_any()
                    .downcast_ref::<ObjectNativeCatalog>()
                    .expect("an object-native catalog")
                    .retired_files_to_release(&table_id)
                    .await
                    .expect("read the retirement record")
                    .expect("the replica's log holds the retirement record");
                assert!(!keys.is_empty(), "precondition: the merge retired files");
                let at_commit = Some(at_commit);
                let paths: HashSet<ObjectStorePath> = keys
                    .iter()
                    .map(|key| CayenneTableProvider::retired_file_location(&root, key))
                    .collect();
                let before = cached_for(&paths).await;
                replica.release_after_stale_scans(paths.clone(), None, at_commit);
                tokio::time::sleep(HELD_FOR).await;
                let during = cached_for(&paths).await;
                *seen.lock() = Some((paths, before, during));
            })
        })
    });
    replica
        .follow_committed_revision()
        .await
        .expect("the replica follows the writes");
    let (paths, before, during) = seen
        .lock()
        .take()
        .expect("the hook ran in the replica's reload");
    assert!(
        before > 0,
        "precondition: the retired files have cached segments"
    );
    assert_eq!(
        during, before,
        "the retired files' segments stay cached while a replica reload that read their \
         snapshots before the retirement has not published them"
    );
    // The reload published the snapshots it read, which the state its log
    // follows no longer holds; the next one publishes that state, and the
    // release is made.
    replica
        .follow_committed_revision()
        .await
        .expect("the replica follows the merge");
    wait_for_release(
        &paths,
        "once the replica published the state after the merge",
    )
    .await;
    drop(writer_hold);
}

/// Recovery of a committed write whose in-memory publication was cut short
/// reads the protected snapshots from the catalog, then publishes them in
/// memory. A merge of those snapshots that commits in between is released
/// only once nothing can still read their files: the release waits for the
/// recovery, which reads the protected snapshots again once the merge has
/// published, and is made once the recovery has published the merge's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_publish_in_progress_holds_the_release_of_files_it_read() {
    let provider = create("held_by_recovery_publish").await;
    let root = write_and_warm(&provider).await;
    // The view the warming scan cached pins the snapshots the merge retires;
    // the runtime's evictor drops a view left unserved for its idle window,
    // and this table has no evictor.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    assert!(
        !provider.scans_running(),
        "precondition: no scan or cached view pins a snapshot"
    );
    let before_merge: HashSet<String> = provider
        .protected_snapshots
        .load()
        .keys()
        .cloned()
        .collect();

    let seen: Arc<parking_lot::Mutex<Option<ReleaseSeen>>> = Arc::default();
    *provider.test_recovery_before_publish_hook.lock() = Some({
        let (provider, root, seen) = (Arc::clone(&provider), root.clone(), Arc::clone(&seen));
        Box::new(move || {
            Box::pin(async move {
                let paths = merge_and_observe(&provider, &root).await;
                let before = cached_for(&paths).await;
                tokio::time::sleep(HELD_FOR).await;
                let during = cached_for(&paths).await;
                *seen.lock() = Some((paths, before, during));
            })
        })
    });
    {
        let _writer = provider.write_lock().lock().await;
        provider
            .publish_recovered_protected_snapshots()
            .await
            .expect("publish the recovered protected snapshots");
    }
    let (paths, before, during) = seen
        .lock()
        .take()
        .expect("the hook ran in the recovery's publish");
    assert!(
        before > 0,
        "precondition: the retired files have cached segments"
    );
    assert_eq!(
        during, before,
        "the retired files' segments stay cached while a recovery that read their \
         snapshots before the merge has not published them"
    );
    let published: HashSet<String> = provider
        .protected_snapshots
        .load()
        .keys()
        .cloned()
        .collect();
    assert!(
        !published.is_empty() && published.is_disjoint(&before_merge),
        "the recovery published the merge's snapshot, none it read before the merge: \
         before {before_merge:?}, published {published:?}"
    );
    wait_for_release(
        &paths,
        "once the recovery published the protected snapshots after the merge",
    )
    .await;
}

/// A recovery's publish reads the protected snapshots from the catalog, then
/// stores them in memory. When a merge of those snapshots commits and publishes
/// in between, the recovery stores the snapshots the merge retired. Once their
/// files' retention has passed and the sweep deletes them, a scan must still
/// return every row once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_publish_overtaken_by_a_merge_keeps_every_row_readable() {
    let (provider, bucket, _) = create_in("stale_recovery_publish", Keys::Keyed).await;
    let root = write_and_warm(&provider).await;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let before_merge: HashSet<String> = provider
        .protected_snapshots
        .load()
        .keys()
        .cloned()
        .collect();

    let retired: Arc<parking_lot::Mutex<Option<HashSet<ObjectStorePath>>>> = Arc::default();
    *provider.test_recovery_before_publish_hook.lock() = Some({
        let (provider, root, retired) = (Arc::clone(&provider), root.clone(), Arc::clone(&retired));
        Box::new(move || {
            Box::pin(async move {
                let paths = merge_and_observe(&provider, &root).await;
                *retired.lock() = Some(paths);
            })
        })
    });
    {
        let _writer = provider.write_lock().lock().await;
        provider
            .publish_recovered_protected_snapshots()
            .await
            .expect("publish the recovered protected snapshots");
    }
    let retired = retired
        .lock()
        .take()
        .expect("the hook ran in the recovery's publish");
    let published: HashSet<String> = provider
        .protected_snapshots
        .load()
        .keys()
        .cloned()
        .collect();
    eprintln!(
        "protected before the merge {before_merge:?}, after the recovery's publish {published:?}"
    );

    // As once the retention of the retired files has passed.
    provider.reclaim_retired_snapshots_now().await;
    let mut deleted = 0;
    for path in &retired {
        if matches!(
            bucket.head(path).await,
            Err(object_store::Error::NotFound { .. })
        ) {
            deleted += 1;
        }
    }
    assert_eq!(
        deleted,
        retired.len(),
        "precondition: the sweep deleted every file the merge retired"
    );

    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .expect("register");
    let result = async {
        ctx.sql("SELECT count(*), coalesce(sum(v % 1000), 0) FROM t")
            .await?
            .collect()
            .await
    }
    .await;
    let batches = result.expect(
        "a scan after the sweep reads the table, though a recovery's publish overtaken by a \
         merge stored the snapshots the merge retired",
    );
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count is Int64")
        .value(0);
    let sum = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum is Int64")
        .value(0);
    assert_eq!(
        (count, sum),
        (WRITES * ROWS_PER_WRITE, expected_sum()),
        "every row once after the sweep"
    );
}

async fn count_and_sum(
    provider: &Arc<CayenneTableProvider>,
) -> datafusion_common::Result<(i64, i64)> {
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(provider) as Arc<dyn TableProvider>)?;
    let batches = ctx
        .sql("SELECT count(*), coalesce(sum(v % 1000), 0) FROM t")
        .await?
        .collect()
        .await?;
    let value = |i: usize| {
        batches[0]
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64")
            .value(0)
    };
    Ok((value(0), value(1)))
}

/// A scan of a snapshot memory names that the dataset's state no longer keeps
/// fails, naming the dataset, rather than reading the snapshot as empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_of_a_snapshot_the_state_no_longer_keeps_fails_naming_the_dataset() {
    const NAME: &str = "forgotten_snapshot_scan";
    let (provider, _, _) = create_in(NAME, Keys::Keyed).await;
    let root = write_and_warm(&provider).await;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let before_merge = provider.protected_snapshots.load_full();
    merge_and_observe(&provider, &root).await;
    provider.reclaim_retired_snapshots_now().await;
    assert_eq!(
        count_and_sum(&provider)
            .await
            .expect("scan after the merge"),
        (WRITES * ROWS_PER_WRITE, expected_sum()),
        "precondition: the merged table reads every row once"
    );

    // As a publisher that read the protected snapshots before the merge would.
    provider.protected_snapshots.store(before_merge);
    let error = count_and_sum(&provider)
        .await
        .expect_err("a scan of snapshots the state no longer keeps fails");
    let query_read = match error.find_root() {
        DataFusionError::External(source) => {
            source.downcast_ref::<crate::dataset_storage::QueryReadError>()
        }
        _ => None,
    };
    let Some(crate::dataset_storage::QueryReadError::SnapshotNotKept { dataset, .. }) = query_read
    else {
        panic!("expected a SnapshotNotKept query read error, got: {error}");
    };
    assert_eq!(dataset, NAME);
    assert_eq!(
        query_read.map(ToString::to_string),
        Some(crate::dataset_storage::snapshot_not_kept_message(NAME))
    );
}

/// Control for the test above: a table with no rows, whose current snapshot the
/// state keeps with no files, scans as empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_of_a_table_with_no_rows_returns_no_rows() {
    let (provider, _, _) = create_in("empty_table_scan", Keys::Keyed).await;
    assert_eq!(
        count_and_sum(&provider)
            .await
            .expect("scan the empty table"),
        (0, 0)
    );
}

/// An overwrite with no rows writes no file, so its new snapshot is neither in
/// the state nor in this process's record of what it wrote while it resolves
/// repeated keys: it still commits, and leaves the table with no rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_overwrite_of_a_keyed_table_commits_and_leaves_no_rows() {
    let (provider, _, _) = create_in("empty_keyed_overwrite", Keys::Keyed).await;
    upsert_write(&provider, 0).await;
    assert_eq!(
        count_and_sum(&provider)
            .await
            .expect("scan before the overwrite"),
        (
            ROWS_PER_WRITE,
            write_rows(0)
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64")
                .iter()
                .map(|v| v.expect("not null") % 1000)
                .sum::<i64>()
        ),
        "precondition: the write is readable"
    );
    let ctx = SessionContext::new();
    let source =
        datafusion::datasource::memory::MemorySourceConfig::try_new_exec(&[vec![]], schema(), None)
            .expect("empty overwrite source");
    let plan = provider
        .insert_into(&ctx.state(), source, InsertOp::Overwrite)
        .await
        .expect("overwrite plan");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("the empty overwrite commits");
    assert_eq!(
        count_and_sum(&provider)
            .await
            .expect("scan after the overwrite"),
        (0, 0)
    );
}

/// The sweep forgets a merge's retired files and the snapshots the merge
/// replaced in separate records. Forgetting the files first must not leave
/// those snapshots kept with no files, where a scan of one memory still
/// names would read it as empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_whose_files_are_forgotten_before_it_is_no_longer_kept() {
    const NAME: &str = "files_forgotten_first";
    let (provider, _, _) = create_in(NAME, Keys::Keyed).await;
    let root = write_and_warm(&provider).await;
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let before_merge = provider.protected_snapshots.load_full();
    merge_and_observe(&provider, &root).await;
    let table_id = provider.table_metadata.table_id.clone();
    let retired = provider
        .catalog
        .retired_files(&table_id)
        .await
        .expect("read the retirement record")
        .expect("the catalog keeps a retirement record");
    assert!(!retired.is_empty(), "precondition: the merge retired files");
    let native = provider
        .catalog
        .as_any()
        .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
        .expect("object-native catalog");
    let kept = |files: Option<Vec<crate::metadata::SnapshotFile>>| files.map(|f| f.len());
    for id in before_merge.keys() {
        let (files, _, _) = native
            .snapshot_files_and_index_runs(&table_id, id, false)
            .await
            .expect("list a replaced snapshot");
        assert!(
            kept(files).is_some_and(|n| n > 0),
            "precondition: the state keeps replaced snapshot {id} with its files"
        );
    }

    // The files' forget, as the sweep commits it, before any snapshot forget.
    assert!(
        provider
            .catalog
            .forget_retired_files(&table_id, &retired)
            .await
            .expect("forget the retired files"),
        "precondition: the forget committed"
    );
    for id in before_merge.keys() {
        let (files, _, _) = native
            .snapshot_files_and_index_runs(&table_id, id, false)
            .await
            .expect("list a replaced snapshot");
        assert_eq!(
            kept(files),
            None,
            "a replaced snapshot whose files are forgotten is no longer kept: {id}"
        );
    }

    provider.protected_snapshots.store(before_merge);
    let error = count_and_sum(&provider)
        .await
        .expect_err("a scan of snapshots whose files are forgotten fails");
    let query_read = match error.find_root() {
        DataFusionError::External(source) => {
            source.downcast_ref::<crate::dataset_storage::QueryReadError>()
        }
        _ => None,
    };
    assert!(
        matches!(
            query_read,
            Some(crate::dataset_storage::QueryReadError::SnapshotNotKept { dataset, .. }) if dataset == NAME
        ),
        "expected a SnapshotNotKept query read error naming {NAME}, got: {error}"
    );
}

/// A retired-file forget the sweep defers, because a change to the table is
/// buffered when it would commit, is retried once that change commits: with no
/// further write and no sweep asked for, the files leave the retirement record.
/// The pass is the follow-up the first, not-due pass armed for when the files
/// come due, so it is spent, and it is the only pass left: the replaced
/// snapshots are forgotten before the files come due, so no follow-up for them
/// waits, and the change retires nothing, so no retirement of its own queues a
/// pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forget_deferred_by_a_buffered_change_is_retried_after_it_commits() {
    a_deferred_forget_is_retried("forget_deferred", Deferral::BufferedChange).await;
}

/// The same pass with the forget deferred because a transaction across
/// datasets reserves the table: once the transaction is resolved, the follow-up
/// the pass armed retries the forget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forget_deferred_by_a_prepared_transaction_is_retried_after_it_resolves() {
    a_deferred_forget_is_retried("forget_deferred_reserved", Deferral::PreparedTransaction).await;
}

/// Runs the passes a merge leaves behind until one is left: the follow-up that
/// sweeps the retired files once their retention ends. The replaced snapshots
/// are forgotten by then, and no retired file is due.
///
/// The merge asks for a sweep after the cleanup grace, which this has run at
/// once, and a pass under way may still arm a follow-up for the time it read
/// before, so every turn ends those waits again.
async fn leave_only_the_retention_follow_up(provider: &CayenneTableProvider) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let claim = provider.claim_file_deletions();
        let replaced = provider
            .catalog
            .replaced_snapshots(&provider.table_metadata.table_id)
            .await
            .expect("read the replaced snapshots");
        let forget_waits = provider.replaced_snapshot_follow_up.lock().is_some();
        let sweep_in = provider
            .retired_snapshot_follow_up
            .due()
            .map(|due| due.saturating_duration_since(tokio::time::Instant::now()));
        let waits_for_retention =
            sweep_in.is_some_and(|wait| wait > CayenneTableProvider::SNAPSHOT_CLEANUP_GRACE);
        if claim.is_some()
            && replaced.as_ref().is_some_and(Vec::is_empty)
            && !forget_waits
            && waits_for_retention
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "precondition: within 30s only the follow-up for the files' retention is left: deletion claim free {}, replaced {replaced:?}, follow-up for them waits {forget_waits}, next sweep in {sweep_in:?}",
            claim.is_some()
        );
        drop(claim);
        provider.elapse_replaced_snapshot_retention();
        if !waits_for_retention {
            provider
                .retired_snapshot_follow_up
                .hasten(tokio::time::Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn a_deferred_forget_is_retried(name: &'static str, deferral: Deferral) {
    let (provider, _, _) = create_in(name, Keys::Keyed).await;
    let root = write_and_warm(&provider).await;
    merge_and_observe(&provider, &root).await;
    let table_id = provider.table_metadata.table_id.clone();
    let (catalog, id) = (&provider.catalog, &table_id);
    let retired = move || async move {
        catalog
            .retired_files(id)
            .await
            .expect("read the retirement record")
            .expect("the catalog keeps a retirement record")
    };
    let before = retired().await;
    assert!(!before.is_empty(), "precondition: the merge retired files");

    let settled = provider.hold_compaction().await;
    // The first pass starts the files' timers and is not due: it would run the
    // hooks with nothing deleted, so they are installed after it.
    provider.sweep_retired_files_now().await;
    leave_only_the_retention_follow_up(&provider).await;
    assert_eq!(
        retired().await,
        before,
        "precondition: forgetting the replaced snapshots leaves every retired file retired"
    );
    let DeferringHooks {
        after_deletes,
        finished,
    } = install_deferring_hooks(&provider, &table_id, deferral);

    // Ending the retention hastens that follow-up, which runs the pass.
    provider.elapse_data_file_retention();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !finished.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "precondition: within 30s the follow-up sweep deferred its forget, deleted retired files, and ended the deferral"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(settled);
    assert_eq!(
        after_deletes.lock().clone(),
        Some(before.clone()),
        "precondition: the forget deferred, so every file is still retired after the deletes"
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let left = retired().await;
        if left.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the deferred forget was never retried: {} file(s) still retired 30s after the deferral ended: {left:?}",
            left.len()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Two observers that read the retired set on either side of a commit can
/// finish in the other order. The older read, applied last, leaves the timers
/// of the files that commit retired as they are, so their retention is not
/// restarted. A newer read that no longer names a file stops timing it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_retired_set_observed_last_keeps_the_newer_sets_timers() {
    let (provider, _, _) = create_in("older_retired_set_last", Keys::Keyed).await;
    let kept = "kept_00000.vortex".to_string();
    let retired_between = "retired_between_00000.vortex".to_string();

    provider
        .observe_retired_files(&[kept.clone(), retired_between.clone()], Some(2))
        .await;
    let started = provider
        .retired_file_timer(&retired_between)
        .expect("the newer set times the file its commit retired");

    tokio::time::sleep(Duration::from_millis(20)).await;
    provider
        .observe_retired_files(std::slice::from_ref(&kept), Some(1))
        .await;
    assert_eq!(
        provider.retired_file_timer(&retired_between),
        Some(started),
        "an older retired set observed last restarted the retention of a file a later commit retired"
    );

    provider
        .observe_retired_files(std::slice::from_ref(&kept), Some(3))
        .await;
    assert_eq!(
        provider.retired_file_timer(&retired_between),
        None,
        "a newer retired set that no longer names a file stops timing it"
    );
    assert!(provider.retired_file_timer(&kept).is_some());
}

/// A retired-file sweep that comes due while another holder has the deletion
/// claim runs once the claim is free: with no further write and no sweep asked
/// for, the retired files are deleted and leave the retirement record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sweep_due_while_the_deletion_claim_is_held_runs_once_it_is_free() {
    let (provider, _, _) = create_in("sweep_claim_held", Keys::Keyed).await;
    let root = write_and_warm(&provider).await;
    merge_and_observe(&provider, &root).await;
    let table_id = provider.table_metadata.table_id.clone();
    let (catalog, id) = (&provider.catalog, &table_id);
    let retired = move || async move {
        catalog
            .retired_files(id)
            .await
            .expect("read the retirement record")
            .expect("the catalog keeps a retirement record")
    };
    assert!(
        !retired().await.is_empty(),
        "precondition: the merge retired files"
    );

    // The first pass starts the files' timers and is not due, and arms the
    // follow-up for when they come due.
    provider.sweep_retired_files_now().await;
    leave_only_the_retention_follow_up(&provider).await;

    let deadline = Instant::now() + Duration::from_secs(30);
    let held = loop {
        if let Some(held) = provider.claim_file_deletions() {
            break held;
        }
        assert!(
            Instant::now() < deadline,
            "precondition: within 30s no pass holds the deletion claim"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let refused = crate::provider::table::retired_sweep_claim_refusals();
    provider.elapse_data_file_retention();
    let deadline = Instant::now() + Duration::from_secs(30);
    while crate::provider::table::retired_sweep_claim_refusals() == refused {
        assert!(
            Instant::now() < deadline,
            "precondition: within 30s the retired-file sweep came due and found the claim held"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(held);

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let left = retired().await;
        if left.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the sweep that came due while the deletion claim was held never ran: {} file(s) still retired 30s after the claim was freed: {left:?}",
            left.len()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The transaction the reserving hooks prepare and abort.
const RESERVING_TXN: &str = "reserving-txn";

fn object_native(
    catalog: &Arc<dyn crate::catalog::MetadataCatalog>,
) -> &crate::metastore::object_native::ObjectNativeCatalog {
    catalog
        .as_any()
        .downcast_ref::<crate::metastore::object_native::ObjectNativeCatalog>()
        .expect("the table's state is kept in the object-native location")
}

/// What the deferring hooks report: the retirement record the second hook read
/// after the deletes, and whether it has read it.
struct DeferringHooks {
    after_deletes: Arc<ParkingMutex<Option<Vec<String>>>>,
    finished: Arc<AtomicBool>,
}

/// What keeps the sweep's forget from committing while the hooks run.
#[derive(Clone, Copy)]
enum Deferral {
    /// A change to the table, buffered before the forget and committed after.
    BufferedChange,
    /// A transaction across datasets, prepared on the table before the forget
    /// and aborted after.
    PreparedTransaction,
}

/// Hooks that make the next sweep pass that deletes retired files defer its
/// forget: the first starts `deferral` just before the forget, and the second
/// ends it after the deletes and reads the retirement record. Returns that
/// record and a flag set once it is read: a hook leaves its slot before it
/// runs.
fn install_deferring_hooks(
    provider: &CayenneTableProvider,
    table_id: &str,
    deferral: Deferral,
) -> DeferringHooks {
    // Set once the deferral starts, so the second hook records only a pass that
    // ran the first.
    let buffered = Arc::new(AtomicBool::new(false));
    let prepared: Arc<ParkingMutex<Option<Vec<String>>>> = Arc::new(ParkingMutex::new(None));
    {
        let catalog = Arc::clone(&provider.catalog);
        let table_id = table_id.to_string();
        let buffered = Arc::clone(&buffered);
        let prepared = Arc::clone(&prepared);
        *provider.test_before_forget_retired_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                match deferral {
                    Deferral::BufferedChange => {
                        crate::catalog::with_deferred_commits(
                            catalog.increment_sequence_number(&table_id),
                        )
                        .await
                        .expect("buffer a change to the table");
                    }
                    Deferral::PreparedTransaction => {
                        let footprint = object_native(&catalog)
                            .prepare_for_test(&table_id, RESERVING_TXN, i64::MAX / 2)
                            .await
                            .expect("prepare a transaction on the table");
                        *prepared.lock() = Some(footprint);
                    }
                }
                buffered.store(true, Ordering::Release);
            })
        }));
    }
    let after_deletes: Arc<ParkingMutex<Option<Vec<String>>>> = Arc::new(ParkingMutex::new(None));
    let finished = Arc::new(AtomicBool::new(false));
    {
        let catalog = Arc::clone(&provider.catalog);
        let table_id = table_id.to_string();
        let after_deletes = Arc::clone(&after_deletes);
        let finished = Arc::clone(&finished);
        let prepared = Arc::clone(&prepared);
        *provider.test_after_retired_deletes_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                if !buffered.load(Ordering::Acquire) {
                    return;
                }
                match deferral {
                    Deferral::BufferedChange => catalog
                        .commit_pending()
                        .await
                        .expect("commit the buffered change"),
                    Deferral::PreparedTransaction => {
                        let footprint = prepared
                            .lock()
                            .take()
                            .expect("the first hook prepared the transaction");
                        object_native(&catalog)
                            .resolve_for_test(&table_id, RESERVING_TXN, footprint, false)
                            .await
                            .expect("abort the prepared transaction");
                    }
                }
                *after_deletes.lock() = catalog
                    .retired_files(&table_id)
                    .await
                    .expect("read the retirement record");
                finished.store(true, Ordering::Release);
            })
        }));
    }
    DeferringHooks {
        after_deletes,
        finished,
    }
}

/// A store that refuses every delete of the paths in `refused`, counting each
/// refusal, and passes everything else through.
struct RefusedDeletes {
    inner: Arc<dyn ObjectStore>,
    refused: Arc<ParkingMutex<HashSet<ObjectStorePath>>>,
    refusals: Arc<AtomicUsize>,
}

impl std::fmt::Debug for RefusedDeletes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RefusedDeletes")
    }
}

impl std::fmt::Display for RefusedDeletes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RefusedDeletes")
    }
}

#[async_trait::async_trait]
impl ObjectStore for RefusedDeletes {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectStorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>> {
        use futures::StreamExt as _;
        let inner = Arc::clone(&self.inner);
        let refused = Arc::clone(&self.refused);
        let refusals = Arc::clone(&self.refusals);
        locations
            .flat_map(move |location| match location {
                Ok(path) if refused.lock().contains(&path) => {
                    refusals.fetch_add(1, Ordering::AcqRel);
                    futures::stream::iter([Err(object_store::Error::Generic {
                        store: "RefusedDeletes",
                        source: format!("the test refuses the delete of {path}").into(),
                    })])
                    .boxed()
                }
                other => inner.delete_stream(futures::stream::iter([other]).boxed()),
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectStorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectStorePath,
        to: &ObjectStorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn install_metrics() -> telemetry::metrics_reader::MetricsReader {
    let reader = telemetry::metrics_reader::MetricsReader::new_cumulative();
    opentelemetry::global::set_meter_provider(
        opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(reader.clone())
            .build(),
    );
    reader
}

/// The cumulative value of counter `name` for table `table` and `op`.
fn counter(
    reader: &telemetry::metrics_reader::MetricsReader,
    name: &str,
    table: &str,
    op: &str,
) -> u64 {
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::reader::MetricReader as _;
    let mut resource_metrics = ResourceMetrics::default();
    reader
        .collect(&mut resource_metrics)
        .expect("collect metrics");
    let mut total = 0;
    for metric in resource_metrics
        .scope_metrics()
        .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
    {
        if metric.name() != name {
            continue;
        }
        if let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() {
            for point in sum.data_points() {
                let label = |key: &str| {
                    point
                        .attributes()
                        .find(|attribute| attribute.key.as_str() == key)
                        .map_or_default(|attribute| attribute.value.as_str().to_string())
                };
                if label("table") == table && label("op") == op {
                    total += point.value();
                }
            }
        }
    }
    total
}

/// A retired data file whose delete fails in one pass is counted at its stored
/// size when a later pass deletes it, though the pass that failed meanwhile
/// forgot the replaced snapshot whose entry was the only record of its size.
/// Every retired file is counted at its stored size: the expected bytes are
/// the store's own sizes of the objects, read before the sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retired_file_deleted_after_the_snapshot_naming_it_is_forgotten_counts_its_size() {
    const NAME: &str = "size_after_snapshot_forget";
    let refused = Arc::new(ParkingMutex::new(HashSet::new()));
    let refusals = Arc::new(AtomicUsize::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(RefusedDeletes {
        inner: Arc::new(InMemory::new()),
        refused: Arc::clone(&refused),
        refusals: Arc::clone(&refusals),
    });
    let reader = install_metrics();
    let (provider, store, _) = create_on(NAME, Keys::Keyed, store).await;
    let root = write_and_warm(&provider).await;
    merge_and_observe(&provider, &root).await;
    let table_id = provider.table_metadata.table_id.clone();
    let (catalog, id) = (&provider.catalog, &table_id);
    let retired = move || async move {
        catalog
            .retired_files(id)
            .await
            .expect("read the retirement record")
            .expect("the catalog keeps a retirement record")
    };
    let named = || async {
        provider
            .catalog
            .get_all_snapshot_files(&table_id)
            .await
            .expect("read the manifest entries")
            .into_iter()
            .map(|row| provider.data_file_key(&row.snapshot_id, &row.file_path))
            .collect::<HashSet<String>>()
    };
    let keys = retired().await;
    let mut stored: HashMap<String, u64> = HashMap::new();
    for key in &keys {
        let location = CayenneTableProvider::retired_file_location(&root, key);
        let meta = store
            .head(&location)
            .await
            .expect("precondition: every retired file is stored");
        stored.insert(key.clone(), meta.size);
    }
    let before = named().await;
    let b = keys
        .iter()
        .find(|key| before.contains(*key))
        .expect("precondition: a replaced snapshot names a retired data file")
        .clone();
    refused
        .lock()
        .insert(CayenneTableProvider::retired_file_location(&root, &b));

    let settled = provider.hold_compaction().await;
    provider.sweep_retired_files_now().await;
    provider.elapse_data_file_retention();
    provider.sweep_retired_files_now().await;
    assert!(
        refusals.load(Ordering::Acquire) > 0,
        "precondition: a pass tried to delete {b} and was refused"
    );
    assert!(
        !named().await.contains(&b),
        "precondition: the pass forgot the replaced snapshot, so no entry names {b}"
    );
    assert!(
        retired().await.contains(&b),
        "precondition: {b} is still retired"
    );
    let counted_before = counter(
        &reader,
        "cayenne_maintenance_reclaimed_bytes_total",
        NAME,
        "retired_dir_sweep",
    );

    refused.lock().clear();
    provider.elapse_data_file_retention();
    provider.sweep_retired_files_now().await;
    drop(settled);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let left = retired().await;
        if left.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "precondition: every retired file is deleted and forgotten within 30s: {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    for key in &keys {
        let location = CayenneTableProvider::retired_file_location(&root, key);
        assert!(
            matches!(
                store.head(&location).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "precondition: retired file {key} is deleted"
        );
    }
    let counted = counter(
        &reader,
        "cayenne_maintenance_reclaimed_bytes_total",
        NAME,
        "retired_dir_sweep",
    );
    assert_eq!(
        counted - counted_before,
        stored[&b],
        "the later pass counts {b} at its stored size"
    );
    assert_eq!(
        counted,
        stored.values().sum::<u64>(),
        "every retired file is counted at its stored size: {stored:?}"
    );
}

/// The size each file is retired at survives the dataset log's checkpoint and
/// replay: a reader that opens the log from storage alone, from a checkpoint
/// taken after the merge, holds every retired file at the size of its object
/// in the store, and holds the same retired set as the writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retired_file_sizes_survive_a_checkpoint_and_replay() {
    const NAME: &str = "retired_sizes_checkpoint";
    let config = NativeCatalogConfig {
        log: object_store_occ::headlog::HeadLogConfig {
            batch_max_records: 1,
            max_listed_batches: 2,
            ..object_store_occ::headlog::HeadLogConfig::default()
        },
        checkpoint_after_batches: 1,
        ..NativeCatalogConfig::default()
    };
    let (provider, store, _) =
        create_on_with(NAME, Keys::Keyed, Arc::new(InMemory::new()), config).await;
    let root = write_and_warm(&provider).await;
    merge_and_observe(&provider, &root).await;
    let table_id = provider.table_metadata.table_id.clone();
    let native = provider
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("object-native catalog");
    let (_, retired_at) = native
        .retired_file_sizes_at(&table_id)
        .await
        .expect("read the retirement record")
        .expect("the retirement record is settled");
    // Later commits seal batches above the merge, so a checkpoint covers it.
    for k in WRITES..WRITES + 3 {
        upsert_write(&provider, k).await;
    }
    let (writer, _) = native
        .retired_file_sizes_at(&table_id)
        .await
        .expect("read the retirement record")
        .expect("the retirement record is settled");
    assert!(!writer.is_empty(), "precondition: the merge retired files");

    let (state, checkpoint) = crate::metastore::object_native::replayed_dataset_at(
        Arc::clone(&store),
        &ObjectStorePath::from(CATALOG_PREFIX),
        NAME,
    )
    .await
    .expect("replay the dataset log")
    .expect("the registry holds the dataset");
    assert!(
        checkpoint.is_some_and(|floor| floor >= retired_at),
        "precondition: the replay starts from a checkpoint at or above commit {retired_at}, which retired the files: {checkpoint:?}"
    );
    let replayed: Vec<(String, u64)> = state.tables[&table_id]
        .retired
        .iter()
        .map(|(key, size)| (key.clone(), *size))
        .collect();
    assert_eq!(
        replayed, writer,
        "the replayed retired set is the writer's, sizes and all"
    );
    for (key, size) in &replayed {
        let location = CayenneTableProvider::retired_file_location(&root, key);
        let stored = store
            .head(&location)
            .await
            .unwrap_or_else(|error| panic!("retired file {key} is stored: {error}"));
        assert_eq!(
            *size, stored.size,
            "retired file {key} is held at the size of its object"
        );
    }
}
