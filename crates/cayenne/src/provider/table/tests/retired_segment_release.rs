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
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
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
    create_with(
        name,
        Some(OnConflict::Upsert(ColumnReference::new(vec![
            "id".to_string(),
        ]))),
    )
    .await
}

/// [`create`] with the given conflict action. With none, a write appends its
/// file to the current snapshot, where a compaction replaces it in place.
async fn create_with(
    name: &'static str,
    on_conflict: Option<OnConflict>,
) -> Arc<CayenneTableProvider> {
    require_process_per_test("it installs the process-wide segment cache");
    // The cache `spiced` installs at startup, which Cayenne's scans share.
    vortex_datafusion::install_process_segment_cache(64 * 1024 * 1024);
    assert!(
        vortex_datafusion::process_segment_cache_capacity_bytes().is_some(),
        "precondition: the process-wide segment cache is installed"
    );
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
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
            primary_key: vec!["id".to_string()],
            on_conflict,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::File,
                deletion_mode: DeletionMode::Key,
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
    provider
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

/// Waits until the queue has fixed which pins each queued release waits for,
/// so a scan planned after this is one none of them waits for.
async fn wait_until_pins_fixed(provider: &CayenneTableProvider) {
    let deadline = Instant::now() + RELEASE_DEADLINE;
    loop {
        let fixed = {
            let releases = provider.retired_releases.lock();
            !releases.waiting.is_empty()
                && releases
                    .waiting
                    .iter()
                    .all(|waiting| waiting.first_later_pin.is_some())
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
    let provider = create_with("held_in_place", None).await;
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
        provider.release_after_stale_scans(retired.clone(), None);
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
/// the queue waits for it, fixes the release's pin boundary, and releases the
/// files once nothing pins a retired snapshot: long before the deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_waits_for_the_fence_while_captures_overlap() {
    let provider = create("fence_wait").await;
    let root = write_and_warm(&provider).await;
    // No pin is left to hold the release once its boundary is fixed.
    provider.evict_stale_scan_view(Instant::now() + Duration::from_secs(3_600));
    let stop = Arc::new(AtomicBool::new(false));
    let captures =
        hold_fence_with_overlapping_reads(Arc::clone(&provider.listing_fence), Arc::clone(&stop));
    let retired = merge_and_observe(&provider, &root).await;
    let before = cached_for(&retired).await;
    assert!(
        before > 0,
        "precondition: the retired files have cached segments"
    );
    assert!(
        !provider.stale_scans_running(),
        "precondition: no pin holds the release"
    );
    // Trying alone never gets the fence while the captures overlap.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        cached_for(&retired).await,
        before,
        "precondition: the queue has not taken the fence by trying"
    );
    wait_for_release(&retired, "with captures overlapping").await;
    stop.store(true, Ordering::Release);
    captures.await.expect("the overlapping captures end");
}
