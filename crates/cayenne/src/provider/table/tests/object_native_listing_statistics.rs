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

//! A table in the object-native location scans from its manifest, and the
//! first scan after its file set changes, or after a refresh expires the
//! listing, rebuilds the listing. The rebuild takes the statistics of every
//! file it still lists from the previous listing, so it collects only the new
//! files' statistics, however few of the others the per-file statistics cache
//! still holds: an LRU smaller than the table evicts every entry on an in-order
//! pass, as these tests do at once. The replica tests in `staged_files` follow
//! the writer through the same refresh.

use super::*;
use crate::metadata::ObjectStoreConfig;
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
const ROWS_PER_WRITE: i64 = 50;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// An append-only table in the object-native location of an in-memory store,
/// with one file per append and no compaction it does not ask for.
async fn placed(name: &str) -> CayenneTableProvider {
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
            store: bucket,
        })
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: vec![],
            on_conflict: None,
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_background_interval_ms: 0,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the placed table");
    assert!(
        provider.data_in_object_native_location() && provider.scans_from_manifest(),
        "precondition: the table's scans read only its manifest"
    );
    provider
}

/// Appends write `k`: ids `k * 50 .. (k + 1) * 50`, as one file.
async fn append(provider: &CayenneTableProvider, k: i64) {
    let ids: Vec<i64> = (k * ROWS_PER_WRITE..(k + 1) * ROWS_PER_WRITE).collect();
    let values: Vec<i64> = ids.iter().map(|id| id * 10).collect();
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

/// The ids of the first `writes` appends.
fn ids(writes: i64) -> Vec<i64> {
    (0..writes * ROWS_PER_WRITE).collect()
}

/// How many files' statistics scans have collected, from a recorded blob or a
/// footer, rather than taken from the cache or a previous listing.
fn collected(provider: &CayenneTableProvider) -> u64 {
    let counters = provider.scan_file_statistics_counters();
    counters.persisted_hits + counters.footer_reads
}

/// The exact row count of each file the cached listing lists, smallest first.
fn listed_row_counts(provider: &CayenneTableProvider) -> Vec<usize> {
    let listing = provider
        .cached_snapshot_listing
        .load_full()
        .expect("a scan stored its listing");
    let mut rows: Vec<usize> = listing
        .files
        .iter()
        .map(|file| {
            *file
                .statistics
                .as_ref()
                .and_then(|statistics| statistics.num_rows.get_value())
                .expect("an exact row count")
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// The statistics the cached listing holds for the file the rows `0..50`
/// were written to.
fn first_file_statistics(provider: &CayenneTableProvider) -> Arc<Statistics> {
    let listing = provider
        .cached_snapshot_listing
        .load_full()
        .expect("a scan stored its listing");
    listing
        .files
        .iter()
        .find(|file| {
            file.statistics.as_ref().is_some_and(|statistics| {
                statistics.column_statistics[0].min_value
                    == datafusion_common::stats::Precision::Exact(ScalarValue::Int64(Some(0)))
                    || statistics.column_statistics[0].min_value
                        == datafusion_common::stats::Precision::Inexact(ScalarValue::Int64(Some(0)))
            })
        })
        .and_then(|file| file.statistics.clone())
        .expect("the first write's file")
}

/// Deletes the rows with `ids`.
async fn delete_ids(provider: &CayenneTableProvider, ids: &[i64]) {
    let ctx = SessionContext::new();
    let predicate = ids
        .iter()
        .map(|id| col("id").eq(lit_i64(*id)))
        .reduce(Expr::or)
        .expect("ids to delete");
    let delete = provider
        .delete_from(&ctx.state(), vec![predicate])
        .await
        .expect("delete plan");
    collect(delete, ctx.task_ctx())
        .await
        .expect("execute the delete");
}

#[expect(clippy::cast_possible_truncation, reason = "ROWS_PER_WRITE is 50")]
const FULL: usize = ROWS_PER_WRITE as usize;

#[tokio::test]
async fn a_listing_rebuilt_after_an_append_or_a_compaction_collects_only_new_files_statistics() {
    let provider = placed("listing_statistics_carry").await;
    for k in 0..4 {
        append(&provider, k).await;
    }
    assert_eq!(scan_sorted_ids(&provider).await, ids(4));

    provider.scan_file_statistics.clear();
    let before = collected(&provider);
    append(&provider, 4).await;
    assert_eq!(scan_sorted_ids(&provider).await, ids(5));
    assert_eq!(
        collected(&provider) - before,
        1,
        "after an append, only the appended file's statistics are collected"
    );

    // A subset pass merges the first two files and carries the other three
    // into its new snapshot under their keys.
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Relaxed);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    assert_eq!(files.len(), 5, "fixture: one file per append");
    let candidate = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: files[..2].iter().map(|(path, _)| path.as_str()).collect(),
        total_bytes: files[..2].iter().map(|(_, size)| *size).sum(),
    };
    assert!(provider.can_subset_rewrite_current_small_files(&candidate, &files));
    assert!(
        provider
            .rewrite_current_snapshot_small_file_subset(
                &candidate,
                &files,
                &snapshot_id,
                generation
            )
            .await
            .expect("the subset rewrite runs"),
        "the subset rewrite commits"
    );
    assert_ne!(provider.get_current_snapshot_id(), snapshot_id);

    provider.scan_file_statistics.clear();
    let before = collected(&provider);
    assert_eq!(scan_sorted_ids(&provider).await, ids(5));
    assert_eq!(
        collected(&provider) - before,
        1,
        "after a compaction, only its output file's statistics are collected"
    );
}

#[tokio::test]
async fn an_append_keeps_the_old_file_list_alive_only_through_replacement_planning() {
    let provider = placed("listing_source_lifetime").await;
    append(&provider, 0).await;
    assert_eq!(scan_sorted_ids(&provider).await, ids(1));
    let old = latest_scan_view(&provider);
    let source = Arc::downgrade(&old.raw.warm_files.files);
    let during_build = std::sync::Weak::clone(&source);

    append(&provider, 1).await;
    // Release the replaced view deterministically while its successor is being built.
    *provider.test_post_snapshot_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let view = Arc::downgrade(&old);
            drop(old);
            assert!(view.upgrade().is_none(), "the old view was released");
            assert!(
                during_build.upgrade().is_some(),
                "the planner still holds the old file list"
            );
        })
    }));
    assert_eq!(scan_sorted_ids(&provider).await, ids(2));
    assert!(provider.test_post_snapshot_list_hook.lock().is_none());
    tokio::time::timeout(Duration::from_secs(10), async {
        while source.strong_count() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the old file list is released after planning");
}

/// A cancelled release cannot leave a large synchronous drop on the worker.
#[test]
fn releasing_a_listing_yields_and_frees_the_rest_off_the_worker_on_cancellation() {
    let caller = std::thread::current().id();
    let (sender, freed_on) = std::sync::mpsc::channel();
    let probe = Arc::new(DropThreadProbe::default());
    probe.report_to(sender);
    let remaining = Arc::downgrade(&probe);
    let mut file = PartitionedFile::new("file", 1);
    file.extensions.insert_arc(probe);
    let files = Arc::new(vec![file; 1_024]);
    let source = PreviousListingSource::new(Some(files));

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("current-thread runtime");
    runtime.block_on(async {
        let mut release = Box::pin(source.release());
        assert!(futures::poll!(&mut release).is_pending());
        assert!(
            (1..1_024).contains(&remaining.strong_count()),
            "cleanup yielded after freeing some files"
        );
        drop(release);
    });
    assert_ne!(
        freed_on
            .recv_timeout(Duration::from_secs(10))
            .expect("the last file was freed"),
        caller,
        "the cancelled task left the remaining frees to the blocking pool"
    );
}

/// A listing refresh (maintenance, a primary-key inline flush, a replica's
/// reload) expires the cached listing. The rebuild after it still takes the
/// statistics of every file it already listed from the expired listing.
#[tokio::test]
async fn a_listing_rebuilt_after_a_refresh_collects_only_new_files_statistics() {
    let provider = placed("listing_statistics_refresh").await;
    for k in 0..4 {
        append(&provider, k).await;
    }
    assert_eq!(scan_sorted_ids(&provider).await, ids(4));

    provider.scan_file_statistics.clear();
    let before = collected(&provider);
    append(&provider, 4).await;
    provider
        .refresh_listing_table()
        .await
        .expect("refresh the listing");
    assert_eq!(scan_sorted_ids(&provider).await, ids(5));
    assert_eq!(
        collected(&provider) - before,
        1,
        "after a refresh, only the appended file's statistics are collected"
    );
}

/// A listing lends its files' statistics as they were before deletes, and the
/// next listing applies its own scan's. Deletes installed without a statistics
/// clear, as a keyed upsert's are, leave every lent statistic valid: the next
/// listing collects none, and the file the delete reaches counts its live rows.
#[tokio::test]
async fn a_listing_under_new_position_deletes_applies_them_to_the_statistics_it_takes() {
    use crate::provider::deletion_strategy::{PositionBitmap, PositionDeletionVector};
    use roaring::RoaringBitmap;

    let provider = placed("listing_statistics_positions").await;
    for k in 0..3 {
        append(&provider, k).await;
    }
    assert_eq!(scan_sorted_ids(&provider).await, ids(3));
    let listing = provider
        .unexpired_snapshot_listing()
        .expect("the scan stored its listing");
    let first = listing.files[0].object_meta.location.to_string();
    provider
        .pk_deletion_strategy
        .position_cache()
        .store(Arc::new(PositionBitmap::from([(
            first,
            Arc::new(PositionDeletionVector::new(RoaringBitmap::from_iter([
                0_u32,
            ]))),
        )])));

    provider.scan_file_statistics.clear();
    provider
        .refresh_listing_table()
        .await
        .expect("refresh the listing");
    let before = collected(&provider);
    assert_eq!(
        scan_sorted_ids(&provider).await.len(),
        ids(3).len() - 1,
        "the delete hides one row"
    );
    assert_eq!(
        collected(&provider) - before,
        0,
        "the listing takes every file's statistics from the previous one"
    );
    assert_eq!(
        listed_row_counts(&provider),
        vec![FULL - 1, FULL, FULL],
        "the file the delete reaches counts its live rows"
    );
}

/// A position delete changes which rows a file holds, not its statistics before
/// deletes, so it keeps them: the next listing collects none, applies the
/// delete to the one it reaches, and counts the rows the delete left.
#[tokio::test]
async fn a_listing_after_a_position_delete_collects_no_statistics() {
    let provider = placed("listing_statistics_delete").await;
    for k in 0..3 {
        append(&provider, k).await;
    }
    assert_eq!(scan_sorted_ids(&provider).await, ids(3));

    provider.scan_file_statistics.clear();
    delete_ids(&provider, &[0]).await;
    let before = collected(&provider);
    assert_eq!(scan_sorted_ids(&provider).await, ids(3)[1..].to_vec());
    assert_eq!(
        collected(&provider) - before,
        0,
        "the delete keeps every file's statistics"
    );
    assert_eq!(
        listed_row_counts(&provider),
        vec![FULL - 1, FULL, FULL],
        "the file the delete reaches counts its live rows"
    );
}

/// An append that lands while a cold listing is built leaves that listing
/// unable to answer a later scan, but its statistics are still its files'. At
/// a steady append rate a cold build over many files may never finish between
/// two commits, so it is kept to lend them: the next listing collects only the
/// appended file's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listing_an_append_overtakes_still_lends_its_statistics() {
    let provider = placed("listing_statistics_overtaken").await;
    for k in 0..4 {
        append(&provider, k).await;
    }
    provider.clear_scan_file_statistics_cache();
    let writer = provider.clone_for_write();
    *provider.test_post_snapshot_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            append(&writer, 4).await;
        })
    }));
    assert_eq!(
        scan_sorted_ids(&provider).await,
        ids(4),
        "the overtaken listing answers the scan that built it"
    );

    provider.scan_file_statistics.clear();
    let before = collected(&provider);
    assert_eq!(scan_sorted_ids(&provider).await, ids(5));
    assert_eq!(
        collected(&provider) - before,
        1,
        "only the appended file's statistics are collected"
    );
}

/// A listing that applied a file's deletion vector lends the applied
/// statistics to a listing of the same vector, and the statistics before
/// deletes to a listing of a new one: a rebuild under the same deletes counts
/// the same live rows, a second delete one fewer, and no file is collected
/// again.
#[tokio::test]
async fn a_listing_applies_each_files_deletes_once_across_rebuilds() {
    let provider = placed("listing_statistics_rebuilds").await;
    for k in 0..3 {
        append(&provider, k).await;
    }
    assert_eq!(scan_sorted_ids(&provider).await, ids(3));
    delete_ids(&provider, &[0]).await;
    assert_eq!(scan_sorted_ids(&provider).await, ids(3)[1..].to_vec());
    assert_eq!(listed_row_counts(&provider), vec![FULL - 1, FULL, FULL]);
    let applied = first_file_statistics(&provider);

    provider.scan_file_statistics.clear();
    let before = collected(&provider);
    provider
        .refresh_listing_table()
        .await
        .expect("refresh the listing");
    assert_eq!(scan_sorted_ids(&provider).await, ids(3)[1..].to_vec());
    assert_eq!(
        listed_row_counts(&provider),
        vec![FULL - 1, FULL, FULL],
        "a rebuild under the same deletes applies them once"
    );
    assert!(
        Arc::ptr_eq(&first_file_statistics(&provider), &applied),
        "a rebuild under the same vector takes the statistics it applied"
    );

    delete_ids(&provider, &[1]).await;
    assert_eq!(scan_sorted_ids(&provider).await, ids(3)[2..].to_vec());
    assert_eq!(
        listed_row_counts(&provider),
        vec![FULL - 2, FULL, FULL],
        "a second delete is applied to the statistics before deletes"
    );
    assert_eq!(
        collected(&provider) - before,
        0,
        "no file's statistics are collected again"
    );
}

/// A position delete changes the live deletes without moving the directory
/// generation or the listing-cache epoch. A build it overtakes no longer
/// answers a scan, and does not replace the listing a scan under the delete
/// stored meanwhile, which does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listing_a_delete_overtakes_does_not_replace_the_newer_one() {
    let provider = placed("listing_statistics_newer_kept").await;
    for k in 0..3 {
        append(&provider, k).await;
    }
    provider.clear_scan_file_statistics_cache();
    let newer = provider.clone_for_write();
    *provider.test_post_snapshot_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            delete_ids(&newer, &[0]).await;
            assert_eq!(scan_sorted_ids(&newer).await, ids(3)[1..].to_vec());
        })
    }));
    assert_eq!(
        scan_sorted_ids(&provider).await,
        ids(3),
        "the overtaken build answers the scan that built it"
    );

    let live = provider.pk_deletion_strategy.position_cache().load_full();
    let held = provider
        .unexpired_snapshot_listing()
        .expect("a listing is stored");
    assert!(
        std::ptr::eq(held.positions.as_ptr(), Arc::as_ptr(&live)),
        "the slot keeps the listing built under the delete"
    );
}

/// A statistics clear empties the listing slot, and a build that sampled the
/// statistics generation before the clear does not fill it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statistics_clear_leaves_the_listing_slot_empty() {
    let provider = placed("listing_statistics_clear_empties").await;
    for k in 0..3 {
        append(&provider, k).await;
    }
    assert_eq!(scan_sorted_ids(&provider).await, ids(3));
    append(&provider, 3).await;
    let clearing = provider.clone_for_write();
    *provider.test_post_snapshot_list_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            clearing.clear_scan_file_statistics_cache();
            assert!(
                clearing.cached_snapshot_listing.load().is_none(),
                "the clear empties the slot"
            );
        })
    }));
    assert_eq!(scan_sorted_ids(&provider).await, ids(4));
    assert!(
        provider.cached_snapshot_listing.load().is_none(),
        "the build the clear overtook does not store its listing"
    );
}

/// A build that checked the listing-cache epoch before a statistics clear can
/// store its listing after it. The next listing must not take that listing's
/// statistics: the clear may have invalidated what they describe.
#[tokio::test]
async fn a_listing_from_before_a_statistics_clear_lends_no_statistics() {
    let provider = placed("listing_statistics_fence").await;
    for k in 0..3 {
        append(&provider, k).await;
    }
    assert_eq!(scan_sorted_ids(&provider).await, ids(3));
    let stale = provider.cached_snapshot_listing.load_full();
    assert!(stale.is_some(), "precondition: the scan stored its listing");

    provider.clear_scan_file_statistics_cache();
    provider.cached_snapshot_listing.store(stale);
    append(&provider, 3).await;
    let before = collected(&provider);
    assert_eq!(scan_sorted_ids(&provider).await, ids(4));
    assert_eq!(
        collected(&provider) - before,
        4,
        "every file's statistics are collected again"
    );
}
