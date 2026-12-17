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
    let listing = provider
        .unexpired_snapshot_listing()
        .expect("the scan stored its listing");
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
    let full = usize::try_from(ROWS_PER_WRITE).expect("small");
    assert_eq!(
        rows,
        vec![full - 1, full, full],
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
    let ctx = SessionContext::new();
    let delete = provider
        .delete_from(&ctx.state(), vec![col("id").eq(lit_i64(0))])
        .await
        .expect("delete plan");
    collect(delete, ctx.task_ctx())
        .await
        .expect("execute the delete");
    let before = collected(&provider);
    assert_eq!(scan_sorted_ids(&provider).await, ids(3)[1..].to_vec());
    assert_eq!(
        collected(&provider) - before,
        0,
        "the delete keeps every file's statistics"
    );
    let listing = provider
        .unexpired_snapshot_listing()
        .expect("the scan stored its listing");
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
    let full = usize::try_from(ROWS_PER_WRITE).expect("small");
    assert_eq!(
        rows,
        vec![full - 1, full, full],
        "the file the delete reaches counts its live rows"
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
