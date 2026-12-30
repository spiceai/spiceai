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

//! What a table with `retention_sql` keeps of its cached primary-key index: it
//! stays across writes, and a key a pass deleted can be written again.

use super::*;
use crate::metadata::DeletionMode;
use datafusion_table_providers::util::column_reference::ColumnReference;

struct Table {
    name: &'static str,
    ctx: SessionContext,
    provider: Arc<CayenneTableProvider>,
    catalog: Arc<dyn MetadataCatalog>,
    retention: bool,
    dir: TempDir,
}

impl Table {
    /// `upsert: false` is a table with a primary key and no `on_conflict`, which
    /// drops a new row whose key it holds. A write of up to `inline_max_rows`
    /// change-stream rows goes to the inline tier.
    async fn create(
        name: &'static str,
        upsert: bool,
        retention: bool,
        inline_max_rows: usize,
    ) -> Self {
        let config = VortexConfig {
            deletion_mode: DeletionMode::Key,
            inline_max_rows,
            ..VortexConfig::default()
        };
        Self::create_with(name, upsert, retention, config).await
    }

    async fn create_with(
        name: &'static str,
        upsert: bool,
        retention: bool,
        config: VortexConfig,
    ) -> Self {
        let ctx = SessionContext::new();
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path().to_str().expect("a UTF-8 path");
        std::fs::create_dir_all(format!("{root}/metadata")).expect("metadata dir");
        let catalog: Arc<dyn MetadataCatalog> = Arc::new(
            CayenneCatalog::new(format!("sqlite://{root}/metadata/cayenne.db")).expect("catalog"),
        );
        catalog.init().await.expect("initialize the catalog");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let key = vec!["id".to_string()];
        let options = CreateTableOptions {
            table_name: name.to_string(),
            schema,
            primary_key: key.clone(),
            on_conflict: upsert.then(|| OnConflict::Upsert(ColumnReference::new(key))),
            base_path: format!("{root}/data"),
            partition_column: None,
            vortex_config: VortexConfig {
                compaction_background_interval_ms: 3_600_000,
                ..config
            },
        };
        let provider = Self::builder(&catalog, &ctx, retention)
            .create(options)
            .await
            .expect("create the table");
        assert_eq!(provider.upsert_bloom_eligible(), upsert, "premise: {name}");
        Self {
            name,
            ctx,
            provider: Arc::new(provider),
            catalog,
            retention,
            dir,
        }
    }

    fn builder(
        catalog: &Arc<dyn MetadataCatalog>,
        ctx: &SessionContext,
        retention: bool,
    ) -> CayenneTableProviderBuilder {
        let builder = CayenneTableProviderBuilder::new(Arc::clone(catalog), ctx.runtime_env());
        if retention {
            builder.with_retention_filters(vec![retention_predicate()])
        } else {
            builder
        }
    }

    /// Keeps the table's own maintenance, which runs retention after a write,
    /// from running beside the passes a test starts.
    fn hold_maintenance(&self) -> impl Drop + use<> {
        self.provider
            .hold_post_write_maintenance()
            .expect("no maintenance is scheduled")
    }

    fn batch(&self, rows: &[(i64, i64)]) -> RecordBatch {
        let (ids, values): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
        id_value_batch(self.provider.table_schema(), &ids, &values)
    }

    async fn insert(&self, rows: &[(i64, i64)]) {
        insert_batch(&self.provider, self.batch(rows)).await;
    }

    async fn stage(&self, rows: &[(i64, i64)]) -> CayenneCdcWrite {
        self.provider
            .write_cdc_append_stream(single_batch_stream(self.batch(rows)), &self.ctx.task_ctx())
            .await
            .expect("stage the write")
    }

    async fn retain(&self) -> RetentionPass {
        self.provider
            .apply_retention_filters()
            .await
            .expect("the pass succeeds")
    }

    async fn rebuild_exact_index(&self) {
        let provider = &self.provider;
        // The first load warms the index in the background, under this lock.
        let _write_guard = provider.write_lock().lock().await;
        provider.clear_cached_pk_keyset();
        let pk_indices = provider
            .primary_key_indices()
            .expect("resolve the key")
            .expect("the table has a primary key");
        let converter = provider
            .build_pk_converter(&pk_indices)
            .expect("build the key converter");
        let (_, checkout) = provider.take_cached_pk_index();
        let index = provider
            .load_existing_pk_index_serial(&pk_indices, &converter, true, None)
            .await
            .expect("rebuild the index");
        provider.store_cached_pk_index(index, checkout);
    }

    fn index_keys(&self) -> Option<usize> {
        self.provider
            .pk_keyset_cache
            .lock()
            .as_ref()
            .map(CachedPkIndex::len)
    }

    async fn rows(&self) -> Vec<(i64, i64)> {
        collect_id_value_pairs(&self.ctx, &self.provider, self.name).await
    }

    async fn recorded_row_count(&self) -> i64 {
        self.provider
            .flush_pending_maintenance()
            .await
            .expect("record the row count");
        self.catalog
            .get_table_statistics(&self.provider.table_metadata.table_id)
            .await
            .expect("read the statistics")
            .expect("statistics are recorded")
            .num_rows
    }

    async fn assert_rows_also_after_reopen(&mut self, expected: &[(i64, i64)]) {
        assert_eq!(self.rows().await, expected);
        let builder = Self::builder(&self.catalog, &self.ctx, self.retention);
        self.provider = Arc::new(builder.open(self.name).await.expect("open the table"));
        assert_eq!(self.rows().await, expected, "after a reopen");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_and_passes_that_delete_nothing_keep_the_index() {
    let mut table = Table::create("retention_index_kept", true, true, 0).await;
    let held = table.hold_maintenance();
    let mut expected = Vec::new();
    for id in 1..=4_i64 {
        table.insert(&[(id, 60)]).await;
        expected.push((id, 60));
        let keys = expected.len();
        assert_eq!(table.index_keys(), Some(keys), "after write {id}");
        assert_eq!(table.retain().await, RetentionPass::Deleted(0));
        assert_eq!(table.index_keys(), Some(keys), "after pass {id}");
    }
    drop(held);
    table.assert_rows_also_after_reopen(&expected).await;
}

/// The staged route publishes and records its keys apart from the write lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_write_keeps_the_index_of_an_upsert_table() {
    let mut table = Table::create("retention_index_staged", true, true, 0).await;
    let held = table.hold_maintenance();
    table.insert(&[(1, 60), (2, 60)]).await;
    let staged = table.stage(&[(2, 70), (3, 70)]).await;
    assert!(staged.has_pending_finalize(), "premise: the write staged");
    staged.finish().await.expect("the write publishes");
    assert_eq!(table.index_keys(), Some(3));
    drop(held);
    table
        .assert_rows_also_after_reopen(&[(1, 60), (2, 70), (3, 70)])
        .await;
}

/// Expired keys stay in the index of an upsert table until they are half of it,
/// and writing one again stores one row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upsert_table_drops_the_index_once_half_its_keys_expired() {
    let mut table = Table::create("retention_index_expiry", true, true, 0).await;
    let held = table.hold_maintenance();
    table
        .insert(&[(1, 10), (2, 60), (3, 60), (4, 60), (5, 60), (6, 60)])
        .await;
    assert_eq!(table.retain().await, RetentionPass::Deleted(1));
    assert_eq!(table.index_keys(), Some(6), "1 of 6 keys expired");
    table.insert(&[(1, 70)]).await;
    assert_eq!(
        table.rows().await,
        [(1, 70), (2, 60), (3, 60), (4, 60), (5, 60), (6, 60)]
    );

    table.insert(&[(2, 20), (3, 20)]).await;
    assert_eq!(table.retain().await, RetentionPass::Deleted(2));
    assert_eq!(table.index_keys(), None, "3 of 6 keys expired");
    table.insert(&[(2, 80)]).await;
    assert_eq!(table.index_keys(), Some(5), "rebuilt from the live rows");
    drop(held);
    table
        .assert_rows_also_after_reopen(&[(1, 70), (2, 80), (4, 60), (5, 60), (6, 60)])
        .await;
}

/// A Bloom filter counts a key each time it is recorded: twice by a staged write,
/// and again by every update. The filter must still be dropped once enough of its
/// keys have expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bloom_filter_is_dropped_while_writes_keep_pace_with_expiry() {
    let mut table = Table::create("retention_index_bloom", true, true, 0).await;
    let held = table.hold_maintenance();
    table.insert(&[(1, 60), (2, 60), (3, 60), (4, 60)]).await;
    let bloom = {
        let guard = table.provider.pk_keyset_cache.lock();
        let Some(CachedPkIndex::Exact(keyset)) = guard.as_ref() else {
            panic!("premise: an exact index is cached");
        };
        CayenneTableProvider::bloom_from_keyset(keyset, 1024 * 1024)
    };
    table.provider.clear_cached_pk_keyset();
    table.provider.install_first_load_pk_bloom(bloom);
    for _ in 0..10 {
        table.insert(&[(1, 60), (2, 60), (3, 60), (4, 60)]).await;
    }
    assert!(
        table.index_keys().is_some_and(|inserts| inserts > 40),
        "premise: the filter counts the updates"
    );
    let mut kept = Vec::new();
    for cycle in 1..=2_i64 {
        let staged = table.stage(&[(cycle * 10, 10), (cycle * 10 + 1, 10)]).await;
        staged.finish().await.expect("the write publishes");
        assert_eq!(table.retain().await, RetentionPass::Deleted(2));
        kept.push(table.index_keys().is_some());
    }
    assert_eq!(kept, [true, false], "6 keys at the first pass, 4 expired");
    drop(held);
    // Four rows, their updates, and the four expired ones, which the maintained
    // count keeps until a rewrite.
    assert_eq!(table.recorded_row_count().await, 8);
    table
        .assert_rows_also_after_reopen(&[(1, 60), (2, 60), (3, 60), (4, 60)])
        .await;
}

/// A deleted row of a table in memory leaves no tombstone, so its key must leave
/// the index for the row count to include it when it is written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_in_memory_counts_a_key_written_again_after_it_expired() {
    let config = VortexConfig {
        memory_mode: true,
        cdc_mem_tier_shards: 1,
        ..VortexConfig::default()
    };
    let table = Table::create_with("retention_index_memory", true, true, config).await;
    let _held = table.hold_maintenance();
    table
        .insert(&[(1, 10), (2, 10), (3, 60), (4, 60), (5, 60), (6, 60)])
        .await;
    assert_eq!(table.index_keys(), Some(6), "premise: an index is cached");
    assert_eq!(table.retain().await, RetentionPass::Deleted(2));
    assert_eq!(table.provider.cached_inlined_row_count(), 4);
    table.insert(&[(1, 70), (2, 70)]).await;
    assert_eq!(table.provider.cached_inlined_row_count(), 6);
    assert_eq!(
        table.rows().await,
        [(1, 70), (2, 70), (3, 60), (4, 60), (5, 60), (6, 60)]
    );
}

/// A key left in the index of a table without `on_conflict` would drop the new row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_without_on_conflict_stores_a_key_again_after_it_expired() {
    let mut table = Table::create("retention_index_no_on_conflict", false, true, 0).await;
    let held = table.hold_maintenance();
    table.insert(&[(1, 10), (2, 60), (3, 60), (4, 60)]).await;
    assert_eq!(table.index_keys(), None, "the write clears the index");
    table.rebuild_exact_index().await;
    assert_eq!(table.index_keys(), Some(4), "premise: an index is cached");
    assert_eq!(table.retain().await, RetentionPass::Deleted(1));
    assert_eq!(table.index_keys(), None);
    table.insert(&[(1, 70), (2, 99)]).await;
    drop(held);
    table
        .assert_rows_also_after_reopen(&[(1, 70), (2, 60), (3, 60), (4, 60)])
        .await;
}

/// A staged write finishes after a newer version of one of its keys went to the
/// inline tier. The next version must replace the inline one.
async fn a_late_finish_leaves_one_version_of_each_key(name: &'static str, retention: bool) {
    let mut table = Table::create(name, true, retention, 1).await;
    let held = table.hold_maintenance();
    let staged = table.stage(&[(1, 60), (2, 60)]).await;
    assert!(staged.has_pending_finalize(), "premise: the write staged");
    let newer = table.stage(&[(1, 70)]).await;
    assert!(
        table.provider.cached_inlined_row_count() > 0,
        "premise: the newer version is inline"
    );
    newer.finish().await.expect("the newer version publishes");
    staged.finish().await.expect("the staged write publishes");
    assert_eq!(table.rows().await, [(1, 70), (2, 60)]);
    let newest = table.stage(&[(1, 80)]).await;
    newest.finish().await.expect("the newest version publishes");
    drop(held);
    assert_eq!(
        table.recorded_row_count().await,
        2,
        "each replaced row is counted once"
    );
    table
        .assert_rows_also_after_reopen(&[(1, 80), (2, 60)])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_finish_leaves_one_version_of_each_key_with_retention() {
    a_late_finish_leaves_one_version_of_each_key("late_finish_retention", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_finish_leaves_one_version_of_each_key_without_retention() {
    a_late_finish_leaves_one_version_of_each_key("late_finish_no_retention", false).await;
}

/// The index is rebuilt while a staged write waits to replace an inline row, so
/// it names the inline version. Once the write publishes, the next version must
/// replace the one in the file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebuild_before_the_publish_leaves_one_version_of_each_key() {
    let mut table = Table::create("rebuild_before_publish", true, true, 1).await;
    let held = table.hold_maintenance();
    let inline = table.stage(&[(1, 60)]).await;
    inline.finish().await.expect("the inline row publishes");
    assert!(
        table.provider.cached_inlined_row_count() > 0,
        "premise: the first version is inline"
    );
    let staged = table.stage(&[(1, 70), (2, 60)]).await;
    assert!(staged.has_pending_finalize(), "premise: the write staged");
    table.provider.clear_cached_pk_keyset();
    let other = table.stage(&[(3, 60)]).await;
    other.finish().await.expect("the other write publishes");
    assert_eq!(
        table.index_keys(),
        Some(3),
        "premise: the index was rebuilt"
    );
    staged.finish().await.expect("the staged write publishes");
    let newest = table.stage(&[(1, 80)]).await;
    newest.finish().await.expect("the newest version publishes");
    drop(held);
    table
        .assert_rows_also_after_reopen(&[(1, 80), (2, 60), (3, 60)])
        .await;
}

/// The same rebuild, and the next version arrives before the staged write
/// publishes: it must replace both the inline version and the staged one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_after_a_rebuild_replaces_a_staged_version() {
    let mut table = Table::create("write_after_rebuild", true, true, 1).await;
    let held = table.hold_maintenance();
    let inline = table.stage(&[(1, 60)]).await;
    inline.finish().await.expect("the inline row publishes");
    let staged = table.stage(&[(1, 70), (2, 60)]).await;
    assert!(staged.has_pending_finalize(), "premise: the write staged");
    table.provider.clear_cached_pk_keyset();
    let newest = table.stage(&[(1, 80)]).await;
    newest.finish().await.expect("the newest version publishes");
    staged.finish().await.expect("the staged write publishes");
    drop(held);
    assert_eq!(table.recorded_row_count().await, 2);
    table
        .assert_rows_also_after_reopen(&[(1, 80), (2, 60)])
        .await;
}

/// A staged write is still unpublished when a newer version of its key goes to
/// the inline tier: that version must replace the inline one at once.
async fn a_write_before_the_publish_leaves_one_version(name: &'static str, retention: bool) {
    let mut table = Table::create(name, true, retention, 1).await;
    let held = table.hold_maintenance();
    let inline = table.stage(&[(1, 60)]).await;
    inline.finish().await.expect("the inline row publishes");
    assert_eq!(table.rows().await, [(1, 60)]);
    let staged = table.stage(&[(1, 70), (2, 60)]).await;
    assert!(staged.has_pending_finalize(), "premise: the write staged");
    let newest = table.stage(&[(1, 80)]).await;
    newest.finish().await.expect("the newest version publishes");
    assert_eq!(table.rows().await, [(1, 80)], "before the staged publish");
    staged.finish().await.expect("the staged write publishes");
    drop(held);
    assert_eq!(table.recorded_row_count().await, 2);
    table
        .assert_rows_also_after_reopen(&[(1, 80), (2, 60)])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_before_the_publish_leaves_one_version_with_retention() {
    a_write_before_the_publish_leaves_one_version("write_before_publish_retention", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_before_the_publish_leaves_one_version_without_retention() {
    a_write_before_the_publish_leaves_one_version("write_before_publish", false).await;
}

/// Once no row is inline, an update of a key that was must write no inline tombstone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_without_rows_forgets_the_inline_locations() {
    let table = Table::create("flush_without_rows", true, false, 1).await;
    let _held = table.hold_maintenance();
    table.rebuild_exact_index().await;
    let inline = table.stage(&[(1, 60)]).await;
    inline.finish().await.expect("the inline row publishes");
    let staged = table.stage(&[(1, 70), (2, 60)]).await;
    staged.finish().await.expect("the staged write publishes");
    let may_be_inlined = || {
        let guard = table.provider.pk_keyset_cache.lock();
        let Some(CachedPkIndex::Exact(keyset)) = guard.as_ref() else {
            panic!("premise: an exact index is cached");
        };
        keyset.locations().any(RowLocation::may_be_inlined)
    };
    assert!(may_be_inlined(), "premise: the index covers both places");
    let flushed = table.provider.checkpoint_inlined_data().await;
    assert_eq!(flushed.expect("flush the inline tier"), 0);
    assert!(!may_be_inlined());
    assert_eq!(table.rows().await, [(1, 70), (2, 60)]);
}

/// The position read-back finds the replaced version of a key in a file while the
/// live one is inline. The next version must still replace the inline one.
async fn a_position_capture_keeps_the_inline_location(name: &'static str, retention: bool) {
    let config = VortexConfig {
        deletion_mode: DeletionMode::Position,
        inline_max_rows: 1,
        ..VortexConfig::default()
    };
    let mut table = Table::create_with(name, true, retention, config).await;
    let held = table.hold_maintenance();
    table.insert(&[(1, 60), (2, 60)]).await;
    table
        .provider
        .rewrite_current_snapshot_for_compaction_tracked(None)
        .await
        .expect("move the rows into the current snapshot");
    table.rebuild_exact_index().await;
    let inline = table.stage(&[(1, 70)]).await;
    assert!(
        table.provider.cached_inlined_row_count() > 0,
        "premise: the newer version is inline"
    );
    inline.finish().await.expect("the inline row publishes");
    assert_eq!(table.rows().await, [(1, 70), (2, 60)]);
    table
        .provider
        .run_position_capture()
        .await
        .expect("capture the positions");
    {
        let guard = table.provider.pk_keyset_cache.lock();
        let Some(CachedPkIndex::Exact(keyset)) = guard.as_ref() else {
            panic!("premise: an exact index is cached");
        };
        assert!(
            keyset
                .locations()
                .any(|location| matches!(location, RowLocation::FilePositioned { .. })),
            "premise: the capture read the file"
        );
    }
    let newest = table.stage(&[(1, 80)]).await;
    newest.finish().await.expect("the newest version publishes");
    drop(held);
    assert_eq!(table.recorded_row_count().await, 2);
    table
        .assert_rows_also_after_reopen(&[(1, 80), (2, 60)])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_capture_keeps_the_inline_location_with_retention() {
    a_position_capture_keeps_the_inline_location("position_capture_retention", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_capture_keeps_the_inline_location_without_retention() {
    a_position_capture_keeps_the_inline_location("position_capture", false).await;
}

/// A pass that fails may have deleted rows it did not count, so it leaves no index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_that_fails_clears_the_index() {
    let table = Table::create("retention_index_failed_pass", true, true, 0).await;
    let _held = table.hold_maintenance();
    table.insert(&[(1, 10), (2, 60)]).await;
    assert_eq!(table.index_keys(), Some(2), "premise: an index is cached");
    let mut folders = vec![table.dir.path().join("data")];
    let mut corrupted = 0;
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).expect("list the data") {
            let path = entry.expect("a data entry").path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|kind| kind == "vortex") {
                let length = std::fs::read(&path).expect("read the data file").len();
                std::fs::write(&path, vec![0; length]).expect("corrupt the data file");
                corrupted += 1;
            }
        }
    }
    assert!(corrupted > 0, "premise: the rows are in a data file");
    let pass = table.provider.apply_retention_filters().await;
    assert!(pass.is_err(), "premise: the pass fails, got {pass:?}");
    assert_eq!(table.index_keys(), None);
}

/// The automatic primary-key index validates a write whose key is both in an
/// unpublished staged write and inline.
async fn an_indexed_write_leaves_one_version(name: &'static str, retention: bool) {
    let mut table = Table::create(name, true, retention, 1).await;
    table.provider = Arc::new(
        Table::builder(&table.catalog, &table.ctx, retention)
            .with_automatic_primary_key_index()
            .open(table.name)
            .await
            .expect("open the table with its index"),
    );
    let held = table.hold_maintenance();
    let inline = table.stage(&[(1, 60)]).await;
    inline.finish().await.expect("the inline row publishes");
    let staged = table.stage(&[(1, 70), (2, 60)]).await;
    assert!(staged.has_pending_finalize(), "premise: the write staged");
    table.provider.clear_cached_pk_keyset();
    let indexed = table.provider.indexed_upsert_batches();
    let newest = table.stage(&[(1, 80)]).await;
    assert_eq!(
        table.provider.indexed_upsert_batches(),
        indexed + 1,
        "premise: the index validated the write"
    );
    newest.finish().await.expect("the newest version publishes");
    staged.finish().await.expect("the staged write publishes");
    drop(held);
    table
        .assert_rows_also_after_reopen(&[(1, 80), (2, 60)])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_indexed_write_leaves_one_version_with_retention() {
    an_indexed_write_leaves_one_version("indexed_write_retention", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_indexed_write_leaves_one_version_without_retention() {
    an_indexed_write_leaves_one_version("indexed_write", false).await;
}
