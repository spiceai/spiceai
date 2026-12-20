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

//! The warm tier cleanup keeps the files a commit is about to make readable. A
//! load and a compaction both write their files through the warm tier first and
//! switch the table to them last; a round in between that evicted them would
//! send the first queries after the commit to the object store (#17463).

use super::*;
use crate::disk_cache::DiskCacheBinding;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;
use object_store_cache::{NodeCache, NodeCacheConfig, Space};

const ROWS_PER_WRITE: i64 = 1_000;

/// An upsert table in the object-native location of an in-memory store, with a
/// warm tier, and no compaction the test did not ask for.
struct WarmTable {
    provider: CayenneTableProvider,
    cache: Arc<NodeCache>,
    _cache_dir: tempfile::TempDir,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

impl WarmTable {
    async fn create(name: &str) -> Self {
        let cache_dir = tempfile::tempdir().expect("a warm tier directory");
        let cache = NodeCache::open(NodeCacheConfig {
            dir: cache_dir.path().to_path_buf(),
            budget_bytes: 64 << 20,
            volume: Arc::new(Space {
                total: 1 << 40,
                available: 1 << 40,
            }),
            in_container: false,
            file_bytes: None,
        })
        .await
        .expect("open the warm tier");
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = ObjectNativeCatalog::open_or_create_at(
            Arc::clone(&bucket),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("open the object-native catalog");
        catalog.init().await.expect("init the catalog");
        let binding = DiskCacheBinding::new(
            Arc::clone(&cache),
            "bucket",
            catalog.datasets_prefix().clone(),
        );
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let provider = CayenneTableProviderBuilder::new(
            Arc::new(catalog),
            SessionContext::new().runtime_env(),
        )
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: binding.wrap(bucket),
        })
        .with_disk_cache(binding)
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: data_url,
            partition_column: None,
            vortex_config: VortexConfig {
                cdc_durability: CdcDurability::File,
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                compaction_background_interval_ms: 3_600_000,
                compaction_trigger_files: 1_000,
                compaction_trigger_protected_snapshots: 1_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
        Self {
            provider,
            cache,
            _cache_dir: cache_dir,
        }
    }

    /// Loads the rows of write `k`.
    async fn load(&self, k: i64) {
        self.write(k, InsertOp::Append).await;
    }

    async fn write(&self, k: i64, op: InsertOp) {
        let ids: Vec<i64> = (k * ROWS_PER_WRITE..(k + 1) * ROWS_PER_WRITE).collect();
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Int64Array::from(ids)),
            ],
        )
        .expect("batch");
        let ctx = SessionContext::new();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None).expect("source plan");
        let insert = self
            .provider
            .insert_into(&ctx.state(), input, op)
            .await
            .expect("insert plan");
        collect(insert, ctx.task_ctx()).await.expect("write");
    }

    /// Runs a cleanup round from `hook`, which a write or a compaction fires
    /// once its files are written and before it switches the table to them. The
    /// returned cell then holds the bytes resident before the round and the
    /// bytes it evicted.
    fn clean_up_in(
        &self,
        hook: &ParkingMutex<Option<TestPostCaptureHook>>,
    ) -> Arc<ParkingMutex<Option<(u64, u64)>>> {
        let round = Arc::new(ParkingMutex::new(None));
        let (table, cache) = (self.provider.clone_for_write(), Arc::clone(&self.cache));
        let seen = Arc::clone(&round);
        *hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                cache.wait_idle().await;
                let before = cache.stats();
                table.reconcile_disk_cache().await;
                let evicted =
                    cache.stats().evicted_bytes_unreferenced - before.evicted_bytes_unreferenced;
                *seen.lock() = Some((before.resident_bytes, evicted));
            })
        }));
        round
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cleanup_before_a_load_commits_keeps_its_files() {
    let table = WarmTable::create("load_vs_cleanup").await;
    let round = table.clean_up_in(&table.provider.test_detached_publish_hook);
    table.load(0).await;

    let (resident, evicted) = round
        .lock()
        .take()
        .expect("the round ran before the commit");
    assert!(
        resident > 0,
        "precondition: the load's files are in the warm tier"
    );
    assert_eq!(evicted, 0, "of {resident} bytes the load wrote");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cleanup_before_a_compaction_commits_keeps_its_output() {
    let table = WarmTable::create("compaction_vs_cleanup").await;
    for k in 0..3 {
        table.load(k).await;
    }
    table.cache.wait_idle().await;
    let loaded = table.cache.stats().resident_bytes;
    let round = table.clean_up_in(&table.provider.test_pre_rewrite_commit_hook);
    assert!(
        table
            .provider
            .force_full_compaction()
            .await
            .expect("compact the table"),
        "precondition: the compaction commits"
    );

    let (resident, evicted) = round
        .lock()
        .take()
        .expect("the round ran before the commit");
    assert!(
        resident > loaded,
        "precondition: the compaction's output is in the warm tier"
    );
    assert_eq!(evicted, 0, "of {resident} bytes, {loaded} of them loaded");

    table.provider.reconcile_disk_cache().await;
    assert!(
        table.cache.stats().evicted_bytes_unreferenced > 0,
        "the files the compaction replaced leave at the next round"
    );
}

/// An overwrite retires the deletion vectors of the rows it replaces while the
/// record of uncommitted files still names them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cleanup_after_an_overwrite_evicts_the_retired_deletion_vectors() {
    let table = WarmTable::create("overwrite_vs_cleanup").await;
    table.load(0).await;
    table.load(0).await;
    table.write(1, InsertOp::Overwrite).await;
    table.cache.wait_idle().await;

    let native = table
        .provider
        .catalog
        .as_any()
        .downcast_ref::<ObjectNativeCatalog>()
        .expect("the object-native catalog");
    let files = native
        .cacheable_files(&table.provider.table_metadata.table_id)
        .await
        .expect("read the table's files")
        .expect("the table's files are settled");
    let held = table.provider.uncommitted_files.held_keys();
    assert!(
        files.retired.iter().any(|key| key
            .rsplit('/')
            .next()
            .is_some_and(|name| held.contains(name))),
        "precondition: a retired deletion vector is still held: {held:?}, {:?}",
        files.retired
    );

    table.provider.reconcile_disk_cache().await;
    let live: u64 = files
        .data
        .iter()
        .chain(&files.deletions)
        .map(|file| file.size)
        .sum();
    assert_eq!(
        table.cache.stats().resident_bytes,
        live,
        "only the live files stay"
    );
}
