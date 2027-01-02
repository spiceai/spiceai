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

//! A seq-prefix bake that runs out of memory: the table's merges go on, its rows
//! stay right, and the bake is tried again after a pause. Any other failure of a
//! bake ends the trigger.
//!
//! The bake rewrites every protected snapshot but the newest few at once, where a
//! protected merge takes one size tier, so a memory pool can hold the merge and not
//! the bake.

use super::*;
use crate::full_text_index::{FullTextWrite, NativeTextSearchConfig, observed_rows_for_test};
use crate::metadata::{DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{
    Access, NativeCatalogConfig, ObjectNativeCatalog, new_dataset_folder,
};
use crate::provider::partition_key::PartitionKeyField;
use crate::provider::uncommitted_files::WrittenFileRecord;
use arrow::array::{AsArray, Int64Array, StringArray};
use arrow::datatypes::Int64Type;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::prelude::lit;
use datafusion_execution::runtime_env::RuntimeEnvBuilder;
use datafusion_table_providers::util::column_reference::ColumnReference;
use object_store::memory::InMemory;
use std::collections::BTreeMap;
use std::ops::Range;

const NAME: &str = "failed_bake";
/// Keys of the first load, whose rows hold no padding.
const LOADED: i64 = 60_000;
/// The first load's keys below this are deleted: more than the default
/// `cayenne_bake_deletion_index_trigger` of 50,000.
const DELETED: i64 = 55_000;
/// Rows of a large write, one batch of about 10 MiB.
const LARGE: i64 = 1_280;
/// Rows of a small write, about 128 KiB: the lowest size tier.
const SMALL: i64 = 16;
/// Holds the merge of small writes, and one large batch of the bake's sort, which
/// spills. The sort's merge of two spilled large batches needs more.
const POOL_BYTES: usize = 24 * 1024 * 1024;
/// Holds the text index of one large write, about four times its text while it is
/// encoded, and not the text index of the three a bake rewrites together.
const TEXT_POOL_BYTES: usize = 64 * 1024 * 1024;

/// What a bake of the table takes memory for.
#[derive(Clone, Copy, PartialEq)]
enum BakeMemory {
    /// The sort of a clustered table's rows within its partition.
    Sort,
    /// The text index of the rewritten rows.
    TextIndex,
}

fn runtime_env(pool: Arc<dyn MemoryPool>) -> Arc<RuntimeEnv> {
    RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .build_arc()
        .expect("a runtime with a finite memory pool")
}

/// Hold one full-text run upload at the object-store boundary.
#[derive(Debug)]
struct HeldFullTextPut {
    inner: Arc<dyn ObjectStore>,
    armed: std::sync::atomic::AtomicBool,
    arrived: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl HeldFullTextPut {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            armed: std::sync::atomic::AtomicBool::new(false),
            arrived: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }

    fn hold_next(&self) {
        self.armed.store(true, Ordering::Release);
    }

    async fn wait_if_held(&self, location: &ObjectStorePath) {
        if location.extension() == Some("fts") && self.armed.swap(false, Ordering::AcqRel) {
            self.arrived.add_permits(1);
            self.release
                .acquire()
                .await
                .expect("the upload release semaphore stays open")
                .forget();
        }
    }

    fn release(&self) {
        self.release.add_permits(1);
    }
}

impl std::fmt::Display for HeldFullTextPut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldFullTextPut")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldFullTextPut {
    async fn put_opts(
        &self,
        location: &ObjectStorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.wait_if_held(location).await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectStorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.wait_if_held(location).await;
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
        self.inner.delete_stream(locations)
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

/// 8 KiB of hex in no pattern.
fn padding(id: i64) -> String {
    use std::fmt::Write as _;
    let mut x = id.unsigned_abs().wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut hex = String::with_capacity(8 * 1024);
    while hex.len() < 8 * 1024 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        write!(hex, "{x:016x}").expect("write to a String");
    }
    hex
}

/// A table keyed by `id` in the object-native location, clustered by `v` or with a
/// text index of `pad`, and the rows it must hold. Each write publishes a protected snapshot, and no
/// compaction runs unprompted.
struct Table {
    bake_memory: BakeMemory,
    name: String,
    search_config: NativeTextSearchConfig,
    bucket: Arc<dyn ObjectStore>,
    data_url: String,
    provider: Arc<CayenneTableProvider>,
    expected: BTreeMap<i64, i64>,
    next_id: i64,
}

impl Table {
    async fn catalog(bucket: &Arc<dyn ObjectStore>) -> ObjectNativeCatalog {
        ObjectNativeCatalog::open_or_create_at(
            Arc::clone(bucket),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
        )
        .await
        .expect("open the object-native catalog")
    }

    fn builder(
        bake_memory: BakeMemory,
        catalog: ObjectNativeCatalog,
        bucket: &Arc<dyn ObjectStore>,
        data_url: &str,
        pool: Arc<dyn MemoryPool>,
        search_config: NativeTextSearchConfig,
    ) -> CayenneTableProviderBuilder {
        let builder = CayenneTableProviderBuilder::new(Arc::new(catalog), runtime_env(pool))
            .with_object_store(ObjectStoreConfig {
                url: url::Url::parse(data_url).expect("data url"),
                store: Arc::clone(bucket),
            });
        match bake_memory {
            BakeMemory::Sort => builder.with_partition_key(vec![PartitionKeyField {
                name: "slot".to_string(),
                expression: "id % 1".to_string(),
                expr: col("id") % lit(1_i64),
            }]),
            BakeMemory::TextIndex => builder.with_full_text_write(
                FullTextWrite::new(
                    "pad".to_string(),
                    "test-whole-text".to_string(),
                    |text, emit| emit(text, 0),
                )
                .with_search_config(search_config),
            ),
        }
    }

    async fn create(bake_memory: BakeMemory, pool_bytes: usize) -> Self {
        Self::create_with_search(bake_memory, pool_bytes, NativeTextSearchConfig::default()).await
    }

    async fn create_with_search(
        bake_memory: BakeMemory,
        pool_bytes: usize,
        search_config: NativeTextSearchConfig,
    ) -> Self {
        Self::create_with_store(
            bake_memory,
            pool_bytes,
            search_config,
            Arc::new(InMemory::new()),
        )
        .await
    }

    async fn create_with_store(
        bake_memory: BakeMemory,
        pool_bytes: usize,
        search_config: NativeTextSearchConfig,
        bucket: Arc<dyn ObjectStore>,
    ) -> Self {
        Self::create_with_pool(
            bake_memory,
            Arc::new(GreedyMemoryPool::new(pool_bytes)),
            search_config,
            bucket,
            NAME,
        )
        .await
    }

    async fn create_with_pool(
        bake_memory: BakeMemory,
        pool: Arc<dyn MemoryPool>,
        search_config: NativeTextSearchConfig,
        bucket: Arc<dyn ObjectStore>,
        name: &str,
    ) -> Self {
        let catalog = Self::catalog(&bucket).await;
        catalog.init().await.expect("init the catalog");
        let data_url = format!(
            "s3://bucket/{}/{}/data",
            catalog.datasets_prefix(),
            new_dataset_folder(name)
        );
        let provider = Self::builder(
            bake_memory,
            catalog,
            &bucket,
            &data_url,
            pool,
            search_config,
        )
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("pad", DataType::Utf8, false),
            ])),
            primary_key: vec!["id".to_string()],
            on_conflict: Some(OnConflict::Upsert(ColumnReference::new(vec![
                "id".to_string(),
            ]))),
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config: VortexConfig {
                cluster_by: match bake_memory {
                    BakeMemory::Sort => vec!["v".to_string()],
                    BakeMemory::TextIndex => Vec::new(),
                },
                deletion_mode: DeletionMode::Key,
                inline_max_rows: 0,
                inline_max_bytes: 0,
                inline_max_buffer_bytes: 0,
                compaction_background_interval_ms: 3_600_000,
                ..VortexConfig::default()
            },
        })
        .await
        .expect("create the table");
        provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
        Self::give_own_bake_slot(&provider);
        Self {
            bake_memory,
            name: name.to_string(),
            search_config,
            bucket,
            data_url,
            provider: Arc::new(provider),
            expected: BTreeMap::new(),
            next_id: 1_000_000,
        }
    }

    /// A bake slot no other test's bake holds.
    fn give_own_bake_slot(provider: &CayenneTableProvider) {
        *provider.compaction_lock.bake_slot_override.lock() =
            Some(Arc::new(tokio::sync::Semaphore::new(1)));
    }

    fn observe_text_file(&self, write_key: &str, name: &str, text: &[&str]) -> usize {
        self.provider
            .uncommitted_files
            .note(write_key, name, 1, WrittenFileRecord::default());
        let config = self
            .provider
            .full_text_write
            .as_ref()
            .expect("the provider indexes pad");
        let pool = &self.provider.context.runtime_env().memory_pool;
        let (observed, bytes) = observed_rows_for_test(config, pool, text)
            .expect("observe one file in the provider pool");
        self.provider
            .uncommitted_files
            .note_full_text(write_key, name, Ok(observed));
        bytes
    }

    /// The table opened again from what it committed, over another memory pool.
    async fn reopen(self, pool_bytes: usize) -> Self {
        self.provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_IDLE, Ordering::Release);
        self.provider.quiesce().await;
        let catalog = Self::catalog(&self.bucket).await;
        let provider = Self::builder(
            self.bake_memory,
            catalog,
            &self.bucket,
            &self.data_url,
            Arc::new(GreedyMemoryPool::new(pool_bytes)),
            self.search_config,
        )
        .open(&self.name)
        .await
        .expect("reopen the table");
        provider
            .post_write_compaction_state
            .store(super::super::COALESCED_TASK_RUNNING, Ordering::Release);
        Self::give_own_bake_slot(&provider);
        Self {
            provider: Arc::new(provider),
            ..self
        }
    }

    /// Another instance that serves the table, over a memory pool of its own.
    async fn replica(&self, pool_bytes: usize) -> CayenneTableProvider {
        let config = NativeCatalogConfig {
            access: Access::Replica,
            ..NativeCatalogConfig::default()
        };
        let catalog = ObjectNativeCatalog::open_or_create_at_with_config(
            Arc::clone(&self.bucket),
            ObjectStorePath::from("state/cayenne/v1/catalog"),
            "s3://bucket/state/cayenne/v1",
            config,
        )
        .await
        .expect("open the catalog as a replica");
        let replica = Self::builder(
            self.bake_memory,
            catalog,
            &self.bucket,
            &self.data_url,
            Arc::new(GreedyMemoryPool::new(pool_bytes)),
            self.search_config,
        )
        .open(&self.name)
        .await
        .expect("open the replica's table");
        replica.set_replica_view_lag(Duration::ZERO);
        Self::give_own_bake_slot(&replica);
        replica
    }

    /// Asks for merges as `replica`, which gets no bake, and commits what it merges.
    async fn ask_while_the_bake_is_paused(&self, replica: &CayenneTableProvider) {
        for ask in 0..3 {
            let merge = self.provider.hand_out_merge(None, true, true).await;
            let Some(merge) = merge.expect("hand out") else {
                continue;
            };
            assert!(!merge.bake, "ask {ask} got the bake again");
            let merged = replica.run_handed_out_merge(merge).await;
            let merged = merged.expect("it fits").expect("it holds the inputs");
            let outcome = self.provider.commit_handed_out_merge(&merged).await;
            assert_eq!(
                outcome.expect("a definite outcome"),
                MergeCommitOutcome::Committed
            );
        }
        self.assert_rows("while the bake is paused").await;
    }

    /// Write `ids` with values that `generation` sets apart.
    async fn write(&mut self, ids: Range<i64>, generation: i64, padded: bool) {
        let rows: Vec<(i64, i64)> = ids
            .map(|id| (id, id * 7_919 % 1_000 + generation * 1_000))
            .collect();
        let batch = RecordBatch::try_new(
            self.provider.table_schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|(id, _)| *id))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|(_, v)| *v))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|(id, _)| {
                    if padded { padding(*id) } else { String::new() }
                }))),
            ],
        )
        .expect("a batch");
        insert_batch(&self.provider, batch).await;
        self.expected.extend(rows);
    }

    /// Write `rows` new padded rows and return their keys.
    async fn append(&mut self, rows: i64) -> Range<i64> {
        let ids = self.next_id..self.next_id + rows;
        self.next_id = ids.end;
        self.write(ids.clone(), 0, true).await;
        ids
    }

    async fn delete(&mut self, ids: Range<i64>) {
        delete_ids(&self.provider, &ids).await;
        self.expected.retain(|id, _| !ids.contains(id));
    }

    async fn trigger(&self) -> std::result::Result<bool, String> {
        self.provider
            .flush_pending_maintenance()
            .await
            .expect("the writes' maintenance runs");
        while self
            .provider
            .manifest_rebuild_retry_scheduled
            .load(Ordering::Acquire)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.provider.run_compaction_trigger().await
    }

    fn protected(&self) -> usize {
        self.provider.protected_snapshots.load().len()
    }

    async fn assert_rows(&self, when: &str) {
        let ctx = SessionContext::new();
        let plan = self
            .provider
            .scan(&ctx.state(), Some(&[0, 1]), &[], None)
            .await
            .expect("plan the scan");
        let mut rows: Vec<(i64, i64)> = Vec::new();
        for batch in collect(plan, ctx.task_ctx()).await.expect("scan the rows") {
            let ids = batch.column(0).as_primitive::<Int64Type>();
            let values = batch.column(1).as_primitive::<Int64Type>();
            rows.extend(
                ids.values()
                    .iter()
                    .copied()
                    .zip(values.values().iter().copied()),
            );
        }
        rows.sort_unstable();
        let expected: Vec<(i64, i64)> = self.expected.iter().map(|(id, v)| (*id, *v)).collect();
        let first = rows
            .iter()
            .zip(&expected)
            .find(|(row, expected)| row != expected);
        assert!(
            rows == expected,
            "{when}: {} rows, expected {}, first difference {first:?}",
            rows.len(),
            expected.len()
        );
    }
}

async fn delete_ids(provider: &CayenneTableProvider, ids: &Range<i64>) {
    let ctx = SessionContext::new();
    let filter = col("id")
        .gt_eq(lit(ids.start))
        .and(col("id").lt(lit(ids.end)));
    let plan = provider
        .delete_from(&ctx.state(), vec![filter])
        .await
        .expect("plan the delete");
    collect(plan, ctx.task_ctx()).await.expect("delete");
}

/// While the bake of an upsert table runs out of memory, each trigger still merges
/// the small writes, and every row stays as written: deleted rows stay deleted,
/// also those a delete removes while a merge publishes, and rows written again
/// after a delete stay visible. The bake keeps the note that it is owed, is tried
/// again only once its pause ends, waits longer after the next failure, and removes
/// the deleted rows once it has the memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_that_runs_out_of_memory_leaves_the_merges_running() {
    let mut table = Table::create(BakeMemory::Sort, POOL_BYTES).await;
    table.write(0..LOADED, 0, false).await;
    table.delete(0..DELETED).await;
    for _ in 0..3 {
        table.append(LARGE).await;
    }
    // Written again after their delete, which the bake still owes.
    table.write(0..SMALL, 1, true).await;
    table.provider.bake_held_back_by_pending_delete.note();

    let mut first_pause = None;
    for tick in 0..3 {
        let mut writes = Vec::new();
        for _ in 0..8 {
            writes.push(table.append(SMALL).await);
        }
        table.delete(writes[0].clone()).await;
        table.write(writes[1].clone(), 1, true).await;
        table.delete(writes[2].clone()).await;
        table.write(writes[2].clone(), 1, true).await;
        // Deleted between the merge's commit and its publish.
        let during = writes[3].clone();
        let deleted = Arc::new(AtomicBool::new(false));
        {
            let (provider, ids, deleted) = (
                table.provider.clone_for_write(),
                during.clone(),
                Arc::clone(&deleted),
            );
            *table.provider.test_pre_publish_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    delete_ids(&provider, &ids).await;
                    deleted.store(true, Ordering::Release);
                })
            }));
        }

        let before = table.protected();
        let merged = table.trigger().await;
        assert_eq!(
            merged,
            Ok(true),
            "trigger {tick} merges {before} protected snapshots"
        );
        assert!(
            deleted.load(Ordering::Acquire),
            "premise: the merge published after a delete"
        );
        table.expected.retain(|id, _| !during.contains(id));
        assert!(
            table.protected() + 7 <= before,
            "trigger {tick} left {} of {before} protected snapshots",
            table.protected()
        );
        table.assert_rows(&format!("after trigger {tick}")).await;
        let pause = table.provider.bake_backoff.last_pause();
        assert!(pause.is_some(), "premise: the bake failed");
        assert_eq!(
            *first_pause.get_or_insert(pause),
            pause,
            "trigger {tick} ran a paused bake"
        );
        table.provider.bake_backoff.hold_pause();
        assert!(
            table.provider.bake_held_back_by_pending_delete.is_set(),
            "trigger {tick} dropped the note of a bake still owed"
        );
    }

    table.provider.bake_backoff.end_pause();
    assert_eq!(
        table.trigger().await,
        Ok(false),
        "a trigger whose only work is the failing bake reports none"
    );
    assert!(
        table.provider.bake_backoff.last_pause() > first_pause.flatten(),
        "the bake ran again after its pause, and failed"
    );
    assert!(
        table.provider.deletion_index_len() > 50_000,
        "no failed bake pruned a delete"
    );
    table.assert_rows("after the bake failed twice").await;

    let table = table.reopen(1024 * 1024 * 1024).await;
    table.assert_rows("after a reopen").await;
    table
        .provider
        .bake_backoff
        .record(&Err::<bool, ()>(()), Instant::now());
    table.provider.bake_backoff.end_pause();
    assert_eq!(table.trigger().await, Ok(true), "the bake has the memory");
    assert!(
        table.provider.deletion_index_len() < 1_000,
        "the bake pruned the deletes it applied: {} left",
        table.provider.deletion_index_len()
    );
    assert_eq!(
        table.provider.bake_backoff.last_pause(),
        None,
        "a bake that commits ends the run of failures"
    );
    table.assert_rows("after the bake").await;
}

/// A bake that ran out of memory on the writer goes to no other instance until the
/// writer's pause ends, so its inputs stay free for the merges. One with the memory then
/// runs it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_that_runs_out_of_memory_is_handed_out_once_its_pause_ends() {
    let mut table = Table::create(BakeMemory::Sort, POOL_BYTES).await;
    table.write(0..LOADED, 0, false).await;
    table.delete(0..DELETED).await;
    for _ in 0..3 {
        table.append(LARGE).await;
    }
    for _ in 0..8 {
        table.append(SMALL).await;
    }
    assert_eq!(table.trigger().await, Ok(true), "the trigger merges");
    let backoff = Arc::clone(&table.provider.bake_backoff);
    assert!(backoff.last_pause().is_some(), "premise: the bake failed");
    backoff.hold_pause();
    let replica = table.replica(1024 * 1024 * 1024).await;
    for _ in 0..8 {
        table.append(SMALL).await;
    }
    let before = table.protected();
    table.ask_while_the_bake_is_paused(&replica).await;
    assert!(
        table.protected() + 7 <= before,
        "{} of {before} protected snapshots left",
        table.protected()
    );
    for _ in 0..8 {
        table.append(SMALL).await;
    }
    backoff.end_pause();
    let bake = table.provider.hand_out_merge(None, true, true).await;
    let bake = bake.expect("hand out").expect("a bake is due");
    assert!(bake.bake, "the pause ended");
    let merged = replica.run_handed_out_merge(bake).await;
    let merged = merged.expect("the bake fits").expect("it holds the inputs");
    let outcome = table.provider.commit_handed_out_merge(&merged).await;
    assert_eq!(
        outcome.expect("a definite outcome"),
        MergeCommitOutcome::Committed
    );
    assert!(
        table.provider.deletion_index_len() < 1_000,
        "the bake pruned the deletes it applied: {} left",
        table.provider.deletion_index_len()
    );
    table.assert_rows("after the bake").await;
}

/// A bake whose text index does not fit in memory leaves the merges running too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_whose_text_index_runs_out_of_memory_leaves_the_merges_running() {
    let mut table = Table::create(BakeMemory::TextIndex, TEXT_POOL_BYTES).await;
    table.write(0..LOADED, 0, false).await;
    table.delete(0..DELETED).await;
    for _ in 0..3 {
        table.append(LARGE).await;
    }
    for _ in 0..8 {
        table.append(SMALL).await;
    }

    let before = table.protected();
    assert_eq!(table.trigger().await, Ok(true), "the trigger merges");
    assert!(
        table.provider.bake_backoff.last_pause().is_some(),
        "premise: the bake ran out of memory"
    );
    assert!(
        table.protected() + 7 <= before,
        "{} of {before} protected snapshots left",
        table.protected()
    );
    table.assert_rows("after the merge").await;
}

/// The provider uploads each run only after its reservation fits beside the
/// observations held for the publication, and releases the runs afterward.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_text_publication_waits_for_prior_run_upload() {
    use crate::full_text_index::object_path;
    use datafusion::execution::memory_pool::UnboundedMemoryPool;
    use futures::TryStreamExt as _;
    use std::num::NonZeroUsize;

    let search = NativeTextSearchConfig {
        run_target_rows: NonZeroUsize::new(64).expect("each file forms one run"),
        ..NativeTextSearchConfig::default()
    };
    let config = FullTextWrite::new(
        "pad".to_string(),
        "test-whole-text".to_string(),
        |text, emit| emit(text, 0),
    )
    .with_search_config(search);
    let words: Vec<_> = (0..64).map(|row| format!("word{row:03}")).collect();
    let text: Vec<_> = words.iter().map(String::as_str).collect();
    let sizing_pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let (sized, run_bytes) =
        observed_rows_for_test(&config, &sizing_pool, &text).expect("estimate one observed run");
    drop(sized);
    assert_eq!(sizing_pool.reserved(), 0);
    let pool_bytes = run_bytes * 5 + run_bytes / 2;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_bytes));
    let independent_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_bytes));
    let held_store = Arc::new(HeldFullTextPut::new(Arc::new(InMemory::new())));
    let bucket: Arc<dyn ObjectStore> = Arc::<HeldFullTextPut>::clone(&held_store);
    let table = Table::create_with_pool(
        BakeMemory::TextIndex,
        Arc::clone(&pool),
        search,
        Arc::clone(&bucket),
        "fts_shared_a",
    )
    .await;
    let shared = Table::create_with_pool(
        BakeMemory::TextIndex,
        Arc::clone(&pool),
        search,
        Arc::clone(&bucket),
        "fts_shared_b",
    )
    .await;
    let independent = Table::create_with_pool(
        BakeMemory::TextIndex,
        Arc::clone(&independent_pool),
        search,
        bucket,
        "fts_independent",
    )
    .await;
    assert!(Arc::ptr_eq(
        &table.provider.context.runtime_env().memory_pool,
        &shared.provider.context.runtime_env().memory_pool
    ));
    assert!(!Arc::ptr_eq(
        &table.provider.context.runtime_env().memory_pool,
        &independent.provider.context.runtime_env().memory_pool
    ));
    assert_ne!(table.provider.table_id(), shared.provider.table_id());
    assert_ne!(table.provider.table_id(), independent.provider.table_id());
    assert_eq!(pool.reserved(), 0, "the provider starts with pool headroom");
    assert_eq!(independent_pool.reserved(), 0);

    let write_key = "full-text-admission";
    let snapshot_id = "full-text-admission";
    let mut files = Vec::new();
    for index in 0..3 {
        let name = format!("file{index}.vortex");
        assert_eq!(table.observe_text_file(write_key, &name, &text), run_bytes);
        files.push((name, 1));
    }
    let shared_key = "full-text-shared";
    let shared_files = vec![("shared.vortex".to_string(), 1)];
    assert_eq!(
        shared.observe_text_file(shared_key, &shared_files[0].0, &text),
        run_bytes
    );
    let independent_key = "full-text-independent";
    let independent_files = vec![("independent.vortex".to_string(), 1)];
    assert_eq!(
        independent.observe_text_file(independent_key, &independent_files[0].0, &text),
        run_bytes
    );
    assert_eq!(pool.reserved(), run_bytes * 4);
    assert_eq!(independent_pool.reserved(), run_bytes);

    held_store.hold_next();
    let provider = Arc::clone(&table.provider);
    let config = Arc::clone(
        provider
            .full_text_write
            .as_ref()
            .expect("the provider indexes pad"),
    );
    let staged_files = files.clone();
    let staged_task = tokio::spawn(async move {
        provider
            .stage_observed_full_text_runs_with_parallelism(
                &config,
                write_key,
                snapshot_id,
                &staged_files,
                2,
            )
            .await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        held_store.arrived.acquire(),
    )
    .await
    .expect("one run reaches the object store")
    .expect("the arrival semaphore stays open")
    .forget();
    assert_eq!(
        pool.reserved(),
        run_bytes * 5,
        "both tables' observations and the uploading run remain reserved"
    );
    assert!(
        !staged_task.is_finished(),
        "the publication waits for upload"
    );
    let shared_config = shared
        .provider
        .full_text_write
        .as_ref()
        .expect("the shared provider indexes pad");
    let Err(shared_error) = shared
        .provider
        .stage_observed_full_text_runs_with_parallelism(
            shared_config,
            shared_key,
            shared_key,
            &shared_files,
            2,
        )
        .await
    else {
        panic!("another publication cannot exceed the shared pool");
    };
    match shared_error {
        Error::DataFusion {
            source: DataFusionError::ResourcesExhausted(message),
        } => assert!(
            message.starts_with(
                "Index the text of table 'fts_shared_b': Failed to allocate additional "
            ) && message.contains(" for CayenneFullTextRun with 0.0 B already allocated"),
            "unexpected memory error: {message}"
        ),
        error => panic!("expected a full-text reservation error, got {error}"),
    }
    assert_eq!(pool.reserved(), run_bytes * 5);
    let independent_config = independent
        .provider
        .full_text_write
        .as_ref()
        .expect("the independent provider indexes pad");
    let independent_runs = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        independent
            .provider
            .stage_observed_full_text_runs_with_parallelism(
                independent_config,
                independent_key,
                independent_key,
                &independent_files,
                2,
            ),
    )
    .await
    .expect("the independent pool completes while the first upload waits")
    .expect("the independent provider uploads its run");
    assert_eq!(independent_runs.len(), 1);
    assert_eq!(
        independent_runs[0].files,
        vec![(
            independent
                .provider
                .data_file_key(independent_key, &independent_files[0].0),
            64
        )]
    );
    assert_eq!(independent_runs[0].record.row_count, 64);
    let independent_url = ListingTableUrl::parse(CayenneTableProvider::snapshot_dir_url(
        independent.provider.data_root(),
        independent.provider.table_id(),
        independent_key,
    ))
    .expect("the independent publication directory");
    let independent_bytes = independent
        .bucket
        .get(&object_path(
            independent_url.prefix(),
            &independent_runs[0].record,
        ))
        .await
        .expect("the independent run was uploaded")
        .bytes()
        .await
        .expect("read the independent run");
    assert_eq!(
        independent_runs[0].record.size_bytes,
        u64::try_from(independent_bytes.len()).expect("run size fits in u64")
    );
    assert_eq!(independent_pool.reserved(), run_bytes);
    assert!(!staged_task.is_finished());
    let url = ListingTableUrl::parse(CayenneTableProvider::snapshot_dir_url(
        table.provider.data_root(),
        table.provider.table_id(),
        snapshot_id,
    ))
    .expect("the publication directory");
    let uploaded: Vec<_> = table
        .bucket
        .list(Some(url.prefix()))
        .try_collect()
        .await
        .expect("list uploaded objects");
    assert_eq!(
        uploaded
            .iter()
            .filter(|object| object.location.as_ref().contains("_fts_index/"))
            .count(),
        0,
        "no later run can pass the held upload"
    );
    held_store.release();
    let staged = tokio::time::timeout(std::time::Duration::from_secs(30), staged_task)
        .await
        .expect("the full-text publication finishes")
        .expect("the publication task finishes")
        .expect("the provider uploads every run");
    assert_eq!(staged.len(), 3);
    for (index, run) in staged.iter().enumerate() {
        assert_eq!(
            run.files,
            vec![(
                table.provider.data_file_key(snapshot_id, &files[index].0),
                64
            )]
        );
        assert_eq!(run.record.row_count, 64);
        let bytes = table
            .bucket
            .get(&object_path(url.prefix(), &run.record))
            .await
            .expect("the run was uploaded")
            .bytes()
            .await
            .expect("read the run");
        assert_eq!(
            run.record.size_bytes,
            u64::try_from(bytes.len()).expect("run size fits in u64")
        );
    }
    assert_eq!(pool.reserved(), run_bytes * 4, "only observations remain");
    let shared_runs = shared
        .provider
        .stage_observed_full_text_runs_with_parallelism(
            shared_config,
            shared_key,
            shared_key,
            &shared_files,
            2,
        )
        .await
        .expect("the shared pool can admit the second run after upload");
    assert_eq!(shared_runs.len(), 1);
    assert_eq!(
        shared_runs[0].files,
        vec![(
            shared
                .provider
                .data_file_key(shared_key, &shared_files[0].0),
            64
        )]
    );
    assert_eq!(shared_runs[0].record.row_count, 64);
    let shared_url = ListingTableUrl::parse(CayenneTableProvider::snapshot_dir_url(
        shared.provider.data_root(),
        shared.provider.table_id(),
        shared_key,
    ))
    .expect("the shared publication directory");
    let shared_bytes = shared
        .bucket
        .get(&object_path(shared_url.prefix(), &shared_runs[0].record))
        .await
        .expect("the shared run was uploaded")
        .bytes()
        .await
        .expect("read the shared run");
    assert_eq!(
        shared_runs[0].record.size_bytes,
        u64::try_from(shared_bytes.len()).expect("run size fits in u64")
    );
    assert_eq!(pool.reserved(), run_bytes * 4);
    table.provider.uncommitted_files.forget(write_key);
    shared.provider.uncommitted_files.forget(shared_key);
    assert_eq!(pool.reserved(), 0, "publication releases every run");
    independent
        .provider
        .uncommitted_files
        .forget(independent_key);
    assert_eq!(independent_pool.reserved(), 0);
}

/// A bake that fails for another reason than memory ends its trigger with the
/// error, and pauses no later bake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bake_that_cannot_read_a_file_ends_its_trigger() {
    let mut table = Table::create(BakeMemory::Sort, 1024 * 1024 * 1024).await;
    table.write(0..LOADED, 0, false).await;
    let loaded = table.provider.protected_snapshots.load_full();
    let loaded = loaded.keys().next().expect("the load's snapshot").clone();
    table.delete(0..DELETED).await;
    for _ in 0..8 {
        table.append(SMALL).await;
    }
    let files = table
        .provider
        .list_snapshot_files_with_sizes(&loaded)
        .await
        .expect("the load's files");
    let objects: Vec<_> = table
        .bucket
        .list(None)
        .try_collect()
        .await
        .expect("list the bucket");
    let lost: Vec<_> = objects
        .iter()
        .map(|object| &object.location)
        .filter(|path| files.iter().any(|(name, _)| path.as_ref().ends_with(name)))
        .collect();
    assert!(!lost.is_empty(), "premise: the load wrote files");
    for path in lost {
        table.bucket.delete(path).await.expect("lose a file");
    }

    let before = table.protected();
    let error = table.trigger().await.expect_err("the bake cannot read");
    assert!(
        !error.contains("Resources exhausted"),
        "premise: not a memory failure: {error}"
    );
    assert_eq!(table.protected(), before, "no merge ran");
    assert_eq!(table.provider.bake_backoff.last_pause(), None);
}

/// A deletion index over its memory ceiling does not end the pause of a bake that
/// ran out of memory: the trigger skips the bake and merges.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_bake_stays_paused_over_the_memory_ceiling() {
    let mut table = Table::create(BakeMemory::Sort, 96 * 1024 * 1024).await;
    for _ in 0..9 {
        table.append(SMALL).await;
    }
    // Deletes of keys the table never held, at the first sequence: a bake would
    // prune them all.
    let deletes: Vec<(i64, i64)> = (2_000_000..3_000_000).map(|key| (key, 1)).collect();
    install_int64_deletes(&table.provider, &deletes);
    assert!(
        table.provider.deletion_index_over_memory_ceiling(),
        "premise: the deletes exceed 25% of the memory pool"
    );
    table
        .provider
        .bake_backoff
        .record(&Err::<bool, ()>(()), Instant::now());
    table.provider.bake_backoff.hold_pause();

    let before = table.protected();
    assert_eq!(table.trigger().await, Ok(true));
    assert_eq!(
        table.provider.deletion_index_len(),
        deletes.len(),
        "the paused bake pruned nothing"
    );
    assert!(
        table.protected() < before,
        "the trigger merged the protected snapshots"
    );
    table.assert_rows("after the merge").await;
}
