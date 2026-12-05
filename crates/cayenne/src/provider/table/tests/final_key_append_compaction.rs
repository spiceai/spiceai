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

//! In the object-native location an append writes each data file once, at its
//! final key in the directory of the snapshot that was current when it began,
//! and commits into that snapshot and no other. A compaction that replaced that
//! snapshot while the append was still writing would leave the append's files
//! outside the table and its commit refused, failing the write. These tests
//! begin a real append inside a compaction's encode, hold its file upload until
//! the compaction has had time to commit, and require the append to succeed
//! with every row visible once, for the full rewrite and the subset rewrite of
//! a table with a primary key. A CDC append that staged its files and publishes
//! later holds no lock in between, so it is covered on its own.
//!
//! An append whose write at final keys is open blocks compaction of its
//! snapshot, so an append that stops before it commits must end that write:
//! the last tests cancel appends mid-upload, and drop a staged append, and
//! then require the compaction to commit.

use super::*;
use crate::metadata::{CdcDurability, DeletionMode, ObjectStoreConfig};
use crate::metastore::object_native::{ObjectNativeCatalog, new_dataset_folder};
use arrow::array::Int64Array;
use object_store::memory::InMemory;

const CATALOG_PREFIX: &str = "state/cayenne/v1/catalog";
const LOCATION: &str = "s3://bucket/state/cayenne/v1";
/// How long the compaction may take to commit before the test lets the append's
/// upload finish. A compaction that does not wait for the append commits well
/// within it; one that waits is still waiting when it ends.
const COMMIT_WINDOW: std::time::Duration = std::time::Duration::from_millis(500);

type AppendTask = tokio::task::JoinHandle<datafusion::error::Result<()>>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn rows(ids: std::ops::Range<i64>) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(ids)),
        ],
    )
    .expect("a batch")
}

/// The table's data store: while armed, an upload of a data file waits until
/// the store is disarmed, so an append that began writing stays open. Every
/// other request passes through.
#[derive(Debug)]
struct HeldUploads {
    inner: Arc<dyn ObjectStore>,
    armed: tokio::sync::watch::Sender<bool>,
}

impl HeldUploads {
    async fn wait_if_held(&self, location: &ObjectStorePath) {
        if !location.as_ref().ends_with(".vortex") {
            return;
        }
        let mut armed = self.armed.subscribe();
        // The sender lives as long as the store, so the wait ends only when the
        // store is disarmed.
        let _ = armed.wait_for(|armed| !*armed).await;
    }
}

impl std::fmt::Display for HeldUploads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldUploads")
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldUploads {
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

async fn keyed_table(name: &str) -> (CayenneTableProvider, Arc<HeldUploads>) {
    table_with(
        name,
        vec!["id".to_string()],
        VortexConfig {
            deletion_mode: DeletionMode::Key,
            // The staged write, whose publish follows its staging.
            cdc_durability: CdcDurability::File,
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await
}

async fn table_with(
    name: &str,
    primary_key: Vec<String>,
    vortex_config: VortexConfig,
) -> (CayenneTableProvider, Arc<HeldUploads>) {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let uploads = Arc::new(HeldUploads {
        inner: Arc::clone(&bucket),
        armed: tokio::sync::watch::Sender::new(false),
    });
    let native = ObjectNativeCatalog::open_or_create_at(
        Arc::clone(&bucket),
        ObjectStorePath::from(CATALOG_PREFIX),
        LOCATION,
    )
    .await
    .expect("open the object-native catalog");
    native.init().await.expect("init the catalog");
    let data_url = format!(
        "s3://bucket/{}/{}/data",
        native.datasets_prefix(),
        new_dataset_folder(name)
    );
    let catalog: Arc<dyn MetadataCatalog> = Arc::new(native);
    let ctx = SessionContext::new();
    let provider = CayenneTableProviderBuilder::new(Arc::clone(&catalog), ctx.runtime_env())
        .with_object_store(ObjectStoreConfig {
            url: url::Url::parse(&data_url).expect("data url"),
            store: Arc::clone(&uploads) as Arc<dyn ObjectStore>,
        })
        .create(CreateTableOptions {
            table_name: name.to_string(),
            schema: schema(),
            primary_key,
            on_conflict: None,
            base_path: data_url.clone(),
            partition_column: None,
            vortex_config,
        })
        .await
        .expect("create the table");
    (provider, uploads)
}

/// Appends `batch` through the table's insert path, returning its outcome.
async fn append(
    provider: CayenneTableProvider,
    batch: RecordBatch,
) -> datafusion::error::Result<()> {
    let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema(), None)?;
    let ctx = SessionContext::new();
    let plan = provider
        .insert_into(&ctx.state(), input, InsertOp::Append)
        .await?;
    collect(plan, ctx.task_ctx()).await.map(|_| ())
}

/// Installs a pre-commit hook on `provider` that holds data uploads, begins an
/// append of `appended`, and returns once that append is writing at final keys
/// into the snapshot the compaction is about to replace. Yields the append's
/// task.
fn begin_append_inside_the_commit(
    provider: &CayenneTableProvider,
    uploads: &Arc<HeldUploads>,
    appended: std::ops::Range<i64>,
) -> tokio::sync::oneshot::Receiver<AppendTask> {
    let (task_tx, task_rx) = tokio::sync::oneshot::channel();
    let writer = provider.clone_for_write();
    let uploads = Arc::clone(uploads);
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            uploads.armed.send_replace(true);
            let snapshot = writer.get_current_snapshot_id();
            let task = tokio::spawn(append(writer.clone_for_write(), rows(appended)));
            let mut open = false;
            for _ in 0..5_000 {
                if writer.final_key_append_open_into(&snapshot) {
                    open = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert!(
                open,
                "premise: the append is writing at final keys into the snapshot the compaction replaces"
            );
            let _ = task_tx.send(task);
        })
    }));
    task_rx
}

/// Runs `compaction` while an append writes into the snapshot it replaces, then
/// requires the append to succeed and every row to be visible once.
async fn assert_the_append_survives_the_compaction(
    provider: &CayenneTableProvider,
    uploads: &HeldUploads,
    task: tokio::sync::oneshot::Receiver<AppendTask>,
    compaction: impl std::future::Future<Output = Result<bool>>,
    written: std::ops::Range<i64>,
    appended: std::ops::Range<i64>,
) {
    let mut compaction = std::pin::pin!(compaction);
    let early = tokio::time::timeout(COMMIT_WINDOW, &mut compaction).await;
    let append_still_open = uploads.armed.send_replace(false);
    assert!(
        append_still_open,
        "premise: the append's upload was held through the compaction's commit window"
    );
    let compacted = match early {
        Ok(result) => result,
        Err(_) => compaction.await,
    }
    .expect("the compaction pass runs");
    assert!(
        provider.test_pre_rewrite_commit_hook.lock().is_none(),
        "the append began inside the compaction"
    );
    let append = task
        .await
        .expect("the hook started the append")
        .await
        .expect("the append task ran");
    assert!(
        append.is_ok(),
        "the append that was writing during the compaction's commit succeeds (compaction committed: {compacted}): {append:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = written.chain(appended).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected, "every row once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_does_not_replace_a_snapshot_an_append_is_writing_into() {
    let (provider, uploads) = keyed_table("full_rewrite_open_append").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    assert!(
        provider.writes_at_final_keys(),
        "premise: appends write at their final keys"
    );
    let task = begin_append_inside_the_commit(&provider, &uploads, 1_000..1_050);
    assert_the_append_survives_the_compaction(
        &provider,
        &uploads,
        task,
        provider.rewrite_current_snapshot_for_compaction_tracked(None),
        0..200,
        1_000..1_050,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_does_not_replace_a_snapshot_an_append_is_writing_into() {
    let (provider, uploads) = keyed_table("subset_rewrite_open_append").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    assert_eq!(files.len(), 4, "premise: one file per append");
    let candidate = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: files[..2].iter().map(|(path, _)| path.as_str()).collect(),
        total_bytes: files[..2].iter().map(|(_, size)| *size).sum(),
    };
    let task = begin_append_inside_the_commit(&provider, &uploads, 1_000..1_050);
    assert_the_append_survives_the_compaction(
        &provider,
        &uploads,
        task,
        provider.rewrite_current_snapshot_small_file_subset(
            &candidate,
            &files,
            &snapshot_id,
            generation,
        ),
        0..200,
        1_000..1_050,
    )
    .await;
}

/// Installs a pre-commit hook on `provider` that stages a CDC append of
/// `appended` and hands it back unpublished: its files are written at final
/// keys into the snapshot the compaction is about to replace, and it holds no
/// lock until it publishes.
fn stage_cdc_append_inside_the_commit(
    provider: &CayenneTableProvider,
    appended: std::ops::Range<i64>,
) -> tokio::sync::oneshot::Receiver<CayenneCdcWrite> {
    let (staged_tx, staged_rx) = tokio::sync::oneshot::channel();
    let writer = provider.clone_for_write();
    *provider.test_pre_rewrite_commit_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let snapshot = writer.get_current_snapshot_id();
            let ctx = SessionContext::new();
            let staged = writer
                .write_cdc_append_stream(single_batch_stream(rows(appended)), &ctx.task_ctx())
                .await
                .expect("stage the CDC append");
            assert!(
                writer.final_key_append_open_into(&snapshot)
                    && writer.write_lock_arc().try_lock().is_ok(),
                "premise: the staged append writes into the snapshot the compaction replaces and holds no lock"
            );
            let _ = staged_tx.send(staged);
        })
    }));
    staged_rx
}

/// Runs `compaction` while a staged CDC append waits to publish into the
/// snapshot it replaces, then requires the publish to succeed and every row to
/// be visible once.
async fn assert_the_staged_append_publishes_after_the_compaction(
    provider: &CayenneTableProvider,
    staged: tokio::sync::oneshot::Receiver<CayenneCdcWrite>,
    compaction: impl std::future::Future<Output = Result<bool>>,
    written: std::ops::Range<i64>,
    appended: std::ops::Range<i64>,
) {
    let compacted = compaction.await.expect("the compaction pass runs");
    // Dropping a hook that never ran closes its channel, so a pass that never
    // reached its commit fails here rather than waiting.
    drop(provider.test_pre_rewrite_commit_hook.lock().take());
    let staged = staged
        .await
        .expect("the compaction reached its commit and the hook staged the append");
    let published = staged.finish().await;
    assert!(
        published.is_ok(),
        "the staged append publishes after the compaction (compaction committed: {compacted}): {published:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = written.chain(appended).collect();
    assert_eq!(scan_sorted_ids(provider).await, expected, "every row once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_rewrite_does_not_replace_a_snapshot_a_staged_append_publishes_into() {
    let (provider, _uploads) = keyed_table("full_rewrite_staged_append").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let staged = stage_cdc_append_inside_the_commit(&provider, 1_000..1_050);
    assert_the_staged_append_publishes_after_the_compaction(
        &provider,
        staged,
        provider.rewrite_current_snapshot_for_compaction_tracked(None),
        0..200,
        1_000..1_050,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subset_rewrite_does_not_replace_a_snapshot_a_staged_append_publishes_into() {
    let (provider, _uploads) = keyed_table("subset_rewrite_staged_append").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    assert_eq!(files.len(), 4, "premise: one file per append");
    let candidate = CompactionCandidate {
        tier: crate::provider::compaction::Tier::Small,
        paths: files[..2].iter().map(|(path, _)| path.as_str()).collect(),
        total_bytes: files[..2].iter().map(|(_, size)| *size).sum(),
    };
    let staged = stage_cdc_append_inside_the_commit(&provider, 1_000..1_050);
    assert_the_staged_append_publishes_after_the_compaction(
        &provider,
        staged,
        provider.rewrite_current_snapshot_small_file_subset(
            &candidate,
            &files,
            &snapshot_id,
            generation,
        ),
        0..200,
        1_000..1_050,
    )
    .await;
}

/// An append reads the snapshot it writes into and begins its write at final
/// keys under the listing fence, which a compaction holds from its check for
/// such writes through its flip. A compaction run between the append's read
/// and its begin therefore cannot replace the snapshot the append chose: it
/// waits for the begin, then sees the write. The subset rewrite of a table with
/// a primary key takes no `write_lock`, which the append holds, so only the
/// fence holds it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compaction_cannot_replace_the_snapshot_an_append_chose_before_it_begins_writing() {
    let (provider, _uploads) = keyed_table("compaction_between_choice_and_begin").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot_id = provider.get_current_snapshot_id();
    let generation = provider.current_dir_generation.load(Ordering::Acquire);
    let files = provider
        .list_snapshot_files_with_sizes(&snapshot_id)
        .await
        .expect("list the current snapshot");
    assert_eq!(files.len(), 4, "premise: one file per append");
    let compactor = provider.clone_for_write();
    let (compaction_tx, compaction_rx) = tokio::sync::oneshot::channel();
    *provider.test_append_target_chosen_hook.lock() = Some(Box::new(move || {
        Box::pin(async move {
            let mut compaction = tokio::spawn(async move {
                let candidate = CompactionCandidate {
                    tier: crate::provider::compaction::Tier::Small,
                    paths: files[..2].iter().map(|(path, _)| path.as_str()).collect(),
                    total_bytes: files[..2].iter().map(|(_, size)| *size).sum(),
                };
                compactor
                    .rewrite_current_snapshot_small_file_subset(
                        &candidate,
                        &files,
                        &snapshot_id,
                        generation,
                    )
                    .await
            });
            // A compaction the fence does not hold off commits well within the
            // window; one it holds off is still waiting when the window ends.
            let finished_inside = tokio::time::timeout(COMMIT_WINDOW, &mut compaction)
                .await
                .ok();
            let _ = compaction_tx.send((compaction, finished_inside));
        })
    }));
    let appended = append(provider.clone_for_write(), rows(1_000..1_050)).await;
    let (compaction, finished_inside) = compaction_rx
        .await
        .expect("the append chose its snapshot and the hook started a compaction");
    let compacted = match finished_inside {
        Some(result) => result,
        None => compaction.await,
    }
    .expect("the compaction task ran")
    .expect("the compaction pass runs");
    assert!(
        appended.is_ok(),
        "the append succeeds (compaction committed: {compacted}): {appended:?}"
    );
    // Expected rows come from the generated ids, never from the table.
    let expected: Vec<i64> = (0..200).chain(1_000..1_050).collect();
    assert_eq!(scan_sorted_ids(&provider).await, expected, "every row once");
}

/// Whether `condition` holds within five seconds, polled every millisecond.
async fn holds_soon(condition: impl Fn() -> bool) -> bool {
    for _ in 0..5_000 {
        if condition() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    condition()
}

/// Holds data uploads, runs `write` in its own task until it is writing at
/// final keys into the current snapshot, and cancels it there, as a client
/// that disconnects or a statement that times out does. Returns that snapshot.
async fn cancel_mid_upload(
    provider: &CayenneTableProvider,
    uploads: &HeldUploads,
    write: impl std::future::Future<Output = ()> + Send + 'static,
) -> String {
    let snapshot = provider.get_current_snapshot_id();
    uploads.armed.send_replace(true);
    let task = tokio::spawn(write);
    assert!(
        holds_soon(|| provider.final_key_append_open_into(&snapshot)).await,
        "premise: the write is writing at final keys into the current snapshot"
    );
    task.abort();
    let joined = task.await;
    assert!(
        joined
            .as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "premise: the write was cancelled mid-upload: {joined:?}"
    );
    uploads.armed.send_replace(false);
    snapshot
}

/// Requires the write into `snapshot` that stopped before it committed to end,
/// a compaction of the snapshot to commit, and the table to hold exactly the
/// `written` rows.
async fn assert_the_compaction_commits_after_the_stopped_write(
    provider: &CayenneTableProvider,
    snapshot: &str,
    written: std::ops::Range<i64>,
) {
    // Tasks the write spawned wind down after it stops, so the end is polled.
    assert!(
        holds_soon(|| !provider.final_key_append_open_into(snapshot)).await,
        "an append that stopped before it committed ends its write at final keys, or every \
         compaction of its snapshot aborts for the life of the process"
    );
    let compacted = provider
        .rewrite_current_snapshot_for_compaction_tracked(None)
        .await
        .expect("the compaction pass runs");
    assert!(compacted, "the compaction commits");
    // Expected rows come from the generated ids, never from the table.
    assert_eq!(
        scan_sorted_ids(provider).await,
        written.collect::<Vec<_>>(),
        "every committed row once, and none of the stopped write's"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_insert_does_not_block_compaction_of_its_snapshot() {
    let (provider, uploads) = keyed_table("cancelled_insert").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let writer = provider.clone_for_write();
    let snapshot = cancel_mid_upload(&provider, &uploads, async move {
        let _outcome = append(writer, rows(1_000..1_050)).await;
    })
    .await;
    assert_the_compaction_commits_after_the_stopped_write(&provider, &snapshot, 0..200).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_cdc_append_does_not_block_compaction_of_its_snapshot() {
    let (provider, uploads) = keyed_table("cancelled_cdc_append").await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let writer = provider.clone_for_write();
    let snapshot = cancel_mid_upload(&provider, &uploads, async move {
        let ctx = SessionContext::new();
        let _outcome = writer
            .write_cdc_append_stream(single_batch_stream(rows(1_000..1_050)), &ctx.task_ctx())
            .await;
    })
    .await;
    assert_the_compaction_commits_after_the_stopped_write(&provider, &snapshot, 0..200).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_staged_append_does_not_block_compaction_of_its_snapshot() {
    // `begin_staged_append` takes tables on position deletes: no primary key.
    let (provider, _uploads) = table_with(
        "dropped_staged_append",
        vec![],
        VortexConfig {
            inline_max_rows: 0,
            inline_max_bytes: 0,
            inline_max_buffer_bytes: 0,
            compaction_background_interval_ms: 3_600_000,
            ..VortexConfig::default()
        },
    )
    .await;
    for i in 0..4 {
        insert_batch(&provider, rows(i * 50..(i + 1) * 50)).await;
    }
    let snapshot = provider.get_current_snapshot_id();
    let staged = provider
        .begin_staged_append(single_batch_stream(rows(1_000..1_050)), 1)
        .await
        .expect("stage the append");
    assert!(
        provider.final_key_append_open_into(&snapshot),
        "premise: the staged append writes at final keys into the current snapshot"
    );
    drop(staged);
    assert_the_compaction_commits_after_the_stopped_write(&provider, &snapshot, 0..200).await;
}
